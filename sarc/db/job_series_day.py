"""`job_series_day` -- job_series rolled up by UTC day, for the dashboard bar plots.

One row per UTC day x (cluster, user, job state, account) of the GPU jobs
(`ELIGIBILITY`), holding the `usage_measures` sums of their slices that ran
that day. The bar plots of /dash re-sum these rows instead of the jobs when
every bound they ask for is a UTC midnight (`_rollup_covers` in
sarc/api/metrics.py).

Maintenance, in two halves:

- Triggers on job_series only mark stale rows: an inserted, deleted or
  changed job adds the (day, user) pairs of its run, before and after the
  change, to `job_series_day_stale`.
- `refresh_job_series_day()` recomputes the marked pairs from job_series,
  with the statement that builds the whole table. The writers of job data
  call it once done (`sarc parse jobs|prometheus`, `init_insert()`,
  `sarc db backfill-series`): until then, the rollup lags job_series.

Recomputing rather than adding deltas keeps the table exact by
construction: no rounding drift, and job state fixes, deletions and
re-weightings need no code of their own.
"""

import logging
import time
from datetime import date

from sqlalchemy import (
    ARRAY,
    Column,
    Date,
    Integer,
    Select,
    Table,
    and_,
    cast,
    delete,
    func,
    insert,
    literal,
    select,
    true,
    tuple_,
)
from sqlmodel import Field, col

from sarc.models.job import SlurmState

from .job_series import (
    DASH_STATS,
    ELIGIBILITY_CLAUSES,
    USAGE_STAT,
    JobSeriesTable,
    eligibility,
    ran_between,
    rgu_hours_slice,
    usage_measures,
)
from .sqlmodel import SQLModel

logger = logging.getLogger(__name__)

# The dashboard's minimum expected usage, set by the user guide: a job below
# it wastes the shortfall (rgu_hours_wasted). A constant, as this table stores
# the waste: changing it requires `sarc db refresh-series-day --rebuild`, like
# changing USAGE_STAT.
MIN_USAGE = 0.15

DAY_SECONDS = 86400.0

# The job_series columns job_series_day_select() reads: an UPDATE changing
# none of them leaves the rollup as it is.
INPUT_COLUMNS = [
    "start_time",
    "elapsed_time",
    "allocated_gres_gpu",
    "gpu_type_rgu_drac",
    "allocated_rgu_drac",
    "cluster_id",
    "sarc_user_id",
    "job_state",
    "account",
    *DASH_STATS[USAGE_STAT],
]

# Advisory lock key serializing the refreshes: two refreshes recomputing the
# same pair at once would both insert its rows.
_REFRESH_LOCK = 4_250_916_331


class JobSeriesDayTable(SQLModel, table=True):
    """One rolled-up row (see module docstring); measures in RGU-hours."""

    __tablename__ = "job_series_day"

    # The day first, so that a window is one range of the primary key.
    day: date = Field(primary_key=True)
    cluster_id: int = Field(primary_key=True)
    sarc_user_id: int = Field(primary_key=True)
    job_state: SlurmState = Field(primary_key=True)
    account: str = Field(primary_key=True)
    # The usage_measures sums.
    rgu_hours: float
    rgu_hours_measured: float
    rgu_hours_used: float
    rgu_hours_wasted: float
    rgu_hours_max_measured: float
    rgu_hours_max_used: float


_ROLLUP = JobSeriesDayTable.__table__  # ty: ignore[missing-attribute]

# The (day, user) pairs whose rows are stale. No key: duplicates are
# harmless, and concurrent writers never wait on each other's markers.
job_series_day_stale = Table(
    "job_series_day_stale",
    SQLModel.metadata,
    Column("day", Date, nullable=False),
    Column("sarc_user_id", Integer, nullable=False),
)


# -- SQL functions and triggers ---------------------------------------------- #

# The UTC days a run [start, start + elapsed) spends time in; none for a run
# that never started or lasted no time: its start's UTC date, then one more
# day per midnight it crosses (ceil - 1, so that a run ending exactly at
# midnight does not list the next day). extract(epoch from a time) counts the
# seconds since midnight. 'UTC' spelled out: the triggers run in the writer's
# session, whatever its TimeZone.
SLURM_JOB_DAYS_SIGNATURE = (
    "slurm_job_days(job_start timestamptz, job_elapsed double precision)"
)
SLURM_JOB_DAYS_DEFINITION = """
returns setof date
language sql
immutable
parallel safe
as $$
    select (job_start at time zone 'UTC')::date + n
      from generate_series(
               0,
               ceil((extract(epoch from (job_start at time zone 'UTC')::time) + job_elapsed) / 86400)::int - 1
           ) as n
     where job_elapsed > 0
$$
"""


def _run_days(record: str, skipped_op: str) -> str:
    """SELECT of the (day, user) pairs of ``record``'s run, if it is a GPU job;
    nothing on ``skipped_op``, where ``record`` is NULL."""
    return (
        f"select day, {record}.sarc_user_id\n"
        f"      from slurm_job_days({record}.start_time, {record}.elapsed_time) as day\n"
        f"     where tg_op <> '{skipped_op}' and {eligibility(record + '.')}"
    )


_MARK = f"""
returns trigger
language plpgsql
as $$
begin
    insert into job_series_day_stale (day, sarc_user_id)
    {_run_days("old", "INSERT")}
    union
    {_run_days("new", "DELETE")};
    return null;
end;
$$"""

# TRUNCATE job_series fires no row trigger: empty the rollup with it.
_CLEAR = """
returns trigger
language plpgsql
as $$
begin
    truncate job_series_day, job_series_day_stale;
    return null;
end;
$$"""

_CHANGED = " OR ".join(f"OLD.{c} IS DISTINCT FROM NEW.{c}" for c in INPUT_COLUMNS)

JOB_SERIES_DAY_FUNCTIONS: dict[str, str] = {
    SLURM_JOB_DAYS_SIGNATURE: SLURM_JOB_DAYS_DEFINITION,
    "job_series_day_mark()": _MARK,
    "job_series_day_clear()": _CLEAR,
}

# name -> (table, definition), for PGTrigger registration in alembic/env.py.
# The UPDATE trigger skips the rewrites that change nothing it reads: the
# job_series sync rewrites every column of a job on each scrape.
JOB_SERIES_DAY_TRIGGERS: dict[str, tuple[str, str]] = {
    "job_series_day_mark": (
        "job_series",
        "AFTER INSERT OR DELETE ON job_series "
        "FOR EACH ROW EXECUTE FUNCTION job_series_day_mark()",
    ),
    "job_series_day_mark_update": (
        "job_series",
        f"AFTER UPDATE ON job_series FOR EACH ROW WHEN ({_CHANGED}) "
        "EXECUTE FUNCTION job_series_day_mark()",
    ),
    "job_series_day_clear": (
        "job_series",
        "AFTER TRUNCATE ON job_series "
        "FOR EACH STATEMENT EXECUTE FUNCTION job_series_day_clear()",
    ),
}


# -- Computing rows ---------------------------------------------------------- #


def job_series_day_select(pairs=None) -> Select:
    """The job_series_day rows, computed from job_series: all of them, or only
    those of ``pairs``, a CTE of (day, sarc_user_id).

    Each GPU job is split over the UTC days it ran, each slice weighted by its
    hours in the day: the split the plots make per bucket, so that the days of
    a bucket add up to its numbers.
    """
    js = JobSeriesTable
    day = func.slurm_job_days(js.start_time, js.elapsed_time).table_valued(
        "day", name="day"
    )
    day_start = func.extract("epoch", day.c.day)
    job_slice = rgu_hours_slice((day_start, day_start + DAY_SECONDS))
    keys = [
        day.c.day,
        col(js.cluster_id),
        col(js.sarc_user_id),
        col(js.job_state),
        col(js.account),
    ]
    sums = [
        func.sum(expr).label(name)
        for name, expr in usage_measures(job_slice.c.rgu_hours, MIN_USAGE).items()
    ]
    query = (
        select(*keys, *sums)
        .select_from(js)
        .join(day, true())
        .join(job_slice, true())
        .where(*ELIGIBILITY_CLAUSES)
    )
    if pairs is not None:
        query = _restrict_to_pairs(query, day, pairs)
    return query.group_by(*keys)


def _restrict_to_pairs(query: Select, day, pairs) -> Select:
    """``query`` limited to the days and users of ``pairs``.

    A user's jobs are fetched over the span of the user's stale days, through
    `ix_job_series_user`; joining the pairs then drops the other days.
    """
    js = JobSeriesTable
    spans = (
        select(
            pairs.c.sarc_user_id,
            func.min(pairs.c.day).label("first_day"),
            func.max(pairs.c.day).label("last_day"),
        )
        .group_by(pairs.c.sarc_user_id)
        .subquery("spans")
    )
    span_start = func.extract("epoch", spans.c.first_day)
    span_end = func.extract("epoch", spans.c.last_day) + DAY_SECONDS
    return query.join(
        spans,
        and_(
            spans.c.sarc_user_id == col(js.sarc_user_id),
            ran_between(js, span_start, span_end),
        ),
    ).join(
        pairs,
        and_(pairs.c.day == day.c.day, pairs.c.sarc_user_id == col(js.sarc_user_id)),
    )


def _pairs_cte(days: list[date], user_ids: list[int]):
    """(day, sarc_user_id) pairs as a CTE, sent as two arrays: two parameters
    whatever their number."""
    arrays = (
        func.unnest(
            cast(literal(days, ARRAY(Date)), ARRAY(Date)),
            cast(literal(user_ids, ARRAY(Integer)), ARRAY(Integer)),
        )
        .table_valued("day", "sarc_user_id")
        .render_derived(name="arrays")
    )
    return select(arrays.c.day, arrays.c.sarc_user_id).cte("pairs")


def _insert_rows(conn, query: Select) -> None:
    """Insert ``query``'s rows into job_series_day, its columns by name."""
    columns = [c.name for c in query.selected_columns]
    conn.execute(insert(_ROLLUP).from_select(columns, query))


def refresh_job_series_day() -> int:
    """Recompute the rows of every stale (day, user) pair; return their count.

    Takes the markers committed so far. One committed meanwhile stays for the
    next refresh, which then recomputes its pair with its change.
    """
    from sarc.config import config

    started = time.monotonic()
    stale = job_series_day_stale
    logger.info("job_series_day: refreshing...")
    with config.db.session() as sess:
        conn = sess.connection()
        conn.execute(select(func.pg_advisory_xact_lock(_REFRESH_LOCK)))
        taken = delete(stale).returning(stale.c.day, stale.c.sarc_user_id).cte("taken")
        stale_pairs = conn.execute(
            select(taken.c.day, taken.c.sarc_user_id).distinct()
        ).all()
        if stale_pairs:
            pairs = _pairs_cte(
                [pair.day for pair in stale_pairs],
                [pair.sarc_user_id for pair in stale_pairs],
            )
            conn.execute(
                delete(_ROLLUP).where(
                    tuple_(_ROLLUP.c.day, _ROLLUP.c.sarc_user_id).in_(
                        select(pairs.c.day, pairs.c.sarc_user_id)
                    )
                )
            )
            _insert_rows(conn, job_series_day_select(pairs))
        sess.commit()
    logger.info(
        "job_series_day: refreshed %d (day, user) pairs in %.1fs",
        len(stale_pairs),
        time.monotonic() - started,
    )
    return len(stale_pairs)


def rebuild_job_series_day() -> None:
    """Recompute the whole table. Readers keep the old rows until it commits."""
    from sarc.config import config

    started = time.monotonic()
    logger.info("job_series_day: rebuilding...")
    with config.db.session() as sess:
        conn = sess.connection()
        conn.execute(select(func.pg_advisory_xact_lock(_REFRESH_LOCK)))
        # The markers first: what they mark is committed, so the rebuild,
        # reading after them, includes it.
        conn.execute(delete(job_series_day_stale))
        conn.execute(delete(_ROLLUP))
        _insert_rows(conn, job_series_day_select())
        sess.commit()
    logger.info("job_series_day: rebuilt in %.1fs", time.monotonic() - started)
