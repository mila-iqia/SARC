import hashlib
import math
import re
from collections.abc import Generator, Iterator
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import (
    ARRAY,
    Date,
    Float,
    Integer,
    literal,
    literal_column,
    nulls_last,
    text,
    true,
)
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import Grouping
from sqlmodel import Session, and_, col, func, select

from sarc.api.v0 import Requestor, requestor, require_admin
from sarc.config import config
from sarc.db.cluster import SlurmClusterDB
from sarc.db.job import JobStatisticDB, SlurmJobDB
from sarc.db.job_series import (
    DASH_STATS,
    ELIGIBILITY_CLAUSES,
    USAGE_STAT,
    JobSeriesTable,
    is_real,
    job_span,
    overlap_hours,
    ran_between,
    usage_measures,
)
from sarc.db.job_series_day import MIN_USAGE, JobSeriesDayTable
from sarc.db.target_share import (
    TargetShareDB,
    budget_bounds,
    budget_in_window,
    charged_to_budget,
)
from sarc.db.users import MatchingID, UserDB
from sarc.models.job import SlurmState


def _find_user_by_email(sess: Session, email: str) -> UserDB | None:
    """mila_ldap email -> UserDB row, or None if unknown. Mirrors the lookup in
    ``requestor()``; used to resolve an admin's ``as_user`` override."""
    return sess.exec(
        select(UserDB)
        .join(MatchingID)
        .where(MatchingID.plugin_name == "mila_ldap", MatchingID.match_id == email)
    ).one_or_none()


def _scope_or_view_as(
    sess: Session, req: Requestor, as_user: str | None
) -> int | Literal["admin"]:
    """Scope for a /dash data query: ``req.scope()`` by default, or — admin
    only — the impersonated user's id when ``as_user`` is set (the dashboard's
    "view as user" preview). Fails closed: 403 for a non-admin, 404 for an
    unknown email, never a silent fallback to the admin's full view."""
    if as_user is None:
        return req.scope()
    if not req.is_admin:
        raise HTTPException(status_code=403, detail="as_user is admin-only")
    target = _find_user_by_email(sess, as_user)
    if target is None:
        raise HTTPException(status_code=404, detail=f"Unknown user {as_user!r}")
    assert target.id is not None
    return target.id


async def _dash_login_redirect(request: Request) -> None:
    """Router-level gate for ``/dash``: redirect unauthenticated requests to the
    OAuth login page instead of returning the API's 401. ``ensure_email`` raises
    a 307 to the ``/login`` route (recording the target URL in the session, so
    the user lands back on the dashboard after logging in) when anonymous, and
    returns the email (unused here — ``requestor`` re-derives it) otherwise.

    Registered *before* ``requestor`` in the router dependencies (FastAPI
    resolves them in order), so an anonymous request redirects here before the
    capability check in ``requestor`` runs; authenticated ones fall through to
    it. No-op when auth is disabled."""
    auth = config.server.auth
    if auth is None:
        return
    await auth.ensure_email(request)


# Kept out of the OpenAPI schema and interactive /docs page: these endpoints
# serve the dashboard's own JS, whose contract lives in metrics.html, and
# they return ad hoc dicts a schema would not describe.
router = APIRouter(
    prefix="/dash",
    dependencies=[Depends(_dash_login_redirect), Depends(requestor)],
    include_in_schema=False,
)


# Postgres defaults to 4MB. The window scans hash-aggregate a few thousand
# groups at most, but the distribution/heatmap bins sort mid-sized partials,
# and spilling those to disk cost more than the whole scan did. Local to this
# request's transaction, so pooled connections never carry it to /v0.
_WORK_MEM = "32MB"


def session_dep() -> Generator[Session]:
    with config.db.session() as sess:
        # LOCAL so it dies with this request's transaction instead of riding
        # the pooled connection into the next one (/v0 shares this engine).
        sess.connection().execute(text(f"SET LOCAL work_mem = '{_WORK_MEM}'"))
        yield sess


UTC = timezone.utc

_DEFAULT_WINDOW_DAYS = 1
_DEFAULT_PERIOD = "w"
# Dashboard date-range dropdown default: a rolling 6-week window ending
# today. Purely client-side (resolved to concrete start/end dates in the
# browser before any API call), so this only seeds the template.
_DEFAULT_RANGE = "last_6w"

# The one GPU statistic the dashboard reads as "used": it splits Used vs Unused
# RGU, shades the job table and draws every trend. Frozen rather than a request
# parameter (see USAGE_STAT).
_USAGE_METRIC_NAME = USAGE_STAT

# GPU/system metrics (stored per-job in JobStatisticDB) normalized to [0, 1]
_METRICS_0_1: set[str] = {
    "gpu_sm_occupancy",
    "gpu_utilization",
    "gpu_utilization_fp16",
    "gpu_utilization_fp32",
    "gpu_utilization_fp64",
    "gpu_memory",
    "system_memory",
}


_PERIOD_RE = re.compile(r"^(\d+(?:\.\d+)?)?\s*([hdwm]?)$", re.IGNORECASE)
_PERIOD_MULTIPLIERS = {"h": 1 / 24, "d": 1, "w": 7, "m": 30}
# Single-letter period -> PostgreSQL date_trunc field, for calendar bucketing.
_CALENDAR_TRUNC = {"h": "hour", "d": "day", "w": "week", "m": "month"}


def _parse_period(s: str) -> timedelta | str:
    """Parse a period into a fixed step or a calendar unit.

    - ``N`` / ``N<unit>`` (e.g. ``5``, ``2w``, ``1m``): fixed window -> timedelta
      (``1m`` = 30 days, unchanged). Buckets step uniformly from ``begin``.
    - ``<unit>`` alone (``h``/``d``/``w``/``m``): calendar window -> the
      ``date_trunc`` field name. Buckets follow calendar boundaries (week =
      Monday, month = 1st), clipped to the requested range.
    """
    m = _PERIOD_RE.match(s.strip())
    if not m or not (m.group(1) or m.group(2)):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Invalid period {s!r}. Use N[h/d/w/m] for a fixed window "
                f"(e.g. 12h, 1d, 2w, 1m) or h/d/w/m alone for calendar buckets."
            ),
        )
    num, unit = m.group(1), (m.group(2) or "d").lower()
    if num is None:
        return _CALENDAR_TRUNC[unit]
    step = timedelta(days=float(num) * _PERIOD_MULTIPLIERS[unit])
    if not step:
        raise HTTPException(
            status_code=400, detail=f"Invalid period {s!r}. It must be positive."
        )
    return step


def _label_fmt(period: timedelta | str) -> str:
    sub_daily = period == "hour" or (
        isinstance(period, timedelta) and period < timedelta(days=1)
    )
    return "%Y-%m-%d %H:%M" if sub_daily else "%Y-%m-%d"


def _calendar_trunc(dt: datetime, field: str) -> datetime:
    """Floor dt to a calendar boundary, mirroring PostgreSQL date_trunc."""
    if field == "hour":
        return dt.replace(minute=0, second=0, microsecond=0)
    dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    if field == "week":
        dt -= timedelta(days=dt.weekday())  # back to Monday
    elif field == "month":
        dt = dt.replace(day=1)
    return dt


def _calendar_next(dt: datetime, field: str) -> datetime:
    """Next calendar boundary after a truncated dt."""
    if field == "hour":
        return dt + timedelta(hours=1)
    if field == "day":
        return dt + timedelta(days=1)
    if field == "week":
        return dt + timedelta(weeks=1)
    return (
        dt.replace(year=dt.year + 1, month=1)
        if dt.month == 12
        else dt.replace(month=dt.month + 1)
    )


def _iter_buckets(
    begin_dt: datetime, finish_dt: datetime, period: timedelta | str
) -> Iterator[tuple[datetime, datetime]]:
    """Yield (period_start, period_end) for every bucket in [begin, finish),
    clipped to the range.

    The single definition of where a bucket starts and ends: ``_bucket_table``
    hands these same bounds to SQL, so ``bucket_index`` is a position here.
    """
    if isinstance(period, timedelta):
        cur = begin_dt
        while cur < finish_dt:
            nxt = cur + period
            yield cur, min(nxt, finish_dt)
            cur = nxt
    else:
        frontier = _calendar_trunc(begin_dt, period)
        while frontier < finish_dt:
            nxt = _calendar_next(frontier, period)
            yield max(frontier, begin_dt), min(nxt, finish_dt)
            frontier = nxt


def _date_range(start, end) -> tuple[datetime, datetime]:
    today = datetime.now(UTC).date()
    if start is None:
        start = today
    if end is None:
        end = today - timedelta(days=_DEFAULT_WINDOW_DAYS)
    begin = min(start, end)
    finish = max(start, end)
    begin_dt = datetime(begin.year, begin.month, begin.day, tzinfo=UTC)
    finish_dt = datetime(finish.year, finish.month, finish.day, tzinfo=UTC)
    return begin_dt, finish_dt


def _apply_focus(
    begin_dt: datetime,
    finish_dt: datetime,
    focus_start: datetime | None,
    focus_end: datetime | None,
) -> tuple[datetime, datetime]:
    if focus_start is not None:
        fs = focus_start if focus_start.tzinfo else focus_start.replace(tzinfo=UTC)
        begin_dt = max(begin_dt, fs)
    if focus_end is not None:
        fe = focus_end if focus_end.tzinfo else focus_end.replace(tzinfo=UTC)
        finish_dt = min(finish_dt, fe)
    # Return a valid focus, or an empty window.
    return begin_dt, max(begin_dt, finish_dt)


# --------------------------------------------------------------------------- #
# Pro-rating: attributing a job's usage to the time it was actually running
# --------------------------------------------------------------------------- #


def _bucket_bounds(
    begin_dt: datetime, finish_dt: datetime, period: timedelta | str
) -> tuple[Grouping, Grouping]:
    """The bucket bounds as two SQL arrays, for ``width_bucket`` to search.

    Carries the bounds ``_iter_buckets`` already computes into SQL as epoch
    seconds: one definition of where a bucket starts, and no ``date_trunc``
    whose result depends on the session TimeZone. Buckets are identified by
    position, matched back against the caller's own ``_iter_buckets`` list.

    Arrays rather than a VALUES list: the Bind message counts parameters on an
    Int16, so three columns per bucket capped the endpoint at 65535/3 = 21845
    buckets (pg8000 raised before the server saw anything). Two parameters
    whatever the count, same plan, fixed-size statement.
    """
    bounds = list(_iter_buckets(begin_dt, finish_dt, period))
    # Grouping: without the parentheses Postgres reads `$1::float8[][pos]` as a
    # two-dimensional array type and hands back the whole array, silently.
    return (
        Grouping(literal([ps.timestamp() for ps, _ in bounds], ARRAY(Float))),
        Grouping(literal([pe.timestamp() for _, pe in bounds], ARRAY(Float))),
    )


def _submitted_bucket(
    cols, begin_dt: datetime, finish_dt: datetime, period: timedelta | str
):
    """The bucket a job was submitted in, as a ``bucket_index`` expression.

    The counterpart of ``_bucket_table`` for a plot that reads submissions: a
    submit instant falls in exactly one bucket, so there is nothing to expand and
    no LATERAL to join -- the same binary search over the same bounds, run once
    per job. The search is unbounded: a submit before the window gives -1, and
    one at or after it folds silently into the last bucket. The caller's
    ``submit_time`` filter is what keeps both out.
    """
    starts, _ = _bucket_bounds(begin_dt, finish_dt, period)
    # width_bucket numbers from 1; the caller indexes _iter_buckets from 0.
    return func.width_bucket(func.extract("epoch", cols.submit_time), starts) - 1


def _bucket_table(
    cols, begin_dt: datetime, finish_dt: datetime, period: timedelta | str
):
    """The buckets a job's run touches, as a LATERAL to join it against.

    ``width_bucket`` binary-searches the starts for the first and last bucket
    the run reaches, and ``generate_series`` walks that span, so a run expands
    to the buckets it covers instead of being tested against every one of them.
    Past either end of the array ``starts[pos]`` reads NULL, which the WHERE
    drops -- nothing needs clamping. A run with no start searches on NULL and
    expands to no bucket at all, which is what it should get.

    The overlap is spelled here in epoch seconds rather than through
    ``ran_between``, which would re-derive an end this search already holds.
    The two must stay in step: a job with no start yields nothing, one with no
    length is excluded (``elapsed_time > 0``), and the bounds are half-open.

    This picks the buckets, *not* the jobs: pair it with ``ran_between`` over
    the whole window, which is the half an index can answer.
    """
    starts, ends = _bucket_bounds(begin_dt, finish_dt, period)
    run_start, run_end = job_span(cols)
    # width_bucket numbers from 1, so position - 1 is the caller's index.
    pos = func.generate_series(
        func.width_bucket(run_start, starts), func.width_bucket(run_end, starts)
    ).column_valued("pos")
    return (
        select(
            (pos - 1).label("bucket_index"),
            starts[pos].label("bucket_start"),
            ends[pos].label("bucket_end"),
        )
        .where(starts[pos] < run_end, ends[pos] > run_start, cols.elapsed_time > 0)
        .lateral("buckets")
    )


def _no_buckets(begin_dt: datetime, finish_dt: datetime) -> bool:
    """Return True for an empty window (start == end)."""
    return begin_dt >= finish_dt


def _uniform_plan(
    begin_dt: datetime, finish_dt: datetime, period: timedelta | str
) -> tuple[float, float, int] | None:
    """(anchor_epoch, step_seconds, n) when the buckets are evenly spaced, else None.

    Fixed periods are uniform by construction, and so are the calendar h/d/w
    (UTC has no DST gaps) -- only calendar months are not, and a single bucket
    is trivially uniform. The grid is rebuilt from the period itself (not from
    the clipped bounds, whose first interval is shortened when ``begin`` falls
    mid-bucket), and every bucket is checked against it. Clipping only ever
    touches the first and last bucket (the bounds of the requested range), so
    the window predicate plus a clamp to [0, n-1] keeps the arithmetic
    expansion identical to the array search of ``_bucket_table``.
    """
    bounds = list(_iter_buckets(begin_dt, finish_dt, period))
    if not bounds:
        return None
    if len(bounds) == 1:
        s, e = bounds[0]
        return s.timestamp(), max((e - s).total_seconds(), 1e-9), 1
    if isinstance(period, timedelta):
        grid = begin_dt
        step = period.total_seconds()
    else:
        grid = _calendar_trunc(begin_dt, period)
        step = (_calendar_next(grid, period) - grid).total_seconds()
    if step <= 0:
        return None
    for i, (s, e) in enumerate(bounds):
        if s != max(grid + timedelta(seconds=i * step), begin_dt) or e != min(
            grid + timedelta(seconds=(i + 1) * step), finish_dt
        ):
            return None
    return grid.timestamp(), step, len(bounds)


def _uniform_bucket_table(cols, plan: tuple[float, float, int], lo, hi):
    """The buckets a job's run touches, as a LATERAL -- evenly spaced case.

    The counterpart of ``_bucket_table`` without the array binary search: with
    a uniform grid the bucket index of an instant is one floor/ceil, so a run
    expands to ``generate_series(floor(start), ceil(end) - 1)`` clamped to
    ``[0, n-1]``. Bucket bounds come back as arithmetic on the grid
    (clipped to the window at both ends), so ``overlap_hours`` reads the same
    three column names either way. Semantics match ``_bucket_table`` exactly:
    half-open on both ends, a run with no start or no length expands to no
    bucket, and the clamps are what the window predicate already guarantees.
    """
    anchor, step, n = plan
    start, end = job_span(cols)
    k = func.generate_series(
        func.greatest(func.floor((start - anchor) / step), 0).cast(Integer),
        func.least(func.ceil((end - anchor) / step) - 1, n - 1).cast(Integer),
    ).column_valued("k")
    return (
        select(
            k.label("bucket_index"),
            func.greatest(anchor + k * step, lo).label("bucket_start"),
            func.least(anchor + (k + 1) * step, hi).label("bucket_end"),
        )
        .where(cols.elapsed_time > 0)
        .lateral("buckets")
    )


def _dash_bucket_table(cols, begin_dt: datetime, finish_dt: datetime, period):
    """``_bucket_table`` with the uniform-grid fast path picked automatically.

    The array/width_bucket spelling is general but pays two binary searches
    and array subscripts per job; the arithmetic one is a floor, a ceil and two
    multiplications. Same rows out either way (see ``_uniform_plan``).
    """
    lo, hi = begin_dt.timestamp(), finish_dt.timestamp()
    plan = _uniform_plan(begin_dt, finish_dt, period)
    if plan is not None:
        return _uniform_bucket_table(cols, plan, lo, hi)
    return _bucket_table(cols, begin_dt, finish_dt, period)


def _dash_submitted_bucket(cols, begin_dt: datetime, finish_dt: datetime, period):
    """``_submitted_bucket`` with the uniform-grid fast path (see above)."""
    plan = _uniform_plan(begin_dt, finish_dt, period)
    if plan is None:
        return _submitted_bucket(cols, begin_dt, finish_dt, period)
    anchor, step, n = plan
    idx = func.floor((func.extract("epoch", cols.submit_time) - anchor) / step).cast(
        Integer
    )
    return func.least(func.greatest(idx, 0), n - 1)


def _dash_stat_col(metric: str, kind: Literal["mean", "max"] = "mean"):
    """The pivoted job_series column holding one statistic (see DASH_STATS)."""
    mean_col, max_col = DASH_STATS[metric]
    return getattr(JobSeriesTable, mean_col if kind == "mean" else max_col)


def _nan_to_none(
    v: float | None, replace_with: float | int | None = None
) -> float | None:
    return replace_with if (isinstance(v, float) and math.isnan(v)) else v


def _weighted_mean(num: float, den: float) -> float | None:
    """A weighted sum over its weight, or None when the weight is <= 0 --
    nothing had a real value, excluded entirely rather than read as a 0 that
    would look measured."""
    return num / den if den > 0 else None


def _resolve_cluster_ids(sess: Session, clusters: list[str]) -> list[int] | None:
    """Look up cluster ids; returns None if the cluster filter is unset (empty).

    Raises 404 on the first unknown cluster name.
    """
    if not clusters:
        return None
    ids: list[int] = []
    for name in clusters:
        cid = SlurmClusterDB.id_by_name(sess, name)
        if cid is None:
            raise HTTPException(status_code=404, detail=f"Unknown cluster {name!r}")
        ids.append(cid)
    return ids


def _resolve_user_ids(sess: Session, email: str | None) -> list[int] | None:
    """User ids carrying this exact email (resolved from users, the source of
    truth for the copied ``job_series.email``), once up front so the window
    scans filter on the indexed ``sarc_user_id``. None: no filter. An empty
    list is a filter that matches no job (unknown email)."""
    if email is None:
        return None
    # The actual DB can never return None for UserDB.id
    return list(sess.exec(select(col(UserDB.id)).where(UserDB.email == email)).all())  # ty: ignore[invalid-explicit-return]


def _apply_job_filters(
    query,
    cols,
    cluster_ids: list[int] | None,
    user_ids: list[int] | None,
    job_states: list[str],
    scope_user_id: int | Literal["admin"],
):
    """Common job filters on ``cols`` -- job_series columns.

    Filters by cluster_ids (resolved upfront, no clusters join needed); empty
    means no cluster filter. ``user_ids`` (from a user_email filter) restricts
    to those users' jobs. ``scope_user_id`` (a non-admin's UserDB id) restricts
    to that user's jobs; the sentinel ``"admin"`` applies no scoping.
    """
    if job_states:
        query = query.where(cols.job_state.in_(job_states))
    if cluster_ids:
        query = query.where(cols.cluster_id.in_(cluster_ids))
    if user_ids is not None:
        query = query.where(col(cols.sarc_user_id).in_(user_ids or [-1]))
    if scope_user_id != "admin":
        query = query.where(cols.sarc_user_id == scope_user_id)
    return query


def _apply_dash_base(
    query,
    cluster_ids: list[int] | None,
    user_ids: list[int] | None,
    job_states: list[str],
    *,
    scope_user_id: int | Literal["admin"],
):
    """The shared base of every /dash query: select from ``job_series`` with the
    common filters.

    The GPU/RGU population the old ``_gpu_only`` predicate carved out is the
    table's ``ELIGIBILITY_CLAUSES`` subset (the predicate of its GPU-partial
    indexes); ``allocated_rgu_drac`` is the per-job RGU rate, trigger-
    maintained where the view computed it via gpurgudb. The statistics ride in
    the scan's own columns (``_dash_stat_col``), not in per-job jobstatisticdb
    joins.

    Takes resolved cluster ids and user ids, like ``_apply_job_filters``: the
    404 on an unknown name is the caller's to raise, before any early return of
    its own.
    """
    return _apply_job_filters(
        query.select_from(JobSeriesTable).where(*ELIGIBILITY_CLAUSES),
        JobSeriesTable,
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id,
    )


# --------------------------------------------------------------------------- #
# Usage measures: from the jobs, or from their day rollup
# --------------------------------------------------------------------------- #


def _rollup_covers(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str | None,
    min_usage: float = MIN_USAGE,
) -> bool:
    """Whether job_series_day can answer: it holds whole UTC days, and waste at
    MIN_USAGE only. ``period`` None: the window is a single bucket."""
    if min_usage != MIN_USAGE:
        return False
    if period is None:
        bounds = [begin_dt, finish_dt]
    else:
        bounds = [
            b for bucket in _iter_buckets(begin_dt, finish_dt, period) for b in bucket
        ]
    return all(b.astimezone(UTC).time() == time() for b in bounds)


def _dash_measures(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str | None,
    cluster_ids: list[int] | None,
    user_ids: list[int] | None,
    job_states: list[str],
    scope_user_id: int | Literal["admin"],
    min_usage: float = MIN_USAGE,
):
    """The usage of the GPU jobs that ran in the window, as a subquery for the
    plots to sum: the ``usage_measures`` columns, ``rgu_hours_unmeasured``,
    ``cluster_id``, ``sarc_user_id`` and, unless ``period`` is None (the window
    as one bucket), ``bucket_index``.

    One row per stored day when job_series_day can answer, per job slice
    otherwise: the same sums either way.
    """
    if _rollup_covers(begin_dt, finish_dt, period, min_usage):
        return _day_measures(
            begin_dt,
            finish_dt,
            period,
            cluster_ids,
            user_ids,
            job_states,
            scope_user_id,
        )
    return _job_measures(
        begin_dt,
        finish_dt,
        period,
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id,
        min_usage,
    )


def _job_measures(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str | None,
    cluster_ids: list[int] | None,
    user_ids: list[int] | None,
    job_states: list[str],
    scope_user_id: int | Literal["admin"],
    min_usage: float,
):
    """``_dash_measures`` from job_series: one row per job slice."""
    window = (begin_dt.timestamp(), finish_dt.timestamp())
    columns = [col(JobSeriesTable.cluster_id), col(JobSeriesTable.sarc_user_id)]
    buckets = None
    slice_bounds = window
    if period is not None:
        buckets = _dash_bucket_table(JobSeriesTable, begin_dt, finish_dt, period)
        slice_bounds = (buckets.c.bucket_start, buckets.c.bucket_end)
        columns.append(buckets.c.bucket_index)
    rgu_hours = col(JobSeriesTable.allocated_rgu_drac) * overlap_hours(
        JobSeriesTable, slice_bounds
    )
    measures = usage_measures(rgu_hours, min_usage)
    columns += [expr.label(name) for name, expr in measures.items()]
    unmeasured = measures["rgu_hours"] - measures["rgu_hours_measured"]
    columns.append(unmeasured.label("rgu_hours_unmeasured"))

    query = _apply_dash_base(
        select(*columns), cluster_ids, user_ids, job_states, scope_user_id=scope_user_id
    )
    if buckets is not None:
        # A job spanning several buckets yields one row per bucket, which is
        # what splits its RGU.h across them.
        query = query.join(buckets, true())
    return query.where(ran_between(JobSeriesTable, *window)).subquery("measures")


def _day_measures(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str | None,
    cluster_ids: list[int] | None,
    user_ids: list[int] | None,
    job_states: list[str],
    scope_user_id: int | Literal["admin"],
):
    """``_dash_measures`` from job_series_day: one row per stored day."""
    day = JobSeriesDayTable
    columns = [
        col(day.cluster_id),
        col(day.sarc_user_id),
        col(day.rgu_hours),
        col(day.rgu_hours_measured),
        col(day.rgu_hours_used),
        col(day.rgu_hours_wasted),
        col(day.rgu_hours_max_measured),
        col(day.rgu_hours_max_used),
        (col(day.rgu_hours) - col(day.rgu_hours_measured)).label(
            "rgu_hours_unmeasured"
        ),
    ]
    if period is not None:
        columns.append(_day_bucket_index(begin_dt, finish_dt, period))
    query = select(*columns).where(*_day_window(begin_dt, finish_dt))
    query = _apply_job_filters(
        query, day, cluster_ids, user_ids, job_states, scope_user_id
    )
    return query.subquery("measures")


def _day_window(begin_dt: datetime, finish_dt: datetime):
    """The job_series_day rows of a window bounded by UTC midnights."""
    day = col(JobSeriesDayTable.day)
    return (
        day >= begin_dt.astimezone(UTC).date(),
        day < finish_dt.astimezone(UTC).date(),
    )


def _day_bucket_index(begin_dt: datetime, finish_dt: datetime, period):
    """The bucket of a job_series_day row, its position in ``_iter_buckets``."""
    starts = [
        start.astimezone(UTC).date()
        for start, _ in _iter_buckets(begin_dt, finish_dt, period)
    ]
    # width_bucket numbers from 1: the last start at or before the day.
    position = func.width_bucket(
        col(JobSeriesDayTable.day), literal(starts, ARRAY(Date))
    )
    return (position - 1).label("bucket_index")


_TEMPLATES = Jinja2Templates(directory=Path(__file__).parent)


_AS_USER_QUERY = Query(
    default=None,
    description="Admin-only: preview scoped to this user's jobs (mila_ldap email).",
)


@router.get("/metrics", response_class=HTMLResponse)
def metrics_homepage(
    request: Request,
    req: Requestor = Depends(requestor),
    as_user: str | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """Serve the dashboard's single-page HTML UI; its charts call the JSON
    endpoints below. Rendered with Jinja2: ``is_admin`` adapts the page
    per-request (hide the user filter / RGU-by-user for a non-admin) with no
    round-trip — the backend scopes the data regardless — and the connected
    email is shown in the title/header, coloured by role (admin red, user grey).
    Jinja auto-escapes ``user_email`` in HTML; ``| tojson`` makes the
    booleans/lists safe to inline in <script>.

    ``as_user`` (mila_ldap email) lets an admin preview the dashboard exactly
    as that user would see it: ``is_admin`` in the template goes False (hiding
    the admin-only widgets, same as the JSON endpoints scoping via
    ``_scope_or_view_as``) while ``admin_email``/``user_email`` keep showing
    the real admin's identity, next to a "clear" control. An unknown email is
    a soft error (``view_as_error``) that leaves the admin in their own view
    rather than a 404 page — a typo shouldn't blow away the dashboard; a
    non-admin supplying ``as_user`` still gets a hard 403.

    ``storage_key`` namespaces the per-user localStorage state; it hashes the
    identity rather than using the email in clear. The key is
    ``(identity, role, view-as target)``: each distinct view gets its own
    bucket, so a role change (promote/demote, or the force_user toggle) or an
    admin's view-as preview never reloads selections for controls it no longer
    shows. A preview's bucket also stays separate from the target's real
    session. It's a namespacing key, not a secret."""
    view_as_email = None
    view_as_error = None
    if as_user is not None:
        if not req.is_admin:
            raise HTTPException(status_code=403, detail="as_user is admin-only")
        if _find_user_by_email(sess, as_user) is not None:
            view_as_email = as_user
        else:
            view_as_error = as_user
    effective_is_admin = req.is_admin and view_as_email is None
    storage_key = (
        "sarc_dash_v1_"
        + hashlib.sha256(
            f"{req.email}|{req.is_admin}|{view_as_email or ''}".encode()
        ).hexdigest()[:16]
    )
    return _TEMPLATES.TemplateResponse(
        request,
        "metrics.html",
        {
            "is_admin": effective_is_admin,
            "admin_email": req.email if req.is_admin else None,
            "view_as_email": view_as_email,
            "view_as_error": view_as_error,
            "user_email": req.email,
            "default_period": _DEFAULT_PERIOD,
            "default_range": _DEFAULT_RANGE,
            "usage_metric": _USAGE_METRIC_NAME,
            "min_usage_percent": round(MIN_USAGE * 100),
            "job_states": [s.value for s in SlurmState],
            "storage_key": storage_key,
        },
    )


@router.get("/metrics/job_counts")
def metrics_job_counts(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    period: str = Query(default=_DEFAULT_PERIOD),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    submitted: bool = Query(default=False),
    sess: Session = Depends(session_dep),
):
    """Job count per time bucket, of the jobs running or submitted.

    Returns one {period_start, period_end, count} per ``period`` bucket of the
    window, empty buckets reported as 0, after the cluster/user/state filters.

    Default -- the jobs *running* in each bucket. A count is not an integral over
    time, so nothing is pro-rated: a job spanning three buckets is one job in
    each, and the counts do not add up to a number of distinct jobs. It reads as
    occupancy, and is the population every other plot draws from.

    ``submitted=true`` -- the jobs *submitted* in each bucket. Each job lands in
    exactly one, so these counts do add up, and they read as a submission rate.
    The window then selects on ``submit_time``, so this is deliberately not the
    population of the other plots: a job submitted in the window may run outside
    it, and one running in it may have been submitted long before.
    """
    begin_dt, finish_dt = _date_range(start, end)
    parsed = _parse_period(period)
    fmt = _label_fmt(parsed)
    scope_user_id = _scope_or_view_as(sess, req, as_user)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)
    if _no_buckets(begin_dt, finish_dt):
        return []

    if submitted:
        bucket_index = _dash_submitted_bucket(
            JobSeriesTable, begin_dt, finish_dt, parsed
        ).label("bucket_index")
        query = select(bucket_index, func.count().label("count")).where(
            col(JobSeriesTable.submit_time) >= begin_dt,
            col(JobSeriesTable.submit_time) < finish_dt,
        )
    else:
        bucket_table = _dash_bucket_table(JobSeriesTable, begin_dt, finish_dt, parsed)
        bucket_index = bucket_table.c.bucket_index
        query = (
            select(bucket_index, func.count().label("count"))
            .join_from(JobSeriesTable, bucket_table, true())
            # The window filter, which the bucket LATERAL does not do: it splits
            # the jobs it is handed, it does not choose them.
            .where(
                ran_between(JobSeriesTable, begin_dt.timestamp(), finish_dt.timestamp())
            )
        )

    # ELIGIBILITY_CLAUSES, like every other /dash query: job_series covers all
    # jobs, and the counts panels read the same GPU population as the rest.
    query = _apply_job_filters(
        query.where(*ELIGIBILITY_CLAUSES),
        JobSeriesTable,
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id,
    )
    # By output column name, not by the expression again: rendered twice, the
    # submitted-mode expression gets a second set of placeholders for the bucket
    # bounds, and Postgres does not match $6 against $1 as one expression.
    key = literal_column("bucket_index")
    query = query.group_by(key).order_by(key)

    counts = {row.bucket_index: int(row.count) for row in sess.exec(query)}

    return [
        {
            "period_start": ps.strftime(fmt),
            "period_end": pe.strftime(fmt),
            "count": counts.get(i, 0),
        }
        for i, (ps, pe) in enumerate(_iter_buckets(begin_dt, finish_dt, parsed))
    ]


_HEATMAP_BINS = 100


def _build_heatmap_payload(
    sess: Session, base_filters: list, x_expr, y_expr, x_max: float, y_max: float
):
    """Aggregate count(*) per (bin_x, bin_y) over NBINS×NBINS log-spaced bins.

    Bins are uniform in log10(value+1) space so highly-skewed distributions
    (durations spanning many orders of magnitude) get even resolution rather
    than collapsing into the first linear bin. No data is dropped: every job
    is counted in exactly one cell. The min is fixed at 0 and the +1 offset
    avoids log10(0).
    """
    log_x_max = max(math.log10(x_max + 1.0), 1e-9)
    log_y_max = max(math.log10(y_max + 1.0), 1e-9)

    # PostgreSQL: log(numeric) with one arg is base-10.
    log_x = func.log(x_expr + 1.0)
    log_y = func.log(y_expr + 1.0)
    bin_x = func.least(
        func.greatest(func.floor(log_x * _HEATMAP_BINS / log_x_max), 0),
        _HEATMAP_BINS - 1,
    ).label("bx")
    bin_y = func.least(
        func.greatest(func.floor(log_y * _HEATMAP_BINS / log_y_max), 0),
        _HEATMAP_BINS - 1,
    ).label("by")
    q = (
        select(bin_x, bin_y, func.count().label("c"))
        .where(*base_filters)
        .group_by("bx", "by")
    )
    z = [[0] * _HEATMAP_BINS for _ in range(_HEATMAP_BINS)]
    total = 0
    for bx, by, count in sess.exec(q):
        c = int(count)
        z[int(by)][int(bx)] = c
        total += c

    # Bin centres in log space then converted back to linear value (seconds).
    log_x_step = log_x_max / _HEATMAP_BINS
    log_y_step = log_y_max / _HEATMAP_BINS
    xs = [10 ** ((i + 0.5) * log_x_step) - 1.0 for i in range(_HEATMAP_BINS)]
    ys = [10 ** ((i + 0.5) * log_y_step) - 1.0 for i in range(_HEATMAP_BINS)]
    return {"x": xs, "y": ys, "z": z, "total": total}


@router.get("/metrics/job_times_vs_limit")
def metrics_job_times_vs_limit(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    focus_start: datetime | None = Query(default=None),
    focus_end: datetime | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """Two job-count heatmaps relating each job's runtime to its requested time limit.

    Over jobs submitted in the window that have a time_limit and have started:
    ``elapsed_vs_limit`` plots elapsed_time (y) against time_limit (x), and
    ``wait_vs_limit`` plots the queue wait, start - submit (y), against time_limit
    (x). Each is a 100x100 log-binned grid of job counts. Returns both grids plus
    total_jobs. ``focus_start/end`` narrows the window.

    This endpoint is selected on submit_time, not on the run: both grids measure
    how well a job guessed its limit, and neither the queue wait nor the whole
    elapsed belongs to a slice of time.
    """
    begin_dt, finish_dt = _apply_focus(*_date_range(start, end), focus_start, focus_end)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)

    # job_series carries every column these grids read: the window is a range
    # of ix_job_series_submit_time, no joins.
    wait_expr = func.extract(
        "epoch", col(JobSeriesTable.start_time) - col(JobSeriesTable.submit_time)
    )
    # start_time spelled out: no STRICT slurm_job_end to imply it here.
    base_filters = [
        *ELIGIBILITY_CLAUSES,
        col(JobSeriesTable.submit_time) >= begin_dt,
        col(JobSeriesTable.submit_time) < finish_dt,
        col(JobSeriesTable.time_limit).is_not(None),
        col(JobSeriesTable.start_time).is_not(None),
    ]
    if cluster_ids:
        base_filters.append(col(JobSeriesTable.cluster_id).in_(cluster_ids))
    if user_ids is not None:
        base_filters.append(col(JobSeriesTable.sarc_user_id).in_(user_ids or [-1]))
    if job_states:
        base_filters.append(col(JobSeriesTable.job_state).in_(job_states))
    scope_user_id = _scope_or_view_as(sess, req, as_user)
    if scope_user_id != "admin":
        base_filters.append(col(JobSeriesTable.sarc_user_id) == scope_user_id)

    max_l, max_e, max_w = sess.exec(
        select(
            func.max(col(JobSeriesTable.time_limit)).label("max_l"),
            func.max(col(JobSeriesTable.elapsed_time)).label("max_e"),
            func.max(wait_expr).label("max_w"),
        ).where(*base_filters)
    ).one()

    if max_l is None:
        # No matching rows
        return {"elapsed_vs_limit": None, "wait_vs_limit": None, "total_jobs": 0}

    elapsed_hmap = _build_heatmap_payload(
        sess,
        base_filters,
        col(JobSeriesTable.time_limit),
        col(JobSeriesTable.elapsed_time),
        float(max_l),
        float(max_e),
    )
    wait_hmap = _build_heatmap_payload(
        sess,
        base_filters,
        col(JobSeriesTable.time_limit),
        wait_expr,
        float(max_l),
        float(max_w),
    )

    return {
        "elapsed_vs_limit": elapsed_hmap,
        "wait_vs_limit": wait_hmap,
        "total_jobs": int(elapsed_hmap["total"]),
    }


_DENSITY_BINS = 50  # matches Plotly nbinsx in the frontend
# Paired-heatmap resolution: 2x the density bins = 100, the same finesse as
# the elapsed/wait heatmaps (_HEATMAP_BINS). Kept as an exact multiple so the
# density marginals fold out of the 2D pass by pairwise bin summation.
_PAIRED_BINS = 2 * _DENSITY_BINS


def _density_bin_expr(metric_expr, nbins: int = _DENSITY_BINS):
    """SQL expression for floor(metric_expr * nbins), clipped to [0, nbins-1]."""
    return func.least(func.greatest(func.floor(metric_expr * nbins), 0), nbins - 1)


# Postgres treats NaN = NaN as TRUE (unlike IEEE/Python), so `expr == expr` does
# NOT exclude NaN. Compare against this literal instead — it also adds no bind
# parameter, sidestepping pg8000's quirks around bound values.
def _valid_metric_filter(metric_expr):
    """SQL predicate: metric is a real number (not NULL/NaN) and >= 0."""
    return and_(is_real(metric_expr), metric_expr >= 0)


@router.get("/metrics/metric_distribution")
def metrics_metric_distribution(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    focus_start: datetime | None = Query(default=None),
    focus_end: datetime | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """Duration-weighted distribution of the usage metric.

    Over GPU jobs running in the window, bins each job's mean value into 50 bins
    weighted by the RGU-seconds it spent *inside* the window, so long/big jobs
    count more and a job running past the window edge weighs only for the part
    inside. Returns {primary: {values, weights}}. The paired heatmap against a
    second metric is a separate endpoint, /metrics/metric_comparison.
    """
    begin_dt, finish_dt = _apply_focus(*_date_range(start, end), focus_start, focus_end)
    window = (begin_dt.timestamp(), finish_dt.timestamp())
    user_ids = _resolve_user_ids(sess, user_email)

    # Weight = RGU-seconds inside the window (rate x overlap), keeping the unit
    # allocated_gpu_cost had. The usage metric is a pivoted job_series column
    # (_dash_stat_col) -- the same values the old targeted jobstatisticdb join
    # returned, without the join.
    m1 = _dash_stat_col(_USAGE_METRIC_NAME)
    weight = (
        col(JobSeriesTable.allocated_rgu_drac)
        * overlap_hours(JobSeriesTable, window)
        * 3600.0
    )
    bin_width = 1.0 / _DENSITY_BINS

    bin_expr = _density_bin_expr(m1).label("bin")
    q = (
        _apply_dash_base(
            select(bin_expr, func.sum(weight).label("w")),
            _resolve_cluster_ids(sess, clusters),
            user_ids,
            job_states,
            scope_user_id=_scope_or_view_as(sess, req, as_user),
        )
        .where(ran_between(JobSeriesTable, *window), _valid_metric_filter(m1))
        .group_by("bin")
        .order_by("bin")
    )

    # Each bin yields a single (centre, weight) pair; Plotly's nbinsx=50 resolves
    # them back to a 50-bar density plot.
    values, weights = [], []
    for r in sess.exec(q):
        values.append((int(r.bin) + 0.5) * bin_width)
        weights.append(float(r.w or 0.0))
    return {"primary": {"values": values, "weights": weights}}


@router.get("/metrics/metric_comparison")
def metrics_metric_comparison(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    metric2: str = Query(default="gpu_memory"),
    focus_start: datetime | None = Query(default=None),
    focus_end: datetime | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """100x100 paired heatmap of the usage metric against a second one.

    Counts GPU jobs that ran in the window into a 100x100 grid of (usage metric,
    ``metric2``) mean values; a job contributes only if it carries both stats. No
    sampling: every job lands in exactly one cell (like the elapsed/wait
    heatmaps), and a count is not pro-rated. Returns {x, y, z} with z[iby][ibx]
    the job count of that cell (Plotly heatmap order).
    """
    if metric2 not in _METRICS_0_1:
        raise HTTPException(status_code=400, detail=f"Unknown metric: {metric2!r}")

    begin_dt, finish_dt = _apply_focus(*_date_range(start, end), focus_start, focus_end)
    window = (begin_dt.timestamp(), finish_dt.timestamp())
    user_ids = _resolve_user_ids(sess, user_email)

    # Both metrics are pivoted job_series columns; a job "carries both" exactly
    # when neither column is NULL (a missing jobstatisticdb row, same as the
    # old LEFT joins' NULLs).
    m1 = _dash_stat_col(_USAGE_METRIC_NAME)
    m2 = _dash_stat_col(metric2)

    bx = _density_bin_expr(m1, _PAIRED_BINS).label("bx")
    by = _density_bin_expr(m2, _PAIRED_BINS).label("by")
    # group_by by label, not by expression: pg8000's server-side binding renders
    # the expression with fresh placeholders in GROUP BY (error 42803).
    q = (
        _apply_dash_base(
            select(bx, by, func.count().label("n")),
            _resolve_cluster_ids(sess, clusters),
            user_ids,
            job_states,
            scope_user_id=_scope_or_view_as(sess, req, as_user),
        )
        .where(
            ran_between(JobSeriesTable, *window),
            _valid_metric_filter(m1),
            _valid_metric_filter(m2),
        )
        .group_by("bx", "by")
    )

    z = [[0] * _PAIRED_BINS for _ in range(_PAIRED_BINS)]  # z[by][bx] (Plotly)
    for r in sess.exec(q):
        z[int(r.by)][int(r.bx)] += int(r.n)

    centres = [(i + 0.5) / _PAIRED_BINS for i in range(_PAIRED_BINS)]
    return {"x": centres, "y": centres, "z": z}


@router.get("/metrics/rgu_usage")
def metrics_rgu_usage(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    period: str = Query(default=_DEFAULT_PERIOD),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    min_usage: float = Query(default=MIN_USAGE, ge=0.0, le=1.0),
    whole: bool = Query(default=False),
    sess: Session = Depends(session_dep),
):
    """Allocated vs effectively-used RGU.h per time bucket.

    Over GPU jobs *running* in each ``period`` bucket, each charged only for the
    time it spent there: ``rgu_allocated`` = SUM(rgu * hours in the bucket);
    ``rgu_used`` = the same scaled by each job's mean usage metric;
    ``rgu_wasted`` = the per-job shortfall below ``min_usage`` (SUM of
    rgu_hours * (min_usage - mean) over measured jobs with mean < min_usage).
    Returns one row per bucket.

    ``whole=true`` returns the range as a single bucket instead, and ``period``
    is then ignored (still validated). Not the same as adding the rows up: the
    sums would come out the same, but a job runs through several buckets and is
    weighted in each by the slice of it that lands there, so recombining
    ``metric_means`` would double-count the rest of a job crossing the
    boundary -- and would move with ``period``. Over one bucket each job is
    weighted once, by its whole rgu_hours.

    Each row also carries ``metric_means``: the usage metric, mapped to its
    rgu_hours-weighted mean (hours in the bucket x allocated GPU count x RGU
    weight) over the jobs running in that bucket with a real (non-NULL/NaN)
    value for it -- a job without one contributes to neither the sum nor the
    weight. Its numerator and denominator are exactly ``rgu_used``
    and ``rgu_allocated - rgu_unmeasured``, so the curve this draws always
    matches the bars' Used share.
    """
    begin_dt, finish_dt = _date_range(start, end)
    # A period of exactly the range yields a single bucket, so `whole` needs no
    # second path through the bucketing below. `period` is parsed either way: a
    # parameter the endpoint ignores is still a parameter it accepts or refuses,
    # and 400 on a typo should not depend on the view the caller asked for.
    parsed = _parse_period(period)
    if whole:
        parsed = finish_dt - begin_dt
    fmt = _label_fmt(parsed)
    scope_user_id = _scope_or_view_as(sess, req, as_user)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)
    if _no_buckets(begin_dt, finish_dt):
        return []

    # The waste is additive across regroupings (see usage_measures): the
    # per-period bars, the whole-range view and a period change all tell the
    # same story.
    measures = _dash_measures(
        begin_dt,
        finish_dt,
        parsed,
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id,
        min_usage,
    )
    query = (
        select(
            measures.c.bucket_index,
            func.sum(measures.c.rgu_hours).label("rgu_allocated"),
            func.sum(measures.c.rgu_hours_used).label("rgu_used"),
            func.sum(measures.c.rgu_hours_unmeasured).label("rgu_unmeasured"),
            func.sum(measures.c.rgu_hours_wasted).label("rgu_wasted"),
        )  # ty: ignore[no-matching-overload]
        .group_by(measures.c.bucket_index)
        .order_by(measures.c.bucket_index)
    )

    sums = {}
    trends = {}
    for row in sess.exec(query):
        key = row.bucket_index
        allocated = float(row.rgu_allocated or 0.0)
        used = float(row.rgu_used or 0.0)
        unmeasured = float(row.rgu_unmeasured or 0.0)
        wasted = float(row.rgu_wasted or 0.0)
        sums[key] = (allocated, used, unmeasured, wasted)
        trends[key] = {
            _USAGE_METRIC_NAME: {"mean": _weighted_mean(used, allocated - unmeasured)}
        }

    empty_means = {_USAGE_METRIC_NAME: {"mean": None}}
    period_data = []
    for key, (ps, pe) in enumerate(_iter_buckets(begin_dt, finish_dt, parsed)):
        allocated, used, unmeasured, wasted = sums.get(key, (0.0, 0.0, 0.0, 0.0))
        period_data.append(
            {
                "period_start": ps.strftime(fmt),
                "period_end": pe.strftime(fmt),
                "rgu_allocated": allocated,
                "rgu_used": used,
                "rgu_unmeasured": unmeasured,
                "rgu_wasted": wasted,
                "metric_means": trends.get(key, empty_means),
            }
        )

    return period_data


@router.get("/metrics/rgu_by_cluster")
def metrics_rgu_by_cluster(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    period: str = Query(default=_DEFAULT_PERIOD),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    sess: Session = Depends(session_dep),
):
    """Total RGU.h per period, stacked by cluster.

    Aggregates the same pro-rated RGU metric as /rgu_usage, grouped by
    cluster_name. When ``clusters`` is given, only those clusters are kept (empty
    = all clusters). Returns one series per cluster, aligned on a shared period
    axis; clusters with no RGU at all (e.g. no billing) are dropped.
    """
    begin_dt, finish_dt = _date_range(start, end)
    parsed = _parse_period(period)
    fmt = _label_fmt(parsed)
    scope_user_id = _scope_or_view_as(sess, req, as_user)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)
    if _no_buckets(begin_dt, finish_dt):
        return {"periods": [], "series": []}

    # Grouped by cluster_id, and the handful of ids mapped back to names here
    # (clusters is a tiny table; joining it would widen the scan).
    measures = _dash_measures(
        begin_dt, finish_dt, parsed, cluster_ids, user_ids, job_states, scope_user_id
    )
    query = (
        select(
            measures.c.bucket_index,
            measures.c.cluster_id,
            func.sum(measures.c.rgu_hours).label("rgu"),
        )
        .group_by(measures.c.bucket_index, measures.c.cluster_id)
        .order_by(measures.c.bucket_index)
    )
    names = {c.id: c.name for c in sess.exec(select(SlurmClusterDB)).all()}

    sums = {}
    totals = {}
    for bucket_index, cluster_id, rgu in sess.exec(query):
        name = names.get(cluster_id)
        if not name:
            continue
        v = float(rgu or 0.0)
        sums[(bucket_index, name)] = v
        totals[name] = totals.get(name, 0.0) + v

    # Largest total first -> drawn at the bottom of the stack (Plotly stacks the
    # first trace at the base). Ties broken by name for a stable order.
    stacked_clusters = sorted(
        (c for c, t in totals.items() if t > 0), key=lambda c: (-totals[c], c)
    )
    buckets = list(_iter_buckets(begin_dt, finish_dt, parsed))

    return {
        "periods": [
            {"period_start": ps.strftime(fmt), "period_end": pe.strftime(fmt)}
            for ps, pe in buckets
        ],
        "series": [
            {"cluster": c, "rgu": [sums.get((i, c), 0.0) for i in range(len(buckets))]}
            for c in stacked_clusters
        ],
    }


def _utc_midnight(day: date) -> datetime:
    """Midnight UTC of a ``date`` — the Python twin of ``utc_midnight``
    (sarc/db/target_share.py), the convention both budget bounds follow."""
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


def _job_consumption(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str,
    cluster_ids: list[int],
    job_states: list[str],
):
    """The RGU.h each bucket drew from the target shares, from job_series.

    Each job slice is joined to the target share of its own cluster whose
    period it overlaps (hours > 0) and which takes its account: hours outside
    every share's period count for no share, and a slice crossing a period
    boundary splits between both shares. A job never joins another cluster's
    share, so the summed consumption attributes per cluster before summing.
    """
    buckets = _dash_bucket_table(JobSeriesTable, begin_dt, finish_dt, period)
    hours = overlap_hours(
        JobSeriesTable, (buckets.c.bucket_start, buckets.c.bucket_end), budget_bounds()
    )
    query = _apply_dash_base(
        select(
            buckets.c.bucket_index,
            func.sum(col(JobSeriesTable.allocated_rgu_drac) * hours).label("consumed"),
        ),
        cluster_ids,
        None,
        job_states,
        scope_user_id="admin",
    )
    return (
        query.join(buckets, true())
        .join(
            TargetShareDB,
            and_(
                col(TargetShareDB.cluster_id) == col(JobSeriesTable.cluster_id),
                hours > 0,
                charged_to_budget(col(JobSeriesTable.account)),
            ),
        )
        .where(ran_between(JobSeriesTable, begin_dt.timestamp(), finish_dt.timestamp()))
        .group_by(buckets.c.bucket_index)
    )


def _day_consumption(
    begin_dt: datetime,
    finish_dt: datetime,
    period: timedelta | str,
    cluster_ids: list[int],
    job_states: list[str],
):
    """``_job_consumption`` from job_series_day. Exact: a share's period starts
    and ends at UTC midnights (``utc_midnight``), so a day is wholly in it or
    out of it."""
    day = JobSeriesDayTable
    query = (
        select(
            _day_bucket_index(begin_dt, finish_dt, period),
            func.sum(col(day.rgu_hours)).label("consumed"),
        )
        .select_from(day)
        .join(
            TargetShareDB,
            and_(
                col(TargetShareDB.cluster_id) == col(day.cluster_id),
                col(day.day) >= col(TargetShareDB.start_date),
                col(day.day) < col(TargetShareDB.end_date),
                charged_to_budget(col(day.account)),
            ),
        )
        .where(*_day_window(begin_dt, finish_dt))
    )
    query = _apply_job_filters(query, day, cluster_ids, None, job_states, "admin")
    # By name: the expression would render its array a second time, and
    # Postgres does not match the two placeholders as one expression.
    return query.group_by(literal_column("bucket_index"))


@router.get("/metrics/target_shares", dependencies=[Depends(require_admin)])
def metrics_target_shares(
    start: date = Query(default=None),
    end: date = Query(default=None),
    period: str = Query(default=_DEFAULT_PERIOD),
    clusters: list[str] = Query(default=[]),
    job_states: list[str] = Query(default=[]),
    sess: Session = Depends(session_dep),
):
    """Per-bucket RGU.h consumed vs prorated target, summed over the filtered
    clusters that hold a target share in the window (no filter: all of them).

    Admin-only: a target share is another group's budget. ``budgeted`` lists
    the clusters with a share in the window, ``drawn`` those summed, and
    ``requested`` echoes the filter. A share's consumption counts its own
    allocation's jobs only (the account rule of TargetShareDB); ``job_states``
    filters that consumption, not the target. A bucket outside every share's
    period has a null target, not 0. No user filter: a target share budgets
    the jobs of all users.
    """
    begin_dt, finish_dt = _date_range(start, end)
    parsed = _parse_period(period)
    fmt = _label_fmt(parsed)
    begin_s, end_s = begin_dt.timestamp(), finish_dt.timestamp()
    in_window = budget_in_window(begin_s, end_s)

    # 404 on an unknown name, None when the filter is unset (= all clusters).
    selected_ids = _resolve_cluster_ids(sess, clusters)
    budgeted_clusters = sess.exec(
        select(SlurmClusterDB)
        .select_from(SlurmClusterDB)
        .join(TargetShareDB, col(TargetShareDB.cluster_id) == col(SlurmClusterDB.id))
        .where(in_window)
        .distinct()
        .order_by(col(SlurmClusterDB.name))
    ).all()
    drawn = [
        c for c in budgeted_clusters if selected_ids is None or c.id in selected_ids
    ]
    payload: dict = {
        "budgeted": [c.name for c in budgeted_clusters],
        "requested": clusters,
        "drawn": [c.name for c in drawn],
        "periods": [],
        "consumed": [],
        "target": [],
        "labels": [],
    }
    # A persisted cluster's id is never None, like UserDB.id in
    # _resolve_user_ids above.
    drawn_ids: list[int] = [c.id for c in drawn]  # ty: ignore[invalid-assignment]
    if not drawn_ids or _no_buckets(begin_dt, finish_dt):
        return payload

    if _rollup_covers(begin_dt, finish_dt, parsed):
        query = _day_consumption(begin_dt, finish_dt, parsed, drawn_ids, job_states)
    else:
        query = _job_consumption(begin_dt, finish_dt, parsed, drawn_ids, job_states)
    # Two columns, so the rows read as tuples.
    consumed = {i: float(v) for i, v in sess.exec(query)}

    shares = sess.exec(
        select(TargetShareDB, col(SlurmClusterDB.name))
        .join(SlurmClusterDB, col(SlurmClusterDB.id) == col(TargetShareDB.cluster_id))
        .where(col(TargetShareDB.cluster_id).in_(drawn_ids), in_window)
        .order_by(col(SlurmClusterDB.name), col(TargetShareDB.start_date))
    ).all()
    for i, (ps, pe) in enumerate(_iter_buckets(begin_dt, finish_dt, parsed)):
        target = 0.0
        labels = []
        for share, cluster_name in shares:
            lo, hi = (
                max(ps, _utc_midnight(share.start_date)),
                min(pe, _utc_midnight(share.end_date)),
            )
            if hi > lo:
                target += share.rgu_year * (hi - lo).total_seconds() / 3600.0
                labels.append(
                    {
                        "cluster": cluster_name,
                        "label": share.allocation or "(all accounts)",
                        "rgu_year": share.rgu_year,
                    }
                )
        payload["periods"].append(
            {"period_start": ps.strftime(fmt), "period_end": pe.strftime(fmt)}
        )
        payload["consumed"].append(consumed.get(i, 0.0))
        payload["target"].append(target or None)
        payload["labels"].append(labels)
    return payload


@router.get("/metrics/metric_trend")
def metrics_metric_trend(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    period: str = Query(default=_DEFAULT_PERIOD),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    sess: Session = Depends(session_dep),
):
    """Per-period rgu_hours-weighted average of the usage metric's per-job
    ``mean`` and ``max``.

    For each period bucket, weighs the per-job statistic values by rgu_hours
    (hours in the bucket x allocated GPU count x RGU weight) over the jobs
    *running* in that bucket -- same weighting as /rgu_usage's metric_means, so
    a job spanning several buckets is weighted in each by only the slice that
    landed there. Jobs lacking the statistic are simply absent from the average,
    and only GPU jobs are counted. Returns a single ``series``
    entry on a period axis; buckets with no data yield null (a curve gap), not 0.
    """
    begin_dt, finish_dt = _date_range(start, end)
    parsed = _parse_period(period)
    fmt = _label_fmt(parsed)
    scope_user_id = _scope_or_view_as(sess, req, as_user)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)
    if _no_buckets(begin_dt, finish_dt):
        return {
            "periods": [],
            "series": [{"metric": _USAGE_METRIC_NAME, "mean": [], "max": []}],
        }

    # Each mean is a measured RGU.h-weighted sum over its weight: a job without
    # the statistic adds to neither (see usage_measures).
    measures = _dash_measures(
        begin_dt, finish_dt, parsed, cluster_ids, user_ids, job_states, scope_user_id
    )
    query = (
        select(
            measures.c.bucket_index,
            func.sum(measures.c.rgu_hours_used).label("mean_num"),
            func.sum(measures.c.rgu_hours_measured).label("mean_den"),
            func.sum(measures.c.rgu_hours_max_used).label("max_num"),
            func.sum(measures.c.rgu_hours_max_measured).label("max_den"),
        )  # ty: ignore[no-matching-overload]
        .group_by(measures.c.bucket_index)
        .order_by(measures.c.bucket_index)
    )

    cells = {}
    for r in sess.exec(query):
        mean_v = _weighted_mean(
            float(_nan_to_none(r.mean_num) or 0.0),
            float(_nan_to_none(r.mean_den) or 0.0),
        )
        max_v = _weighted_mean(
            float(_nan_to_none(r.max_num) or 0.0), float(_nan_to_none(r.max_den) or 0.0)
        )
        cells[r.bucket_index] = (mean_v, max_v)

    buckets = list(_iter_buckets(begin_dt, finish_dt, parsed))
    return {
        "periods": [
            {"period_start": ps.strftime(fmt), "period_end": pe.strftime(fmt)}
            for ps, pe in buckets
        ],
        "series": [
            {
                "metric": _USAGE_METRIC_NAME,
                "mean": [cells.get(i, (None, None))[0] for i in range(len(buckets))],
                "max": [cells.get(i, (None, None))[1] for i in range(len(buckets))],
            }
        ],
    }


@router.get("/metrics/rgu_by_user")
def metrics_rgu_by_user(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    min_usage: float = Query(default=MIN_USAGE, ge=0.0, le=1.0),
    focus_start: datetime | None = Query(default=None),
    focus_end: datetime | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """Requested vs used RGU.h aggregated per user (not over time).

    Same pro-rated RGU.h measure as /rgu_usage, summed per user email
    (requested = SUM(rgu * hours in the window); used = scaled by the mean usage
    metric; ``rgu_wasted`` = the same per-job shortfall below ``min_usage``,
    so a user's critical waste reads the same here as in the bars). The window
    is one bucket here, so the totals match what the per-bucket plots add up to.
    Sorted by descending requested RGU.h.
    """
    begin_dt, finish_dt = _apply_focus(*_date_range(start, end), focus_start, focus_end)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)
    scope_user_id = _scope_or_view_as(sess, req, as_user)

    # The window as one bucket. Grouped by sarc_user_id -- the indexed column --
    # and the handful of ids' emails are looked up after the aggregation:
    # joining users over the whole window to group by email string cost more
    # than this second tiny query.
    measures = _dash_measures(
        begin_dt,
        finish_dt,
        None,
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id,
        min_usage,
    )
    rgu_requested_sum = func.sum(measures.c.rgu_hours).label("rgu_requested")
    query = (
        select(
            measures.c.sarc_user_id.label("user_id"),
            rgu_requested_sum,
            func.sum(measures.c.rgu_hours_used).label("rgu_used"),
            func.sum(measures.c.rgu_hours_unmeasured).label("rgu_unmeasured"),
            func.sum(measures.c.rgu_hours_wasted).label("rgu_wasted"),
        )  # ty: ignore[no-matching-overload]
        .group_by("user_id")
        .order_by(rgu_requested_sum.desc())
    )

    rows = list(sess.exec(query))
    emails = dict(
        sess.exec(
            select(col(UserDB.id), col(UserDB.email)).where(
                col(UserDB.id).in_([r.user_id for r in rows] or [-1])
            )
        ).all()
    )
    # Two users rows can share one email; merge them back like the old
    # group-by-email did.
    merged: dict[str, dict] = {}
    for row in rows:
        email = emails.get(row.user_id) or "unknown"
        d = merged.setdefault(
            email,
            {
                "user": email,
                "rgu_requested": 0.0,
                "rgu_used": 0.0,
                "rgu_unmeasured": 0.0,
                "rgu_wasted": 0.0,
            },
        )
        d["rgu_requested"] += float(row.rgu_requested or 0.0)
        d["rgu_used"] += float(row.rgu_used or 0.0)
        d["rgu_unmeasured"] += float(row.rgu_unmeasured or 0.0)
        d["rgu_wasted"] += float(row.rgu_wasted or 0.0)
    out = list(merged.values())
    # Same tie-break the SQL ordering had: descending RGU, then email.
    out.sort(key=lambda d: (-d["rgu_requested"], d["user"]))
    return out


@router.get("/metrics/jobs")
def metrics_jobs(
    req: Requestor = Depends(requestor),
    as_user: str | None = _AS_USER_QUERY,
    start: date = Query(default=None),
    end: date = Query(default=None),
    clusters: list[str] = Query(default=[]),
    user_email: str | None = Query(default=None),
    job_states: list[str] = Query(default=[]),
    limit: int = Query(default=50, gt=0, le=500),
    offset: int = Query(default=0, ge=0),
    include_total: bool = Query(default=True),
    sort_by: str = Query(default="rgu_hours"),
    sort_dir: str = Query(default="desc"),
    focus_start: datetime | None = Query(default=None),
    focus_end: datetime | None = Query(default=None),
    sess: Session = Depends(session_dep),
):
    """Paginated, sortable table of individual jobs.

    Lists GPU jobs that ran in the window (cluster/user/state filtered), one row
    per job: cluster, user, state, submit/start times, elapsed, GPU counts,
    billing, gpu_type, rgu, rgu_hours, per-job metric means and ``waste``
    (rgu_hours * (1 - mean)). Every quantity counts only what falls inside the
    window, like the plots: ``elapsed`` is the slice ``rgu_hours`` is built
    from, and ``elapsed_total`` rides along so a job that crosses a boundary
    reads as partial rather than as disagreeing with itself. Sorted by
    ``sort_by``/``sort_dir`` and paginated by ``limit``/``offset``. Returns
    {total, jobs}. ``total`` is the full filtered count, computed by a SEPARATE
    query (kept out of the page query so the page parallelises — see below) and
    only when ``include_total`` is set (None otherwise). The frontend requests it
    on every page so the count and page numbers stay current as scraping adds
    jobs; the separate query stays cheap precisely because it parallelises.
    """
    begin_dt, finish_dt = _apply_focus(*_date_range(start, end), focus_start, focus_end)
    window = (begin_dt.timestamp(), finish_dt.timestamp())

    # Limit-first pagination. A `page` subquery ranks and paginates the full
    # filtered set from job_series alone -- every common sort key is one of its
    # columns, so the ranking is one window scan + top-N heapsort; the outer
    # query then joins the display columns (nodes, names, emails) back onto
    # just that page of rows. See the perf note in docs / the /metrics/jobs
    # investigation.
    # Pro-rated like the plots; the rgu_hours and waste sorts rank on it too.
    in_window = overlap_hours(JobSeriesTable, window)
    rgu_hours_raw = col(JobSeriesTable.allocated_rgu_drac) * in_window
    # The same slice in seconds, to show beside the whole elapsed_time. Sorting
    # "Elapsed" ranks on this, not on the column: every other number in the row
    # is this slice, so ordering by the whole run would rank by a quantity the
    # table does not otherwise use.
    elapsed_in_window = in_window * 3600.0

    # The usage metric's mean, a pivoted job_series column -- the same value the
    # old targeted jobstatisticdb LEFT join returned.
    metric_mean_raw = _dash_stat_col(_USAGE_METRIC_NAME)

    # SM active has no job_series pivot: its jobstatisticdb row is joined instead.
    sm_active = aliased(JobStatisticDB)
    sm_active_on = and_(
        col(sm_active.job_id) == col(JobSeriesTable.job_db_id),
        col(sm_active.name) == "gpu_sm_active",
    )

    # Sortable columns -> ORDER BY expression. Raw (unlabelled) so they compose
    # with nulls_last/asc/desc cleanly. `nodes` is an array and is not sortable,
    # so it is intentionally absent. Everything but the `sort_needs_join` keys
    # ranks on job_series columns; those live
    # in clusters/users/jobstatisticdb and pull their join into the page query
    # when sorted on -- they stay sortable, just on the slow path.
    sortable = {
        "cluster": col(SlurmClusterDB.name),
        "job_id": col(JobSeriesTable.job_id),
        "submit_time": col(JobSeriesTable.submit_time),
        "start_time": col(JobSeriesTable.start_time),
        "user": col(UserDB.email),
        "job_state": col(JobSeriesTable.job_state),
        "elapsed": elapsed_in_window,
        "requested_gpu": col(JobSeriesTable.requested_gres_gpu),
        "allocated_gpu": col(JobSeriesTable.allocated_gres_gpu),
        "billing": col(JobSeriesTable.allocated_billing),
        "gpu_type": col(JobSeriesTable.harmonized_gpu_type),
        "gpu_type_rgu": col(JobSeriesTable.gpu_type_rgu_drac),
        "rgu": col(JobSeriesTable.allocated_rgu_drac),
        "rgu_hours": rgu_hours_raw,
        "waste": rgu_hours_raw * (1 - metric_mean_raw),
        "gpu_utilization_mean": _dash_stat_col("gpu_utilization"),
        "gpu_sm_occupancy_mean": _dash_stat_col("gpu_sm_occupancy"),
        "gpu_sm_active_mean": col(sm_active.mean),
        "gpu_memory_max": _dash_stat_col("gpu_memory", "max"),
    }
    sort_needs_join = {
        "cluster": (
            SlurmClusterDB,
            col(JobSeriesTable.cluster_id) == col(SlurmClusterDB.id),
        ),
        "user": (UserDB, col(JobSeriesTable.sarc_user_id) == col(UserDB.id)),
        "gpu_sm_active_mean": (sm_active, sm_active_on),
    }
    sort_expr = sortable.get(sort_by, rgu_hours_raw)
    ordered = sort_expr.asc() if sort_dir == "asc" else sort_expr.desc()
    # nulls_last only for keys nullable in the result set: the metric stats and
    # the nullable gpu/billing cols. On a NOT NULL indexed key like submit_time
    # it defeats the index -- DESC NULLS LAST matches neither the btree nor its
    # reverse scan, forcing Seq Scan + Sort. Sorting by id last breaks ties between
    # equal keys, so offset paging never skips or repeats a row.
    nullable_sorts = {
        "requested_gpu",
        "billing",
        "waste",
        "gpu_utilization_mean",
        "gpu_sm_occupancy_mean",
        "gpu_sm_active_mean",
        "gpu_memory_max",
    }
    if sort_by in nullable_sorts:
        ordered = nulls_last(ordered)
    order_by = (ordered, col(JobSeriesTable.job_db_id))

    # Window only; ELIGIBILITY_CLAUSES rides in via _apply_dash_base. "Ran in
    # the window", so the table lists the plots' population.
    base_filters = (ran_between(JobSeriesTable, *window),)

    scope_user_id = _scope_or_view_as(sess, req, as_user)
    cluster_ids = _resolve_cluster_ids(sess, clusters)
    user_ids = _resolve_user_ids(sess, user_email)

    # COUNT: the full filtered total, computed by its own query and only when
    # asked (include_total). The frontend requests it on every page so the count
    # and page numbers stay current as scraping adds jobs. It is deliberately kept
    # OUT of the page query below: a `count(*) OVER ()` there forces the whole
    # filtered set to be materialised AND disables parallelism, so every page would
    # pay the full-set cost. Isolated like this the count parallelises, so paying
    # it per page stays cheap.
    total: int | None = None
    if include_total:
        count_q = _apply_dash_base(
            select(func.count()),
            cluster_ids,
            user_ids,
            job_states,
            scope_user_id=scope_user_id,
        ).where(*base_filters)
        total = int(sess.exec(count_q).one())

    # PAGE: the page's job ids only. The scan/sort runs here on job_series alone
    # (+ the sort key's own table, see `sort_needs_join`). With no window count
    # it parallelises, and a small offset top-N heapsorts instead of sorting the
    # whole set.
    page_q = _apply_dash_base(
        select(col(JobSeriesTable.job_db_id).label("jid")),
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id=scope_user_id,
    )
    if sort_by in sort_needs_join:
        page_q = page_q.join(*sort_needs_join[sort_by], isouter=True)
    page = (
        page_q.where(*base_filters).order_by(*order_by).offset(offset).limit(limit)
    ).subquery()

    # FINAL: display columns, fetched only for the page's rows (joined back on
    # the job id): job_series holds the numbers and stats, slurm_jobs the node
    # list, clusters/users the names, jobstatisticdb SM active. The total comes
    # from the separate count.
    query = _apply_dash_base(
        select(  # ty:ignore[no-matching-overload]
            col(SlurmClusterDB.name).label("cluster_name"),
            col(JobSeriesTable.job_id),
            col(JobSeriesTable.submit_time).label("submit_time"),
            col(JobSeriesTable.start_time).label("start_time"),
            col(UserDB.email),
            col(JobSeriesTable.job_state),
            col(JobSeriesTable.elapsed_time).label("elapsed_time"),
            elapsed_in_window.label("elapsed_in_window"),
            col(SlurmJobDB.nodes),
            col(JobSeriesTable.requested_gres_gpu),
            col(JobSeriesTable.allocated_gres_gpu),
            col(JobSeriesTable.allocated_billing),
            col(JobSeriesTable.harmonized_gpu_type),
            col(JobSeriesTable.gpu_type_rgu_drac).label("gpu_type_rgu_drac"),
            col(JobSeriesTable.allocated_rgu_drac).label("rgu"),
            rgu_hours_raw.label("rgu_hours"),
            metric_mean_raw.label("metric_mean"),
            _dash_stat_col("gpu_utilization").label("gpu_utilization_mean"),
            _dash_stat_col("gpu_sm_occupancy").label("gpu_sm_occupancy_mean"),
            col(sm_active.mean).label("gpu_sm_active_mean"),
            _dash_stat_col("gpu_memory", "max").label("gpu_memory_max"),
        ),
        cluster_ids,
        user_ids,
        job_states,
        scope_user_id=scope_user_id,
    )
    # All LEFT: the page drives the row set; a concurrent delete of a job (or
    # its cluster/user) can only blank a display cell, never drop a row.
    query = (
        query.join(page, page.c.jid == col(JobSeriesTable.job_db_id))
        .join(SlurmJobDB, col(SlurmJobDB.id) == page.c.jid, isouter=True)
        .join(
            SlurmClusterDB,
            col(SlurmClusterDB.id) == col(JobSeriesTable.cluster_id),
            isouter=True,
        )
        .join(UserDB, col(UserDB.id) == col(JobSeriesTable.sarc_user_id), isouter=True)
        .join(sm_active, sm_active_on, isouter=True)
        .order_by(*order_by)
    )

    jobs = []
    for row in sess.exec(query):
        mm = _nan_to_none(row.metric_mean)
        # Non-NULL for every row the filters let through, but still guarded: a
        # None here is a blank cell in the frontend rather than a crash.
        rh = _nan_to_none(row.rgu_hours)
        waste = round(rh * (1 - mm), 2) if (rh is not None and mm is not None) else None
        jobs.append(
            {
                "cluster": row.cluster_name or "",
                "job_id": row.job_id,
                "submit_time": row.submit_time.isoformat() if row.submit_time else None,
                "start_time": row.start_time.isoformat() if row.start_time else None,
                "user": row.email or "",
                "job_state": row.job_state.value if row.job_state is not None else "",
                "elapsed": _nan_to_none(row.elapsed_in_window),
                "elapsed_total": row.elapsed_time or 0,
                "nodes": ", ".join(row.nodes or []) or None,
                "requested_gpu": row.requested_gres_gpu,
                "allocated_gpu": row.allocated_gres_gpu,
                "billing": row.allocated_billing,
                # Harmonised name (the one RGU is computed from) when known;
                # raw Slurm name otherwise.
                "gpu_type": row.harmonized_gpu_type or "",
                "gpu_type_rgu": _nan_to_none(row.gpu_type_rgu_drac),
                "rgu": round(float(row.rgu), 2),
                "rgu_hours": round(rh, 2) if rh is not None else None,
                "waste": waste,
                # Usage-metric mean (None when unmeasured): drives the
                # job-table row shading.
                "metric_mean": mm,
                "gpu_utilization_mean": _nan_to_none(
                    row.gpu_utilization_mean, replace_with=-1
                ),
                "gpu_sm_occupancy_mean": _nan_to_none(
                    row.gpu_sm_occupancy_mean, replace_with=-1
                ),
                "gpu_sm_active_mean": _nan_to_none(
                    row.gpu_sm_active_mean, replace_with=-1
                ),
                "gpu_memory_max": _nan_to_none(row.gpu_memory_max),
            }
        )

    return {"total": total, "jobs": jobs}
