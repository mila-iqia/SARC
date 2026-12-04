"""job_series_day: the triggers mark what changed, the refresh recomputes it."""

from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import Column, text, update
from sqlalchemy.sql import visitors
from sqlmodel import Session, col, select

from sarc.db.job import JobStatisticDB, SlurmJobDB, SlurmState
from sarc.db.job_series import JobSeriesTable, job_series_backfill_sql
from sarc.db.job_series_day import (
    INPUT_COLUMNS,
    JobSeriesDayTable,
    _pairs_cte,
    job_series_day_select,
    job_series_day_stale,
    rebuild_job_series_day,
    refresh_job_series_day,
)
from sarc.db.support import GpuRguDB
from sarc.db.users import UserDB

_GPU = "DAY-TEST-GPU"
_DAY_TABLE = JobSeriesDayTable.__table__  # ty: ignore[missing-attribute]


@pytest.fixture
def gpu_jobs(read_write_db: Session) -> list[int]:
    """Five seeded jobs that ran, made GPU jobs; the rollup refreshed after."""
    sess = read_write_db
    # GpuRguDB first: harmonized_gpu_type is an FK to it.
    sess.add(GpuRguDB(name=_GPU, rgu=4.0, drac_rgu=4.0))
    sess.flush()
    jobs = sess.exec(
        select(SlurmJobDB)
        .where(col(SlurmJobDB.start_time).is_not(None), SlurmJobDB.elapsed_time > 0)
        .order_by(col(SlurmJobDB.id))
    ).all()[:5]
    assert len(jobs) == 5
    for job in jobs:
        job.harmonized_gpu_type = _GPU
        job.allocated_gres_gpu = 2
        sess.add(job)
    sess.commit()
    refresh_job_series_day()
    return [job.id for job in jobs if job.id is not None]


def _stat(job_id: int, name: str, mean: float, maximum: float) -> JobStatisticDB:
    return JobStatisticDB(
        job_id=job_id,
        name=name,
        mean=mean,
        max=maximum,
        std=None,
        q05=None,
        q25=None,
        median=None,
        q75=None,
    )


def _days(start: datetime, elapsed: float) -> set[date]:
    """The UTC days a run spends time in, computed in Python."""
    end = start + timedelta(seconds=elapsed)
    day = start.astimezone(UTC).date()
    days = set()
    while datetime(day.year, day.month, day.day, tzinfo=UTC) < end:
        days.add(day)
        day += timedelta(days=1)
    return days


def _rows(sess: Session, query) -> dict[tuple, tuple]:
    """job_series_day-shaped rows as {key: measures}."""
    rows = sess.connection().execute(query).all()
    return {tuple(row[:5]): tuple(row[5:]) for row in rows}


def _stored(sess: Session) -> dict[tuple, tuple]:
    return _rows(sess, _DAY_TABLE.select())


def _assert_up_to_date(sess: Session) -> None:
    """The stored rows equal a build from job_series, run now."""
    stored = _stored(sess)
    computed = _rows(sess, job_series_day_select())
    assert stored.keys() == computed.keys()
    for key, measures in computed.items():
        assert stored[key] == pytest.approx(measures), key


def _stale(sess: Session) -> set[tuple[date, int]]:
    rows = sess.connection().execute(job_series_day_stale.select()).all()
    return {(row.day, row.sarc_user_id) for row in rows}


@pytest.mark.parametrize(
    ("start", "hours", "days"),
    [
        pytest.param(
            datetime(2023, 2, 14, 10, tzinfo=UTC), 2, [date(2023, 2, 14)], id="in_a_day"
        ),
        pytest.param(
            datetime(2023, 2, 14, 23, tzinfo=UTC),
            2,
            [date(2023, 2, 14), date(2023, 2, 15)],
            id="across_midnight",
        ),
        pytest.param(
            datetime(2023, 2, 14, 22, tzinfo=UTC),
            2,
            [date(2023, 2, 14)],
            id="ending_at_midnight",
        ),
        pytest.param(
            datetime(2023, 2, 14, tzinfo=UTC),
            48,
            [date(2023, 2, 14), date(2023, 2, 15)],
            id="two_whole_days",
        ),
        pytest.param(datetime(2023, 2, 14, 10, tzinfo=UTC), 0, [], id="no_time"),
        pytest.param(datetime(2023, 2, 14, 10, tzinfo=UTC), -1, [], id="negative"),
        pytest.param(None, 2, [], id="never_started"),
    ],
)
def test_slurm_job_days(empty_read_write_db: Session, start, hours, days):
    rows = (
        empty_read_write_db.connection()
        .execute(
            text("SELECT slurm_job_days(:start, :elapsed)"),
            {"start": start, "elapsed": hours * 3600.0},
        )
        .all()
    )
    assert sorted(row[0] for row in rows) == days


def test_slurm_job_days_ignores_the_session_time_zone(empty_read_write_db: Session):
    """The triggers run in the writer's session, whatever its TimeZone: 02:00
    UTC on the 15th is still the 14th in Montreal."""
    conn = empty_read_write_db.connection()
    conn.execute(text("SET LOCAL timezone = 'America/Montreal'"))
    rows = conn.execute(
        text("SELECT slurm_job_days(:start, :elapsed)"),
        {"start": datetime(2023, 2, 15, 2, tzinfo=UTC), "elapsed": 2 * 3600.0},
    ).all()
    assert [row[0] for row in rows] == [date(2023, 2, 15)]


def test_a_change_marks_the_days_before_and_after_it(
    read_write_db: Session, gpu_jobs: list[int]
):
    sess = read_write_db
    job = sess.get(SlurmJobDB, gpu_jobs[0])
    assert job is not None and job.start_time is not None
    before = _days(job.start_time, job.elapsed_time)
    job.start_time += timedelta(days=3)
    sess.add(job)
    sess.commit()
    assert job.start_time is not None
    after = _days(job.start_time, job.elapsed_time)

    expected = {(day, job.sarc_user_id) for day in before | after}
    assert _stale(sess) == expected
    assert refresh_job_series_day() == len(expected)
    assert _stale(sess) == set()
    _assert_up_to_date(sess)


def test_what_the_rollup_does_not_read_marks_nothing(
    read_write_db: Session, gpu_jobs: list[int]
):
    """A renamed job, a statistic other than the usage one, a CPU job's run."""
    sess = read_write_db
    job = sess.get(SlurmJobDB, gpu_jobs[0])
    assert job is not None and job.id is not None
    job.name = "renamed"
    sess.add(job)
    sess.add(_stat(job.id, "gpu_memory", 0.5, 0.6))
    cpu_job_id = sess.exec(
        select(JobSeriesTable.job_db_id).where(
            col(JobSeriesTable.gpu_type_rgu_drac).is_(None),
            JobSeriesTable.elapsed_time > 0,
        )
    ).first()
    cpu_job = sess.get(SlurmJobDB, cpu_job_id)
    assert cpu_job is not None
    cpu_job.elapsed_time += 3600.0
    sess.add(cpu_job)
    sess.commit()

    assert _stale(sess) == set()


def test_the_refresh_follows_every_kind_of_change(
    read_write_db: Session, gpu_jobs: list[int]
):
    """Statistics arriving, a state fix, a job changing hands, one leaving the
    GPU population, one deleted, a re-weighted GPU type: once refreshed, the
    rollup equals a fresh build."""
    sess = read_write_db
    measured, fixed, moved, dropped, deleted = (
        sess.get(SlurmJobDB, job_id) for job_id in gpu_jobs
    )
    assert measured and fixed and moved and dropped and deleted
    assert measured.id is not None
    sess.add(_stat(measured.id, "gpu_sm_occupancy", 0.1, 0.4))
    fixed.job_state = SlurmState.FAILED
    moved.sarc_user_id = sess.exec(
        select(UserDB.id).where(UserDB.id != moved.sarc_user_id)
    ).first()
    dropped.harmonized_gpu_type = None
    sess.add_all([fixed, moved, dropped])
    sess.delete(deleted)
    weights = sess.get(GpuRguDB, _GPU)
    assert weights is not None
    weights.drac_rgu = 6.0
    sess.add(weights)
    sess.commit()

    assert _stale(sess)
    refresh_job_series_day()
    assert _stale(sess) == set()
    _assert_up_to_date(sess)


def test_the_refresh_recomputes_only_the_stale_pairs(
    read_write_db: Session, gpu_jobs: list[int]
):
    """A tampered row survives refreshes until a change marks its pair."""
    sess = read_write_db
    job = sess.get(SlurmJobDB, gpu_jobs[0])
    assert job is not None and job.start_time is not None
    day = job.start_time.astimezone(UTC).date()
    tampered = (_DAY_TABLE.c.day == day) & (
        _DAY_TABLE.c.sarc_user_id == job.sarc_user_id
    )
    sess.connection().execute(update(_DAY_TABLE).where(tampered).values(rgu_hours=-1.0))
    sess.commit()

    assert refresh_job_series_day() == 0
    assert all(
        measures[0] == -1.0
        for key, measures in _stored(sess).items()
        if key[0] == day and key[2] == job.sarc_user_id
    )

    job.elapsed_time += 60.0
    sess.add(job)
    sess.commit()
    refresh_job_series_day()
    _assert_up_to_date(sess)


def test_truncating_job_series_empties_the_rollup(
    read_write_db: Session, gpu_jobs: list[int]
):
    sess = read_write_db
    job = sess.get(SlurmJobDB, gpu_jobs[0])
    assert job is not None
    job.elapsed_time += 60.0  # leaves a marker for the truncation to clear
    sess.add(job)
    sess.commit()
    assert _stored(sess) and _stale(sess)

    sess.connection().execute(text("TRUNCATE job_series"))
    sess.commit()
    assert _stored(sess) == {}
    assert _stale(sess) == set()

    sess.connection().execute(text(job_series_backfill_sql()))
    sess.commit()
    refresh_job_series_day()
    assert _stored(sess)
    _assert_up_to_date(sess)


def test_a_rebuild_takes_the_markers(read_write_db: Session, gpu_jobs: list[int]):
    sess = read_write_db
    job = sess.get(SlurmJobDB, gpu_jobs[0])
    assert job is not None
    job.job_state = SlurmState.TIMEOUT
    sess.add(job)
    sess.commit()
    assert _stale(sess)

    rebuild_job_series_day()
    assert _stale(sess) == set()
    _assert_up_to_date(sess)


def test_the_update_trigger_watches_every_column_the_rollup_reads():
    """A column the rollup reads but INPUT_COLUMNS lacks would be a change the
    update trigger lets through unmarked."""
    table = JobSeriesTable.__table__  # ty: ignore[missing-attribute]
    pairs = _pairs_cte([date(2023, 2, 14)], [1])
    read = set()
    for query in (job_series_day_select(), job_series_day_select(pairs)):
        read |= {
            element.name
            for element in visitors.iterate(query)
            if isinstance(element, Column) and element.table is table
        }
    assert {"start_time", "elapsed_time", "account", "gpu_sm_occupancy_max"} <= read
    assert read <= set(INPUT_COLUMNS)
