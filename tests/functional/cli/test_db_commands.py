"""`sarc db` maintenance commands: the job_series backfill and the day rollup.

These run the real SQL against a seeded test database, which is the point of
the commands: chunked inserts, TRUNCATE, and the ANALYZE that must run outside
a transaction.
"""

import pytest
from sqlalchemy import select, text
from sqlmodel import Session

from sarc.cli.db.backfill_series import BackfillSeriesCommand
from sarc.cli.db.refresh_series_day import RefreshSeriesDayCommand
from sarc.db.job_series_day import (
    JobSeriesDayTable,
    job_series_day_stale,
    refresh_job_series_day,
)


def _count(sess: Session, table: str) -> int:
    return sess.connection().execute(text(f"SELECT count(*) FROM {table}")).scalar_one()


def _stale_pairs(sess: Session) -> set[tuple]:
    return {
        (row.day, row.sarc_user_id)
        for row in sess.connection().execute(select(job_series_day_stale)).all()
    }


def _tamper_a_rollup_row(sess: Session) -> None:
    """Make one rollup row obviously wrong, without marking it stale."""
    sess.connection().execute(
        text(
            f"UPDATE {JobSeriesDayTable.__tablename__} SET rgu_hours = -1 "
            "WHERE rgu_hours IS NOT NULL"
        )
    )
    sess.commit()


def test_backfill_series_rebuilds_the_read_model(read_write_db: Session):
    sess = read_write_db
    jobs = _count(sess, "slurm_jobs")
    assert jobs > 0

    assert BackfillSeriesCommand(truncate=True).execute() == 0

    # Every job has exactly one job_series row, and the rollup is up to date.
    assert _count(sess, "job_series") == jobs
    assert _stale_pairs(sess) == set()

    # Not truncating is the incremental case: idempotent, and it commits
    # between chunks instead of holding locks on the whole table.
    assert BackfillSeriesCommand(truncate=False).execute() == 0
    assert _count(sess, "job_series") == jobs


def test_backfill_series_on_an_empty_database(read_write_db: Session):
    sess = read_write_db
    sess.connection().execute(text("TRUNCATE slurm_jobs CASCADE"))
    sess.commit()

    # min/max of an empty slurm_jobs are NULL: coalesced to 0, no chunk runs.
    assert BackfillSeriesCommand().execute() == 0
    assert _count(sess, "job_series") == 0


def test_refresh_series_day_refreshes_the_rollup(read_write_db: Session):
    sess = read_write_db
    # A job change leaves a (day, user) marker behind...
    sess.connection().execute(
        text("UPDATE slurm_jobs SET elapsed_time = elapsed_time + 60")
    )
    sess.commit()
    assert _stale_pairs(sess)

    assert RefreshSeriesDayCommand().execute() == 0

    assert _stale_pairs(sess) == set()
    assert _count(sess, JobSeriesDayTable.__tablename__) > 0


def test_refresh_series_day_rebuild(read_write_db: Session):
    sess = read_write_db
    _tamper_a_rollup_row(sess)
    # A plain refresh would ignore rows nothing marked as stale...
    assert refresh_job_series_day() == 0
    assert (
        sess.connection()
        .execute(
            text(
                f"SELECT count(*) FROM {JobSeriesDayTable.__tablename__} "
                "WHERE rgu_hours = -1"
            )
        )
        .scalar_one()
        > 0
    )

    assert RefreshSeriesDayCommand(rebuild=True).execute() == 0

    assert (
        sess.connection()
        .execute(
            text(
                f"SELECT count(*) FROM {JobSeriesDayTable.__tablename__} "
                "WHERE rgu_hours = -1"
            )
        )
        .scalar_one()
        == 0
    )
    assert _stale_pairs(sess) == set()


@pytest.mark.parametrize("rebuild", [False, True])
def test_refresh_series_day_when_nothing_is_stale(read_write_db: Session, rebuild):
    """Both modes are no-ops on a fresh database, and still return 0."""
    sess = read_write_db
    refresh_job_series_day()
    assert _stale_pairs(sess) == set()

    assert RefreshSeriesDayCommand(rebuild=rebuild).execute() == 0
