from typing import Annotated

from cyclopts import Parameter
from sqlalchemy import text

from sarc.db.job_series_day import rebuild_job_series_day, refresh_job_series_day
from sarc.db.maintenance import maintenance_connection


def refresh_series_day(
    rebuild: Annotated[
        bool,
        Parameter(
            help="Recompute every row, not only the stale ones: after a change of "
            "MIN_USAGE or USAGE_STAT, or to repair the table."
        ),
    ] = False,
) -> int:
    """Bring the job_series_day rollup up to date with job_series.

    The parse commands do it after their writes; run it after any other write
    to job data (a manual fix, a patch script).
    """
    if not rebuild:
        refresh_job_series_day()
        return 0
    rebuild_job_series_day()
    # ANALYZE refuses to run inside a transaction block.
    with maintenance_connection() as conn:
        conn.execute(text("ANALYZE job_series_day"))
    return 0
