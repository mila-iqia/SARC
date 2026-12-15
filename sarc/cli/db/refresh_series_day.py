from dataclasses import dataclass

import simple_parsing
from sqlalchemy import text

from sarc.db.job_series_day import rebuild_job_series_day, refresh_job_series_day
from sarc.db.maintenance import maintenance_connection


@dataclass
class RefreshSeriesDayCommand:
    """Bring the job_series_day rollup up to date with job_series.

    The parse commands do it after their writes; run it after any other write
    to job data (a manual fix, a patch script).
    """

    rebuild: bool = simple_parsing.field(
        default=False,
        alias=["--rebuild"],
        help="Recompute every row, not only the stale ones: after a change of "
        "MIN_USAGE or USAGE_STAT, or to repair the table.",
    )

    def execute(self) -> int:
        if not self.rebuild:
            refresh_job_series_day()
            return 0
        rebuild_job_series_day()
        # ANALYZE refuses to run inside a transaction block.
        with maintenance_connection() as conn:
            conn.execute(text("ANALYZE job_series_day"))
        return 0
