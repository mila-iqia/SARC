from dataclasses import dataclass

from simple_parsing import subparsers
from sqlmodel import Session

from sarc.config import config
from sarc.db.job_series_day import refresh_job_series_day
from sarc.db.maintenance import vacuum_database
from sarc.patch import declare_patch

from .diskusage import ParseDiskUsage
from .jobs import ParseJobs
from .prometheus import ParsePrometheus
from .slurmconfig import ParseSlurmConfig
from .users import ParseUsers


@declare_patch
def patch_db(sess: Session) -> None:
    pass


@dataclass
class Parse:
    command: (
        ParseUsers | ParseDiskUsage | ParseSlurmConfig | ParseJobs | ParsePrometheus
    ) = subparsers(
        {
            "users": ParseUsers,
            "diskusage": ParseDiskUsage,
            "slurmconfig": ParseSlurmConfig,
            "jobs": ParseJobs,
            "prometheus": ParsePrometheus,
        }
    )

    def execute(self) -> int:
        with config.db.session() as sess:
            patch_db(sess)
            sess.commit()
        res = self.command.execute()
        # After the scrapers that write job data: bring the day rollup up to
        # date, then vacuum (see sarc/db/maintenance.py for why and how).
        if isinstance(self.command, ParseJobs | ParsePrometheus):
            refresh_job_series_day()
            vacuum_database()
        return res
