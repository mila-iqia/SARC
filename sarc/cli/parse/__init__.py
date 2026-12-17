from collections.abc import Callable
from functools import wraps
from typing import Any

from cyclopts import App
from sqlmodel import Session

from sarc.config import config
from sarc.db.job_series_day import refresh_job_series_day
from sarc.db.maintenance import vacuum_database
from sarc.patch import declare_patch

from .diskusage import parse_diskusage
from .jobs import parse_jobs
from .prometheus import parse_prometheus
from .slurmconfig import parse_slurmconfig
from .users import parse_users

parse_app = App(
    name="parse", help="Replay the raw data cached by `sarc fetch` into the database."
)


@declare_patch
def patch_db(sess: Session) -> None:
    pass


def _parse_command(name: str, *, finalize_rollup: bool = False):
    """Register a parse command on the parse group.

    Every parse starts by reapplying the declared patches; the commands that
    write job data end by bringing the day rollup up to date and vacuuming
    (see sarc/db/maintenance.py for why and how).
    """

    def decorate(fn: Callable[..., int]) -> Callable[..., int]:
        @wraps(fn)
        def run(*args: Any, **kwargs: Any) -> int:
            with config.db.session() as sess:
                patch_db(sess)
                sess.commit()
            res = fn(*args, **kwargs)
            if finalize_rollup:
                refresh_job_series_day()
                vacuum_database()
            return res

        parse_app.command(name=name)(run)
        return run

    return decorate


_parse_command("users")(parse_users)
_parse_command("diskusage")(parse_diskusage)
_parse_command("slurmconfig")(parse_slurmconfig)
_parse_command("jobs", finalize_rollup=True)(parse_jobs)
_parse_command("prometheus", finalize_rollup=True)(parse_prometheus)
