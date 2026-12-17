from cyclopts import App

from .diskusage import fetch_diskusage
from .jobs import fetch_jobs
from .prometheus import fetch_prometheus
from .slurmconfig import fetch_slurmconfig
from .users import fetch_users

fetch_app = App(
    name="fetch", help="Acquire raw data from the clusters and store them in the cache."
)

fetch_app.command(name="users")(fetch_users)
fetch_app.command(name="diskusage")(fetch_diskusage)
fetch_app.command(name="slurmconfig")(fetch_slurmconfig)
fetch_app.command(name="jobs")(fetch_jobs)
fetch_app.command(name="prometheus")(fetch_prometheus)
