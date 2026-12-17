from cyclopts import App

from .list import health_list
from .run import health_run

health_app = App(
    name="health", help="Run the health checks and read back their last results."
)

health_app.command(name="run")(health_run)
health_app.command(name="list")(health_list)
