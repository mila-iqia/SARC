from cyclopts import App

from .backfill_series import backfill_series
from .refresh_series_day import refresh_series_day

db_app = App(
    name="db", help="Rebuild the read-model tables computed out of the job data."
)

db_app.command(name="backfill-series")(backfill_series)
db_app.command(name="refresh-series-day")(refresh_series_day)
