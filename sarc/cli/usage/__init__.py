from cyclopts import App

from .ack_stats import ack_stats
from .notify import usage_notify
from .refresh_store import refresh_store

usage_app = App(name="usage", help="The resource-usage notifications over Slack.")

usage_app.command(name="notify")(usage_notify)
usage_app.command(name="refresh-store")(refresh_store)
usage_app.command(name="ack-stats")(ack_stats)
