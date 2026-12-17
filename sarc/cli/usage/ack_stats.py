"""`sarc usage ack-stats`: acknowledgement rate per notification cycle (SARC-802)."""

from typing import Annotated

from cyclopts import Parameter

from sarc.cli.usage.notify import _userfacing_print
from sarc.notifications.delivery import ack_rate_by_cycle

_KINDS = ("underusage", "usage")


def ack_stats(
    kind: Annotated[
        str | None,
        Parameter(
            help='Restrict to one notification kind ("underusage" or "usage"). '
            "Default: all kinds."
        ),
    ] = None,
    cycles: Annotated[
        int,
        Parameter(help="Show at most this many (cycle, kind) rows, most recent first."),
    ] = 12,
) -> int:
    """Show the acknowledgement rate of usage notification DMs per cycle."""
    if kind is not None and kind not in _KINDS:
        _userfacing_print(f"Unknown kind {kind!r}: expected one of {_KINDS}")
        return -1
    stats = ack_rate_by_cycle(kind=kind, limit=cycles)
    if not stats:
        _userfacing_print("No tracked notification deliveries yet.")
        return 0
    _userfacing_print(
        f"{'window_end':<10}  {'kind':<11}  {'sent':>4}  {'ack':>4}  {'rate':>5}"
    )
    for s in stats:
        _userfacing_print(
            f"{s.window_end:%Y-%m-%d}  {s.kind:<11}  "
            f"{s.sent:>4}  {s.acknowledged:>4}  {s.rate:>5.0%}"
        )
    return 0
