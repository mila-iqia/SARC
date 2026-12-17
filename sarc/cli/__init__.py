import logging
import time
from types import SimpleNamespace
from typing import Annotated

from cyclopts import App, Parameter

from sarc.logging import getSlackReport, setupLogging
from sarc.patch import load

from .db import db_app
from .encrypt import encrypt_app
from .fetch import fetch_app
from .health import health_app
from .parse import parse_app
from .usage import usage_app

colors = SimpleNamespace(
    grey="\033[38;21m",
    blue="\033[38;5;39m",
    yellow="\033[38;5;226m",
    red="\033[38;5;196m",
    bold_red="\033[31;1m",
    reset="\033[0m",
    green="\033[32m",
    cyan="\033[36m",
)


level_colors = {
    "DEBUG": "grey",
    "INFO": "green",
    "WARNING": "yellow",
    "ERROR": "red",
    "CRITICAL": "bold_red",
}


class NiceHandler(logging.StreamHandler):
    def format(self, record: logging.LogRecord) -> str:
        color = getattr(colors, level_colors.get(record.levelname, "grey"))
        ts = time.asctime(time.localtime(record.created))
        parts = [
            f"[{ts}] ",
            f"{colors.cyan}{record.name}{colors.reset} ",
            f"{color}{record.levelname:>8}{colors.reset} ",
            record.msg,
        ]
        return "".join(parts)


app = App(name="sarc", help="SARC: the Mila cluster instrumentation toolkit.")

for group_app in (health_app, fetch_app, parse_app, encrypt_app, usage_app, db_app):
    app.command(group_app)


def _as_rc(result: int | None) -> int:
    """The return code of a run: the help and version commands, unlike the real
    ones, return nothing."""
    return 0 if result is None else result


@app.meta.default
def launcher(
    *tokens: Annotated[str, Parameter(show=False, allow_leading_hyphen=True)],
    verbose: Annotated[
        int,
        Parameter(
            name=("--verbose", "-v"),
            count=True,
            help="logging levels of information about the process (-v: INFO. -vv: DEBUG)",
        ),
    ] = 0,
    color: Annotated[  # noqa: ARG001 - kept for compatibility, it never had an effect
        bool, Parameter(help="Accepted for compatibility; colours are always on.")
    ] = False,
) -> int | None:
    # The parser resolves first, so an unknown command or option is reported by
    # it rather than by a bare help screen, and nothing is set up for a run that
    # never happens.
    if not tokens:
        app.help_print()
        return 2
    command, bound, _ignored = app.parse_args(tokens)
    command_chain, _, _ = app.parse_commands(tokens)

    setupLogging(verbose_level=verbose, command_name=".".join(command_chain))
    report = getSlackReport()

    if report is not None:
        with report:
            return command(*bound.args, **bound.kwargs)

    return command(*bound.args, **bound.kwargs)


def main(argv: list[str] | None = None) -> int:
    """Main commandline for SARC"""
    from sarc.config import config

    load(config.patches)

    return _as_rc(app.meta(argv, result_action="return_value"))


if __name__ == "__main__":
    returncode = main()
    if returncode > 0:
        raise SystemExit(returncode)
