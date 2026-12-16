"""Tests for the CLI entry point: the colored handler, and what `CLI.execute`
does around the command itself (logging setup and the Slack report)."""

import logging
from dataclasses import dataclass, field
from unittest.mock import MagicMock

import pytest

import sarc.cli
from sarc.cli import CLI, NiceHandler, colors


def make_record(level=logging.WARNING, name="sarc.test", msg="it works"):
    return logging.LogRecord(
        name=name,
        level=level,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=(),
        exc_info=None,
    )


def test_nice_handler_paints_the_line():
    formatted = NiceHandler().format(make_record())

    assert "sarc.test" in formatted
    assert "WARNING" in formatted
    # The message comes last, after the timestamp, logger name and level.
    assert formatted.startswith("[")
    assert (
        formatted.index(colors.cyan)
        < formatted.index("WARNING")
        < formatted.index("it works")
    )


@pytest.mark.parametrize(
    ("levelname", "color"),
    [
        ("DEBUG", "grey"),
        ("INFO", "green"),
        ("WARNING", "yellow"),
        ("ERROR", "red"),
        ("CRITICAL", "bold_red"),
    ],
)
def test_nice_handler_level_colors(levelname, color):
    record = make_record(level=getattr(logging, levelname))
    record.levelname = levelname

    assert getattr(colors, color) in NiceHandler().format(record)


def test_nice_handler_unknown_level_falls_back_to_grey():
    record = make_record(level=logging.INFO)
    record.levelname = "TRACE"

    assert colors.grey in NiceHandler().format(record)


@dataclass
class StubCommand:
    rc: int = 0
    calls: list = field(default_factory=list)

    def execute(self) -> int:
        self.calls.append("executed")
        return self.rc


@dataclass
class StubParentCommand:
    """A sub-command holder, like `sarc db`: it names itself and its subcommand,
    and runs the subcommand."""

    command: StubCommand = field(default_factory=StubCommand)

    def execute(self) -> int:
        return self.command.execute()


class StubReport:
    """The `with report:` wrapper rapporteur's Report provides."""

    def __init__(self):
        self.entered = 0
        self.exits = []

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, exc_type, exc_value, tb):
        self.exits.append((exc_type, exc_value, tb))
        return False


@pytest.fixture
def no_logging_setup(monkeypatch):
    """setupLogging() rewrites the root logger; keep it out of these tests."""
    setup = MagicMock()
    monkeypatch.setattr(sarc.cli, "setupLogging", setup)
    return setup


def test_cli_execute_without_slack_report(monkeypatch, no_logging_setup):
    monkeypatch.setattr(sarc.cli, "getSlackReport", lambda: None)
    command = StubCommand(rc=3)

    assert CLI(command=command).execute() == 3
    assert command.calls == ["executed"]
    no_logging_setup.assert_called_once_with(
        verbose_level=0, command_name="StubCommand"
    )


def test_cli_execute_inside_slack_report(monkeypatch, no_logging_setup):
    report = StubReport()
    monkeypatch.setattr(sarc.cli, "getSlackReport", lambda: report)
    command = StubCommand()

    assert CLI(command=command).execute() == 0
    # The report wraps the command, and is closed even on success.
    assert report.entered == 1
    assert report.exits == [(None, None, None)]
    assert command.calls == ["executed"]


def test_cli_execute_closes_report_on_failure(monkeypatch):
    monkeypatch.setattr(sarc.cli, "setupLogging", MagicMock())
    report = StubReport()
    monkeypatch.setattr(sarc.cli, "getSlackReport", lambda: report)

    class Boom(Exception):
        pass

    boom = Boom()
    command = StubCommand()
    command.execute = MagicMock(side_effect=boom)

    with pytest.raises(Boom):
        CLI(command=command).execute()

    assert report.exits[0][1] is boom


def test_cli_command_name_walks_subcommands(monkeypatch):
    no_logging_setup = MagicMock()
    monkeypatch.setattr(sarc.cli, "setupLogging", no_logging_setup)
    monkeypatch.setattr(sarc.cli, "getSlackReport", lambda: None)

    CLI(command=StubParentCommand()).execute()

    assert no_logging_setup.call_args.kwargs["command_name"] == (
        "StubParentCommand.StubCommand"
    )


def test_cli_verbose_level_reaches_setup_logging(monkeypatch):
    no_logging_setup = MagicMock()
    monkeypatch.setattr(sarc.cli, "setupLogging", no_logging_setup)
    monkeypatch.setattr(sarc.cli, "getSlackReport", lambda: None)

    CLI(command=StubCommand(), verbose=2).execute()

    assert no_logging_setup.call_args.kwargs["verbose_level"] == 2
