"""Tests for the small helpers of `sarc.utils`."""

import logging
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from sarc.utils import ensure_utc, flatten, run_command


def test_flatten_nested_keys():
    assert flatten({}) == {}
    assert flatten({"a": 1, "b": {"c": {"d": 2}, "e": [3, 4]}}) == {
        "a": 1,
        "b.c.d": 2,
        "b.e": [3, 4],
    }


def test_flatten_duplicated_key_raises():
    # A literal dotted key that collides with a nested one is an error, not a
    # silent overwrite.
    with pytest.raises(ValueError, match="Key a.b is duplicated"):
        flatten({"a": {"b": 1}, "a.b": 2})


def test_ensure_utc_rejects_naive_datetimes():
    with pytest.raises(AssertionError):
        ensure_utc(datetime(2024, 3, 15, 12))


def test_ensure_utc_converts_to_utc():
    plus_two = timezone(timedelta(hours=2))
    assert ensure_utc(datetime(2024, 3, 15, 12, tzinfo=plus_two)) == datetime(
        2024, 3, 15, 10, tzinfo=UTC
    )


class FakeConnection:
    """Stand-in for a fabric `Connection`, replaying canned `run()` results."""

    def __init__(self, results):
        self.results = list(results)
        self.calls = []

    def run(self, command, hide=True):
        self.calls.append((command, hide))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def stdout_result(stdout):
    return SimpleNamespace(stdout=stdout)


def test_run_command_returns_stdout_of_first_success():
    conn = FakeConnection([stdout_result("out")])
    assert run_command(conn, "hostname", retries=3) == ("out", [])
    # `hide=True` keeps fabric from echoing the command to our own stdout.
    assert conn.calls == [("hostname", True)]


def test_run_command_retries_and_keeps_errors():
    conn = FakeConnection([OSError("boom"), stdout_result("out")])
    stdout, errors = run_command(conn, "sacct", retries=2)

    assert stdout == "out"
    assert [str(err) for err in errors] == ["boom"]
    assert conn.calls == [("sacct", True)] * 2


def test_run_command_gives_up_after_retries():
    conn = FakeConnection([OSError("boom"), OSError("bang")])
    stdout, errors = run_command(conn, "sacct", retries=2)

    assert stdout is None
    assert [str(err) for err in errors] == ["boom", "bang"]
    assert conn.calls == [("sacct", True)] * 2


def test_run_command_never_runs_without_retries():
    conn = FakeConnection([stdout_result("out")])
    assert run_command(conn, "sacct", retries=0) == (None, [])
    assert conn.calls == []


def test_run_command_errors_are_loggable(caplog):
    """`errors` is what callers hand to `logger.error(exc_info=...)`."""
    conn = FakeConnection([ConnectionError("refused")])
    _, errors = run_command(conn, "sacct", retries=1)

    with caplog.at_level(logging.ERROR):
        for err in errors:
            logging.getLogger("test").error("fetch failed", exc_info=err)
    assert "refused" in caplog.text
