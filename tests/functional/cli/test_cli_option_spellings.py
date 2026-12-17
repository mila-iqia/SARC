"""The option spellings the CLI must keep accepting.

Deployed cron scripts pass these flags, so the accepted spellings are part of
the CLI's contract: the short options, the long option of either separator
(``--cluster-names`` / ``--cluster_names``), the values attached to a short
option (``-a60``), and the negative of ``--update-parsed-date`` as the old
simple-parsing CLI spelled it (``--noupdate_parsed_date``).

These only exercise the parser: nothing is bound to a database or a config.
"""

from pathlib import Path

import pytest
from cyclopts.exceptions import MissingArgumentError, UnknownOptionError

from sarc.cli import app


def _leaf(tokens: list[str]) -> dict:
    """Parse ``tokens`` as a command line without the global options."""
    command, bound, _ = app.parse_args(tokens)
    assert command is not None
    return dict(bound.arguments)


@pytest.mark.parametrize(
    ("tokens", "expected"),
    [
        # short options, value attached or not
        (["fetch", "jobs", "-c", "raisin"], {"cluster_names": ["raisin"]}),
        (
            ["fetch", "jobs", "-c", "raisin", "patate"],
            {"cluster_names": ["raisin", "patate"]},
        ),
        (
            [
                "fetch",
                "jobs",
                "-c",
                "raisin",
                "-i",
                "2025-01-01T00:00-2025-01-02T00:00",
            ],
            {"intervals": ["2025-01-01T00:00-2025-01-02T00:00"]},
        ),
        (["fetch", "jobs", "-c", "raisin", "-a", "60"], {"auto_interval": 60}),
        (["fetch", "jobs", "-c", "raisin", "-a60"], {"auto_interval": 60}),
        (["fetch", "jobs", "-craisin"], {"cluster_names": ["raisin"]}),
        (
            ["fetch", "jobs", "-c", "raisin", "--max_intervals", "24"],
            {"max_intervals": 24},
        ),
        (
            ["fetch", "prometheus", "-c", "raisin", "--max_jobs", "123"],
            {"max_jobs": 123},
        ),
        (
            ["parse", "slurmconfig", "-t", "0.5", "-s", "2023-05-11"],
            {"threshold": 0.5, "since": "2023-05-11"},
        ),
        (["parse", "slurmconfig", "-s2023-05-11"], {"since": "2023-05-11"}),
        (["parse", "diskusage", "--since", "2023-05-11"], {"since": "2023-05-11"}),
        # one spelling per separator, on every command that has the option
        (
            ["parse", "jobs", "--since", "2023-02-14T00:00"],
            {"since": "2023-02-14T00:00"},
        ),
        (["parse", "users", "--no-update-parsed-date"], {"update_parsed_date": False}),
        (["parse", "users", "--no_update_parsed_date"], {"update_parsed_date": False}),
        # the negative as simple-parsing spelled it: --no glued to the field name
        (["parse", "users", "--noupdate_parsed_date"], {"update_parsed_date": False}),
        (["parse", "users", "--noupdate-parsed-date"], {"update_parsed_date": False}),
        (
            ["usage", "notify", "--as_of", "2025-01-05", "--send", "--no_dms"],
            {"as_of": "2025-01-05", "send": True, "no_dms": True},
        ),
        (
            ["usage", "notify", "--as-of", "2025-01-05", "--no-dms"],
            {"as_of": "2025-01-05", "no_dms": True},
        ),
        (
            ["usage", "notify", "--user_email", "a@b.c", "--send-to", "d"],
            {"user_email": "a@b.c", "send_to": "d"},
        ),
        (["health", "run", "--all", "--dry_run"], {"all": True, "dry_run": True}),
        (["health", "run", "--check", "a", "b"], {"check": ["a", "b"]}),
        (["db", "backfill-series", "--truncate"], {"truncate": True}),
        (["db", "refresh-series-day", "--rebuild"], {"rebuild": True}),
        (
            [
                "encrypt",
                "rotate",
                "--file",
                "sarc.yaml",
                "--new_password",
                "pw",
                "--single_root",
                "--dry_run",
            ],
            {
                "file": ["sarc.yaml"],
                "new_password": "pw",
                "single_root": True,
                "dry_run": True,
            },
        ),
        (
            ["encrypt", "append", "--path", "f.json", "--key", "k", "--value", "v"],
            {"path": Path("f.json"), "key": "k", "value": "v"},
        ),
    ],
)
def test_option_spellings(tokens: list[str], expected: dict):
    arguments = _leaf(tokens)
    for name, value in expected.items():
        actual = arguments[name]
        if isinstance(value, list):
            assert list(actual) == value
        else:
            assert actual == value


@pytest.mark.parametrize(
    ("tokens", "expected"),
    [
        (["-v", "fetch", "jobs", "-c", "raisin"], 1),
        (["--verbose", "fetch", "jobs", "-c", "raisin"], 1),
        (["-vv", "fetch", "jobs", "-c", "raisin"], 2),
        (["-v", "-v", "fetch", "jobs", "-c", "raisin"], 2),
        # --color is a no-op, but the scripts that pass it must keep working
        (["--color", "fetch", "jobs", "-c", "raisin"], 0),
        (["-vv", "--color", "parse", "jobs"], 2),
    ],
)
def test_global_options(tokens: list[str], expected: int):
    _, bound, _ = app.meta.parse_args(tokens)
    assert bound.arguments.get("verbose", 0) == expected


@pytest.mark.parametrize(
    "tokens",
    [
        # an option that does not exist at all
        ["fetch", "jobs", "--cluster", "raisin"],
        # a truncated long option: cyclopts matches options exactly
        ["fetch", "jobs", "--cluster_name", "raisin"],
        ["fetch", "jobs", "-c", "raisin", "--max_i", "3"],
        # the option parse diskusage had before it took --since like its siblings
        ["parse", "diskusage", "--from", "2023-05-11"],
        # a required option, and not positionally: cyclopts would allow it, the
        # keyword-only parameters of these commands are what keeps it out
        ["parse", "diskusage"],
        ["parse", "diskusage", "2023-05-11"],
        ["encrypt", "file", "/tmp/sarc.yaml"],
    ],
)
def test_unusable_options_are_rejected(tokens: list[str]):
    with pytest.raises((UnknownOptionError, MissingArgumentError, SystemExit)):
        app.parse_args(tokens)


def test_no_command_prints_the_help_and_fails(capsys: pytest.CaptureFixture):
    assert app.meta([], result_action="return_value") == 2
    assert "Usage: sarc" in capsys.readouterr().out


@pytest.mark.parametrize("tokens", [["nope"], ["fetch", "nope"]])
def test_unknown_command_is_a_usage_error(tokens: list[str]):
    with pytest.raises(SystemExit) as excinfo:
        app.meta(tokens, result_action="return_value")
    assert excinfo.value.code == 2


@pytest.mark.parametrize("tokens", [["--help"], ["fetch", "--help"], ["--version"]])
def test_help_and_version_are_not_errors(
    tokens: list[str], capsys: pytest.CaptureFixture
):
    app.meta(tokens, result_action="return_value")
    assert capsys.readouterr().out
