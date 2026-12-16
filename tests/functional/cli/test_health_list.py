"""`sarc health list` pretty-prints the health check states saved in the DB."""

import logging
from datetime import UTC, datetime

from sqlmodel import Session

from sarc.alerts.common import CheckException, CheckStatus
from sarc.cli.health.list import HealthListCommand
from sarc.db.healthcheck import HealthCheckStateDB
from sarc.models.healthcheck_state import HealthCheckState
from tests.unittests.alerts.definitions import BeanCheck, BeanResult


def _store_state(sess: Session, state: HealthCheckState) -> None:
    sess.add(HealthCheckStateDB.from_state(state))
    sess.commit()


def _error_result(check: BeanCheck) -> BeanResult:
    try:
        raise ValueError("What a beastly number")
    except ValueError as exc:
        exception = CheckException.from_exception(exc)
    return BeanResult(
        name=check.name,
        status=CheckStatus.ERROR,
        statuses={"fillbelly": CheckStatus.FAILURE},
        exception=exception,
        issue_date=datetime(2026, 12, 15, 10, tzinfo=UTC),
        more=42,
    )


def test_health_list_prints_everything_it_knows(empty_read_write_db, capsys):
    check = BeanCheck(
        active=True,
        name="beans",
        parameters={"kind": "cassoulet"},
        depends=["farm-check"],
        beans=666,
    )
    _store_state(
        empty_read_write_db,
        HealthCheckState(
            check=check, last_result=_error_result(check), last_message="beans blew up"
        ),
    )

    assert HealthListCommand().execute() == 0

    out = capsys.readouterr().out
    assert "Check: beans [active]" in out
    assert "definitions:BeanCheck" in out
    assert "\tParameters:\n\t\tkind: cassoulet" in out
    assert "\tDepends on:\n\t\tfarm-check" in out
    # Fields the base HealthCheck does not have are listed too.
    assert "beans: 666" in out
    assert "Last result: ERROR, at: 2026-12-15 10:00" in out
    assert "\tStatuses:\n\t\tfillbelly: CheckStatus.FAILURE" in out
    assert "more: 42" in out
    # The traceback frames, then the one-line summary.
    assert "\tException: ValueError" in out
    assert "in _error_result" in out
    assert "\t\tValueError: What a beastly number" in out
    assert "Last message: beans blew up" in out


def test_health_list_without_a_last_result(empty_read_write_db, capsys):
    _store_state(
        empty_read_write_db,
        HealthCheckState(check=BeanCheck(active=False, name="quiet-beans")),
    )

    assert HealthListCommand().execute() == 0

    out = capsys.readouterr().out
    assert "Check: quiet-beans [NOT active]" in out
    # Nothing was run and nothing parameterized: only the check's own fields.
    assert "Last result" not in out
    assert "Parameters" not in out
    assert "Depends on" not in out
    assert "beans: 0" in out


def test_health_list_on_an_empty_database(empty_read_write_db, capsys, caplog):
    with caplog.at_level(logging.INFO, logger="sarc.cli.health.list"):
        assert HealthListCommand().execute() == 0

    assert "There are 0 health check states saved in database." in caplog.text
    assert capsys.readouterr().out == ""


def test_health_list_survives_a_malformed_state(empty_read_write_db, capsys, caplog):
    # Serieux refuses to deserialize this one back into a HealthCheck.
    broken = HealthCheckStateDB.from_state(
        HealthCheckState(check=BeanCheck(active=True, name="broken"))
    )
    broken.check_dict = {
        "$class": "tests.unittests.alerts.definitions:BeanCheck",
        "name": "broken",
        "active": "not-a-bool",
    }
    empty_read_write_db.add(broken)
    _store_state(
        empty_read_write_db, HealthCheckState(check=BeanCheck(active=True, name="fine"))
    )

    assert HealthListCommand().execute() == 0

    # One unreadable row is reported, and does not hide the next one.
    out = capsys.readouterr().out
    assert "Check: fine" in out
    assert "Malformed state: broken" in caplog.text
