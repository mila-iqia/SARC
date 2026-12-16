"""Tests for `sarc.logging`.

The OpenTelemetry exporters and batch processors are replaced by mocks: they
would otherwise start exporter threads and talk to a collector. What is checked
here is how the handlers and levels are wired, not that OTLP works.
"""

import logging
from unittest.mock import MagicMock

import gifnoc
import pytest
from rapporteur.report import Report

import sarc.logging as sarc_logging
from sarc.config import LoggingConfig, OTLPEndpoint, SlackConfig, config
from sarc.logging import (
    getOpenTelemetryLoggingHandler,
    getSlackReport,
    setup_opentelemetry_tracing,
    setupLogging,
    setupSlackReport,
    tracing_enabled,
)


@pytest.fixture
def root_logger():
    """`setupLogging()` clears the root logger's handlers — among them pytest's
    own capture handler — so put the original ones back afterwards."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield root
    root.handlers[:] = handlers
    root.setLevel(level)


@pytest.fixture
def fake_otel(monkeypatch):
    """Mock out every OpenTelemetry object that exports or spawns a thread."""
    for name in (
        "OTLPLogExporter",
        "OTLPSpanExporter",
        "BatchLogRecordProcessor",
        "BatchSpanProcessor",
        "set_logger_provider",
    ):
        monkeypatch.setattr(sarc_logging, name, MagicMock(name=name))
    return sarc_logging


def log_conf(**kwargs) -> LoggingConfig:
    return LoggingConfig(log_level="WARNING", **kwargs)


def otlp(endpoint="http://otlp.test:4317", token=None) -> OTLPEndpoint:
    return OTLPEndpoint(endpoint=endpoint, token=token)


def test_otlp_endpoint_without_a_token_is_unauthenticated():
    assert otlp().get_headers() == {}


def test_otlp_endpoint_sends_its_token_as_a_bearer_header():
    assert otlp(token="secret-token").get_headers() == {
        "Authorization": "Bearer secret-token"
    }


def test_tracing_enabled_without_logging_section():
    # The base test config has no `logging` section at all.
    assert config.logging is None
    assert tracing_enabled() is False


@pytest.mark.parametrize(
    ("logging_section", "expected"),
    [
        ({"log_level": "INFO"}, False),
        ({"log_level": "INFO", "service_name": "sarc"}, False),
        (
            {
                "log_level": "INFO",
                "OTLP_trace": {"endpoint": "http://a:1", "token": None},
            },
            False,
        ),
        (
            {
                "log_level": "INFO",
                "service_name": "sarc",
                "OTLP_trace": {"endpoint": "http://a:1", "token": None},
            },
            True,
        ),
    ],
)
def test_tracing_enabled(logging_section, expected):
    with gifnoc.overlay({"sarc.logging": logging_section}):
        assert tracing_enabled() is expected


def test_otlp_logging_handler_needs_endpoint_and_service_name(fake_otel):
    assert getOpenTelemetryLoggingHandler(log_conf()) is None
    assert getOpenTelemetryLoggingHandler(log_conf(service_name="sarc")) is None
    assert getOpenTelemetryLoggingHandler(log_conf(OTLP_log=otlp())) is None
    fake_otel.OTLPLogExporter.assert_not_called()


def test_otlp_logging_handler(fake_otel):
    handler = getOpenTelemetryLoggingHandler(
        log_conf(service_name="sarc-test", OTLP_log=otlp(token="a-token"))
    )

    # NOTSET lets the logger level do the filtering, not the handler.
    assert handler.level == logging.NOTSET
    fake_otel.OTLPLogExporter.assert_called_once_with(
        endpoint="http://otlp.test:4317", headers={"Authorization": "Bearer a-token"}
    )
    fake_otel.BatchLogRecordProcessor.assert_called_once_with(
        fake_otel.OTLPLogExporter.return_value
    )
    fake_otel.set_logger_provider.assert_called_once()


def test_setup_tracing_needs_endpoint_and_service_name(fake_otel):
    setup_opentelemetry_tracing(log_conf())
    setup_opentelemetry_tracing(log_conf(service_name="sarc"))
    setup_opentelemetry_tracing(log_conf(OTLP_trace=otlp()))
    fake_otel.OTLPSpanExporter.assert_not_called()


def test_setup_tracing_registers_a_span_processor(fake_otel):
    setup_opentelemetry_tracing(log_conf(service_name="sarc-test", OTLP_trace=otlp()))

    fake_otel.OTLPSpanExporter.assert_called_once_with(
        endpoint="http://otlp.test:4317", headers={}
    )
    fake_otel.BatchSpanProcessor.assert_called_once_with(
        fake_otel.OTLPSpanExporter.return_value
    )


def test_setup_slack_report(monkeypatch):
    monkeypatch.setattr(sarc_logging, "rapporteur_report", None)
    slack = SlackConfig(
        description="alerts channel", token="xoxb-token", channel="#alerts"
    )

    setupSlackReport(slack)
    report = getSlackReport()
    assert isinstance(report, Report)
    assert report.description == "alerts channel"
    assert [r.channel for r in report.reporters] == ["#alerts"]

    # The command name is appended, so Slack reports say who sent them.
    setupSlackReport(slack, command_name="usage.notify")
    assert getSlackReport().description == "alerts channel (usage.notify)"


def test_get_slack_report_is_none_before_setup(monkeypatch):
    # Whatever another test left behind, no report means no report.
    monkeypatch.setattr(sarc_logging, "rapporteur_report", None)

    assert getSlackReport() is None


@pytest.mark.parametrize(
    ("log_level", "verbose", "expected"),
    [
        ("WARNING", 0, logging.WARNING),
        ("ERROR", 0, logging.ERROR),
        # Unknown names in the config fall back to WARNING...
        ("NOPE", 0, logging.WARNING),
        # ...but -v / -vv always win over the config.
        ("ERROR", 1, logging.INFO),
        ("ERROR", 2, logging.DEBUG),
    ],
)
def test_setup_logging_levels(monkeypatch, root_logger, log_level, verbose, expected):
    monkeypatch.setattr(sarc_logging, "setup_opentelemetry_tracing", MagicMock())

    with gifnoc.overlay({"sarc.logging": {"log_level": log_level}}):
        setupLogging(verbose_level=verbose)

    assert root_logger.level == expected


def test_setup_logging_without_otlp_handler(monkeypatch, root_logger):
    monkeypatch.setattr(
        sarc_logging, "getOpenTelemetryLoggingHandler", MagicMock(return_value=None)
    )
    monkeypatch.setattr(sarc_logging, "setup_opentelemetry_tracing", MagicMock())

    with gifnoc.overlay({"sarc.logging": {"log_level": "INFO"}}):
        setupLogging()

    # Only the console handler is installed, and it got the shared formatter.
    (handler,) = root_logger.handlers
    assert isinstance(handler, logging.StreamHandler)
    assert handler.level == logging.NOTSET
    assert handler.formatter._fmt.startswith("%(asctime)-15s::%(levelname)s")


def test_setup_logging_with_otlp_handler_and_slack_report(monkeypatch, root_logger):
    ot_handler = logging.Handler()
    get_handler = MagicMock(return_value=ot_handler)
    tracing = MagicMock()
    slack_report = MagicMock()
    monkeypatch.setattr(sarc_logging, "getOpenTelemetryLoggingHandler", get_handler)
    monkeypatch.setattr(sarc_logging, "setup_opentelemetry_tracing", tracing)
    monkeypatch.setattr(sarc_logging, "setupSlackReport", slack_report)

    section = {
        "log_level": "INFO",
        "service_name": "sarc-test",
        "OTLP_log": {"endpoint": "http://otlp.test:4318", "token": None},
        "slack": {"description": "alerts", "token": "xoxb-token", "channel": "#alerts"},
    }
    with gifnoc.overlay({"sarc.logging": section}):
        # setupLogging() is handed this exact config object.
        expected = config.logging
        setupLogging(verbose_level=1, command_name="usage.notify")

    slack_report.assert_called_once()
    assert slack_report.call_args[0][0].channel == "#alerts"
    assert slack_report.call_args[0][1] == "usage.notify"

    # The OTLP handler is installed first, and shares the console formatter.
    assert root_logger.handlers[:2] == [ot_handler, root_logger.handlers[1]]
    assert ot_handler.level == logging.NOTSET
    assert ot_handler.formatter is root_logger.handlers[1].formatter
    assert root_logger.level == logging.INFO

    get_handler.assert_called_once_with(expected)
    tracing.assert_called_once_with(expected)


def test_setup_logging_replaces_previous_handlers(monkeypatch, root_logger):
    monkeypatch.setattr(sarc_logging, "setup_opentelemetry_tracing", MagicMock())
    stale = logging.NullHandler()
    root_logger.handlers.append(stale)

    with gifnoc.overlay({"sarc.logging": {"log_level": "INFO"}}):
        setupLogging()

    assert stale not in root_logger.handlers
