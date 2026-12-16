"""The app factory itself (`sarc.api.app`, and the `sarc.api.main` wrapper).

The rest of this directory exercises the routes through the `app` fixture,
which is built by `create_app()`; these tests pin down what the factory
mounts, with and without the OAuth gate.
"""

import importlib
from unittest.mock import MagicMock

import gifnoc
import pytest
from fastapi.testclient import TestClient

import sarc.api.app
import sarc.logging
from sarc.api.app import create_app

# One route per router the factory mounts. Any method will do: these tests only
# care that the path is known to the app, which a 404 would disprove.
_MOUNTED_ROUTES = [
    ("/v0/job/query", "v0"),
    ("/dash/metrics", "metrics"),
    ("/upload-report", "reports"),
    ("/reports", "reports browser"),
    ("/slack/interactivity", "slack"),
]


@pytest.fixture
def oauth_config(oauth_mock, oauth_port):
    """The OAuth metadata URL of the mock server, as the app would be configured."""
    with gifnoc.overlay(
        {
            "sarc.server.auth.server_metadata_url": f"http://127.0.0.1:{oauth_port}/.well-known/openid-configuration"
        }
    ):
        yield


def _client(app) -> TestClient:
    # No redirect following: the gate answers with a redirect, and following it
    # would leave the test app for the OAuth server's host.
    return TestClient(app, follow_redirects=False)


@pytest.mark.parametrize(
    ("path", "router"), _MOUNTED_ROUTES, ids=[r for _, r in _MOUNTED_ROUTES]
)
def test_every_router_is_mounted(empty_read_write_db, oauth_config, path, router):
    client = _client(create_app())

    assert client.get(path).status_code != 404, f"{router} router is not mounted"


def test_the_login_routes_only_exist_with_auth(empty_read_write_db, oauth_config):
    assert _client(create_app()).get("/token").status_code != 404
    assert _client(create_app(with_auth=False)).get("/token").status_code == 404


def test_without_auth_the_schema_is_still_complete():
    """`with_auth=False` is how the OpenAPI spec is built: no config lookup."""
    schema = create_app(with_auth=False).openapi()

    assert "/v0/job/query" in schema["paths"]
    assert "/upload-report" in schema["paths"]


def test_without_an_auth_section_there_is_nothing_to_install(monkeypatch):
    """A server config with no `auth` at all: the app has no login routes."""
    monkeypatch.setattr(sarc.api.app.config.server, "auth", None)

    assert _client(create_app()).get("/token").status_code == 404


def test_main_builds_and_instruments_the_app(monkeypatch, oauth_config):
    """`sarc.api.main` is what an ASGI server imports: the app, instrumented when
    tracing is configured."""
    import sarc.api.main as main_module

    instrumentor = MagicMock()
    monkeypatch.setattr(
        "opentelemetry.instrumentation.fastapi.FastAPIInstrumentor", instrumentor
    )
    monkeypatch.setattr(sarc.logging, "tracing_enabled", lambda: True)

    importlib.reload(main_module)

    instrumentor.instrument_app.assert_called_once_with(main_module.app)
    assert _client(main_module.app).get("/v0/job/query").status_code != 404


def test_main_skips_instrumentation_without_tracing(monkeypatch):
    import sarc.api.main as main_module

    instrumentor = MagicMock()
    monkeypatch.setattr(
        "opentelemetry.instrumentation.fastapi.FastAPIInstrumentor", instrumentor
    )
    monkeypatch.setattr(sarc.logging, "tracing_enabled", lambda: False)

    importlib.reload(main_module)

    instrumentor.instrument_app.assert_not_called()
