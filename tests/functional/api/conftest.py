import socket

import gifnoc
import httpx2
import pytest
from easy_oauth.testing.utils import OAuthMock
from fastapi import FastAPI
from fastapi.testclient import TestClient

from sarc.config import config
from sarc.rest.client import SarcClient


@pytest.fixture(scope="session")
def oauth_port():
    """Return a random free TCP port for OAuth mock server."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("", 0))
        port = s.getsockname()[1]
    return port


@pytest.fixture(scope="session")
def oauth_mock(oauth_port):
    with OAuthMock(port=oauth_port) as oauth:
        yield oauth


def _refreshed_session():
    """``session_dep`` behind a job_series_day refresh. In production the
    writers refresh the rollup after their writes; tests write through plain
    sessions, so each /dash request refreshes it first."""
    from sarc.api.metrics import session_dep
    from sarc.db.job_series_day import refresh_job_series_day

    refresh_job_series_day()
    yield from session_dep()


@pytest.fixture(scope="function")
def app(oauth_mock, oauth_port):
    from sarc.api.metrics import router as metrics_router
    from sarc.api.metrics import session_dep
    from sarc.api.reports import browser_router as reports_browser_router
    from sarc.api.reports import router as reports_router
    from sarc.api.slack import router as slack_router
    from sarc.api.v0 import router

    def client(email=None):
        """Create a test client for the FastAPI app."""
        mc = ModifiedTestClient(app, oauth_mock)
        if email is not None:
            mc.set_email(email)
        return mc

    oauth_overrides = {
        "sarc.server.auth.server_metadata_url": f"http://127.0.0.1:{oauth_port}/.well-known/openid-configuration"
    }

    with gifnoc.overlay(oauth_overrides):
        app = FastAPI()
        app.client = client
        app.include_router(router)
        # The /dash router shares the same OAuth gate (Depends(requestor)); mount
        # it here so test_metrics can reuse app.client(email) for the three roles.
        app.include_router(metrics_router)
        app.dependency_overrides[session_dep] = _refreshed_session
        # Public report uploads (no auth gate) and the admin-only /reports
        # browse interface, exercised by test_upload_report and
        # test_reports_browser.
        app.include_router(reports_router)
        app.include_router(reports_browser_router)
        # Signature-verified (not OAuth-gated) Slack interactivity, exercised
        # by test_slack_interactivity.
        app.include_router(slack_router)
        server_config = config.server
        assert server_config is not None
        if server_config.auth is not None:
            server_config.auth.install(app)

        yield app


class ModifiedTestClient(TestClient):
    def __init__(self, app, oauth_mock):
        self.normal = httpx2.Client()
        self.oauth_mock = oauth_mock
        self.token = None
        super().__init__(app, follow_redirects=False)

    def get_token(self, email: str):
        self.oauth_mock.set_email(email)
        response = self.get("/token")
        assert response.status_code == 200
        return response.json()["refresh_token"]

    def set_email(self, email: str):
        self.token = self.get_token(email)
        self.headers["Authorization"] = f"Bearer {self.token}"

    def request(self, method: str, url: httpx2.URL | str, **kwargs):
        url = httpx2.URL(url)
        if url.scheme:
            result = self.normal.request(method, url, **kwargs)
        else:
            result = super().request(method, url, **kwargs)

        # If the result is a redirect, follow once
        if hasattr(result, "is_redirect") and result.is_redirect:
            location = result.headers.get("location")
            if location.startswith("http://testserver"):
                location = location[len("http://testserver") :]
            if location:
                # Should follow with the same method according to RFC for 303 (should convert POST to GET) and for 302/301 often treated as GET.
                # But we will re-request with GET as most clients do for non-307 (if method != 'GET')
                if result.status_code in (301, 302, 303):
                    return self.request("GET", location, **kwargs)
                else:
                    return self.request(method, location, **kwargs)
        return result

    def expect(self, response, expected=None):
        if expected is None:
            return response
        if response.status_code != expected:
            raise AssertionError(
                f"Expected status {expected}, got {response.status_code}: {response.text}"
            )
        return response

    def get(self, *args, expect_status=None, **kwargs):
        response = super().get(*args, **kwargs)
        return self.expect(response, expect_status)

    def post(self, *args, expect_status=None, **kwargs):
        response = super().post(*args, **kwargs)
        return self.expect(response, expect_status)

    def delete(self, *args, expect_status=None, **kwargs):
        response = super().delete(*args, **kwargs)
        return self.expect(response, expect_status)


@pytest.fixture
def client(app, oauth_mock):
    """Create a test client for the FastAPI app."""
    mc = ModifiedTestClient(app, oauth_mock)
    mc.set_email("admin@admin.admin")
    return mc


@pytest.fixture
def sarc_client(app, oauth_mock):
    """Returns a SarcClient backed by the FastAPI TestClient."""
    mc = ModifiedTestClient(app, oauth_mock)
    mc.set_email("admin@admin.admin")
    return SarcClient(base_url="/v0", session=mc, token=mc.token)
