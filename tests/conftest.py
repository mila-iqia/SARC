import json
import os
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, call
from uuid import uuid4

import gifnoc
import pytest
import sqlmodel
from alembic.config import Config
from fabric.testing.base import MockRemote
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import set_tracer_provider
from sqlalchemy import text
from sqlmodel import create_engine, select

from alembic import command
from sarc.config import config, get_db_user
from sarc.db import init_insert
from sarc.db.cluster import SlurmClusterDB
from sarc.db.job_series_day import refresh_job_series_day
from tests.db.factory import extend_clusters

_tracer_provider = TracerProvider()
_exporter = InMemorySpanExporter()
_tracer_provider.add_span_processor(SimpleSpanProcessor(_exporter))
set_tracer_provider(_tracer_provider)
del _tracer_provider

sys.path.append(os.path.join(os.path.dirname(__file__), "common"))

pytest_plugins = "fabric.testing.fixtures"

# Timeouts that ClusterConfig.ssh_run passes to paramiko's SSHClient.connect.
SSH_TIMEOUT_KWARGS = ("timeout", "banner_timeout", "auth_timeout", "channel_timeout")


@pytest.fixture
def remote():
    """Override fabric's `remote` fixture to tolerate SSH timeout kwargs.

    fabric's safety check expects `SSHClient.connect` to be called with
    exactly username, hostname and port. Strip the timeout kwargs before
    running it.
    """
    remote = MockRemote()
    yield remote
    for session in remote.sessions:
        connect = session.client.connect
        if connect.call_args is not None:
            connect.call_args = call(
                **{
                    k: v
                    for k, v in connect.call_args.kwargs.items()
                    if k not in SSH_TIMEOUT_KWARGS
                }
            )
    remote.safety()
    remote.stop()


@pytest.fixture(scope="session")
def test_config_path():
    yield Path(__file__).parent / "sarc-test.yaml"


@pytest.fixture(scope="session", autouse=True)
def base_config(test_config_path):
    with gifnoc.use(test_config_path):
        yield


@pytest.fixture(scope="session")
def base_config_with_logging():
    """To be used where config.logging is required"""
    with gifnoc.use(Path(__file__).parent / "sarc-test-with-logging.yaml"):
        yield


@pytest.fixture
def enabled_cache(tmp_path):
    with gifnoc.overlay({"sarc.cache": str(tmp_path / "sarc-tmp-test-cache")}):
        yield


@pytest.fixture
def disabled_cache():
    with gifnoc.overlay({"sarc.cache": None}):
        yield


@pytest.fixture
def tzlocal_is_mtl():
    old_tz = os.environ.get("TZ")
    os.environ["TZ"] = "America/Montreal"
    time.tzset()
    yield
    if old_tz is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = old_tz
    time.tzset()


@pytest.fixture
def test_config(request):
    with gifnoc.overlay({"sarc": getattr(request, "param", dict())}):
        yield config


@pytest.fixture
def captrace():
    """
    To get the captured traces, use the `.get_finished_traces()`
    method on the captrace object in your test method. This will
    return a list of ReadableSpan objects documented here:
    https://opentelemetry-python.readthedocs.io/en/latest/sdk/trace.html#opentelemetry.sdk.trace.ReadableSpan
    """
    _exporter.clear()
    yield _exporter
    _exporter.clear()


@pytest.fixture
def cli_main():
    from sarc.cli import main

    yield main


@pytest.fixture
def prom_custom_query_mock(monkeypatch):
    """Mock the custom_query method of PrometheusConnect to avoid any real query.
    The object `prom_custom_query_mock` may then be used to check the query strings passed
    to `custom_query` using `prom_custom_query_mock.call_args[0][0]`."""
    from prometheus_api_client import PrometheusConnect

    monkeypatch.setattr(PrometheusConnect, "custom_query", MagicMock(return_value=[]))

    yield PrometheusConnect.custom_query


@pytest.fixture
def patch_return_values(monkeypatch):
    def returner(v):
        return lambda *_, **__: v

    def patch(values):
        for k, v in values.items():
            monkeypatch.setattr(k, returner(v))

    yield patch


@pytest.fixture
def no_pkey(monkeypatch):
    """Fix to ignore problems with the pkey argument to connect()"""
    import fabric
    from fabric import Connection

    def Connection_mock(*args, connect_kwargs=None, **kwargs):
        return Connection(*args, **kwargs)

    monkeypatch.setattr(fabric, "Connection", Connection_mock)


@contextmanager
def custom_db_config(db_name, additional_overrides={}):

    assert db_name.startswith("test-db-")

    with gifnoc.overlay(
        {"sarc.db.name": db_name, "sarc.db.host": "localhost", **additional_overrides}
    ):
        assert config.db.name == db_name
        try:
            yield
        finally:
            # Entering an overlay re-deserializes the config, so this context
            # owns its own DbConfig and engine. Dispose it here (while the
            # overlay is still active) so pooled connections to this test
            # database are released now instead of lingering until GC — and
            # before the DROP DATABASE of the clone path.
            config.db.engine.dispose()


_session_db_templates = []


@dataclass
class DbConfiguration:
    base_name: str
    empty: bool = False
    has_jobs: bool = True
    job_patch: Any = None
    read_only: bool = False

    def _fill(self, db):
        from .db.factory import (
            create_diskusages,
            create_gpu_billings,
            create_jobs,
            create_users,
        )

        with db.session() as sess:
            # Clusters are populated through db_upgrade given our configuration
            clusters = sess.exec(select(SlurmClusterDB)).all()

            # Update clusters with testing data
            extend_clusters(clusters)
            sess.flush()

            billings = create_gpu_billings(clusters=clusters)
            sess.add_all(billings)

            create_diskusages(sess=sess, clusters=clusters)

            users = create_users(sess)

            for user in users:
                user._finalize()
            sess.flush()

            if self.has_jobs:
                jobs = create_jobs(
                    clusters=clusters, users=users, job_patch=self.job_patch
                )
                sess.add_all(jobs)

            sess.commit()

    @classmethod
    def executive(cls, req):
        cls._run([req])

    @staticmethod
    def _run(reqs):
        admin_engine = create_engine(
            f"postgresql+pg8000://{get_db_user()}@localhost/postgres",
            isolation_level="AUTOCOMMIT",
        )
        with admin_engine.connect() as conn:
            for req in reqs:
                conn.execute(text(req))
        admin_engine.dispose()

    def _admin_query(self, req):
        admin_engine = create_engine(
            f"postgresql+pg8000://{get_db_user()}@localhost/postgres",
            isolation_level="AUTOCOMMIT",
        )
        with admin_engine.connect() as conn:
            rows = conn.execute(text(req)).fetchall()
        admin_engine.dispose()
        return rows

    def _build_template(self, request):
        """Build a fully migrated/seeded database once per test process and
        use it as a CREATE DATABASE TEMPLATE for subsequent clones.

        Running alembic + init_insert + fill costs ~1.4s per database while
        cloning from a template costs ~0.2s. The template name embeds the
        xdist worker id so that parallel workers never clash, and it is
        dropped at session end (crash leftovers are dropped on next build).
        """
        template_name = (
            f"test-db-template-{self.base_name}-"
            f"{os.environ.get('PYTEST_XDIST_WORKER', 'main')}"
        )
        with custom_db_config(template_name):
            self.executive(f'DROP DATABASE IF EXISTS "{template_name}" WITH (FORCE)')
            self.executive(f'CREATE DATABASE "{template_name}"')
            # The grant-rights migration (fd67673fd295) targets the deploy API's
            # DB user from SARC_API_DB_USER. There is no separate API user in
            # tests: point it at the user we connect as (the template's owner,
            # which the GRANT to is a harmless no-op for).
            os.environ.setdefault("SARC_API_DB_USER", get_db_user())
            command.upgrade(Config(toml_file="pyproject.toml"), "head")
            config.db.engine.dispose()
            init_insert()
            if not self.empty:
                self._fill(config.db)
                # As the writers of job data do once done.
                refresh_job_series_day()
            # Do not leave pooled connections behind: CREATE DATABASE ...
            # TEMPLATE refuses to clone a database that has other sessions.
            config.db.engine.dispose()
        # ALTER DATABASE SET settings live in pg_db_role_setting and are NOT
        # copied by CREATE DATABASE ... TEMPLATE, so record them (e.g. the
        # timezone=UTC migration) to re-apply on every clone.
        settings = [
            row[0]
            for row in self._admin_query(
                "SELECT unnest(setconfig) FROM pg_db_role_setting "
                "WHERE setdatabase = "
                "(SELECT oid FROM pg_database WHERE datname = "
                f"'{template_name}')"
            )
        ]
        _session_db_templates.append(template_name)
        return template_name, settings

    def __call__(self, request):
        if getattr(self, "_template", None) is None:
            self._template = self._build_template(request)
        template_name, settings = self._template
        db_name = f"test-db-{self.base_name}-{uuid4().hex}"
        with custom_db_config(db_name):
            clone_statements = [
                f'CREATE DATABASE "{db_name}" TEMPLATE "{template_name}"'
            ]
            for setting in settings:
                key, _, value = setting.partition("=")
                value = value.replace("'", "''")
                clone_statements.append(
                    f'ALTER DATABASE "{db_name}" SET "{key}" = \'{value}\''
                )
            self._run(clone_statements)
            try:
                yield db_name
            finally:
                # Release pooled connections first, otherwise DROP DATABASE
                # WITH (FORCE) burns hundreds of ms terminating them.
                config.db.engine.dispose()
                self.executive(f'DROP DATABASE "{db_name}" WITH (FORCE)')

    def fixture(self):
        scope = "session" if self.read_only else "function"
        return pytest.fixture(scope=scope)(self.__call__)


empty_read_write_db_config_object = DbConfiguration("empty-rw", empty=True).fixture()

jobless_read_write_db_config_object = DbConfiguration(
    "jobless-rw", has_jobs=False
).fixture()

read_write_db_config_object = DbConfiguration("rw").fixture()

read_only_db_config_object = DbConfiguration("r", read_only=True).fixture()


@pytest.fixture
def empty_read_write_db(empty_read_write_db_config_object):
    with custom_db_config(empty_read_write_db_config_object):
        with config.db.session() as session:
            yield session


@pytest.fixture
def jobless_read_write_db(jobless_read_write_db_config_object):
    with custom_db_config(jobless_read_write_db_config_object):
        with config.db.session() as session:
            yield session


@pytest.fixture
def read_write_db(read_write_db_config_object):
    with custom_db_config(read_write_db_config_object):
        with config.db.session() as session:
            yield session


@pytest.fixture
def read_only_db(read_only_db_config_object):
    with custom_db_config(read_only_db_config_object):
        with config.db.session() as session:
            yield session


@pytest.fixture(scope="session", autouse=True)
def cleanup_db_templates():
    yield
    for name in list(_session_db_templates):
        DbConfiguration.executive(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


@pytest.fixture(autouse=True)
def dispose_test_engines(monkeypatch):
    """Dispose every engine created during a test, whatever created it.

    Entering a gifnoc overlay re-deserializes the config, so each overlay
    a test runs under (custom_db_config, the API app's OAuth overlay...)
    hands out a fresh DbConfig with its own engine, whose pool keeps its
    connections open until disposed. Left to the GC, those connections
    pile up faster than they are reclaimed and exhaust Postgres'
    max_connections under xdist ("sorry, too many clients already",
    SQLSTATE 53300). Track create_engine calls and dispose what they
    produced at the end of every test. Disposing an engine does not make
    it unusable (its pool is rebuilt on next checkout), so higher-scoped
    engines survive this too.

    Note this only tracks engines built through the sqlmodel module
    attribute (as sarc.config.engine does, importing inside the property);
    the admin engines of this module import create_engine directly and
    dispose themselves.
    """
    created = []
    real_create_engine = sqlmodel.create_engine

    def tracking_create_engine(*args, **kwargs):
        engine = real_create_engine(*args, **kwargs)
        created.append(engine)
        return engine

    monkeypatch.setattr(sqlmodel, "create_engine", tracking_create_engine)
    yield
    while created:
        created.pop().dispose()


@pytest.fixture
def results_regression(file_regression):
    def check(results, sort_by: str = "id"):
        txt = f"Found {len(results)} result(s):\n"
        for i, x in enumerate(sorted(results, key=lambda x: getattr(x, sort_by))):
            txt += f"\nResult #{i + 1}\n"
            txt += json.dumps(
                x.model_dump(mode="json", exclude={"id": True}),
                indent=4,
                sort_keys=True,
            )
        file_regression.check(txt)

    return check
