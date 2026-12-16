"""The LDAP query behind the mila_ldap scraper, with the connection mocked."""

import json
import ssl
from unittest.mock import MagicMock

import pytest
from ldap3 import ALL_ATTRIBUTES, SUBTREE

from sarc.config import PrivateKeyInfo
from sarc.users import mila_ldap
from sarc.users.mila_ldap import _query_ldap

_ATTRIBUTES = [
    {"mail": ["alice@mila.quebec"], "posixUid": ["alice"], "displayName": ["Alice"]},
    {"mail": ["bob@mila.quebec"], "posixUid": ["bob"], "displayName": ["Bob"]},
]


class FakeEntry:
    """What ldap3 hands back: a DN we throw away and the attributes we keep."""

    def __init__(self, attributes: dict[str, list[str]]):
        self._attributes = attributes

    def entry_to_json(self) -> str:
        return json.dumps(
            {"dn": "cn=x,dc=mila,dc=quebec", "attributes": self._attributes}
        )


class FakeConnection:
    """Records what we would have asked the LDAP server for."""

    instances: list["FakeConnection"] = []

    def __init__(self, server, *args, **kwargs):
        self.server = server
        self.opened = 0
        self.searches = []
        self.entries = [FakeEntry(a) for a in _ATTRIBUTES]
        FakeConnection.instances.append(self)

    def open(self):
        self.opened += 1

    def search(self, *args, **kwargs):
        self.searches.append((args, kwargs))


@pytest.fixture
def fake_ldap(monkeypatch):
    FakeConnection.instances = []
    monkeypatch.setattr(mila_ldap, "Connection", FakeConnection)
    monkeypatch.setattr(mila_ldap, "Server", MagicMock(return_value="fake-server"))
    monkeypatch.setattr(mila_ldap, "Tls", MagicMock(return_value="fake-tls"))
    return mila_ldap


@pytest.fixture
def credentials(tmp_path):
    private_key = tmp_path / "client.key"
    private_key.write_text("pretend private key")
    certificate = tmp_path / "client.crt"
    certificate.write_text("pretend certificate")
    return PrivateKeyInfo(file=private_key, password="key-pass"), certificate


def test_query_ldap_returns_the_entry_attributes(fake_ldap, credentials):
    private_key, certificate = credentials

    attributes = _query_ldap(private_key, certificate, "ldaps://ldap.mila.quebec:636")

    assert attributes == _ATTRIBUTES
    (conn,) = FakeConnection.instances
    assert conn.opened == 1
    assert conn.server == "fake-server"
    ((args, kwargs),) = conn.searches
    assert args == ("dc=mila,dc=quebec", "(objectClass=inetOrgPerson)")
    assert kwargs == {"search_scope": SUBTREE, "attributes": ALL_ATTRIBUTES}


def test_query_ldap_uses_mtls(fake_ldap, credentials):
    private_key, certificate = credentials

    _query_ldap(private_key, certificate, "ldaps://ldap.mila.quebec:636")

    fake_ldap.Tls.assert_called_once_with(
        local_private_key_file=private_key.file,
        local_private_key_password="key-pass",
        local_certificate_file=certificate,
        validate=ssl.CERT_REQUIRED,
        version=ssl.PROTOCOL_TLSv1_2,
    )
    fake_ldap.Server.assert_called_once_with(
        "ldaps://ldap.mila.quebec:636", use_ssl=True, tls="fake-tls"
    )


def test_query_ldap_needs_the_client_key(tmp_path, fake_ldap, credentials):
    private_key, certificate = credentials
    missing = PrivateKeyInfo(file=tmp_path / "gone.key", password="")

    with pytest.raises(AssertionError, match=r"Missing local_private_key_file"):
        _query_ldap(missing, certificate, "ldaps://ldap.mila.quebec:636")


def test_query_ldap_needs_the_client_certificate(fake_ldap, credentials, tmp_path):
    private_key, _ = credentials

    with pytest.raises(AssertionError, match="Missing local_certificate_file"):
        _query_ldap(private_key, tmp_path / "gone.crt", "ldaps://ldap.mila.quebec:636")
