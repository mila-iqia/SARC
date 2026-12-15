"""
This is a plugin to read user data from the mila LDAP

When it comes to the LDAP entries that we get (and need to process),
they are structured as follows:

::

    {
        "attributes": {
            "apple-generateduid": [
                "AF54098F-29AE-990A-B1AC-F63F5A89B89"
            ],
            "cn": [
                "john.smith",
                "John Smith"
            ],
            "departmentNumber": [],
            "displayName": [
                "John Smith"
            ],
            "employeeNumber": [],
            "employeeType": [],
            "gecos": [
                ""
            ],
            "gidNumber": [
                "1500000001"
            ],
            "givenName": [
                "John"
            ],
            "googleUid": [
                "john.smith"
            ],
            "homeDirectory": [
                "/home/john.smith"
            ],
            "loginShell": [
                "/bin/bash"
            ],
            "mail": [
                "john.smith@mila.quebec"
            ],
            "memberOf": [],
            "objectClass": [
                "top",
                "person",
                "organizationalPerson",
                "inetOrgPerson",
                "posixAccount"
            ],
            "physicalDeliveryOfficeName": [],
            "posixUid": [
                "smithj"
            ],
            "sn": [
                "Smith"
            ],
            "suspended": [
                "false"
            ],
            "telephoneNumber": [],
            "title": [],
            "uid": [
                "john.smith"
            ],
            "uidNumber": [
                "1500000001"
            ]
        },
        "dn": "uid=john.smith,ou=IDT,ou=STAFF,ou=Users,dc=mila,dc=quebec"
    }

"""

import json
import logging
import os
import ssl
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from ldap3 import ALL_ATTRIBUTES, SUBTREE, Connection, Server, Tls
from sqlmodel import func, select

from sarc.config import PrivateKeyInfo, config
from sarc.db.users import CredentialsDB
from sarc.scraping.users import (
    Credentials,
    IdentityValue,
    MatchID,
    UserMatch,
    UserScraper,
    _builtin_scrapers,
)

logger = logging.getLogger(__name__)


@dataclass
class MilaLDAPConfig:
    service_uri: str
    private_key: PrivateKeyInfo
    certificate_file: Path


class MilaLDAPScraper(UserScraper[MilaLDAPConfig]):
    config_type = MilaLDAPConfig

    def get_user_data(self, config: MilaLDAPConfig) -> bytes:
        return json.dumps(
            _query_ldap(config.private_key, config.certificate_file, config.service_uri)
        ).encode()

    def parse_user_data(self, data: bytes, cache_time: datetime) -> Iterable[UserMatch]:
        """
        mail[0]        -> mila_email_username  (includes the "@mila.quebec")
        posixUid[0]    -> mila_cluster_username
        uidNumber[0]   -> mila_cluster_uid
        gidNumber[0]   -> mila_cluster_gid
        displayName[0] -> display_name
        suspended[0]   -> status  (as string "enabled" or "disabled")
        """
        with config.db.session() as s:
            for i, user_raw in enumerate(json.loads(data.decode())):
                creds = Credentials()
                if user_raw["suspended"][0] != "true":
                    creds.insert(user_raw["posixUid"][0], start=cache_time)
                # different behavior depending on current state in the db
                elif s.exec(
                    select(
                        select(CredentialsDB)
                        .where(
                            CredentialsDB.domain == "mila",
                            CredentialsDB.username == user_raw["posixUid"][0],
                            func.upper_inf(CredentialsDB.valid),
                        )
                        .exists()
                    )
                ).one():
                    # if the user already exists, it ends now
                    creds.insert(
                        user_raw["posixUid"][0], start=cache_time, end=cache_time
                    )
                if creds.values != []:
                    yield UserMatch(
                        display_name=IdentityValue(
                            authoritative=user_raw["displayName"][0]
                        ),
                        email=IdentityValue(authoritative=user_raw["mail"][0].lower()),
                        sort_sub=i,
                        matching_id=MatchID(
                            name="mila_ldap", mid=user_raw["mail"][0].lower()
                        ),
                        associated_accounts={"mila": creds},
                    )


_builtin_scrapers["mila_ldap"] = MilaLDAPScraper()


def _query_ldap(
    local_private_key: PrivateKeyInfo,
    local_certificate_file: Path,
    ldap_service_uri: str,
) -> list[dict[str, list[str]]]:
    """
    Since we don't always query the LDAP (i.e. omitted when --input_json_file is given),
    we'll make this a separate function.
    """

    assert os.path.exists(local_private_key.file), (
        f"Missing local_private_key_file {local_private_key.file}."
    )
    assert os.path.exists(local_certificate_file), (
        f"Missing local_certificate_file {local_certificate_file}."
    )

    # Prepare TLS Settings
    tls_conf = Tls(
        local_private_key_file=local_private_key.file,
        local_private_key_password=local_private_key.password,
        local_certificate_file=local_certificate_file,
        validate=ssl.CERT_REQUIRED,
        version=ssl.PROTOCOL_TLSv1_2,
    )
    # Connect to LDAP
    server = Server(ldap_service_uri, use_ssl=True, tls=tls_conf)
    conn = Connection(server)
    conn.open()
    # Extract all the data
    conn.search(
        "dc=mila,dc=quebec",
        "(objectClass=inetOrgPerson)",
        search_scope=SUBTREE,
        attributes=ALL_ATTRIBUTES,
    )
    # We make the decision here to return only the "attributes"
    # and leave out the "dn" field.
    return [json.loads(entry.entry_to_json())["attributes"] for entry in conn.entries]
