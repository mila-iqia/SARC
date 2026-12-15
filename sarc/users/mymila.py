"""
This is a plugin to read user data from MyMila

A MyMila entry contains the following fields:

- Affiliated_university
- Affiliation_type
- Alliance-DRAC_account
- Co-Supervisor_Membership_Type
- Co-Supervisor__MEMBER_NAME_
- Co-Supervisor__MEMBER_NUM_
- Department_affiliated
- End_date_of_academic_nomination
- End_date_of_studies
- End_date_of_visit-internship
- Faculty_affiliated
- First_Name
- GitHub_username
- Google_Scholar_profile
- Last_Name
- MILA_Email
- Membership_Type
- Mila_Number
- Preferred_First_Name
- Profile_Type
- Start_Date_with_MILA
- Start_date_of_academic_nomination
- Start_date_of_studies
- Start_date_of_visit-internship
- End_Date_with_MILA
- Status
- Supervisor_Principal_Membership_Type
- Supervisor_Principal__MEMBER_NAME_
- Supervisor_Principal__MEMBER_NUM_
- internal_id
- Co-Supervisor_CCAI_Chair_CIFAR
- Supervisor_Principal_CCAI_Chair_CIFAR
- CCAI_Chair_CIFAR
- _MEMBER_NUM_
"""

import json
import logging
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from enum import IntEnum, unique

from serieux.features.encrypt import Secret

from sarc.models.user import MemberType
from sarc.scraping.users import (
    IdentityValue,
    MatchID,
    UserMatch,
    UserScraper,
    _builtin_scrapers,
)

logger = logging.getLogger(__name__)


CCI_RE = re.compile(r"[a-z]{3}-\d{3}")
CCRI_RE = re.compile(r"[a-z]{3}-\d{3}-\d{2}")


@unique
class Headers(IntEnum):
    Affiliated_university = 0
    Affiliation_type = 1
    Alliance_DRAC_account = 2
    Co_Supervisor_Membership_Type = 3
    Co_Supervisor__MEMBER_NAME_ = 4
    Co_Supervisor__MEMBER_NUM_ = 5
    Department_affiliated = 6
    End_date_of_academic_nomination = 7
    End_date_of_studies = 8
    End_date_of_visit_internship = 9
    Faculty_affiliated = 10
    First_Name = 11
    GitHub_username = 12
    Google_Scholar_profile = 13
    Last_Name = 14
    MILA_Email = 15
    Membership_Type = 16
    Mila_Number = 17
    Preferred_First_Name = 18
    Profile_Type = 19
    Start_Date_with_MILA = 20
    Start_date_of_academic_nomination = 21
    Start_date_of_studies = 22
    Start_date_of_visit_internship = 23
    End_Date_with_MILA = 24
    Status = 25
    Supervisor_Principal_Membership_Type = 26
    Supervisor_Principal__MEMBER_NAME_ = 27
    Supervisor_Principal__MEMBER_NUM_ = 28
    internal_id = 29
    Co_Supervisor_CCAI_Chair_CIFAR = 30
    Supervisor_Principal_CCAI_Chair_CIFAR = 31
    CCAI_Chair_CIFAR = 32
    MEMBER_NUM = 33


Invalid_MEMBER_NUM = [
    2,
    3,
    109,
    129,
    529,
    533,
    539,
    547,
    558,
    1713,
    5479,
    5482,
    5484,
    9621,
    12494,
    12849,
]


@dataclass
class MyMilaConfig:
    tenant_id: str
    client_id: str
    client_secret: Secret[str]
    sql_endpoint: str
    database: str = "wh_sarc"


def _json_serial(obj: object) -> str:
    if isinstance(obj, date):
        return obj.isoformat()
    raise TypeError("Type %s not serializable" % type(obj))  # pragma: no cover


class MyMilaScraper(UserScraper[MyMilaConfig]):
    config_type = MyMilaConfig

    def get_user_data(self, config: MyMilaConfig) -> bytes:
        return json.dumps(_query_mymila(config), default=_json_serial).encode()

    def parse_user_data(self, data: bytes, cache_time: datetime) -> Iterable[UserMatch]:  # noqa: ARG002
        records, headers = json.loads(data.decode())
        headers = [h.replace("-", "_") for h in headers]
        assert headers[-1] == "_MEMBER_NUM_"
        headers[-1] = "MEMBER_NUM"
        assert headers == [h.name for h in Headers]
        num_to_email: dict[int, str] = {}
        for record in records:
            email = record[Headers.MILA_Email]
            member_num = record[Headers.MEMBER_NUM]
            if email is not None and member_num not in Invalid_MEMBER_NUM:
                num_to_email[member_num] = email.lower()
        for i, record in enumerate(records):
            if (
                record[Headers.MILA_Email] is None
                or record[Headers.MEMBER_NUM] in Invalid_MEMBER_NUM
            ):
                continue
            first_name = record[Headers.Preferred_First_Name]
            if first_name is None:
                first_name = record[Headers.First_Name]
            um = UserMatch(
                display_name=IdentityValue(
                    authoritative=f"{first_name} {record[Headers.Last_Name]}"
                ),
                email=IdentityValue(authoritative=record[Headers.MILA_Email].lower()),
                sort_sub=i,
                matching_id=MatchID(
                    name="mila_ldap", mid=record[Headers.MILA_Email].lower()
                ),
            )
            start_date = (
                datetime.combine(date.fromisoformat(d), time.min, tzinfo=UTC)
                if (d := record[Headers.Start_Date_with_MILA]) is not None
                else d
            )
            end_date = (
                datetime.combine(date.fromisoformat(d), time.min, tzinfo=UTC)
                if (d := record[Headers.End_Date_with_MILA]) is not None
                else d
            )
            member_type = None
            if record[Headers.Profile_Type] == "Professor":
                member_type = MemberType.PROFESSOR
            elif record[Headers.Profile_Type] == "Student":
                at = record[Headers.Affiliation_type]
                if at == "HQP - Master's Research":
                    member_type = MemberType.MASTER_RESEARCH
                elif at == "HQP - Professional Master's":
                    member_type = MemberType.MASTER_PRO
                elif at == "HQP - PhD":
                    member_type = MemberType.PHD_STUDENT
                elif at == "HQP - Postdoctorate":
                    member_type = MemberType.POSTDOC
                elif at == "Research Intern":
                    member_type = MemberType.INTERN
            if member_type is not None:
                um.member_type.insert(member_type, start=start_date, end=end_date)
            if member_type != MemberType.PROFESSOR:
                # Some professors are listed as supervising themselves which break our data model
                # so we just skip supervisor processing for profs.
                supervisors = []
                supervisor = record[Headers.Supervisor_Principal__MEMBER_NUM_]
                if supervisor is not None and supervisor not in Invalid_MEMBER_NUM:
                    sup_email = num_to_email.get(supervisor)
                    if sup_email is not None:
                        supervisors.append(MatchID(name="mila_ldap", mid=sup_email))
                    else:
                        logger.warning(
                            "Supervisor %s of %s not found in MyMila extract, skipping",
                            supervisor,
                            um.email,
                        )

                co_supervisor = record[Headers.Co_Supervisor__MEMBER_NUM_]
                if (
                    co_supervisor is not None
                    and co_supervisor not in Invalid_MEMBER_NUM
                ):
                    co_sup_email = num_to_email.get(co_supervisor)
                    if co_sup_email is not None:
                        supervisors.append(MatchID(name="mila_ldap", mid=co_sup_email))
                    else:
                        logger.warning(
                            "Co-supervisor %s of %s not found in MyMila extract, skipping",
                            co_supervisor,
                            um.email,
                        )
                if len(supervisors) != 0:
                    um.supervisors.insert(supervisors, start=start_date, end=end_date)
            yield um


_builtin_scrapers["mymila"] = MyMilaScraper()


def _query_mymila(cfg: MyMilaConfig) -> tuple[list, list[str]]:
    """
    Contact MyMila in order to retrieve users data,
    then return these data as MyMilaUser elements.
    """
    import mssql_python  # type: ignore[import-not-found]

    connection_string = (
        f"Server={cfg.sql_endpoint},1433;"
        f"Database={cfg.database};"
        f"Authentication=ActiveDirectoryServicePrincipal;"
        f"UID={cfg.client_id};"
        f"PWD={cfg.client_secret};"
        f"Encrypt=Yes;"
        f"TrustServerCertificate=No;"
    )

    # Retrieve MyMila data
    connection = mssql_python.connect(connection_string)
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT * FROM MyMila_Extract_Etudiants_2 WHERE Status != 'Applicant' AND Profile_Type IN ('Student', 'Professor')"
        )
        records = [tuple(row) for row in cursor.fetchall()]
        assert cursor.description is not None
        headers = [i[0] for i in cursor.description]

        return records, headers
    finally:
        connection.close()
