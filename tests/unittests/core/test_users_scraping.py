"""Tests for the user scraping plugin system."""

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.metadata import EntryPoint, EntryPoints
from typing import Any
from unittest.mock import patch

import pytest
from sqlmodel import select

from sarc.cache import Cache
from sarc.db.users import MatchingID, MemberTypeDB, SupervisorsDB, UserDB
from sarc.models.user import MemberType
from sarc.scraping.users import (
    Credentials,
    IdentityValue,
    MatchID,
    UserMatch,
    UserScraper,
    _builtin_scrapers,
    _principal_first,
    fetch_users,
    get_user_scraper,
    parse_ce,
    update_user,
    update_user_match,
)

one_hour = timedelta(hours=1)


class UserPluginTester:
    plugin: UserScraper
    raw_config: Any = None
    parsed_config: Any = {}

    def test_config_validation(self):
        conf = self.plugin.validate_config(self.raw_config)
        assert isinstance(conf, self.plugin.config_type)
        assert conf == self.parsed_config

    def test_fetch_data(self):
        raise NotImplementedError()

    def test_parse_data(self, raw_data, data_regression):
        raise NotImplementedError()
        # This code is what you should put in your implementation, but
        # limitations on parametrize require that the method be in your class
        # rather than this one.
        data = self.plugin.parse_user_data(self.parsed_config, raw_data)
        data_regression.check(data)


@dataclass
class MockConfig:
    api_url: str
    api_key: str


class MockUserScraper(UserScraper[MockConfig]):
    config_type = MockConfig

    def __init__(self, name="mock_plugin"):
        self.name = name

    def get_user_data(self, config: MockConfig) -> bytes:
        return config.api_url.encode()

    def parse_user_data(
        self, _data: bytes, cache_time: datetime
    ) -> Iterable[UserMatch]:
        users = []

        user1 = UserMatch(
            display_name="John Doe",
            email="john.doe@example.com",
            sort_sub=0,
            matching_id=MatchID(name=self.name, mid="user1"),
        )
        users.append(user1)

        user2 = UserMatch(
            display_name="Jane Smith",
            email=None,
            sort_sub=0,
            matching_id=MatchID(name=self.name, mid="user2"),
        )
        users.append(user2)

        user3 = UserMatch(
            display_name="Bob Wilson",
            email="bob.wilson@example.com",
            sort_sub=0,
            matching_id=MatchID(name=self.name, mid="user3"),
            known_matches={
                MatchID(name="other_plugin", mid="bob_wilson"),
                MatchID(name="another_plugin", mid="bwilson"),
            },
        )
        users.append(user3)

        return users


@dataclass
class ConfigTest:
    domain: str


class PluginTest(UserScraper[ConfigTest]):
    config_type = ConfigTest

    def validate_config(self, config_data: Any) -> ConfigTest:
        return ConfigTest(domain=config_data)

    def get_user_data(self, config: ConfigTest) -> bytes:
        return config.domain.encode("utf-8")

    def parse_user_data(self, data: bytes, cache_time: datetime) -> Iterable[UserMatch]:
        users = []
        domain = data.decode("utf-8")
        users.append(
            UserMatch(
                email=f"john@{domain}",
                matching_id=MatchID(name="test", mid="john"),
                sort_sub=0,
            )
        )
        users.append(
            UserMatch(
                email=f"jane@{domain}",
                matching_id=MatchID(name="test", mid="jane"),
                sort_sub=0,
            )
        )
        return users


@pytest.fixture
def user_plugin(monkeypatch):
    yield monkeypatch.setattr(
        "sarc.scraping.users._user_scrapers",
        EntryPoints(
            [
                EntryPoint(
                    name="test_plugin",
                    group="sarc.user_scraper",
                    value=f"{MockUserScraper.__module__}:{MockUserScraper.__name__}",
                )
            ]
        ),
    )


@pytest.fixture
def mock_scraper(monkeypatch):
    mock_scraper = MockUserScraper()
    yield monkeypatch.setitem(_builtin_scrapers, "test_scraper", mock_scraper)


def test_match_id():
    mid1 = MatchID(name="test_plugin", mid="user123")
    mid2 = MatchID(name="test_plugin", mid="user123")
    mid3 = MatchID(name="test_plugin", mid="user456")

    assert hash(mid1) == hash(mid2)
    assert mid1 == mid2
    assert hash(mid1) != hash(mid3)
    assert mid1 != mid3
    assert mid1 != "not_a_match_id"


def test_update_user_match_fill_missing_data():
    base_user = UserMatch(
        display_name=None,
        email=None,
        sort_sub=0,
        matching_id=MatchID(name="plugin1", mid="user1"),
    )

    update_user = UserMatch(
        display_name="John Doe",
        email="john@example.com",
        sort_sub=0,
        matching_id=MatchID(name="plugin2", mid="user1"),
    )

    update_user_match(value=base_user, update=update_user)

    assert base_user.display_name.authoritative == "John Doe"
    assert base_user.email.authoritative == "john@example.com"


def test_update_user_match_preserve_existing_data():
    base_user = UserMatch(
        display_name="John Doe",
        email="john@example.com",
        sort_sub=0,
        matching_id=MatchID(name="plugin1", mid="user1"),
    )

    update_user = UserMatch(
        display_name="Different Name",
        email="different@example.com",
        sort_sub=0,
        matching_id=MatchID(name="plugin2", mid="user1"),
    )

    update_user_match(value=base_user, update=update_user)

    assert base_user.display_name.authoritative == "John Doe"
    assert base_user.email.authoritative == "john@example.com"


def test_update_user_match_merge_known_matches():
    base_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin1", mid="user1"),
        known_matches={MatchID(name="plugin2", mid="user1")},
    )

    update_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin3", mid="user1"),
        known_matches={MatchID(name="plugin4", mid="user1")},
    )

    update_user_match(value=base_user, update=update_user)

    expected_matches = {
        MatchID(name="plugin2", mid="user1"),
        MatchID(name="plugin3", mid="user1"),
        MatchID(name="plugin4", mid="user1"),
    }
    assert base_user.known_matches == expected_matches


def test_update_user_match_merge_valid_fields():
    base_user = UserMatch(sort_sub=0, matching_id=MatchID(name="plugin1", mid="user1"))

    update_user = UserMatch(
        sort_sub=0, matching_id=MatchID(name="plugin2", mid="user1")
    )

    # Add some data to the update user
    update_user.member_type.insert(MemberType.PROFESSOR)

    update_user_match(value=base_user, update=update_user)

    # Check that the data was merged
    assert base_user.member_type.get_value() == MemberType.PROFESSOR


def test_get_user_scraper_builtin(mock_scraper):
    result = get_user_scraper("test_scraper")
    assert isinstance(result, MockUserScraper)


def test_get_user_scraper_plugin(user_plugin):
    result = get_user_scraper("test_plugin")
    assert isinstance(result, MockUserScraper)


def test_get_user_scraper_not_found():
    with pytest.raises(KeyError):
        get_user_scraper("non_existent_scraper")


def test_fetch_and_parse_users_single_plugin(
    mock_scraper, enabled_cache, read_write_db
):
    scrapers = [
        ("test_scraper", {"api_url": "https://api.example.com", "api_key": "secret"})
    ]

    # First, fetch the data and store it in cache
    fetch_users(scrapers)

    # Then, parse the cached data
    users = []
    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        users.extend(parse_ce(ce))

    assert len(users) == 3
    assert all(isinstance(user, UserMatch) for user in users)


def test_fetch_and_parse_users_multiple_plugins(
    monkeypatch, enabled_cache, read_write_db
):
    """Test fetching and parsing users with multiple plugins."""
    monkeypatch.setitem(_builtin_scrapers, "plugin1", MockUserScraper("plugin1"))
    monkeypatch.setitem(_builtin_scrapers, "plugin2", MockUserScraper("plugin2"))

    scrapers = [
        ("plugin1", {"api_url": "https://api1.example.com", "api_key": "secret1"}),
        ("plugin2", {"api_url": "https://api2.example.com", "api_key": "secret2"}),
    ]

    # First, fetch the data and store it in cache
    fetch_users(scrapers)

    # Then, parse the cached data
    users = []
    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        users.extend(parse_ce(ce))

    assert len(users) == 5  # 3 from plugin1 + 2 from plugin2 (user3 is merged)

    plugin1_users = [u for u in users if u.matching_id.name == "plugin1"]
    plugin2_users = [u for u in users if u.matching_id.name == "plugin2"]
    assert len(plugin1_users) == 3
    assert len(plugin2_users) == 2


def test_invalid_scraper(enabled_cache, caplog, read_write_db):
    scrapers = [("invalid_scraper", {"api_url": "https://api.example.com"})]

    fetch_users(scrapers)
    assert caplog.record_tuples[0] == (
        "sarc.scraping.users",
        logging.ERROR,
        "Could not fetch user scraper: invalid_scraper",
    )

    cache = Cache(subdirectory="users")
    with cache.create_entry(datetime(2025, 6, 2, tzinfo=UTC)) as ce:
        ce.add_value("invalid_scraper", b"")

    with pytest.raises(ValueError, match="Invalid user scraper"):
        for ce in cache.read_from(datetime(2025, 6, 1, tzinfo=UTC)):
            list(parse_ce(ce))


@patch("sarc.scraping.users.get_user_scraper")
def test_fetch_and_parse_users_user_matching(
    mock_get_scraper, enabled_cache, read_write_db
):
    """Test that users with matching IDs are properly merged."""

    # Create a mock scraper that returns users with known matches
    class MatchingMockScraper(MockUserScraper):
        def parse_user_data(
            self, data: bytes, cache_time: datetime
        ) -> Iterable[UserMatch]:
            api_url = data.decode("utf-8")
            # Return different users based on the config (which plugin)
            if "api1" in api_url:
                user1 = UserMatch(
                    display_name="John Doe",
                    email="john@example.com",
                    sort_sub=0,
                    matching_id=MatchID(name="plugin1", mid="user1"),
                    known_matches={MatchID(name="plugin2", mid="user1")},
                )
                return [user1]
            else:  # plugin2
                user2 = UserMatch(
                    display_name=None,
                    email="john@example.com",
                    sort_sub=0,
                    matching_id=MatchID(name="plugin2", mid="user1"),
                )
                return [user2]

    mock_scraper = MatchingMockScraper()
    mock_get_scraper.return_value = mock_scraper

    scrapers = [
        ("plugin1", {"api_url": "https://api1.example.com", "api_key": "secret1"}),
        ("plugin2", {"api_url": "https://api2.example.com", "api_key": "secret2"}),
    ]

    # First, fetch the data and store it in cache
    fetch_users(scrapers)

    # Then, parse the cached data
    users = []
    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        users.extend(parse_ce(ce))

    # Should have only one user after merging
    assert len(users) == 1

    # The merged user should have data from both plugins
    merged_user = users[0]
    # The first plugin should win when there's a conflict
    assert (
        merged_user.display_name.authoritative == "John Doe"
    )  # From plugin1 (first plugin wins)
    assert merged_user.email.authoritative == "john@example.com"  # From both plugins
    assert merged_user.matching_id.name == "plugin1"  # First plugin wins


def test_update_user_match_merge_credentials_new_domain():
    """Test merging credentials when the update user has a new domain."""
    base_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin1", mid="user1"),
        associated_accounts={"drac": Credentials()},
    )
    base_user.associated_accounts["drac"].insert("user1_drac")

    update_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin2", mid="user1"),
        associated_accounts={"mila": Credentials()},
    )
    update_user.associated_accounts["mila"].insert("user1_mila")

    update_user_match(value=base_user, update=update_user)

    # Should have both domains
    assert "drac" in base_user.associated_accounts
    assert "mila" in base_user.associated_accounts
    assert base_user.associated_accounts["drac"].get_value() == "user1_drac"
    assert base_user.associated_accounts["mila"].get_value() == "user1_mila"


def test_update_user_match_merge_credentials_existing_domain():
    """Test merging credentials when both users have the same domain."""
    base_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin1", mid="user1"),
        associated_accounts={"drac": Credentials()},
    )
    base_user.associated_accounts["drac"].insert("user1_drac")

    update_user = UserMatch(
        sort_sub=0,
        matching_id=MatchID(name="plugin2", mid="user1"),
        associated_accounts={"drac": Credentials()},
    )
    update_user.associated_accounts["drac"].insert("user1_drac_updated")

    update_user_match(value=base_user, update=update_user)

    assert "drac" in base_user.associated_accounts
    assert base_user.associated_accounts["drac"].get_value() == "user1_drac"


def test_fetch_and_parse_multiple_different_scrapers(
    monkeypatch, enabled_cache, read_write_db
):
    """Test fetching and parsing users with multiple different scrapers and verify merging behavior."""
    # Set up both scrapers in the builtin scrapers
    test_plugin = PluginTest()
    monkeypatch.setitem(
        _builtin_scrapers, "mock_scraper", MockUserScraper("mock_scraper")
    )
    monkeypatch.setitem(_builtin_scrapers, "test", test_plugin)

    scrapers = [
        ("mock_scraper", {"api_url": "https://api.example.com", "api_key": "secret"}),
        ("test", "example.com"),
    ]

    # First, fetch the data and store it in cache
    fetch_users(scrapers)

    # Then, parse the cached data
    users = []
    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        users.extend(parse_ce(ce))

    # MockUserScraper returns 3 users, PluginTest returns 2 users
    # Total should be 5 users (no merging expected since they have different matching IDs)
    assert len(users) == 5

    # Check that we have users from both scrapers
    mock_users = [u for u in users if u.matching_id.name == "mock_scraper"]
    test_users = [u for u in users if u.matching_id.name == "test"]

    assert len(mock_users) == 3
    assert len(test_users) == 2

    # Verify MockUserScraper users have the expected data
    mock_user_emails = {
        u.email.authoritative for u in mock_users if u.email.authoritative
    }
    expected_mock_emails = {"john.doe@example.com", "bob.wilson@example.com"}
    assert mock_user_emails == expected_mock_emails

    # Verify PluginTest users have the expected domain-based emails
    test_user_emails = {
        u.email.authoritative for u in test_users if u.email.authoritative
    }
    expected_test_emails = {"john@example.com", "jane@example.com"}
    assert test_user_emails == expected_test_emails

    # Verify that all users have the correct scraper name in their matching_id
    for user in users:
        assert user.matching_id.name in ["mock_scraper", "test"]


@pytest.mark.usefixtures("enabled_cache")
@patch("sarc.scraping.users.get_user_scraper")
def test_parse_users_supervisor_ordering_before_fix(mock_get_scraper, read_write_db):
    """Test that plugins returning users before supervisors are correctly ordered.

    This test reproduces the issue where a plugin returns user entries before
    their supervisor entry. The topological sort should ensure supervisors are
    yielded first, preventing database lookup failures and conflicts on second import.
    """

    class SupervisorOrderingMockScraper(MockUserScraper):
        def parse_user_data(
            self, data: bytes, cache_time: datetime
        ) -> Iterable[UserMatch]:
            student = UserMatch(
                display_name="Alice Student",
                email="alice@example.com",
                sort_sub=0,
                matching_id=MatchID(name="bad_order_plugin", mid="student1"),
            )
            student.supervisors.insert(
                [MatchID(name="bad_order_plugin", mid="supervisor1")],
                start=None,
                end=None,
            )

            supervisor = UserMatch(
                display_name="Bob Supervisor",
                email="bob@example.com",
                sort_sub=0,
                matching_id=MatchID(name="bad_order_plugin", mid="supervisor1"),
            )

            return [student, supervisor]

    mock_scraper = SupervisorOrderingMockScraper()
    mock_get_scraper.return_value = mock_scraper

    scrapers = [
        (
            "bad_order_plugin",
            {"api_url": "https://bad_order.example.com", "api_key": "secret"},
        )
    ]

    fetch_users(scrapers)
    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        for um in parse_ce(ce):
            update_user(read_write_db, um)

    u = UserDB.by_email(read_write_db, "alice@example.com")
    assert u is not None
    sups = u.supervisors.values_in_range(None, None)
    assert len(sups) == 1
    assert len(sups[0]) == 1

    cache = Cache("users")
    for ce in cache.read_from(datetime.now(UTC) - one_hour):
        for um in parse_ce(ce):
            update_user(read_write_db, um)

    u = UserDB.by_email(read_write_db, "alice@example.com")
    assert u is not None
    sups = u.supervisors.values_in_range(None, None)
    assert len(sups) == 1
    assert len(sups[0]) == 1


def test_member_type_promotion_replaced_in_place(read_write_db):
    """A master's nomination that becomes a PhD in the source must update the DB.

    MyMila updates a student's record in place (same Start_Date_with_MILA,
    affiliation master -> PhD, later end date), so the re-reported member type
    fully overlaps the stored one with a different value. This used to raise
    DateOverlapError, get swallowed by update_user's using_trace, and silently
    freeze the user's member type (and the supervisors merged after it).
    """
    supervisor = UserDB(display_name="Prof X", email="prof.x@example.com")
    read_write_db.add(supervisor)
    read_write_db.flush()
    read_write_db.add(
        MatchingID(user_id=supervisor.id, plugin_name="mock", match_id="promotion_sup")
    )

    student = UserDB(display_name="Alice Student", email="alice.promo@example.com")
    read_write_db.add(student)
    read_write_db.flush()
    read_write_db.add(
        MatchingID(user_id=student.id, plugin_name="mock", match_id="promotion_student")
    )

    start = datetime(2024, 2, 1, tzinfo=UTC)
    masters_end = datetime(2026, 8, 31, tzinfo=UTC)
    phd_end = datetime(2030, 8, 31, tzinfo=UTC)
    student.member_type.insert(MemberType.MASTER_RESEARCH, start, masters_end)
    student.supervisors.insert([supervisor.id], start, masters_end)
    read_write_db.flush()

    # The same student, re-reported after the master's -> PhD conversion
    um = UserMatch(
        display_name="Alice Student",
        email="alice.promo@example.com",
        sort_sub=0,
        matching_id=MatchID(name="mock", mid="promotion_student"),
    )
    um.member_type.insert(MemberType.PHD_STUDENT, start, phd_end)
    um.supervisors.insert([MatchID(name="mock", mid="promotion_sup")], start, phd_end)

    update_user(read_write_db, um)

    db_student = UserDB.by_email(read_write_db, "alice.promo@example.com")
    assert db_student is not None
    rows = read_write_db.exec(
        select(MemberTypeDB).where(MemberTypeDB.user_id == db_student.id)
    ).all()
    # The stored master's history is kept and the PhD covers the rest
    assert {(r.member_type, r.valid.lower, r.valid.upper) for r in rows} == {
        (MemberType.MASTER_RESEARCH, start, masters_end),
        (MemberType.PHD_STUDENT, masters_end, phd_end),
    }
    # The supervisors merge after the member type must have gone through too
    sups = db_student.supervisors.values_in_range(None, None)
    assert sups == [[supervisor.id]]
    sups_db = read_write_db.exec(
        select(SupervisorsDB).where(SupervisorsDB.user_id == db_student.id)
    ).all()
    assert [(s.valid.lower, s.valid.upper) for s in sups_db] == [(start, phd_end)]


def _user_with_ids(sess, display_name: str, email: str, *ids: MatchID) -> UserDB:
    user = UserDB(display_name=display_name, email=email)
    sess.add(user)
    sess.flush()
    for mid in ids:
        sess.add(MatchingID(user_id=user.id, plugin_name=mid.name, match_id=mid.mid))
    sess.flush()
    return user


def test_update_user_secondary_source_keeps_reference_identity(read_write_db):
    """A DRAC-only update must not replace the name/email of a reference source.

    Parsing a cache entry that holds only drac_member data used to overwrite
    the users' LDAP/MyMila names and emails with the DRAC ones (often personal
    emails), and each change rewrote the user's rows in job_series.
    """
    drac_id = MatchID(name="drac_member", mid="abc-123")
    user = _user_with_ids(
        read_write_db, "Alice Reference", "alice@mila.quebec", drac_id
    )

    um = UserMatch(
        display_name=IdentityValue(suggested="Alice DRAC"),
        email=IdentityValue(suggested="alice@gmail.com"),
        sort_sub=0,
        matching_id=drac_id,
    )
    update_user(read_write_db, um)
    read_write_db.flush()
    read_write_db.refresh(user)

    assert user.display_name == "Alice Reference"
    assert user.email == "alice@mila.quebec"


def test_update_user_secondary_source_fills_missing_identity(read_write_db):
    """A secondary source still fills in a name/email nobody else provided."""
    alloc_id = MatchID(name="slurm_allocation_members", mid="bob")
    user = _user_with_ids(read_write_db, "", "", alloc_id)

    um = UserMatch(
        display_name=IdentityValue(suggested="Bob Allocation"),
        email=IdentityValue(suggested="bob@example.com"),
        sort_sub=0,
        matching_id=alloc_id,
    )
    update_user(read_write_db, um)
    read_write_db.flush()
    read_write_db.refresh(user)

    assert user.display_name == "Bob Allocation"
    assert user.email == "bob@example.com"


def test_update_user_reference_source_overwrites_identity(read_write_db):
    """A reference source (any source not flagged otherwise) still updates them."""
    ldap_id = MatchID(name="mila_ldap", mid="carol@mila.quebec")
    user = _user_with_ids(read_write_db, "Carol Old", "carol.old@mila.quebec", ldap_id)

    um = UserMatch(
        display_name="Carol New",
        email="carol@mila.quebec",
        sort_sub=0,
        matching_id=ldap_id,
    )
    update_user(read_write_db, um)
    read_write_db.flush()
    read_write_db.refresh(user)

    assert user.display_name == "Carol New"
    assert user.email == "carol@mila.quebec"


def test_update_user_match_merges_identity_kinds_independently():
    """A reference value meeting a suggested one survives the merge, side by side.

    The matching_id that wins a merge follows the plugin order in the config,
    not authority: with DRAC listed first, a DRAC-headed UserMatch is the
    merge target of the LDAP one. Both identity kinds must then be kept, so
    the database can still be updated from the authoritative value.
    """
    drac_user = UserMatch(
        display_name=IdentityValue(suggested="Alice DRAC"),
        email=IdentityValue(suggested="alice@gmail.com"),
        sort_sub=0,
        matching_id=MatchID(name="drac_member", mid="abc-123"),
    )
    ldap_user = UserMatch(
        display_name="Alice Reference",
        email="alice@mila.quebec",
        sort_sub=0,
        matching_id=MatchID(name="mila_ldap", mid="alice@mila.quebec"),
    )

    update_user_match(value=drac_user, update=ldap_user)

    assert drac_user.display_name == IdentityValue(
        authoritative="Alice Reference", suggested="Alice DRAC"
    )
    assert drac_user.email == IdentityValue(
        authoritative="alice@mila.quebec", suggested="alice@gmail.com"
    )


def test_update_user_authoritative_wins_whatever_the_matching_id(read_write_db):
    """The DB takes the authoritative value even when matching_id is DRAC's.

    A DRAC-first config yields DRAC-headed merged UserMatches that carry the
    reference name/email in their authoritative subfields; authority travels
    with the values, not with the matching_id.
    """
    drac_id = MatchID(name="drac_member", mid="abc-123")
    user = _user_with_ids(read_write_db, "", "", drac_id)

    um = UserMatch(
        display_name=IdentityValue(
            authoritative="Alice Reference", suggested="Alice DRAC"
        ),
        email=IdentityValue(
            authoritative="alice@mila.quebec", suggested="alice@gmail.com"
        ),
        sort_sub=0,
        matching_id=drac_id,
    )
    update_user(read_write_db, um)
    read_write_db.flush()
    read_write_db.refresh(user)

    assert user.display_name == "Alice Reference"
    assert user.email == "alice@mila.quebec"


def test_principal_supervisor_stays_first(read_write_db):
    """MyMila lists a student's principal supervisor first, then the
    co-supervisor. The list stored for the student must keep that order."""
    co_supervisor = UserDB(display_name="Prof Co", email="prof.co@example.com")
    read_write_db.add(co_supervisor)
    read_write_db.flush()
    read_write_db.add(
        MatchingID(user_id=co_supervisor.id, plugin_name="mock", match_id="co_sup")
    )
    principal = UserDB(
        display_name="Prof Principal", email="prof.principal@example.com"
    )
    read_write_db.add(principal)
    read_write_db.flush()
    read_write_db.add(
        MatchingID(user_id=principal.id, plugin_name="mock", match_id="principal_sup")
    )
    assert co_supervisor.id is not None and principal.id is not None
    # The co-supervisor has the smaller id: a list sorted by id starts with them.
    assert co_supervisor.id < principal.id

    start = datetime(2024, 9, 1, tzinfo=UTC)
    end = datetime(2025, 9, 1, tzinfo=UTC)
    um = UserMatch(
        display_name="Bob Student",
        email="bob.student@example.com",
        sort_sub=0,
        matching_id=MatchID(name="mock", mid="student"),
    )
    um.supervisors.insert(
        [MatchID(name="mock", mid="principal_sup"), MatchID(name="mock", mid="co_sup")],
        start,
        end,
    )

    update_user(read_write_db, um)

    student = UserDB.by_email(read_write_db, "bob.student@example.com")
    assert student is not None
    assert student.supervisors.get_value(start) == [principal.id, co_supervisor.id]


def test_principal_first_sorts_only_the_co_supervisors():
    assert _principal_first([30, 20, 10]) == [30, 10, 20]
