"""The `sarc fetch users` and `sarc parse users` commands."""

from datetime import UTC, datetime

import gifnoc
from sqlmodel import Session, select

from sarc.cache import Cache
from sarc.cli.fetch.users import FetchUsers
from sarc.cli.parse.users import ParseUsers
from sarc.db.runstate import get_parsed_date
from sarc.db.users import UserDB
from sarc.scraping.users import _builtin_scrapers, fetch_users
from tests.unittests.core.test_users_scraping import MockUserScraper

_SCRAPER_CONFIG = {"api_url": "https://users.example.com", "api_key": "secret"}


def test_fetch_users_reads_the_configured_scrapers(monkeypatch, enabled_cache):
    """`fetch users` is driven by the `users.scrapers` config section."""
    monkeypatch.setitem(_builtin_scrapers, "test_scraper", MockUserScraper("test"))

    with gifnoc.overlay(
        {"sarc.users": {"scrapers": {"test_scraper": _SCRAPER_CONFIG}}}
    ):
        assert FetchUsers().execute() == 0

    entries = list(Cache("users").read_from(datetime(2000, 1, 1, tzinfo=UTC)))
    assert len(entries) == 1
    assert [key for key, _ in entries[0].items()] == ["test_scraper"]


def _seed_cache() -> None:
    """One users cache entry, as `fetch users` would have written it."""
    fetch_users([("test_scraper", _SCRAPER_CONFIG)])


def _user_count(sess: Session) -> int:
    return len(sess.exec(select(UserDB)).all())


def test_parse_users_from_scratch_then_incrementally(
    monkeypatch, enabled_cache, empty_read_write_db
):
    """No `--since`: the first run starts at the oldest cached year, the next
    ones at the parsed date the first run recorded."""
    monkeypatch.setitem(_builtin_scrapers, "test_scraper", MockUserScraper("test"))
    sess = empty_read_write_db
    _seed_cache()
    assert get_parsed_date(sess, "users") is None

    assert ParseUsers().execute() == 0

    assert _user_count(sess) == 3
    parsed_date = get_parsed_date(sess, "users")
    assert parsed_date is not None

    # Second run: starts from the recorded date, finds the same users, and
    # updates them instead of inserting them again.
    assert ParseUsers().execute() == 0
    assert _user_count(sess) == 3
    assert get_parsed_date(sess, "users") >= parsed_date


def test_parse_users_with_since_and_without_recording(
    monkeypatch, enabled_cache, empty_read_write_db
):
    monkeypatch.setitem(_builtin_scrapers, "test_scraper", MockUserScraper("test"))
    sess = empty_read_write_db
    _seed_cache()

    # A naive date is read in the local timezone, then converted to UTC.
    assert ParseUsers(since="2020-01-01T00:00:00").execute() == 0
    assert _user_count(sess) == 3
    recorded = get_parsed_date(sess, "users")
    assert recorded is not None

    # --no-update-parsed-date replays without recording anything new.
    assert ParseUsers(since="2020-01-01", update_parsed_date=False).execute() == 0
    assert _user_count(sess) == 3
    assert get_parsed_date(sess, "users") == recorded


def test_parse_users_on_an_empty_cache(enabled_cache, empty_read_write_db):
    sess = empty_read_write_db

    assert ParseUsers().execute() == 0
    assert _user_count(sess) == 0
    assert get_parsed_date(sess, "users") is None
