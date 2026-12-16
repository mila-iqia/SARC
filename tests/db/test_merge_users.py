"""Merging a duplicate user into the user that survives (`sarc.db.users`)."""

import logging
from datetime import UTC, datetime

import pytest
from sqlmodel import select

from sarc.db.job import SlurmJobDB
from sarc.db.user_periods import UserPeriods
from sarc.db.users import (
    DateMatchError,
    MemberTypeDB,
    SupervisorsHelper,
    UserDB,
    get_users,
    merge_users,
)
from tests.db.factory import UserFactory


def dt(year: int, month: int = 1, day: int = 1) -> datetime:
    return datetime(year, month, day, tzinfo=UTC)


def make_user(sess, **kwargs) -> UserDB:
    """A user with its tracked fields filled in, as the user scraping does."""
    user = UserFactory().add_user(**kwargs)
    sess.add(user)
    sess.flush()
    user._finalize()
    sess.commit()
    return user


@pytest.fixture
def alice_and_her_duplicate(read_write_db):
    """Two user records for the same person: the master's student, and the PhD
    record a second source knows her by."""
    sess = read_write_db
    alice = make_user(
        sess,
        display_name="Alice Arbour",
        email="alice@example.com",
        # "mymila" disagrees between the two records, "drac" is new.
        match_ids={"mila_ldap": "alicea@mila.quebec", "mymila": "911"},
        member_type=[("master", dt(2020), dt(2024))],
        accounts=[("mila", "alicea", dt(2020), dt(2024))],
    )
    duplicate = make_user(
        sess,
        display_name="Alice B. Arbour",
        email="alice.b@example.com",
        match_ids={"mymila": "922", "drac": "aliceb"},
        member_type=[("phd", dt(2024), dt(2026))],
        accounts=[
            ("mila", "aliceb", dt(2024), None),
            ("drac", "aliceb", dt(2024), None),
        ],
    )
    return sess, alice, duplicate


def test_merge_users_moves_the_duplicate_into_the_surviving_one(
    alice_and_her_duplicate, caplog
):
    sess, alice, duplicate = alice_and_her_duplicate
    alice_id, duplicate_id = alice.id, duplicate.id

    # Someone supervised by the duplicate, and a job and a period of her own.
    student = make_user(sess, display_name="Some Student", email="student@example.com")
    student.supervisors.insert([duplicate_id], start=dt(2024))
    job = sess.exec(select(SlurmJobDB)).first()
    job.sarc_user_id = duplicate_id
    sess.add(
        UserPeriods(
            user_id=duplicate_id,
            cluster_id=job.cluster_id,
            start_date=dt(2024),
            end_date=dt(2025),
            sm_occ_mean=0.5,
            rgu_hours=1.0,
            unused_rguh=0.2,
            isunderuser=False,
            flagged=False,
            elevated=False,
        )
    )
    sess.commit()

    with caplog.at_level(logging.WARNING, logger="sarc.db.users"):
        merge_users(sess, alice, duplicate)
    sess.commit()
    sess.expire_all()

    # The merged user is gone, the surviving one is the one to look her up by.
    assert sess.get(UserDB, duplicate_id) is None
    assert UserDB.by_email(sess, "alice@example.com").id == alice_id
    assert UserDB.by_email(sess, "alice.b@example.com") is None
    # The name that wins is the surviving user's, with a warning that they differ.
    assert sess.get(UserDB, alice_id).display_name == "Alice Arbour"
    assert "display_name differs" in caplog.text

    # Both member type periods, from both records.
    assert sorted(
        (m.member_type.value, m.valid.lower.year)
        for m in sess.exec(
            select(MemberTypeDB).where(MemberTypeDB.user_id == alice_id)
        ).all()
    ) == [("master", 2020), ("phd", 2024)]

    # Credentials from the duplicate, in both of her domains.
    assert alice.associated_accounts["mila"].get_value(dt(2025)) == "aliceb"
    assert alice.associated_accounts["drac"].get_value(dt(2025)) == "aliceb"
    assert alice.associated_accounts["mila"].get_value(dt(2022)) == "alicea"

    # Matching ids: the surviving one keeps its own, and takes the new domain.
    assert alice.matching_ids == {
        "mila_ldap": "alicea@mila.quebec",
        "mymila": "911",
        "drac": "aliceb",
    }
    assert "but db_user2 has 922" in caplog.text

    # What pointed at the duplicate now points at the surviving user.
    assert student.supervisors.get_value(dt(2025)) == [alice_id]
    assert sess.get(SlurmJobDB, job.id).sarc_user_id == alice_id
    assert (
        sess.exec(select(UserPeriods).where(UserPeriods.user_id == duplicate_id)).all()
        == []
    )


def test_merge_users_of_two_users_with_nothing_to_merge(read_write_db):
    """The minimal case: nothing to move, the duplicate is just dropped."""
    sess = read_write_db
    kept = make_user(sess, display_name="Kept", email="kept@example.com")
    dropped = make_user(sess, display_name="Kept", email="dropped@example.com")
    dropped_id = dropped.id

    merge_users(sess, kept, dropped)
    sess.commit()

    assert sess.get(UserDB, dropped_id) is None
    # Nothing was recorded on either side, so nothing was merged either.
    with pytest.raises(DateMatchError):
        kept.member_type.get_value()
    assert list(kept.associated_accounts.items()) == []
    assert kept.matching_ids == {}


def test_supervisors_helpers_are_equal_by_position_and_supervisor():
    one = SupervisorsHelper(pos=1, supervisor=7)

    assert one == SupervisorsHelper(pos=1, supervisor=7)
    assert one != SupervisorsHelper(pos=2, supervisor=7)
    assert one != SupervisorsHelper(pos=1, supervisor=8)
    assert one != "not a supervisor at all"
    # Which is what lets a supervisor list be compared and deduplicated.
    assert len({one, SupervisorsHelper(pos=1, supervisor=7)}) == 1


def test_tracked_fields_are_read_back_through_their_accessors(empty_read_write_db):
    sess = empty_read_write_db
    supervisor = make_user(sess, display_name="Prof", email="prof@example.com")
    student = make_user(
        sess,
        display_name="Student",
        email="student@example.com",
        accounts=[("mila", "student", dt(2024), None)],
    )
    student.supervisors.insert([supervisor.id], start=dt(2024))
    sess.commit()

    assert student.supervisors.get_value(dt(2025)) == [supervisor.id]
    # Before her first supervisor, there is no value to find at all.
    with pytest.raises(DateMatchError):
        student.supervisors.get_value(dt(2023))
    assert student.supervisors.values_in_range(None, None) == [[supervisor.id]]

    assert "mila" in student.associated_accounts
    assert "drac" not in student.associated_accounts

    assert {u.email for u in get_users(sess)} == {
        "prof@example.com",
        "student@example.com",
    }
