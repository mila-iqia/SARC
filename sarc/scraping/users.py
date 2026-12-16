import logging
import os
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from importlib.metadata import entry_points
from typing import Any, Callable, Protocol, Type, overload

from pydantic import BaseModel, Field, field_serializer, model_validator
from serieux import IncludeFile, Serieux, WorkingDirectory
from serieux.features.encrypt import EncryptionKey
from sqlmodel import Session, and_, or_, select

from sarc.cache import Cache, CacheEntry
from sarc.config import config_path
from sarc.db.users import MatchingID, MemberType, UserDB, merge_users
from sarc.db.users import ValidField as ValidFieldDB
from sarc.patch import declare_patch
from sarc.traces import trace_decorator, using_trace
from sarc.validators import ValidField

deserialize = (Serieux + IncludeFile)().deserialize  # type: ignore[operator]

logger = logging.getLogger(__name__)


class Credentials(ValidField[str]):
    pass


class MatchID(BaseModel):
    name: str
    mid: str

    def __hash__(self) -> int:
        return hash((self.name, self.mid))

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, MatchID)
            and self.name == other.name
            and self.mid == other.mid
        )


class IdentityValue(BaseModel):
    """One identity field (name or email) tagged with the authority of its source.

    ``authoritative`` is filled by sources holding the reference identity (the
    MyMila names, the LDAP and MyMila emails) and may replace what the
    database holds. ``suggested`` is filled by sources that only mirror
    identities from elsewhere (the DRAC member list, with personal emails and
    differently spelled names, the allocation member lists, the LDAP display
    name whose spelling differs from the other sources): it may only fill in a
    value nobody provided. Without this distinction, parsing an entry holding
    only such a source overwrites the reference values, which the next full
    entry sets back, and each change rewrites the user's rows in job_series.
    The two kinds survive plugin merges side by side, so authority travels
    with the values themselves and not with the matching_id that wins the
    merge (which follows the plugin order in the config, not authority).
    """

    authoritative: str | None = None
    suggested: str | None = None

    # Built-in scrapers spell out the authority of their values by building
    # IdentityValue; plain strings (or None for unknown) are still accepted,
    # so external plugins written before this field existed keep working and
    # count as reference sources.
    @model_validator(mode="before")
    @classmethod
    def _plain_string_is_authoritative(cls, data: Any) -> Any:
        if data is None or isinstance(data, str):
            return {"authoritative": data}
        return data


# Any value set to None is considered to mean "unknown"
class UserMatch(BaseModel):
    display_name: IdentityValue = Field(default_factory=IdentityValue)
    email: IdentityValue = Field(default_factory=IdentityValue)
    sort_main: int = 0
    sort_sub: int

    matching_id: MatchID
    # If the plugin gets an id that works with another plugin, it can be stored here.
    known_matches: set[MatchID] = Field(default_factory=set)

    member_type: ValidField[MemberType] = Field(default_factory=ValidField[MemberType])
    # this is per domain, not per cluster
    associated_accounts: dict[str, Credentials] = Field(default_factory=dict)

    # The strings must be matching_ids from the plugin
    supervisors: ValidField[list[MatchID]] = Field(
        default_factory=ValidField[list[MatchID]]
    )

    # This is not really required for serialization, but it makes the order or
    # known_matches random if not present and complicates testing. If it becomes
    # a problem outside of tests we can find another solution.
    @field_serializer("known_matches", when_used="json")
    def _serialize_deterministic(self, value: set[MatchID]):
        return sorted(value, key=lambda m: (m.name, m.mid))


# plugins are run in the order they are defined in the config file and the first plugin to define a value wins.
class UserScraper[T](Protocol):
    config_type: Type[T]

    def validate_config(self, config_data: Any) -> T:
        return deserialize(
            self.config_type,
            config_data,
            WorkingDirectory(config_path)
            + EncryptionKey(os.environ.get("SERIEUX_PASSWORD", None)),
        )

    def get_user_data(self, config: T) -> bytes: ...  # pragma: nocover

    def parse_user_data(
        self, data: bytes, cache_time: datetime
    ) -> Iterable[UserMatch]: ...  # pragma: nocover


_builtin_scrapers: dict[str, UserScraper] = dict()
_user_scrapers = entry_points(group="sarc.user_scraper")


def get_user_scraper(name: str) -> UserScraper:
    """Raises KeyError if the name is not found"""
    import sarc.users  # noqa: F401

    try:
        return _builtin_scrapers[name]
    except KeyError:
        pass
    val = _user_scrapers[name]
    return val.load()()


@trace_decorator()
def update_user_match(*, value: UserMatch, update: UserMatch) -> None:
    """
    Fills in any missing information in value with the data in update.
    """
    # Merge the two identity kinds independently: a suggested value never
    # fills in nor hides an authoritative one, and the other way around.
    if value.display_name.authoritative is None:
        value.display_name.authoritative = update.display_name.authoritative
    if value.display_name.suggested is None:
        value.display_name.suggested = update.display_name.suggested

    if value.email.authoritative is None:
        value.email.authoritative = update.email.authoritative
    if value.email.suggested is None:
        value.email.suggested = update.email.suggested

    name_dict = {mid.name: mid for mid in value.known_matches}

    # Add the matching ids of the new usermatch to make sure that we have all
    # the ids that this user is known under.
    assert (
        name_dict.get(update.matching_id.name, update.matching_id) == update.matching_id
    )
    value.known_matches.add(update.matching_id)
    for mid in update.known_matches:
        assert name_dict.get(mid.name, mid) == mid, f"{name_dict}: {mid}"
        value.known_matches.add(mid)

    value.member_type.merge_with(update.member_type, truncate=True)

    for domain, credentials in update.associated_accounts.items():
        if domain not in value.associated_accounts:
            value.associated_accounts[domain] = credentials
        else:
            value.associated_accounts[domain].merge_with(credentials, truncate=True)

    value.supervisors.merge_with(update.supervisors, truncate=True)


@trace_decorator()
def fetch_users(scrapers: list[tuple[str, Any]]) -> None:
    """Fetch user data and place the results in cache.

    This method should never raise any exceptions, but will instead log all
    execution errors.

    The goal is to make sure that all scrapers have a chance to run and that
    temporary or permanent errors will not discard any previously retrieved
    data.
    """
    cache = Cache(subdirectory="users")
    with cache.create_entry(datetime.now(UTC)) as ce:
        for scraper_name, config_data in scrapers:
            try:
                scraper = get_user_scraper(scraper_name)
            except Exception as e:
                logger.error(
                    "Could not fetch user scraper: %s", scraper_name, exc_info=e
                )
                continue
            try:
                config = scraper.validate_config(config_data)
            except Exception as e:
                logger.error(
                    "Error parsing config for scraper: %s", scraper_name, exc_info=e
                )
                continue
            try:
                ce.add_value(key=scraper_name, value=scraper.get_user_data(config))
            except Exception as e:
                logger.error(
                    "Error fetching data for scraper: %s", scraper_name, exc_info=e
                )


@declare_patch
def patch_usermatch(um: UserMatch) -> None:
    pass


@trace_decorator()
def parse_ce(ce: CacheEntry) -> Iterable[UserMatch]:
    # UserMatches, referenced by matching id
    user_refs: dict[MatchID, UserMatch] = {}
    # Used for getting results precedence.
    scraper_names = [it[0] for it in ce.items()]
    for item in ce.items():
        try:
            scraper = get_user_scraper(item[0])
        except KeyError as e:
            if item[0] == "drac_role":
                continue
            raise ValueError("Invalid user scraper") from e
        for userm in scraper.parse_user_data(item[1], ce.entry_datetime):
            userm.sort_main = scraper_names.index(item[0])
            # First, get all the userm that match with this one.
            prev_userms: list[UserMatch] = [userm]
            prev = user_refs.get(userm.matching_id, None)
            if prev is not None:
                prev_userms.append(prev)
            for mid in userm.known_matches:
                prev = user_refs.get(mid, None)
                if prev is not None:
                    prev_userms.append(prev)
            # Second, sort according to plugin rank
            matching_userms = sorted(
                prev_userms, key=lambda um: (um.sort_main, um.sort_sub)
            )
            # Third, merge everything into the oldest entry
            oldest_userm = matching_userms.pop(0)
            for newer_userm in matching_userms:
                update_user_match(value=oldest_userm, update=newer_userm)
            # Finally, update all references to point to the new merged UserMatch
            user_refs[oldest_userm.matching_id] = oldest_userm
            for mid in oldest_userm.known_matches:
                user_refs[mid] = oldest_userm

    def _get_refs(um: UserMatch) -> set[MatchID]:
        res = set[MatchID]()
        for tag in um.supervisors.values:
            res.update(tag.value)
        return res

    # Filter for "primary" UserMatches (those whose reference name match the
    # original plugin name).
    refs = {k: _get_refs(v) for k, v in user_refs.items() if v.matching_id == k}

    # Here we do a topological sort of the usermatches to ensure that the
    # supervisors are yielded first and make it to the database before their
    # students.
    while len(refs) != 0:
        roots = set()
        for k, v in refs.items():
            if len(v) == 0:
                um = user_refs[k]
                patch_usermatch(um)
                yield um
                roots.add(k)
        refs = {k: v - roots for k, v in refs.items() if k not in roots}
        if len(roots) == 0:
            for k in refs:
                um = user_refs[k]
                patch_usermatch(um)
                yield um
            break


@trace_decorator()
def lookup_match_id(sess: Session, match_id: MatchID) -> Sequence[UserDB]:
    return sess.exec(
        select(UserDB)
        .join(MatchingID)
        .where(
            MatchingID.plugin_name == match_id.name, MatchingID.match_id == match_id.mid
        )
    ).all()


@trace_decorator()
def update_user(sess: Session, user: UserMatch) -> None:
    matches = user.known_matches.union((user.matching_id,))
    clauses = [
        and_(
            MatchingID.plugin_name == match_id.name, MatchingID.match_id == match_id.mid
        )
        for match_id in matches
    ]
    results = sess.exec(
        select(MatchingID.user_id).where(or_(*clauses)).distinct()
    ).all()
    if len(results) == 0:
        insert_new(sess, user)
    else:
        db_user = sess.get(UserDB, results[0])
        assert db_user is not None
        for user_id in results[1:]:
            db_extra = sess.get(UserDB, user_id)
            assert db_extra is not None
            merge_users(sess, db_user, db_extra)
        sess.flush()

        # An authoritative name/email (from a reference source) replaces what
        # the DB holds; a suggested one (from a source that only mirrors
        # identities) only fills in what is still missing. The decision is
        # made on the values themselves, not on which matching_id won the
        # merge: the winning source follows the plugin order in the config,
        # not authority.
        if user.display_name.authoritative is not None:
            db_user.display_name = user.display_name.authoritative
        elif user.display_name.suggested is not None and not db_user.display_name:
            db_user.display_name = user.display_name.suggested
        if user.email.authoritative is not None:
            db_user.email = user.email.authoritative
        elif user.email.suggested is not None and not db_user.email:
            db_user.email = user.email.suggested
        for mid in user.known_matches.union((user.matching_id,)):
            if mid.name not in db_user.matching_ids:
                db_user.matching_ids[mid.name] = mid.mid
            elif db_user.matching_ids[mid.name] != mid.mid:
                logger.error(
                    "User %s has matching id (%s:%s) but update has (%s:%s), using update",
                    db_user.id,
                    mid.name,
                    db_user.matching_ids[mid.name],
                    mid.name,
                    mid.mid,
                )
                db_user.matching_ids[mid.name] = mid.mid
        with using_trace("update", "user_db"):
            update_user_db(sess, user, db_user)


@overload
def valid_merge[T](
    valid: ValidField[T],
    db_valid: ValidFieldDB[T],
    *,
    map: None = None,
    truncate: bool = False,
) -> None: ...


@overload
def valid_merge[T, U](
    valid: ValidField[T],
    db_valid: ValidFieldDB[U],
    *,
    map: Callable[[T], U],
    truncate: bool = False,
) -> None: ...


@trace_decorator()
def valid_merge[T, U](
    valid: ValidField[T],
    db_valid: ValidFieldDB[U],
    *,
    map: Callable[[T], U] | None = None,
    truncate: bool = False,
) -> None:
    if map is None:

        def mapf(v: T) -> U:
            return v  # ty:ignore[invalid-explicit-return]

        map = mapf

    for tag in valid.values:
        db_valid.insert(
            map(tag.value), tag.valid.lower, tag.valid.upper, truncate=truncate
        )


def _principal_first(supervisor_ids: list[int]) -> list[int]:
    """Keep the principal supervisor first and sort the co-supervisors by id.

    The sort makes the stored list independent of the order in which a source
    gives the co-supervisors.
    """
    return supervisor_ids[:1] + sorted(supervisor_ids[1:])


@trace_decorator()
def update_user_db(sess: Session, user: UserMatch, db_user: UserDB) -> None:
    # truncate=True because the scraped data is a re-report of the current
    # state, not new history: when a source changes a value in place (e.g. a
    # MyMila master's nomination becomes a PhD with the same start date and a
    # later end date), the incoming range overlaps the previously stored
    # different value. Instead of failing, keep the stored history and insert
    # only the range it does not cover, like update_user_match does within a
    # single cache entry.
    for domain, creds in user.associated_accounts.items():
        valid_merge(creds, db_user.associated_accounts[domain], truncate=True)
    valid_merge(user.member_type, db_user.member_type, truncate=True)

    def map_super(match_id: MatchID) -> int:
        res = lookup_match_id(sess, match_id)
        if len(res) == 0:
            raise ValueError(f"Supervisor {match_id} not found in database")
        else:
            if len(res) > 1:
                logger.error(
                    "Multiple matching users in DB for match id (%s), selecting the first one",
                    match_id,
                )
            assert res[0].id is not None
            return res[0].id

    valid_merge(
        user.supervisors,
        db_user.supervisors,
        map=lambda v: _principal_first([map_super(m) for m in v]),
        truncate=True,
    )  # ty:ignore[no-matching-overload]


@trace_decorator()
def insert_new(sess: Session, user: UserMatch) -> None:
    # Prefer the reference name/email; a source that only mirrors identities
    # can still seed a user nobody else knows, the reference sources will set
    # the values straight on their next pass.
    display_name = user.display_name.authoritative
    if display_name is None:
        display_name = user.display_name.suggested
    if display_name is None:
        logger.error("Attempting to add a new user with missing attributes: %s", user)
        return
    # Some sources do not know the email: it may be filled later by another one.
    email = user.email.authoritative
    if email is None:
        email = user.email.suggested or ""
    db_user = UserDB(display_name=display_name, email=email)
    sess.add(db_user)
    sess.flush()
    for match_id in user.known_matches:
        db_user.matching_ids[match_id.name] = match_id.mid
    db_user.matching_ids[user.matching_id.name] = user.matching_id.mid
    update_user_db(sess, user, db_user)
