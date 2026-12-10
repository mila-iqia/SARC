# User scraper plugins

This document describes the plugin system behind `sarc fetch users` and
`sarc parse users`: how user data is pulled from external systems, how the
different sources are reconciled into one row per human being, and how to write
a plugin for a source SARC does not support yet.

The admin-facing counterpart, which lists the shipped plugins and their config
options, is
[user scrapers](../admin_docs/user_scrapers.md).

For the exact behaviour, always read the source: the plugin system is small and
almost everything happens in `sarc/scraping/users.py`.

## Overview

SARC must know who its users are, what cluster accounts they own, when those
accounts were valid, and who supervises whom. That information is spread over
several unrelated systems (an LDAP directory, a student/HR database, a national
allocation provider's CSV exports, …). Each of them knows a different slice of
the truth and identifies people with a different id.

The scraper system reconciles them into one `users` row per person, with
per-domain credentials and member types that are valid over date ranges.

Two properties shape the whole design:

- **Fetch and parse are separate steps, run at different times.** Fetching
  touches the outside world and can fail for reasons we do not control; parsing
  only touches data we already have. Fetch results are frozen into a cache entry
  and parsed later (typically hourly). See [db](../admin_docs/db.md) and
  [command line commands](../admin_docs/cli.md).
- **Sources are re-reports of current state, not event streams.** Every run
  restates what the source believes today. A user changing email or a master's
  student becoming a PhD shows up as a _contradiction_ with what is already
  stored, not as a new fact. Most of the merge logic exists to deal with this.

## Components at a glance

| Layer                                      | File                                                 | Key entry points                                                            |
| ------------------------------------------ | ---------------------------------------------------- | --------------------------------------------------------------------------- |
| Plugin protocol, registry, merge, DB write | `sarc/scraping/users.py`                             | `UserScraper`, `get_user_scraper`, `fetch_users`, `parse_ce`, `update_user` |
| Plugin interface data types                | `sarc/scraping/users.py`                             | `UserMatch`, `MatchID`, `Credentials`                                       |
| Time-scoped values                         | `sarc/validators.py`                                 | `ValidField`, `ValidTag`, `DateRange`                                       |
| Builtin plugins                            | `sarc/users/*.py`                                    | one `UserScraper` subclass per file                                         |
| Builtin registration                       | `sarc/users/__init__.py`                             | imports the plugin modules for their side effects                           |
| Config schema                              | `sarc/config.py`                                     | `UserScrapingConfig.scrapers`, `config_path`                                |
| Fetch/parse cache                          | `sarc/cache.py`                                      | `Cache`, `CacheEntry`                                                       |
| CLI orchestration                          | `sarc/cli/fetch/users.py`, `sarc/cli/parse/users.py` | `FetchUsers`, `ParseUsers`                                                  |
| DB model                                   | `sarc/db/users.py`                                   | `UserDB`, `MatchingID`, `CredentialsDB`, `merge_users`                      |

## Pipeline flow

```mermaid
flowchart TD
    CFG[("config: users.scrapers<br/><i>name → plugin config, in order</i>")]

    subgraph FETCH["sarc fetch users"]
        F1["get_user_scraper(name)"]
        F2["scraper.validate_config(raw)"]
        F3["scraper.get_user_data(config)"]
        F1 --> F2
        F2 --> F3
    end

    CFG --> F1
    F3 --> CACHE[("cache entry<br/><i>zip, one member per scraper,<br/>keyed by scraper name</i>")]

    subgraph PARSE["sarc parse users"]
        P1["scraper.parse_user_data(bytes, cache_time)"]
        P2["identity resolution<br/><i>merge UserMatches sharing a MatchID</i>"]
        P3["patch_usermatch hook"]
        P4["topological sort<br/><i>supervisors before students</i>"]
        P1 --> P2
        P2 --> P3
        P3 --> P4
    end

    CACHE --> P1
    P4 --> U1["update_user<br/><i>find row by any MatchID,<br/>merge rows if several match</i>"]
    U1 --> DB[("users, matchingid, credentials,<br/>member_type, supervisors")]
```

Both halves run over _all_ configured scrapers in one pass, so a single cache
entry holds one blob per scraper; parsing can then correlate them.

## The plugin interface

A plugin implements `UserScraper` (`sarc/scraping/users.py:74`), a `Protocol`
parameterised by its own config type:

```python
class UserScraper[T](Protocol):
    config_type: Type[T]

    def validate_config(self, config_data: Any) -> T: ...

    def get_user_data(self, config: T) -> bytes: ...

    def parse_user_data(
        self, data: bytes, cache_time: datetime
    ) -> Iterable[UserMatch]: ...
```

### `config_type` and `validate_config`

`config_type` is a plain dataclass holding the plugin's options. The default
`validate_config` deserialises the raw YAML node into it with serieux, using:

- `WorkingDirectory(config_path)`, so relative paths and `$include` directives
  resolve against the directory of the config file (`SARC_CONFIG`);
- `EncryptionKey(os.environ["SERIEUX_PASSWORD"])`, so any field typed
  `Secret[...]` is decrypted transparently.

This means `validate_config` gets you file embedding and secret handling for
free — declare `csv: Secret[str]` and the admin can write
`{$include: {path: members.csv, format: txt}}`. Override it only when the config
is not a mapping (see `PluginTest` in
`tests/unittests/core/test_users_scraping.py` for a plugin whose config is a
bare string).

### `get_user_data`

The fetch half. It should do all slow or unreliable work — network calls,
authentication — and return a **self-contained, serialisable snapshot** as
bytes. Whatever you return is what parse will get later, verbatim; nothing else
about the fetch is preserved. The usual shape is `json.dumps(...).encode()`.

Do not return something that only makes sense next to live credentials or a
mutable file, and do not rely on the bytes being any particular size — they are
written into a zip.

### `parse_user_data`

The parse half. It receives exactly the bytes `get_user_data` returned plus
`cache_time`, the time the cache entry was created, and yields `UserMatch`
objects.

It must be a pure function of its arguments plus the database:

- **You do not get the config.** Parse runs hours or days after fetch, possibly
  in another process with another config file. Anything you need at parse time
  must be in the bytes you cached — which is why `drac_member` caches
  `{"csv": ..., "csv_date": ...}` rather than just the CSV.
- **`cache_time` is your clock.** Never call `datetime.now()` in a plugin: it
  makes replays of old cache entries non-reproducible. Every date you derive
  from the "current state of the world" is `cache_time`.
- **Reading the DB during parse is allowed and sometimes necessary**, but keep
  it to reads (see [Closing accounts](#closing-accounts)).

## The plugin data model

### `UserMatch`

The unit a plugin yields — "what this source says about one person". Any field
left `None` means _unknown_, not _absent_; the pipeline fills gaps from other
sources.

```python
class UserMatch(BaseModel):
    display_name: str | None = None
    email: str | None = None
    sort_main: int = 0
    sort_sub: int

    matching_id: MatchID
    known_matches: set[MatchID] = Field(default_factory=set)

    member_type: ValidField[MemberType] = ...
    associated_accounts: dict[str, Credentials] = ...
    supervisors: ValidField[list[MatchID]] = ...
```

- `sort_sub` is **required**: your ordering index within your own output, used
  only as a tie-breaker. The test plugins use `sort_sub=0` for everything, or
  the enumeration index when order matters.
- `sort_main` is **set by the pipeline** — never set it yourself.
- `display_name` is the only mandatory content: a brand-new user whose
  `display_name` is `None` is dropped with an error log
  (`insert_new`, `sarc/scraping/users.py:381`).
- `email` may be empty at first; another source may fill it later.
- `associated_accounts` is keyed by **domain** (`"mila"`, `"drac"`), not by
  cluster: several clusters share one identity domain. The mapping from cluster
  to domain is the `user_domain` field of the cluster config
  (`sarc/config.py:75`).
- `supervisors` is a list of `MatchID`s, resolved to DB ids at write time.

### `MatchID` and identity resolution

`MatchID(name, mid)` is a source-qualified identifier: `name` is an arbitrary
string, usually the plugin name, and `mid` is whatever identifies a users under
that name. `UserMatch.matching_id` is the id this plugin considers _canonical_
for the user; `known_matches` holds ids the same person is known under _elsewhere_.

The pipeline (`parse_ce`, `sarc/scraping/users.py:184`) keeps a dict of
`MatchID → UserMatch` and, for each yielded match, merges together every
`UserMatch` reachable through its own id or its `known_matches`. **That is the
entire cross-source join mechanism** — there is no global matching heuristic,
plugins link sources to each other by declaring each other's ids.

Three consequences worth internalising:

- **A plugin may declare ids under another plugin's name.** `mymila` sets
  `matching_id=MatchID(name="mila_ldap", mid=email)`
  (`sarc/users/mymila.py:166`), so MyMila rows land directly on the LDAP user
  with the same address without LDAP knowing MyMila exists.
- **Both ends do not need to cooperate.** `drac_member` declares
  `known_matches={MatchID(name="slurm_allocation_members", mid=username)}`
  (`sarc/users/drac.py:102`), and `slurm_allocation_members` never declares an id
  back — one-sided links are enough, because the merge is triggered by either
  side mentioning the other's id.

In the database these become `MatchingID` rows (`plugin_name`, `match_id`) with a
`UniqueConstraint("plugin_name", "match_id")` — one id belongs to exactly one
user. When a write would give one id to two people, `update_user` merges the two
rows instead (`merge_users`, `sarc/db/users.py:549`).

### Time-scoped values: `ValidField`

`member_type`, `associated_accounts` (via `Credentials`, an alias for
`ValidField[str]`) and `supervisors` are `ValidField[V]` — a list of
`value + [lower, upper)` date ranges, most recent first, with `None` bounds
meaning ±∞. Bounds are half-open and must be timezone-aware; everything is
normalised to UTC.

Use only the accessors, principally `insert(value, start=None, end=None)`
(`sarc/validators.py:178`), whose rules are what keep sources from fighting:

- Inserting a value over a range where a **different** value is already stored
  raises `DateOverlapError`.
- Inserting the **same** value over an overlapping range merges the ranges.
- Inserting a value that starts after everything present, when the most recent
  entry is still open-ended, **closes** that entry at the new start instead of
  failing.

So "this account belonged to Alice, then to Bob" works with plain inserts, but
"this account is Alice's" contradicting "this account is Bob's" over the same
period is a hard error. That is deliberate: it surfaces real identity conflicts
instead of quietly picking a winner.

## Precedence and merging

Within one cache entry, all `UserMatch`es that resolve to the same person are
merged into the one with the smallest `(sort_main, sort_sub)` — first plugin in
config order, then first row within that plugin. `update_user_match` folds the
others into it:

- `display_name` and `email` are filled only if still `None` → **the
  highest-ranked source wins and the others are ignored**;
- `known_matches` are unioned, with `assert`s guarding against two sources
  claiming different ids of the same `name`;
- `member_type`, `associated_accounts` and `supervisors` are range-merged with
  `truncate=True`, so overlapping restatements of the same period keep what is
  already there and add only the uncovered range.

**Config order is therefore a statement of trust.** Put the sources you believe
most first. It is not cosmetic: swapping two scrapers can change which display
name and email end up in the database.

The same `truncate=True` logic is applied again when writing to the DB
(`update_user_db`, `sarc/scraping/users.py:346`), against the _stored history_
rather than the current entry. The comment there is worth reading before
changing anything: it is what lets a MyMila master's nomination be rewritten as
a PhD with the same start date and a later end date.

## Error handling

`fetch_users` documents a hard contract: **it must never raise**
(`sarc/scraping/users.py:143`). Each scraper runs inside three separate guards —
resolution, config validation, fetching — each logging and moving on. The
reason: a partial cache entry is worth far more than no cache entry, and one
broken scraper must not cost you the data of all the others.

There is deliberately **no retry logic**. The scheduler re-runs the command, and
since a failed scraper simply omits its member from the entry, a re-run picks up
where it left off. Old data is never discarded because a source is down.

On the parse side, be aware of two sharp edges:

- The DB write is wrapped in `using_trace("update", "user_db")`, which
  **catches and logs exceptions without re-raising** (`sarc/traces.py`). A plugin
  that triggers a bad `DateOverlapError` will show up as a log line and missing
  data, not a failed command. Check the logs, not the exit code.
- `parse_ce` raises `ValueError("Invalid user scraper")` if a cache entry
  references a plugin name that no longer resolves. The retired `drac_role` is
  special-cased and skipped (`sarc/scraping/users.py:193`); do the same if you
  retire a plugin with cache entries still around, or the parse will not get
  past those entries.

Supervisors are another failure mode to keep in mind: their `MatchID`s are
resolved at write time and a supervisor not yet in the DB raises
`ValueError("Supervisor ... not found")`. That is why `parse_ce` topologically
sorts its output to yield supervisors before their students — and why a
supervisor cycle falls back to yielding everything, in arbitrary order.

## Closing accounts

No source stores end dates for accounts that stop existing: the user simply
disappears from tomorrow's LDAP query or CCDB export. To turn absence into an
end date, a plugin compares the current snapshot against the database and, when
an account it just saw as invalid still has an **open-ended** credential row,
re-inserts it closed at `cache_time`:

```python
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
    creds.insert(user_raw["posixUid"][0], start=cache_time, end=cache_time)
```

That is `sarc/users/mila_ldap.py:132`, whose comment reads _"if the user already
exists, it ends now"_. `drac_member` does the same thing with `csv_date` as the
end bound (`sarc/users/drac.py:76`). Two details matter:

- The credential is re-inserted with the **same username** and an empty range at
  `cache_time`, not a different value: the point is to end the period already
  stored for that username at that instant, keeping its original start. The range
  algebra that makes this work lives in the DB layer (`sarc/db/users.py`,
  `ValidField.insert`), not in the plugin.
- The open-ended check is what makes the operation idempotent and safe: a plugin
  that emitted the empty range unconditionally would write noise on every run,
  and a plugin that skipped the check entirely would write rows for users SARC
  never knew.

A source that has no dates at all can simply insert credentials unbounded
(`slurm_allocation_members` does this) and accept that those accounts stay valid
forever.

## Writing a plugin

### 1. Implement it

```python
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from serieux.features.encrypt import Secret

from sarc.scraping.users import (
    Credentials,
    MatchID,
    UserMatch,
    UserScraper,
    _builtin_scrapers,
)


@dataclass
class MySourceConfig:
    endpoint: str
    api_key: Secret[str]


class MySourceScraper(UserScraper[MySourceConfig]):
    config_type = MySourceConfig

    def get_user_data(self, config: MySourceConfig) -> bytes:
        # all the network access happens here, and its result is snapshotted
        return json.dumps(self._http_get(config)).encode()

    def _http_get(self, config: MySourceConfig) -> list[dict]:
        raise NotImplementedError  # whatever HTTP client you prefer

    def parse_user_data(self, data: bytes, cache_time: datetime) -> Iterable[UserMatch]:
        for i, record in enumerate(json.loads(data)):
            creds = Credentials()
            creds.insert(record["username"], start=cache_time)
            yield UserMatch(
                display_name=record["fullname"],
                email=record["email"].lower(),
                sort_sub=i,
                matching_id=MatchID(name="my_source", mid=record["id"]),
                # declare the ids the same person is known under elsewhere
                known_matches={
                    MatchID(name="mila_ldap", mid=record["email"].lower())
                },
                associated_accounts={"mila": creds},
            )


_builtin_scrapers["my_source"] = MySourceScraper()
```

Norms taken from the shipped plugins:

- One module per plugin under `sarc/users/`, config dataclass above the class,
  registration line at the bottom of the module.
- The registration key, the `name` you use in your `MatchID`s, and the module's
  identity should all agree.
- Lowercase emails before using them as ids or values — sources disagree about
  case and `MatchID` comparison is exact.
- Yield nothing rather than a half-empty `UserMatch` for records you cannot
  identify.
- Log and skip records you cannot use (`mymila` warns about supervisors missing
  from the extract); never raise for one bad row, one bad row should not cost
  you the whole source.

### 2. Register it

Two mechanisms, checked in this order by `get_user_scraper`
(`sarc/scraping/users.py:96`):

**Builtin**, for plugins that belong in SARC itself: add
`_builtin_scrapers["my_source"] = MySourceScraper()` at module level and add the
module to the import list in `sarc/users/__init__.py`. The lookup prefers this
dict, so it also overrides an entry point of the same name.

**Entry point**, for deployment-specific plugins shipped as a separate package —
this is the usual route when a site has a source that upstream SARC should not
know about:

```toml
# pyproject.toml of your package
[project.entry-points."sarc.user_scraper"]
my_source = "my_package.sarc_users:MySourceScraper"
```

Entry-point plugins are instantiated with **no arguments**, so they must be
constructible with defaults. Note also that they are instantiated afresh on
every lookup — `get_user_scraper` calls `val.load()()` — unlike builtins, which
are singletons created at import. Either way, keep no state in the instance: the
pipeline may construct your class several times per run and will reuse it across
fetch and parse as if it were stateless.

The entry point group is scanned once, when `sarc.scraping.users` is first
imported, so the plugin package must be installed in the environment before SARC
starts.

The config key under `users.scrapers` must match the registered name: it is the
lookup key at fetch time _and_ the name the fetched blob is stored under in the
cache entry, which is how parse finds the same plugin later. Renaming a plugin
breaks every cache entry written under the old name.

Note the asymmetry: `users.scrapers` is read by **fetch only** (`sarc/cli/fetch/users.py`
is the sole reader of `config.users` in the codebase). Parse resolves the names in
the cache entry against the registry above, so an entry still parses after its
config section is deleted — but not after the plugin class itself becomes
unimportable.

### 3. Configure it

Add a key under `users.scrapers`, in trust order:

```yaml
sarc:
  users:
    scrapers:
      mila_ldap: ...
      my_source:
        endpoint: https://example.internal/api/users
        api_key: "~CRYPT~..."
```

Remember to encrypt the secrets with the plugin-specific `serieux patch`
command given in the *Secrets* section of
[user scrapers](../admin_docs/user_scrapers.md).

### 4. Test it

`tests/unittests/core/test_users_scraping.py` provides `UserPluginTester`:
subclass it, set `plugin`, `raw_config` and `parsed_config`, and config
validation is covered. Implement `test_fetch_data` and `test_parse_data`; the
base class shows the shape, which is `data_regression.check(...)` on the parsed
output — regression files are the practical way to pin parse behaviour, since a
real plugin's output depends on the DB.

Keep fetch tests offline: test `parse_user_data` against canned bytes, and test
`get_user_data` against a mocked transport. `tests/unittests/users/` has one
file per builtin plugin to copy from.

End-to-end behaviour of the registry and the merge pipeline lives in the same
test module — `MockUserScraper` is registered through a monkeypatched
`_user_scrapers` entry point, so it doubles as the reference example for
third-party registration.

## Pointers

| What                                                      | Where                                           |
| --------------------------------------------------------- | ----------------------------------------------- |
| Plugin protocol, registry, pipeline                       | `sarc/scraping/users.py`                        |
| Range algebra (`DateOverlapError`, truncate semantics)    | `sarc/validators.py`                            |
| DB-side ranges and the overlap exclusion constraints      | `sarc/db/users.py`                              |
| Builtin plugins and their config dataclasses              | `sarc/users/`                                   |
| Plugin-system tests and `MockUserScraper`                 | `tests/unittests/core/test_users_scraping.py`   |
| Per-plugin tests                                          | `tests/unittests/users/`                        |
| Post-merge integrity check (duplicate email/display name) | `sarc/alerts/usage_alerts/users_collection.py`  |
| Database tables the pipeline writes                       | [Database tables](db_tables.md)                 |
| Plugin list and config options for admins                 | [user scrapers](../admin_docs/user_scrapers.md) |
