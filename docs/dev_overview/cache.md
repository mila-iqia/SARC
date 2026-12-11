# The file cache

The cache is SARC's on-disk store of raw fetched data. Every scraper writes
what it fetched, byte for byte, into the cache; parsers read the cache and
fill the database. The cache is therefore the durable record of what the
clusters reported: fixing a parser and re-parsing the cache corrects the
database without fetching anything again (see
[Data corrections](data_corrections.md)).

The implementation is one small module, `sarc/cache.py`, with two classes:
`Cache` (a directory of entries, one per data type) and `CacheEntry` (one
timestamped ZIP file of key-value pairs).

## Layout on disk

The cache root is the `cache` path in the SARC config
(`config/cache` in the YAML, exposed as `config.cache`), and everything lives
under it:

```
<cache root>/
├── lockfile.lock            # lock for database operations (config.lock_path)
├── jobs/                    # one subdirectory per Cache instance
├── prometheus/
├── users/
├── disk_usage/
└── slurm_conf/
```

A `Cache` instance is just a subdirectory name under that root. Inside a
subdirectory, entries are filed by the UTC date they were fetched at, one ZIP
file per entry, named with the time of the fetch:

```
<cache root>/jobs/2026/12/11/14:03:22.185
                 └─┬─┘└┬┘└┬┘└─────┬─────┘
                  year mon day  time of the fetch, ISO format with milliseconds
```

All timestamps are UTC. Paths are built from `YYYY`/`MM`/`DD` zero-padded
numbers and `HH:MM:SS.fff` (ISO 8601 with `timespec="milliseconds"`), so a
plain lexicographic sort of the names is a chronological sort — the reading
code relies on this. Year, month and day directory names must be pure
numbers; `.DS_Store` files are explicitly ignored everywhere, and any other
junk in those directories raises when a reader tries to parse the name.

## Cache entries: ZIP files of key-value pairs

Each entry file is a ZIP archive compressed with LZMA. It holds multiple
key-value pairs:

- The **key** is the ZIP member name: a plain string that identifies what the
  value is (a cluster and time interval, a scraper name, ...). Keys may
  repeat within an entry — there is no deduplication.
- The **value** is raw bytes, exactly as fetched.
- Members are stored in insertion order, and `items()` yields them back in
  that order, so data that must be replayed chronologically comes out
  chronologically.

Because keys are ZIP member names, they should stay filesystem-safe: the
prometheus keys use `$` as a separator (`cluster$job_id$submit_time`) instead
of `:` for this reason, and the cache browser sanitizes them when extracting.

An empty entry is still a valid, empty ZIP; readers yield it with no keys.

## Writing: `create_entry` and the `.current` protocol

Writers use `create_entry`, a context manager that creates a new entry at a
given time:

```python
cache = Cache("jobs")
with cache.create_entry(datetime.now(UTC)) as ce:
    ce.add_value(key, raw_bytes)  # as many times as needed
# the entry is closed and finalized here
```

The entry is written to `<time>.current` (created in exclusive mode, so two
entries in the same millisecond cannot collide) and renamed to its final
`.current`-less name when the context exits, in the `finally` clause. The
rename is the commit point: readers (`read_from`, `latest_entry`,
`read_backward`) filter out every `*.current` file, so a half-written or
abandoned entry is never read.

Consequences of this protocol:

- A process killed mid-write leaves a stale `.current` file behind. The
  `temporary_cache_file` health check
  (`sarc.alerts.usage_alerts.temporary_cache_file:TemporaryCacheFileCheck`)
  fails while any `.current` file exists, and
  `scripts/clean_stale_current_files.py` cleans up the abandoned ones (dry
  run by default; invalid ZIPs are deleted).
- If the body of the `with` raises, the partial entry is still finalized.
  Fetch code therefore catches its errors inside the block (see
  `fetch_users`) or accepts that a partial entry is salvageable data.
- Nothing ever rewrites an existing entry: entries are immutable once
  renamed. There is also no expiry; the cache only grows, and
  `CacheSizeCheck` (`sarc.alerts.usage_alerts.disk_space:CacheSizeCheck`)
  exists to alarm before the disk fills.

`cache.save(key, at_time, value)` is a shortcut for a one-key entry.

## Reading

- `read_from(from_time)` — entries after `from_time`, in chronological order
  (the entry exactly at `from_time` is not re-read, which is what makes the
  `parsed_dates` watermark work). It walks only the year/month/day
  directories at or after `from_time`. Each entry's whole ZIP is loaded into
  memory before it is yielded, to speed up the per-key reads.
- `latest_entry()` — the newest entry, or `None`.
- `read_backward()` — every entry, newest first; used to reconstruct state
  from the cache alone (e.g. `sarc.db` repairs the clusters'
  `end_time_sacct` / `end_time_prometheus` this way).
- `oldest_year()` — January 1st of the oldest cached year; the default
  "parse everything" starting point.

`CacheEntry` offers `keys()` (names without loading values), `items()`
(all pairs in order), `get_entry_datetime()` and `close()`.

## The fetch–parse loop and parsed dates

Each parsed data type keeps a `parsed_dates` row in the database
(`sarc/db/runstate.py`) with the timestamp of the last cache entry it
consumed:

```mermaid
flowchart LR
    src[(cluster / API)] -->|sarc fetch …| cache[(cache entry)]
    cache -->|sarc parse …| db[(database)]
    db -.->|parsed_dates watermark| cache
```

`sarc parse` resumes at `parsed_dates`, or at `oldest_year()` when there is
no row, so a freshly built database replays the entire cache. Parsers are
idempotent (upserts), and a `--since` option forces a replay from any date.
This makes the entry timestamp a watermark: parsing a fetch means recording
_its_ creation time, not "now", and a new entry must never be created at a
time the parsers have already passed.

The cache is also the single place SARC locks database writes:
`config.lock_path` is `<cache root>/lockfile.lock`.

## Current subdirectories

| Subdirectory | Written by               | Key format                                                                                                   | Value                                 |
| ------------ | ------------------------ | ------------------------------------------------------------------------------------------------------------ | ------------------------------------- |
| `jobs`       | `sarc fetch jobs`        | `cluster_from_to`, e.g. `mila_2026-12-11T13:00_2026-12-11T14:00` (UTC, minute precision, `DATE_FORMAT_HOUR`) | raw `sacct --json` / fastsacct stdout |
| `prometheus` | `sarc fetch prometheus`  | `cluster$job_id$submit_time` (submit time to the second)                                                     | JSON time series of the job's metrics |
| `users`      | `sarc fetch users`       | user scraper plugin name, e.g. `mila_ldap`                                                                   | the plugin's raw dump, usually JSON   |
| `disk_usage` | `sarc fetch diskusage`   | diskusage scraper name                                                                                       | the scraper's raw report              |
| `slurm_conf` | `sarc fetch slurmconfig` | cluster name                                                                                                 | `slurm.conf` text, UTF-8              |

The key format is a contract with the corresponding parser: `parse jobs`
splits the key on `_` to find the cluster and the interval it covers,
`parse prometheus` splits on `$` to find the job row to update. A new data
type should pick a separator that cannot appear in the first field, and keep
keys filesystem-safe.

## Browsing a cache by hand

`scripts/cache_browser/cache_browser.py` is a curses UI over a cache
directory: it walks the date tree, shows the keys (and sizes) of each entry,
and extracts a key to a file. Run it without an argument to use the
configured cache path:

```
uv run python scripts/cache_browser/cache_browser.py [<cache dir>]
```

Since entries are plain ZIPs, anything can also be inspected with
`7z l` and `7z x <entry> <key>`; that is exactly what the parsers
depend on, not the other way around.
