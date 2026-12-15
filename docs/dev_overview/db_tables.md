# Database tables

The shape of the PostgreSQL schema. For the current columns themselves,
read the SQLModel class in `sarc/db/` or `\d <table>` in psql.

The diagram is generated from the SQLModel metadata by
`docs/_generate_db_er.py`; re-run it when the tables change.

```{mermaid} db_schema.mmd
```

`users`, `clusters` and `slurm_jobs` are the three hubs the rest of the schema
hangs off — except `parsedates`, `healthcheckstatedb` and the two
`job_series_day` tables, which stand alone.

## Migrations

A schema change ships as a revision in `alembic/versions/`: edit the SQLModel
class in `sarc/db/`, then generate with
`SARC_CONFIG=<config> uv run alembic revision --autogenerate -m "…"`. Autogenerate
diffs the SQLModel metadata against the _live_ database, so run it against one
at the previous head — a stale database leaks its drift into the diff — and
treat the file it writes as a draft to edit by hand: read every operation, fill
in the docstring, make `downgrade()` undo `upgrade()` exactly. Hand-editing is
the norm, not the exception — `alembic/env.py` excludes the `job_series` table
from the comparison, so its columns never appear in the output, and the
alembic_utils replaceable entities registered there (the functions, triggers,
and the `job_series_view` wrapper) autogenerate one-directional diffs whose
`downgrade()` must be written by hand, freezing the pre- and post-change
definitions inside the revision — `ff2a5e9c29b7` is the model. Ruff reformats
new revisions automatically; finish with `alembic upgrade head` against a test
database and regenerate the diagram.

## Jobs

`slurm_jobs` is one row per job, as scraped from `sacct`. `jobstatisticdb` is
one row per (job, metric name), from Prometheus. `jobstatistics_fetchdate` is
one row per job, written when a fetch is _attempted_ and whether or not
Prometheus answered with anything: the next `sarc fetch prometheus` skips every
job that already has one, so a job with no metrics is not retried forever —
those are the rows whose `jobstatistic_id` stays NULL.

`job_series` is the read model: the same jobs with the users, clusters,
`gpurgudb` and statistics joins already resolved and the RGU/cost/waste
arithmetic precomputed, one wide row per job. It is not a cache — triggers
maintain it AFTER ROW in the same transaction as the write to `slurm_jobs`, so
a reader can only see it lag inside an in-flight transaction.
`sarc db backfill-series` repairs or fills it, idempotently.

`job_series_day` rolls `job_series` up for the dashboard's bar plots: one row
per UTC day × (cluster, user, job state, account) of the GPU jobs, holding the
RGU-hours of their slices in that day and how much of it was measured, used
and wasted. It _is_ a cache: the triggers on `job_series` only note the
(day, user) pairs a write touches, in `job_series_day_stale`, and
`refresh_job_series_day()` recomputes those after `sarc parse jobs|prometheus`,
`init_insert()` and `sarc db backfill-series`. Until then it lags `job_series`;
`sarc db refresh-series-day` refreshes it by hand, `--rebuild` recomputes it
whole.

`job_series_view` is absent from the diagram because it is a view, not a table.
It wraps `job_series` and adds only `member_type`, `supervisors` and the
`usage_metric` alias. Those two user attributes stay read-time subqueries
because they resolve validity ranges that the user scrapers edit
retroactively (see below), which materializing would turn into cascading
updates.

## Users

`users` holds three columns: `id`, `display_name`, `email`. Everything else
about a user is time-varying and lives in its own table — `credentialsdb`
(cluster accounts), `membertypedb`, `user_supervisors` — each carrying a
`valid` TSTZRANGE and a GiST exclusion constraint that forbids two overlapping
rows for the same user. An attribute is therefore a history, not a column, and
asking for its value means asking at a date.

Supervisors need two tables because the list is ordered: `user_supervisors` is
the time-ranged row, `supervisorshelper` holds one supervisor per `pos`.

`matchingid` maps a SARC user to their identifier in each source
(`plugin_name`, `match_id`), unique in both directions. It is what lets LDAP,
DRAC and MyMila records converge on one `users` row.

`user_periods` is not a user attribute like the tables above: a row is one
(user, cluster)'s GPU usage over one notification cycle — the
`usage_cycle_length_weeks` window that `end_date` closes — with the underuse
verdicts already decided. It is derived data on a rolling window: `sarc usage
refresh-store` recomputes the `history_cycles` most recent cycles and prunes
everything older, and `sarc usage notify` reads it by default rather than
replaying those queries over `job_series` (`--ignore-store` recomputes live).
It also feeds PowerBI.

## Clusters

`clusters` also carries the scraping watermarks `end_time_sacct` and
`end_time_prometheus`. `sarc fetch jobs` and `sarc fetch prometheus` advance
them on each run when using auto intervals; `init_insert()` resyncs them from the config.

`gpubillingdb` and `nodegpumappingdb` are `since`-stamped JSONB snapshots
rather than normalized rows: each is a whole mapping as it stood at a date.

`gpurgudb` is keyed by GPU name, which is why `slurm_jobs.harmonized_gpu_type`
is a foreign key on a string rather than on an id.

## Disk usage

A three-level tree: `diskusage_reports` (one per cluster and timestamp) →
`diskusage_groups` → `diskusage_users`. That grain is a convention, not a
constraint: the `(cluster_id, timestamp)` index is not unique and `sarc parse
diskusage` plainly inserts, so re-parsing a window duplicates its reports.

## Target shares

`target_shares` holds the compute budgets of `data/allocations.csv`: one row per
cluster and period, a NULL allocation meaning the whole cluster. The period
bounds are the CSV days, stored as `DATE`; queries take them at midnight UTC,
by convention.
`rgu_year` is the CSV value as-is, an average count of RGUs; rows without one
(CPU, storage) are not imported. `init_insert()` empties and refills the table
on every run. A GiST exclusion constraint forbids two overlapping periods on
the same cluster, whatever their allocations, so (`cluster_id`, `start_date`)
is the primary key.

## Run state

`parsedates` and `healthcheckstatedb` have no foreign keys, hence their lone
boxes on the diagram. The first is one resume watermark per source name, read
by `sarc parse` when `--since` is omitted. The second is one row per check: its
last result and message, next to a serialized copy of its configuration that
every run rewrites from the config file — never the source of truth, but what
`sarc health list` prints. That stored state is what lets `sarc health run`
work from cron without a daemon, and what it reads to skip a check whose
`depends` did not last come back OK.
