This documents some command you will need to arrange to run wherever you deploy SARC.

# command reference

Everything runs as:

`SARC_CONFIG=config_file.yaml sarc <group> <subcommand> [options]`

| Command                                                       | What it is for                                     | How often                         |
| ------------------------------------------------------------- | -------------------------------------------------- | --------------------------------- |
| [`sarc fetch …`](#fetch-and-parse-split)                      | writes raw data to the cache                       | on a schedule                     |
| [`sarc parse …`](#fetch-and-parse-split)                      | replays the cache into the database                | on a schedule                     |
| [`sarc health run` / `list`](#health)                         | runs the health checks, reads their last results   | on a schedule / on demand         |
| [`sarc encrypt file` / `append` / `rotate`](#encrypt)         | encrypts secret files, rotates the master password | by hand                           |
| [`sarc usage notify` / `refresh-store` / `ack-stats`](#usage) | the usage notifications over Slack                 | weekly / on demand                |
| [`sarc db backfill-series` / `refresh-series-day`](#db)       | rebuilds the dashboard's read-model tables         | after a migration or a manual fix |

The groups are `health`, `fetch`, `parse`, `encrypt`, `usage` and `db`; `sarc <group> --help` and `sarc <group> <subcommand> --help` print the full option list of anything not covered here.

## global options

These go before the group name: `sarc -vv fetch jobs …`.

- `-v`/`--verbose`: `-v` logs at INFO, `-vv` at DEBUG. With no `-v`, the level comes from `logging.log_level` in the config (or DEBUG when the config has no `logging` section). Three or more `-v` falls back to the configured level.
- `--color`: accepted, currently has no effect.
- Option names follow the Python field they come from, so most use underscores (`--max_intervals`, `--update_parsed_date`). The newer `usage` and `health` commands also register the hyphenated spelling (`--as-of`, `--dry-run`), and `parse diskusage --from` doubles as `--from_` because `from` is a Python keyword.

`SARC_CONFIG` must point at the config for every command. `SERIEUX_PASSWORD` must hold the master password whenever an encrypted value is read or written — that is, for any config that stores its secrets encrypted, and always for the [encrypt](#encrypt) commands.

Failures are usually reported in the log and not in the exit code: a command that skips part of its work still exits 0 (`fetch users` and `fetch diskusage` skip the scrapers that failed, `health run` exits 0 when checks fail). Alert on the logs — or on the Slack report of the run that `logging.slack` turns on, which posts the run's log records under the command's name — not on the exit code.

# database maintenance

Whenever you update the code of the application you need to run:

`SARC_CONFIG=config_file.yaml alembic upgrade head`

to update the database structure and make sure it matches with the running code. Downgrading the SARC code with a live database is not supported. If you ever need to downgrade the code, drop the database a re-create it from the caches by re-running all the parse operations.

In addition, whenever you update the code OR the config, you should run

`SARC_CONFIG=config_file.yaml python -m sarc.db`

to import some of the config data in the database (clusters, RGU reference, ...). Skipping this step can break some other operations in strange ways.

Do not confuse `python -m sarc.db` with the `sarc db` group: the first loads reference data from the config into the schema, [`sarc db`](#db) rebuilds the read-model tables computed out of the job data.

# fetch and parse split

All data fetched by sarc has a fetch and a parse step. The fetch step will gather data and store in in a cached format in the sarc cache folder with minimal processing. A subsequent parse step is needed to actually interpret the data and insert it into the database.

A table keeps track of the last cache entry that was parsed and the parse commands automatically default to that. If you specify a manual `--since` date, it will overwrite the saved date after the first successfully parsed entry.

The parse commands of `users`, `jobs` and `prometheus` share two options: `--since` to replay from a date instead of the saved one, and `--update_parsed_date` — pass `--noupdate_parsed_date` to replay a window without moving the watermark, which is what you want when a manual replay runs next to the scheduled parse. A naive `--since` date is read as _local_ time for these three (`slurmconfig` and `diskusage` read it as UTC), so spell the offset out when it matters.

`parse jobs` and `parse prometheus` additionally bring the `job_series_day` rollup up to date and vacuum the database when they finish ([db](#db) is the manual version of that refresh).

The cache format may evolve with time, but either the code will be able to read the old format, or a conversion script will be provided to migrate from the old to the new format. We will never abandon already-fetched data.

# slurmconfig

To fetch new data into the cache for the specified clusters, run:

`SARC_CONFIG=config_file.yaml sarc fetch slurmconfig -c cluster1 cluster2 ...`

The clusters must be present in the configuration.

To parse the fetched data run:

`SARC_CONFIG=config_file.yaml sarc parse slurmconfig`

By default it parses from the saved date (or the oldest cache entry) and reads a naive `-s/--since` date as UTC. The billing check has a tolerance: a GPU type billed at more than `--threshold` percent (`-t`, default `0.1`) away from the value seen in another partition raises an error and stops the parse, so a cluster that legitimately bills the same GPU differently per partition needs a bigger `-t`.

# users

To fetch users data into the cache according to what is in the config file, run:

`SARC_CONFIG=config_file.yaml sarc fetch users`

and:

`SARC_CONFIG=config_file.yaml sarc parse users`

to parse the data.

# jobs

To fetch job data into the cache for the specified clusters, in 60 minutes intervals (`-a 60`) with a maximum of 24 intervals (`--max_intervals 24`) run:

`SARC_CONFIG=config_file.yaml sarc fetch jobs -c cluster1 cluster2 ... -a 60 --max_intervals 24`

The automatic interval feature will fetch all completed intervals that are not already present in the cache (according to the timestamp recorded in the database for that cluster) for the specified clusters starting with the oldest. If there is no maximum, then it will fetch up to the most recent complete interval.

You can also specify a manual interval to fetch and it will fetch it regardless of anything present in the cache or timestamps in the database.

`SARC_CONFIG=config_file.yaml sarc fetch jobs -c cluster1 cluster2 ... --intervals 2025-01-01T00:00-2025-01-01T01:00`

The time specified is interpreted as UTC. Database timestamps used by the auto mode are left untouched when using the manual mode and this can cause the code to fetch data for the same interval twice if the auto mode is run alongside the manual mode.

The parse is done with:

`SARC_CONFIG=config_file.yaml sarc parse jobs`

`parse` will reject jobs that have no matching users in the database, that have no slurm group or that are marked as RUNNING past their time_limit if a record for the job is found in the database. In all cases the job is just not written to the database and the data stays in the cache. On a cluster whose `sacct_bin` points to `fastsacct`, a job with no slurm group raises an error instead. [Data corrections](../dev_overview/data_corrections.md) lists all the filters.

# prometheus

To fetch prometheus data for jobs, run:

`SARC_CONFIG=config_file.yaml sarc fetch prometheus -c cluster1 cluster2 ... --max_jobs 123 --after 2025-01-01`

This requires that the jobs are already present in the database and will fetch prometheus data for all jobs from each specified cluster that:

1. were not already successfully attemped,
2. are not `RUNNING`,
3. have `elapsed_time` > 0

and were submitted after 2025-01-01 (`--after 2025-01-01`). It will limit the fetch to the 123 (`--max_jobs 123`) newest jobs. The fetch limit applies per-cluster.

For the attempt record, successful means that we reached the prometheus server and got a response to the query, even if that response was no data. If there is an error during the connection or the query, then it is not considered a successful attempt and will be retried.

As always you need to run:

`SARC_CONFIG=config_file.yaml sarc parse prometheus`

to insert the data in the database. This will skip data for jobs witch are not found in the database with a error message.

# diskusage

To fetch disk usage reports into the cache for the specified clusters, run:

`SARC_CONFIG=config_file.yaml sarc fetch diskusage -c cluster1 cluster2 ...`

What is fetched for each cluster comes from the `diskusage` list in its config: one entry per scraper to run, `name` selects the scraper and `params` holds its options (see [sarc-ref.yaml](../../config/sarc-ref.yaml)). Clusters with no `diskusage` list are skipped. The built-in scraper is `drac`: it runs `diskusage_report --project --all_users` over SSH on the cluster's login node and caches the raw report together with the cluster name and the fetch time. Its only option is `diskusage_path` (default `diskusage_report`), for clusters where the command is not on the PATH.

Each run writes a single entry to the `disk_usage` subdirectory of the cache, holding one item per scraper, keyed by scraper name. Like `fetch users`, a scraper that fails — unknown name, invalid params, SSH error — is logged and skipped, and the command still exits 0: check the log, not the exit code.

To parse the fetched data run:

`SARC_CONFIG=config_file.yaml sarc parse diskusage --from 2025-01-01`

This stream is the exception to the [fetch and parse split](#fetch-and-parse-split): there is no resume watermark for it. `--from` is mandatory and nothing is remembered between runs, so every run parses all cache entries from that date onward. A naive date is interpreted as UTC.

Parsing inserts one `diskusage_reports` row per cache entry, with a `diskusage_groups` and `diskusage_users` row for each project and user in the report (see [db tables](../dev_overview/db_tables.md)). It plainly inserts — parsing twice over a window duplicates the reports in it, so advance `--from` past what you have already parsed, and clean up duplicates by hand if you did re-parse a window. A cache entry written by a scraper that is no longer registered makes the parse fail.

The data is insert-only history: nothing prunes the reports, and nothing re-reads the database except direct SQL.

# health

To run the health checks of the config, run periodically:

`SARC_CONFIG=config_file.yaml sarc health run --all`

To see their last results, run:

`SARC_CONFIG=config_file.yaml sarc health list`

[Health checks](health_checks.md) describes the checks and their configuration.

# encrypt

Secrets live encrypted in the config and in a few stand-alone files, under one master password (see [Config reference → Encryption](config.md#encryption)). All three commands below read that password from `SERIEUX_PASSWORD` and write files in place.

## encrypt file

`SARC_CONFIG=config_file.yaml sarc encrypt file --path path/to/file.json`

Encrypts a whole file: it is read, parsed as JSON, and rewritten as a single `~CRYPT~` token. This is for the files SARC reads whole — a scraper plugin's mapping file, a token file — not for the config itself, whose individual secrets `serieux patch` encrypts ([Config reference → Encryption](config.md#encryption)). A file that already looks encrypted is refused with an error and left alone, and the content has to be valid JSON.

## encrypt append

`sarc encrypt append --path path/to/file.json --key some-key --value some-value`

Adds one entry to a whole-file encrypted JSON dictionary: the file is decrypted, `key` is set to `value`, and it is re-encrypted in place. This can be used for mappings used by [patches](patches.md) that contain sensitive data.

## encrypt rotate

Re-encrypts a config, the files it includes and its whole-file encrypted files with a new master password:

```
SERIEUX_PASSWORD=<current password> SARC_CONFIG=config_file.yaml sarc encrypt rotate
```

Run `--dry_run` first: it lists what would be re-encrypted and writes nothing. The options (`--file`, `--extra`, `--new_password`, `--single_root`) and how the neighbouring config roots are discovered are documented in [Config reference → Changing the master password](config.md#changing-the-master-password).

# usage

The usage and underusage reports are delivered over Slack; [Usage notifications](../dev_overview/usage_notifications.md) covers the pipeline, the thresholds and the config block. These are the three commands that run it, and none of them sends anything unless `notifications.enabled` is true in the config.

## usage notify

`sarc usage notify` — with no option — is a preview: it prints the admin digest and the text of every DM the current cycle would produce, and touches nothing. That is the default, so a run cannot send by accident; `--send` is what delivers:

`sarc usage notify --send`

Sending is still gated by the calendar and the config: DMs only go out on an eligible ISO week (`usage_cycle_length_weeks` for the underusage report, `usage_report_cycles` for the universal usage report) and when `send_underusage_report`/`send_usage_report` are on. A preview that prints no section means the week is not eligible, not that the command is broken.

| Option                                                                                                                             | Effect                                                                                                                                             |
| ---------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--send`                                                                                                                           | Deliver instead of previewing.                                                                                                                     |
| `--no-dms`                                                                                                                         | Skip the per-user DMs even with `--send`. The admin digest and the recurring-underusers CSV still go to the configured channel.                    |
| `--as-of YYYY-MM-DD`                                                                                                               | Run as of that date (UTC): it anchors the look-back window, the queries and the cycle eligibility. A future date warns and probably finds no jobs. |
| `--min-waste-ratio` / `--min-waste-rgu-hours` / `--personalized-action-min-waste-rgu-hours` / `--usage-report-min-usage-rgu-hours` | Override that threshold for this run only.                                                                                                         |
| `--user-email someone@example.com`                                                                                                 | Restrict the run to one user.                                                                                                                      |
| `--send-to you@example.com`                                                                                                        | Debug only: deliver the run's DMs to this Slack address instead of the recipients'.                                                                |
| `--ignore-store`                                                                                                                   | Recompute the recurring-underusers table live instead of reading the precomputed `user_periods` store.                                             |

Each option also takes the underscore spelling (`--as_of`, `--min_waste_ratio`, ...).

The last three are debug tools, and each has a catch:

- `--send-to` turns `--send` on by itself, and the redirected DMs are _not_ recorded in `notification_messages`, so they stay out of the acknowledgement rate.
- `--user-email` zeroes `min_waste_ratio`, `min_waste_rgu_hours` and `usage_report_min_usage_rgu_hours` (unless the matching flag overrides them) and forces `send_underusage_report` and `send_usage_report` on, so the one user really gets their DM in `--send` mode. It skips the admin digest and the CSV entirely.
- Any threshold override, or `--user-email`, forces `--ignore-store`: the store holds the values computed with the configured thresholds and cannot reflect an override.

## usage refresh-store

`sarc usage refresh-store` rebuilds the `user_periods` store that `usage notify` reads by default (and that PowerBI reads directly): it recomputes the `history_cycles` most recent cycles for every active user and cluster, upserts one row per (user, cluster, cycle) and prunes the older ones. It is the write side of the fast path, so run it before `usage notify --send` in the weekly job ([Deployment, step 9](deployment.md)).

`--as-of YYYY-MM-DD` anchors the most recent stored cycle to that date instead of today. A cluster name that has no row in `clusters` is skipped with a warning.

A store that has not been refreshed recently reads as "no underusers" for the missing cycles rather than as an error, so an unexpectedly empty digest is checked with `usage notify --ignore-store`.

## usage ack-stats

`sarc usage ack-stats` prints, for the recent notification cycles, how many DMs were delivered, how many were acknowledged and the rate:

```
window_end  kind         sent   ack   rate
2026-11-30  underusage     42    31    74%
2026-11-30  usage         180    96    53%
```

`--kind underusage|usage` restricts it to one notification kind (anything else is an error) and `--cycles N` limits the number of rows, most recent first (default 12). It counts `notification_messages` against `notification_feedback`, so a redirected (`--send-to`) delivery is not in the denominator.

# db

The dashboard reads two tables computed out of `slurm_jobs`: `job_series`, the wide per-job read model kept in step by triggers, and `job_series_day`, a rollup of it by UTC day that is only recomputed in batches. [Database tables](../dev_overview/db_tables.md) and [Dashboard](../dev_overview/dashboard.md) explain how they are maintained; these two commands are the manual side of it. Neither changes the schema — that is [database maintenance](#database-maintenance).

## db backfill-series

`sarc db backfill-series` resyncs `job_series` with `slurm_jobs`, in chunks of 100 000 job ids so the scraper is never blocked behind one long transaction, then refreshes the day rollup and `ANALYZE`s the table. It is idempotent — rows already there are left alone — and safe to run while the parsers are writing. Run it once after the migration that creates `job_series`, and again whenever the table must be trusted anew.

`--truncate` empties `job_series` first and rebuilds every row from scratch, for when the rows may be wrong rather than merely missing. The triggers keep concurrent writes correct during the rebuild, but the table is incomplete until the command finishes.

## db refresh-series-day

`sarc db refresh-series-day` brings `job_series_day` up to date with `job_series`, recomputing only the (day, user) pairs marked stale. `sarc parse jobs|prometheus`, `python -m sarc.db` and `db backfill-series` already do it after their writes, so this is what you run after _any other_ write to job data — a manual SQL fix or one of the repair scripts in [`scripts/`](../scripts/README.md).

`--rebuild` recomputes the whole table instead of only the stale rows. You need it after changing the `USAGE_STAT` or `MIN_USAGE` constants in `sarc/db/job_series.py` and `sarc/db/job_series_day.py` — the stored waste is built from them — or to repair the table.
