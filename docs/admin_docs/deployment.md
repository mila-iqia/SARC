# Deployment

The steps to bring a SARC instance up from nothing: the code, the database, the
configuration, the folders on disk, the scheduled jobs, and the API server. Each
step below is one thing to do, in the order that makes the checks pass as you go.

## The steps at a glance

1. Install the code
2. Create the database
3. Write the configuration file
4. Give the API a report storage folder
5. Set up authentication
6. Import the config into the database
7. Configure the user scrapers
8. Give SARC access to the clusters
9. Schedule the fetch and parse jobs
10. Schedule the health checks
11. Run the API server
12. Check the deployment

## 1. Install the code

**Clone the repository and install `uv`.** That is the whole installation:
`uv` fetches the Python the project pins (`.python-version`) and installs the
dependencies the first time you `uv run` anything.

```bash
git clone git@github.com:mila-iqia/SARC.git
cd SARC
```

**Pick a location every process can read.** The same checkout runs the API
server, the scheduled fetch and parse jobs, and the commands you type as an
admin. The config file is _not_ part of the clone — it holds secrets and lives
elsewhere (step 3).

**Check it against a throwaway config.** The CLI loads the config at startup —
even `--help` — so a bare checkout cannot answer yet. `db` and `patches` are
the only required keys, and nothing connects while `--help` runs:

```bash
printf 'sarc:\n  db: {host: localhost, name: sarc}\n  patches: patches\n' > /tmp/sarc-smoke.yaml
SARC_CONFIG=/tmp/sarc-smoke.yaml uv run sarc --help
```

You should get the usage listing with the six subcommands
`{health,fetch,parse,encrypt,usage,db}`.

Later, deploying a new version is the same checkout: `git pull`, then
`alembic upgrade head` and `python -m sarc.db` (steps 2 and 6, and the standing
update rule in [Command line commands](cli.md)). See the
[repository README](../README.md).

## 2. Create the database

An empty PostgreSQL database, and its schema at the version the code expects.

**Create an empty database and a role** for SARC on your PostgreSQL server —
any recent version works; development runs on PostgreSQL 18. The schema needs
the `btree_gist` extension, which the migrations install themselves, so the
role that runs the migrations must be allowed to create extensions (or install
the extension in advance on a managed service).

**Remember that the database is replaceable.** The cache is the source of
truth: everything except what comes from the config can be rebuilt by
re-running the parse commands over the cache. Back the cache folder up, not
this database — and the report storage folder from step 4, which is the one
thing the cache cannot rebuild. See [Database](db.md).

**Apply the schema — but only once step 3's config exists**, because the
migration tool reads the connection from the SARC config, not from a command
line:

```bash
SARC_CONFIG=/path/to/config.yaml uv run alembic upgrade head
```

The alembic setup lives in the repository (`[tool.alembic]` in
`pyproject.toml`), so run it from the checkout. Check with
`uv run alembic current`: it must print the head revision. This same command
is what keeps a live database in step with the code after every `git pull`.

**On Google Cloud SQL**, a `db.host` containing `:` is treated as an instance
connection name: SARC connects through the Cloud SQL connector with IAM
authentication, `db.port` is ignored, and `db.user` defaults to the machine's
service account. Nothing else about this step changes.

See [DB initialisation](db.md) and the _database maintenance_ section of
[Command line commands](cli.md).

## 3. Write the configuration file

The one file `SARC_CONFIG` points at, and the folders it references.

**Copy [config/sarc-ref.yaml](../../config/sarc-ref.yaml)** to a private
location and fill it in from there — every key is commented in that file. Do
not edit the copy in the clone; the blocks you need to fill, and the step that
covers each, are:

| Block                  | What it holds                              | Done in step |
| ---------------------- | ------------------------------------------ | ------------ |
| `db`                   | database connection                        | 2            |
| `cache`, `patches`     | data cache folder, data-correction patches | 3 (below)    |
| `storage`              | report uploads folder                      | 4            |
| `server.report_upload` | upload subdirectory, categories, limits    | 4            |
| `server.auth`          | OAuth login, capabilities, grant file      | 5            |
| `users.scrapers`       | where people come from                     | 7            |
| `clusters`             | how to reach and read each cluster         | 8            |
| `health_monitor`       | the checks to run                          | 10           |
| `logging`              | log level, Slack alerts, OTLP tracing      | 10           |
| `notifications`        | usage reports over Slack (optional)        | 9            |

**Point `SARC_CONFIG` at the file**, as an absolute path, in the environment of
every process that reads it: the API server, each scheduled job, each admin
shell. Paths _inside_ the file resolve relative to the file, so the config's
directory is where the SSH keys, certificate files and mapping files it
references should live.

**Create the `cache` and `patches` folders.** `cache` is written by every
fetch and read by every parse, on every machine that does either, and it is
the copy you back up (step 2) — put it on durable, roomy storage. `patches`
holds the data corrections applied at parse time; an empty directory is fine
to start (see [Patches](patches.md), and
[Data corrections](../dev_overview/data_corrections.md) for what the parse
corrects by itself).

**Split it when one file is too coarse.** Any block can move into its own file
(`users: users.yaml`, `clusters: clusters.yaml`, …), pulled in by `$include`
or the shorthand, and you can have several _root_ configs — `api.yaml`,
`job.yaml`, `health_check.yaml` — that share those subfiles. That is how one
site runs the API, the cron jobs, the health checks and the notifications on
different schedules or machines while each process still gets exactly the
config it needs. `sarc encrypt rotate` finds the neighbouring roots
automatically. See [Config reference](config.md).

**Encrypt the secrets before the file leaves your machine.**
`SERIEUX_PASSWORD='...' serieux patch -m sarc.config:Config file.yaml:sarc`
encrypts every `Secret` field ([Encryption](config.md)); the scraper section
needs its per-plugin command
([Secrets](user_scrapers.md)). From then on, every process that loads the
config — API and jobs alike — must have `SERIEUX_PASSWORD` in its environment.

**Check the file loads:**

```bash
SARC_CONFIG=/path/to/config.yaml uv run python -c "from sarc.config import config; print(list(config.clusters))"
```

This parses, validates and decrypts the whole config; a typo or a bad
`$include` fails here with the path of the offending key.

## 4. Give the API a report storage folder

`POST /upload-report` stores uploaded Markdown reports **on disk**, and `/reports`
reads them back from there. Without a storage folder the API still starts, but
both answer 503 — the feature is silently off rather than broken loudly.

**Pick the path and set `storage`.** It is a top-level key of the `sarc` block —
not under `server`:

```yaml
sarc:
  storage: /var/lib/sarc/storage
```

Leave `storage` out entirely only if you want uploads off: unset is a supported
state, and both the endpoint and the browse pages answer 503 with
`Storage directory not configured`.

Do not confuse it with `cache`. That one holds the data the fetch steps write for
the parse steps to read, plus the lock file for database operations; `storage`
holds only reports, and it is the one the API writes to. They can live in
different places.

**Make it persistent.** The folder is the only copy: uploads are not recorded in
any table, so there is nothing to rebuild them from. On a host with a durable
disk, that is already true; on a platform that resets the container filesystem
between revisions or restarts, mount a persistent volume at that path or the
reports disappear on the next deploy. Include the folder in whatever backs the
instance up.

**Make it writable by the API process — and only by it.** The upload creates the
directory tree itself, `<storage>/<subdirectory>/<category>/`, when the first
report of a category arrives, so nothing needs pre-creating. What has to be right
is the permission on the _nearest parent that already exists_: the API user must
be able to write there.

```bash
mkdir -p /var/lib/sarc && chown sarc: /var/lib/sarc
```

Keep the write permission to the API user: the fetch and parse jobs never write
there, so nothing else needs it, and the folder's contents are text posted by
anyone on the network. For the same reason, do not also expose the folder over
HTTP (a static alias on the web server, a share, anything that lets a browser
fetch it directly): `/reports` is the supported way to read it, and it renders
reports with HTML escaped.

**Choose the subdirectory and the categories.** Both live under
`server.report_upload`, and both default to something workable:

```yaml
sarc:
  server:
    report_upload:
      subdirectory: reports # under storage
      categories: ["codebase-optimization"] # what uploaders may name
      max_size: 524288 # per report, bytes
      max_per_ip: 5
      max_total: 200
```

`categories` is the whitelist of `category` values the endpoint accepts; each one
becomes a subdirectory of `subdirectory`. A name that is `.` or `..`, or that
contains a path separator, is refused when the config is _loaded_ — so a typo
there fails the whole config rather than surprising you on the first upload.
Leaving a category out of the list later does not delete what was already
uploaded to it, it only stops new uploads.

**Check it before going further.** Upload one report, look for the file, then
read it as an admin:

```bash
echo '# hello' > hello.md
curl -X POST 'https://<host>/upload-report?category=codebase-optimization' \
     -F 'file=@hello.md;type=text/markdown'
ls /var/lib/sarc/storage/reports/codebase-optimization/
```

```
{"filename":"hello-20261211T143012-9f19c2ab.md","category":"codebase-optimization","size":8}
```

Then open `/reports` as an admin: the category and the report should be listed
and readable. If it does not work, the status code says where you are:

| You get                   | It means                                                                                      |
| ------------------------- | --------------------------------------------------------------------------------------------- |
| 503                       | `storage` is unset, or the API loaded a different config than you edited                      |
| 400, unknown category     | the `category` you posted is not in `categories`                                              |
| 400, must be a `.md` file | the uploaded _name_ does not end in `.md` — the content is never checked                      |
| 500                       | the path could not be created or written: permissions, or a read-only mount                   |
| 429                       | the rate limiter is working; wait out `Retry-After`, or the limit is too tight for this check |

**Plan for growth.** Nothing prunes reports: `max_size` bounds one file, nothing
bounds the directory. Decide retention, and clean-up, outside SARC.

For how the endpoint behaves — the order of its checks, the rate limiter, the
names it writes — see [Report uploads](../dev_overview/report_uploads.md).

## 5. Set up authentication

The OAuth manager the API logs people in with, the capability list, and who has
which capability.

**Register an OAuth client** (one-time, at the identity provider). For Google:
create an OAuth 2.0 Web-application client ID in the workspace project, with
`https://<sarc-host>/auth` as its authorized redirect URI.

**Fill `server.auth`** with the discovery URL, the client id, the client secret
and a signing `secret_key` — the last three encrypted, and the scope
`openid email`. Pin the identity domain with `client_kwargs.hd`. Setting
`auth: null` turns authentication off entirely and makes every caller an
admin: a fine local development mode, never a production one.

**Set the capabilities.** The graph needs `query` and `user_management`
(`admin` exists always and implies everything). Production grants
`default_capabilities: [query]` — everyone authenticated can query _their own_
data — and `guest_capabilities: []`, so nothing is reachable anonymously.

**Write the grant file with the first admin in it.** `capabilities.user_file`
points at a YAML map of email → capabilities; give your own address `admin`
there. Editing the file by hand is the only way to bootstrap, and it stays the
fallback when the API is down; from then on, grants move through the
`/manage_capabilities/*` routes.

> [!NOTE]
> `query` alone does not let a person see data: their email must match a user
> row in the database, which is what step 7 produces. An authenticated user
> getting 403 is a scraping problem, not an auth problem.

The check for this step is the login itself, which needs the API — do it in
step 12. [Authentication & access control](authentication.md) covers the keys,
the tokens (user tokens and `@service` accounts), and key rotation.

## 6. Import the config into the database

`python -m sarc.db` pushes the config's reference data into the schema: the
clusters, the RGU reference, the cluster fetch timestamps read back from the
cache, and the target-shares CSV (`target_shares` key; set it to null to skip
that import).

```bash
SARC_CONFIG=/path/to/config.yaml uv run python -m sarc.db
```

It is needed after _every_ code or config change that touches clusters, RGU
weights or shares — which makes it part of every deploy, right after
`alembic upgrade head`. Skipping it breaks other operations in strange ways,
as [Command line commands](cli.md) warns.

Check with any SQL client: `select name from clusters;` should list the
clusters of the config. (Once the API runs, `GET /v0/cluster/list` says the
same thing.)

## 7. Configure the user scrapers

The scraper plugins that turn the organisation's systems into people, and the
mapping files they need. This comes before the cluster scraping on purpose:
the users the scrapers produce are what the `query` capability checks (step 5)
and what `sarc parse jobs` matches jobs against (step 9).

**Choose the sources and put the most trustworthy first.** Under
`sarc.users.scrapers`, one entry per source: at Mila that is `mila_ldap`
(the authoritative cluster accounts, over LDAPS with a client certificate) and
`mymila` (member types and supervisors, from the data warehouse), plus
file-based plugins for the exports SARC cannot pull by itself and `manual` for
identity links no source can express. When two sources disagree about a
person, the first entry wins. The section changes most, so it usually earns
its own `users.yaml`.

Another organisation's systems will not have ready-made plugins: the
file-based plugins only need a CSV, and anything else is a small Python
package — both routes are in [User scrapers](user_scrapers.md).

**Encrypt each plugin's secrets with its own serieux command** — the generic
config pass does not reach the scraper section ([Secrets](user_scrapers.md)) —
and remember `SERIEUX_PASSWORD` must be in the environment at
`sarc fetch users` time.

**Run the pair once now**, so real users are in the database before anyone
tries to use the API:

```bash
SARC_CONFIG=/path/to/config.yaml uv run sarc fetch users
SARC_CONFIG=/path/to/config.yaml uv run sarc parse users
```

This touches only the sources — directory, warehouse, CSV files — so it does
not wait on step 8.

**Check the log, not the exit code.** A scraper that fails contributes nothing
to the cache entry and the command still exits 0; the same is true of a
scraper that quietly returns stale data. After the parse, the users table
should hold one row per person, and the `users_collection` health check (step 10) is what catches duplicated emails or names later on.

If the parse stops on someone whose email changed identity, that is
[Merging changed emails](merge_emails.md).

## 8. Give SARC access to the clusters

Everything SARC needs to read each cluster, under `clusters.<name>`:

- **An account and an SSH key.** SARC only runs read-only commands over SSH —
  `cat` of the `slurm.conf` and `sacct` runs. Create a dedicated account on
  the login node, put its public key in `authorized_keys`, and point
  `private_key.file` at the matching key (next to the config) with its
  passphrase encrypted in `private_key.password`. `host` is the login node.
- **What to fetch.** `accounts` restricts the job fetch to those Slurm
  accounts (empty: everything). `sacct_bin` is the path to `sacct` — or to
  `fastsacct`, the faster drop-in, which changes one parse rule (see
  [Command line commands](cli.md)); `slurm_conf_host_path` covers clusters
  whose `slurm.conf` is not at `/etc/slurm/slurm.conf`. `sacct_states_filter`
  turns on the per-state query for clusters whose slurmdbd misses jobs with
  the default window query. `diskusage` lists the disk-usage scrapers to run
  on the login node — leave it out to skip the cluster in
  `sarc fetch diskusage` (step 9).
- **What the cluster means in time and space.** `timezone` and `start_date`
  (the fetches never go back past it); `user_domain`, the identity domain this
  cluster's accounts belong to, which must match what the user scrapers
  declare about the cluster (step 7).
- **Optional extras.** `prometheus_url`, when the cluster exposes its
  [slurm-job-exporter](https://github.com/guilbaults/slurm-job-exporter) data
  — without it the job statistics are simply absent. `gpus_per_nodes` maps
  each node's Slurm GPU names to the canonical names that drive RGU values;
  a GPU name missing from it is what `HarmonizedGpuTypeCheck` alerts on
  ([Health checks](health_checks.md)).
- **Patience.** `timeout` and `timeout_ssh` bound each command and the
  connection; a cluster that exceeds them is skipped for the run, not retried.

**Test each cluster before scheduling it:**

```bash
SARC_CONFIG=... uv run sarc fetch slurmconfig -c <cluster>
SARC_CONFIG=... uv run sarc parse slurmconfig
SARC_CONFIG=... uv run sarc fetch jobs -c <cluster> --intervals 2026-12-10T12:00-2026-12-10T13:00
SARC_CONFIG=... uv run sarc parse jobs
```

A recent one-hour manual window (UTC) keeps the test small; the parse should
insert rows, because the users from step 7 are already in the database.
`parse jobs` rejects jobs it cannot match or that look wrong — the full list
of filters and corrections is [Data corrections](../dev_overview/data_corrections.md).

The keys themselves are in [Config reference](config.md).

## 9. Schedule the fetch and parse jobs

Every data stream is a `fetch`/`parse` pair — fetch writes the cache, parse
fills the database and remembers where it stopped
([fetch and parse split](cli.md)). Put them on your scheduler — cron, systemd
timers, a platform's job runner — with `SARC_CONFIG` and `SERIEUX_PASSWORD` in
the environment, one run per stream at a time.

**The streams, in dependency order:**

| Order | Stream               | Commands                                                                              | Cadence that works                     |
| ----- | -------------------- | ------------------------------------------------------------------------------------- | -------------------------------------- |
| 1     | users                | `sarc fetch users`, `sarc parse users`                                                | daily, or hourly if people appear fast |
| 2     | slurmconfig          | `sarc fetch slurmconfig -c <all>`, `sarc parse slurmconfig`                           | daily; hardware moves slowly           |
| 3     | jobs                 | `sarc fetch jobs -c <all> -a 60 --max_intervals N`, `sarc parse jobs`                 | hourly (the `-a 60` intervals)         |
| 4     | prometheus           | `sarc fetch prometheus -c <all> --max_jobs N --after <date>`, `sarc parse prometheus` | often, in capped batches               |
| 5     | diskusage (optional) | `sarc fetch diskusage -c <all>`, `sarc parse diskusage --since <date>`                | daily if configured; parse is manual   |

**Let the interval machinery catch up for you.** `fetch jobs` resumes from the
database timestamp (from `start_date` the first time) and walks forward oldest
first; `--max-intervals` is what turns a months-long backlog into bounded
runs. `fetch prometheus` works the same way on its own terms — finished jobs
that were never successfully queried — and `--max_jobs` caps each run per
cluster; a job can only get its statistics after it ends, so fresh jobs
missing theirs is normal. Parses can run right after their fetch or on a
schedule of their own: they pick up where the last parse left off either way.

**Optional: disk usage.** If the clusters of step 8 have a `diskusage` list,
add `sarc fetch diskusage -c <all>` and `sarc parse diskusage --since <date>` to
the schedule. Unlike the other parses this one keeps no resume watermark:
`--since` is mandatory, nothing is remembered between runs, and parsing twice
over a window duplicates the reports — track the last parsed date yourself
(the fetch writes one timestamped entry per run, so the cache tells you what
should have been parsed).

> [!WARNING]
> The diskusage stream is untested in production and may have strange
> problems. It is exercised only against recorded DRAC reports in the test
> suite; no live deployment runs it today. Expect rough edges: the parser
> asserts on the exact DRAC report layout and dies on an unexpected line
> (`diskusage_report` is DRAC's tool, another organisation's clusters will not
> have it), a failed fetch is logged and skipped with exit code 0, and the
> insert-only parse means a botched run must be cleaned up with SQL. The
> cache entries are never touched by the parse, so you can always fix the
> problem and re-parse. The commands and their options are in
> [Command line commands](cli.md).

**Optional: usage notifications.** If the instance sends usage and underusage
reports over Slack (the `notifications` block), it rides the same scheduler
with a weekly `sarc usage refresh-store` followed by `sarc usage notify
--send`. [Usage notifications](../dev_overview/usage_notifications.md) covers
the config and the cycle.

## 10. Schedule the health checks

**Enable a starting set of checks** under `health_monitor.checks`, one entry
per `$class` with its parameters ([Health checks](health_checks.md) lists them
all with defaults). The set that watches the pipeline you just built:
`cluster_response` (per cluster, via `parameterizations`), `old_running_jobs`
with `depends: cluster_response`, `users_collection`,
`temporary_cache_file`, `prometheus_stats_coverage` when you fetch Prometheus,
and the two size checks with real `limit`s — their default of 0 fails
constantly.

**Run them on a schedule:**

```bash
SARC_CONFIG=/path/to/config.yaml uv run sarc health run --all
```

The command exits 0 even when checks fail, so do not wire its exit code to
alerting — either set `logging.slack` and it posts the alerts (the last 15) to
the channel when it ends, or scrape the logs. Results land in the database:
`sarc health list` prints each check's last result, and `GET /v0/health/list`
serves the same once the API is up.

A dedicated root config (`health_check.yaml`) sharing only `db` and `cache`
with the others is all the config this job needs.

## 11. Run the API server

**Start uvicorn behind the reverse proxy**, the way `Procfile` does:

```bash
SARC_CONFIG=/path/to/config.yaml SERIEUX_PASSWORD=... \
uv run uvicorn sarc.api.main:app --host 0.0.0.0 --port $PORT --proxy-headers --forwarded-allow-ips '*'
```

`SARC_CONFIG` and `SERIEUX_PASSWORD` must be in the environment.

**Keep the proxy flags honest.** `--proxy-headers` makes uvicorn read
`X-Forwarded-For`, so `request.client.host` is the real caller — that is what
makes the per-IP rate limit of `POST /upload-report` (step 4) per caller
instead of per proxy. The price is `--forwarded-allow-ips '*'` trusting the
header from _anyone_ who reaches the socket: expose uvicorn only to the proxy,
never directly to clients. TLS and the public host belong to the proxy, and
the host must be the one whose `/auth` redirect URI you registered in step 5.

**Smoke test:** `GET /docs` answering proves the process is up; an
unauthenticated `GET /v0/job/count` should be refused, not served — that is
`guest_capabilities: []` working. The endpoints and the client library are on
the [REST API page](../api.rst).

## 12. Check the deployment

The one pass that proves the instance is alive end to end, in order:

```bash
SARC_CONFIG=/path/to/config.yaml uv run sarc health run --all
SARC_CONFIG=/path/to/config.yaml uv run sarc health list
```

- No check ends ERROR, and every check has a recent result; the checks that
  watch the schedulers (`cluster_response`, `prometheus_stats_coverage`) are
  OK, which means the jobs of step 9 have really run.
- As the admin from step 5's grant file: log in through `/login`, and `/dash`
  loads with data.
- As that admin: `GET /v0/cluster/list` lists the clusters of step 6.
- As a normal user: get a token at `/token`, query `/v0/job/count` with it,
  and get back their own jobs — not everyone's. A 403 here means the user is
  not in the database: step 7, not step 5.
- Upload a report with step 4's `curl`, and read it back at `/reports`.

When everything passes, the instance is live. Day-to-day operations —
granting people, merging changed emails, running a repair script — are covered
by the pages linked from each step and the
[admin documentation index](README.md).
