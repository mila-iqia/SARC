# Dashboard

The Compute Utilization Dashboard, at `/dash/metrics`, shows how much GPU
compute each user and cluster was allocated, and how much of it was used. This
page explains how it is built and why it counts what it counts. For users, see
the [user guide](https://docs.mila.quebec/userguides/compute_utilization_guidelines/dashboard/).

## Building blocks

| Piece | Where |
|---|---|
| JSON endpoints `/dash/metrics/*` | `sarc/api/metrics.py` |
| The page: one Jinja template, charts drawn by Plotly | `sarc/api/metrics.html` |
| One ready-made row per job: user, cluster, RGU, usage | `job_series` (`sarc/db/job_series.py`) |
| Per-day totals, for the bar plots | `job_series_day` (`sarc/db/job_series_day.py`) |

The endpoints are left out of the OpenAPI schema: their only client is the page.

**Access.** Every request goes through the OAuth login. A user sees only their
own jobs. An admin sees everyone's, gets more tiles, can arrange them, and can
preview the dashboard as a given user (`?as_user=<email>`). The backend does
the scoping, not the page. Only `/target_shares` refuses non-admins; the
endpoints behind the other admin tiles just scope their data like the rest.

## What every plot counts

**RGU** (Reference GPU Unit) is a weight per GPU model that puts different
GPUs on one scale. A job's RGU is its allocated GPU count times the weight of
its GPU type; **RGU·h** is RGU times hours.

`gpurgudb` holds two weights per GPU type: `rgu`, Mila's, and `drac_rgu`,
DRAC's. They differ only for the MIG slices (parts of a split GPU) that DRAC
sets a value for: Mila weighs a slice as a share of its GPU
(`sarc/client/rgumetrics.py`). The dashboard and the usage notifications use
`drac_rgu` only (the `*_rgu_drac` and cost columns of `job_series`). SARC also
monitors usage and waste on DRAC's clusters, and its figures should come as
close as possible to those DRAC would compute; Mila's weights could count more
or less than DRAC does.

- **Same jobs everywhere: GPU jobs with a known RGU.** That is,
  `allocated_gres_gpu > 0` and a weight for the GPU type (`ELIGIBILITY` in
  `job_series.py`). A GPU job whose type could not be harmonized has no
  weight, so it is absent (see [Data corrections](data_corrections.md)).
- **Time is pro-rated.** A job counts in each period for the time it ran in
  it, and a window takes every job that ran in it, whatever its submit date
  (PR #622). Otherwise a three-week job would fill one weekly bar, and the
  first bar of a range would miss the jobs submitted before it. A run spans
  `[start_time, start_time + elapsed_time)`: built on `elapsed_time`, like the
  cost columns, its slices add up to the whole job. A job that never ran
  counts nowhere.
- **Two exceptions, on purpose:** the *submitted* view of the job counts and
  the two time-limit heatmaps select jobs by submit time. They describe jobs,
  not a slice of time.
- **UTC, half-open windows.** A window runs from midnight UTC of its start
  date to midnight UTC of its end date, end excluded. Period bounds are
  computed once in Python (`_iter_buckets`) and handed to SQL, so they do not
  depend on the database session's time zone. Calendar weeks start
  on Monday, months on the 1st; fixed periods (`2w`, `12h`) step from the
  start date.

## Usage and waste

- **One usage metric: the mean SM occupancy** (`USAGE_STAT`). It decides
  everything the dashboard calls used or unused, the job table colours and
  the underusage notifications. It is not a choice in the page (PR #643): GPU
  utilization only says how often the GPU ran anything, so one small kernel
  running all the time reads 100 %. The page's intro dialog explains the
  three metrics.
- **Physical RGU, not billing.** The RGU comes from the GPU count (PR #535,
  #564). Slurm's `billing` also counts the CPUs and memory a job reserves (it
  is a fair-share unit): on Mila it often exceeds the GPU count, and on DRAC's
  clusters it is in another unit, which SARC converted back with each
  cluster's per-GPU billing from `slurm.conf`. That conversion left a job
  without RGU whenever its GPU type had no billing entry, and tied the figures
  to each cluster's billing setup rather than to the GPUs used.
- **No data is not zero.** A job without a usage measurement (NULL or NaN)
  adds to the allocated total and to *No data*, never to used or unused.
  False zeros never get there: when DCGM's profiling counters were blocked,
  the parse drops the statistics read through them, so the job lands in
  *No data*, not in unused (see [Data corrections](data_corrections.md)).

The bars of *RGU allocated vs efficiency levels* split each job's RGU·h:

| Segment | Per job |
|---|---|
| Used | RGU·h × usage |
| Critical waste | RGU·h × (15 % − usage), when usage is below 15 % |
| Acceptable idle | the rest of the measured RGU·h |
| No data | the RGU·h of jobs without a measurement |

- Critical waste is computed job by job, then summed: a job above 15 % does
  not make up for another's waste (PR #593).
- The 15 % (`MIN_USAGE`) is a constant, not a parameter: `job_series_day`
  stores the waste computed with it (PR #762).
- The job table shades its rows at 5, 15, 30 and 50 % usage, the grades of
  the user guide.
- Means are weighted by RGU·h, over measured jobs only, so the usage curve
  drawn over the bars is exactly their Used share.
- The *Whole range* view asks the backend for the range as one period, rather
  than recombining the per-period figures (PR #622).

## Tiles

| Tile | Endpoint | Shown to |
|---|---|---|
| RGU allocated vs efficiency levels | `rgu_usage` | everyone |
| RGU by cluster | `rgu_by_cluster` | everyone |
| Job table | `jobs` | everyone |
| GPU jobs count per period | `job_counts` | admins |
| Metric trend (mean/max) | `metric_trend` | admins |
| Elapsed / wait vs limit (heatmaps) | `job_times_vs_limit` | admins |
| Metric density | `metric_distribution` | admins |
| Metric comparison | `metric_comparison` | admins |
| RGU by user | `rgu_by_user` | admins |
| RGU vs target share | `target_shares` | admins |

- **Layout.** Users get the first three tiles, fixed. Admins arrange theirs;
  the layout is kept in the URL (`?plots=`), so it can be bookmarked.
- **Filters.** Clusters and job states apply to every tile; on *RGU vs
  target share*, the job states filter the consumption, not the target. The
  user filter (admins) applies to all but *RGU by user* and *RGU vs target
  share*.
- **Focus.** Clicking a bar of a period plot narrows the detail tiles (job
  table, heatmaps, density, comparison, RGU by user) to that period; the
  period plots only highlight it.
- **Job table.** Elapsed time, RGU·h and *Unused* (RGU·h × (1 − usage))
  count only the part of the job inside the window; the usage means are the
  whole job's. Default sort: *Unused*, largest first.
- **Job counts.** A job counts once in every period it ran in, so the counts
  do not add up to a number of jobs; the *submitted* view counts each job
  once.
- **RGU vs target share.** A target share is a cluster's GPU budget (PR #720,
  #732), loaded by `init_insert()` from the CSV the config's `target_shares`
  names: `data/allocations.csv` in this repository, by default and in
  production, so a budget change ships with a deploy. A job counts against it
  when its account is the allocation name or `<name>_gpu`; a budget without
  allocation name takes the whole cluster. Budget days start at midnight
  UTC. The target of a period is `rgu_year` × the hours of its overlap with
  the share's period; a period outside every share has no target (null,
  not 0). No user filter: a budget covers all users.
- **RGU by cluster.** Each cluster keeps its colour whatever the filters
  (`CLUSTER_COLOR_BY_NAME`).

## Performance choices

- **`job_series`** holds one ready row per job, maintained by triggers in the
  same transaction as each write (PR #644). The view it replaced redid the
  joins at every read. The JSON `statistics` column was dropped for the same
  reason (PR #608): do not add it back.
- **Finding a window's jobs** goes through two partial indexes on the run's
  end, `slurm_job_end(start_time, elapsed_time)`, restricted to the jobs every
  plot reads. `ran_between()` must keep its exact form for Postgres to use
  them. The submitted counts and the heatmaps select on submit time instead,
  through `ix_job_series_submit_time`; the bar plots that read the rollup
  (below) use neither.
- **`job_series_day`** sums the jobs per UTC day, cluster, user, job state and
  account (PR #762). The bar plots read it when every period bound is a UTC
  midnight (`_rollup_covers`), `job_series` otherwise (hourly periods, for
  instance). Triggers on `job_series` only mark the (day, user) pairs a write
  touches; a refresh recomputes those pairs from `job_series`. It runs after
  `sarc parse jobs|prometheus`, `init_insert()` and
  `sarc db backfill-series`, and the rollup lags until then. After any other
  write to job data, run `sarc db refresh-series-day`; add `--rebuild`, which
  recomputes the whole table, after changing `MIN_USAGE` or `USAGE_STAT`.
- **Job table.** A page of job ids is sorted on `job_series` alone, and the
  display columns are joined afterwards. The total is a separate query, which
  Postgres can run in parallel (PR #535).
- Each request raises `work_mem` to 32 MB for its own transaction only.
  `sarc parse jobs|prometheus` ends with a VACUUM and ANALYZE
  (`sarc/db/maintenance.py`).

## Page state and tracking

- Filters, layout and tile options are saved in the browser's localStorage,
  under a key hashed from (email, role, previewed user): a role change or a
  preview never reuses another view's settings.
- Links in the usage notifications carry `?start=&end=`: the page opens on
  that window without saving it as a preference.
- Visits are reported to Betterstack, with the visitor's email and whether
  they are an admin (PR #680, #697). The `utm_*` parameters of notification
  links are removed from the address bar once read.

## Known gaps

- The Betterstack token and `environment: 'production'` are hard-coded in
  `metrics.html`: a dashboard run locally or in dev reports its visits to the
  production project.
- SARC does not fetch how much GPU memory a job fills
  (`slurm_job_memory_usage_gpu`). `gpu_memory`, the job table's *Mem max*,
  is how busy that memory was: the share of time it was read or written.
- `sarc parse slurmconfig` still fills `gpubillingdb`, each cluster's billing
  per GPU type, but since PR #564 only the parse's own tests read it. The
  cluster option `billing_is_gpu` now only decides whether that table is filled.
- The `jobs` endpoint still returns `billing` and accepts it as a sort key,
  though the job table has not shown that column since PR #593.
- The job table's *GPU type RGU* column (the `gpu_type_rgu` key of the `jobs`
  endpoint) holds DRAC's weight, whereas `gpu_type_rgu` in `job_series` is
  Mila's.
