# Dashboard

The Compute Utilization Dashboard, at `/dash/metrics`, shows how much GPU
compute each user and cluster was allocated, and how much of it was used. It
is made of *tiles*, each a chart or a table. This page explains how it is
built and why it counts what it counts. For users, see the
[user guide](https://docs.mila.quebec/userguides/compute_utilization_guidelines/dashboard/).

## Building blocks

| Piece | Where |
|---|---|
| JSON endpoints `/dash/metrics/*` | `sarc/api/metrics.py` |
| The page: one Jinja template, charts drawn by Plotly | `sarc/api/metrics.html` |
| One ready-made row per job: user, cluster, RGU, usage | `job_series` (`sarc/db/job_series.py`) |
| Per-day totals, for the bar plots | `job_series_day` (`sarc/db/job_series_day.py`) |

Both tables are described in [Database tables](db_tables.md).

The endpoints are left out of the OpenAPI schema: their only client is the page.

## RGU

**RGU** (Reference GPU Unit) is a weight per GPU model that puts different
GPUs on one scale. A job's RGU is its allocated GPU count times the weight of
its GPU type; **RGU·h** is RGU times hours.

The `gpurgudb` table keeps two weights per GPU type. They can differ only for
MIG slices, the parts of a GPU split into several smaller ones:

- `rgu`, the Mila weight, weighs a MIG slice as a share of its GPU;
- `drac_rgu`, the DRAC weight, takes the value DRAC sets for a MIG slice,
  where it sets one, and the Mila weight everywhere else. DRAC (the Digital
  Research Alliance of Canada) runs the national clusters; its values are in
  `sarc/client/rgumetrics.py`.

The dashboard and the usage notifications use `drac_rgu` only, on every
cluster, Mila clusters included (the `*_rgu_drac` and cost columns of
`job_series`). SARC monitors usage and waste on the DRAC clusters, and its
figures should come as close as possible to those DRAC would compute.

**Physical RGU, not billing.** The RGU comes from the GPU count. The Slurm
`billing` also counts the CPUs and memory a job reserves: it is the unit in
which Slurm charges an account for its usage, to set the priority of its jobs
(fair-share). On Mila it often exceeds the GPU count, and on the DRAC clusters
it is in another unit, which SARC converted back with the per-GPU billing
found in the `slurm.conf` of each cluster. That conversion left a job without
RGU whenever its GPU type had no billing entry, and tied the figures to the
billing setup of each cluster rather than to the GPUs used.

## What every plot counts

- **Same jobs everywhere: GPU jobs with a known RGU.** That is,
  `allocated_gres_gpu > 0` and a weight for the GPU type (`ELIGIBILITY` in
  `job_series.py`). A GPU job whose type could not be harmonized has no
  weight, so it is absent (see [Data corrections](data_corrections.md)).
- **Time is pro-rated.** A job counts in each period for the time it ran in
  it, and a window takes every job that ran in it, whatever its submit date.
  Otherwise a three-week job would fill one weekly bar, and the first bar of
  a range would miss the jobs submitted before it. A run, one execution of a
  job (a requeued job has several), ends at `start_time + elapsed_time`, not
  at `end_time`. Its slices then add up to its `elapsed_time`, on which the
  cost columns of `job_series` are built (`allocated_gpu_cost` is
  RGU × `elapsed_time`). So the dashboard counts a job for the same RGU·h as
  the usage notifications, which read those columns. A job that never ran
  counts nowhere.
- **Two exceptions, on purpose:** two views select jobs by submit time
  instead (see [Tiles](#tiles)). They describe jobs, not a slice of time.
- **UTC, half-open windows.** A window runs from midnight UTC of its start
  date to midnight UTC of its end date, end excluded. Period bounds are
  computed once in Python (`_iter_buckets`) and handed to SQL, so they do not
  depend on the time zone of the database session. Calendar weeks start on
  Monday, months on the 1st; fixed periods (`2w`, `12h`) step from the start
  date.

## Usage and waste

The usage of a job is its mean **SM occupancy** (`USAGE_STAT`). It decides
everything the dashboard calls used or unused, as well as the underusage
notifications; no page option changes it. It is the strictest of three GPU
metrics:

| Metric | Measures |
|---|---|
| GPU utilization | how often the GPU ran anything at all |
| SM active | on average, how many of the compute units of the GPU (SMs) had work, however little |
| SM occupancy | how full those SMs were |

A job that fills a quarter of every SM, all the time, reads 100 % GPU
utilization and 100 % SM active, but 25 % SM occupancy: only occupancy shows
that three quarters of each SM stay empty. It measures how much of the GPU a
job fills, not how efficient its computations are.

The dashboard splits the RGU·h of each job into four efficiency levels:

| Level | Per job |
|---|---|
| Used | RGU·h × usage |
| Critical waste | RGU·h × (15 % − usage), when usage is below 15 % |
| Acceptable idle | the rest of the measured RGU·h |
| No data | the RGU·h of jobs without a measurement |

For example, a job of 100 RGU·h at 10 % usage splits into Used 10, Critical
waste 5 (100 × (15 % − 10 %)) and Acceptable idle 85.

**No data is not zero.** A job without a usage measurement (NULL or NaN) adds
to the allocated total and to *No data*, never to used or unused. A job on a
node in NVML mode always lands in *No data*: the GPU metrics of such a node
come from NVML, which gives no SM occupancy. The false zeros SARC detects,
from blocked DCGM profiling counters, are dropped at parse time: such a job
lands in *No data*, not in unused. [Data corrections](data_corrections.md)
explains the two modes, NVML and DCGM, and these false zeros.

- Critical waste is computed job by job, then summed: a job above 15 % does
  not make up for the waste of another.
- The 15 % (`MIN_USAGE`) is a constant, not a parameter: `job_series_day`
  stores the waste computed with it.
- Means are weighted by RGU·h, over measured jobs only: the mean usage of a
  set of jobs is their Used RGU·h over their measured RGU·h.

## Tiles

| Tile | Endpoint | Shown to | Shown by default |
|---|---|---|---|
| RGU allocated vs efficiency levels | `rgu_usage` | everyone | yes |
| RGU by cluster | `rgu_by_cluster` | everyone | yes |
| Job table | `jobs` | everyone | yes |
| Metric trend (mean/max) | `metric_trend` | admins | yes |
| RGU by user | `rgu_by_user` | admins | yes |
| GPU jobs count per period | `job_counts` | admins | no |
| Elapsed / wait vs limit (heatmaps) | `job_times_vs_limit` | admins | no |
| Metric density | `metric_distribution` | admins | no |
| Metric comparison | `metric_comparison` | admins | no |
| RGU vs target share | `target_shares` | admins | no |

### Shared behavior

- **Access.** Every request goes through the OAuth login. A user sees only
  their own jobs; an admin sees all jobs and can preview the dashboard as a
  given user (`?as_user=<email>`). The backend does the scoping, not the
  page. Only `target_shares` refuses non-admins; the endpoints behind the
  other admin tiles just scope their data like the rest.
- **Layout.** Users get the first three tiles, fixed. Admins start from the
  five tiles shown by default, then add, remove or replace tiles; the layout
  is kept in the URL (`?plots=`), so it can be bookmarked.
- **Filters.** Clusters and job states apply to every tile; on *RGU vs
  target share*, the job states filter the consumption, not the target. The
  user filter (admins) applies to all but *RGU by user* and *RGU vs target
  share*.
- **Focus.** Clicking a bar of a period plot narrows the detail tiles (job
  table, heatmaps, density, comparison, RGU by user) to that period; the
  period plots only highlight it.

### Tile by tile

- **RGU allocated vs efficiency levels.** The bars stack the four efficiency
  levels of each period; the usage curve drawn over them is the Used share of
  their measured part. The *Whole range* view asks the backend for the range
  as one period, rather than recombining the per-period figures: a job that
  ran over several periods then counts once in the means.
- **RGU by cluster.** Each cluster keeps its color whatever the filters
  (`CLUSTER_COLOR_BY_NAME`).
- **Job table.** The usage of each job is shown next to GPU utilization and
  SM active; rows are shaded at 5, 15, 30 and 50 % usage, the grades of the
  user guide. Elapsed time, RGU·h and *Unused* (RGU·h × (1 − usage)) count
  only the part of the job inside the window; the usage means cover the
  whole job. Default sort: *Unused*, largest first.
- **RGU by user.** The bars split the RGU·h of each user over the window into
  the same four efficiency levels.
- **GPU jobs count per period.** In the *running* view, a job counts once in
  every period it ran in, so the counts do not add up to a number of jobs.
  The *submitted* view counts each job once, in the period of its submit
  time.
- **Elapsed / wait vs limit.** Both heatmaps select jobs by submit time, like
  the *submitted* job counts.
- **RGU vs target share.** A target share is the GPU budget of a cluster, or
  of one allocation on it (a compute grant to a group).
  - It comes from the CSV named by the `target_shares` key of the config:
    `data/allocations.csv` in this repository, by default and in production.
    `init_insert()` loads it, so a budget change ships with a deploy.
  - A job counts against it when its account is the allocation name or
    `<name>_gpu`; a budget without allocation name takes the whole cluster.
  - `rgu_year`, despite its name, is a number of RGUs (RGU-years per year).
    The target of a period is `rgu_year` × the hours of its overlap with the
    period of the share, budget days starting at midnight UTC. A period
    outside every share has no target (null, not 0).

## Performance choices

- **`job_series`** holds one ready row per job, maintained by triggers in the
  same transaction as each write. The view it replaced redid the joins at
  every read. The JSON `statistics` column was dropped for the same reason:
  do not add it back.
- **Finding the jobs of a window** goes through two indexes on the end of the
  run, `slurm_job_end(start_time, elapsed_time)`. Both are partial: they hold
  only the jobs every plot reads. `ran_between()` must keep its exact form for
  Postgres to use them. The submitted counts and the heatmaps select on submit
  time instead, through `ix_job_series_submit_time`; the bar plots that read
  `job_series_day` (below) use neither.
- **`job_series_day`** is a rollup, a table of precomputed totals: it sums the
  jobs per UTC day, cluster, user, job state and account. The bar plots read
  it when every period bound is a UTC midnight (`_rollup_covers`),
  `job_series` otherwise (hourly periods, for instance).
- **Keeping it fresh.** The rollup lags `job_series` until a refresh, which
  `sarc parse jobs|prometheus`, `init_insert()` and `sarc db backfill-series`
  run ([Database tables](db_tables.md) explains how). After any other write to
  job data, run `sarc db refresh-series-day`; add `--rebuild`, which
  recomputes the whole table, after changing `MIN_USAGE` or `USAGE_STAT`.
- **Job table.** Each page is found in two steps: the jobs of the window are
  sorted on `job_series` alone, which holds every common sort key, and only
  the ids of the page are kept; the display columns (cluster and user names,
  nodes, SM active) are then fetched for those ids only. The total is counted
  by a separate query: inside the page query (`count(*) OVER ()`), it would
  make every page process the whole filtered set and stop Postgres from
  splitting the work across several processes.
- Each request raises `work_mem`, the memory Postgres may use for a sort or a
  hash table before writing to disk, to 32 MB for its own transaction only.
- `sarc parse jobs|prometheus` ends with a VACUUM and ANALYZE
  (`sarc/db/maintenance.py`): on tables this big, Postgres by itself would
  only rarely clean up the rows each scrape rewrites and refresh the estimates
  its query plans rely on.

## Page state and tracking

- Filters, layout and tile options are saved in the localStorage of the
  browser, under a key hashed from (email, role, previewed user): a role
  change or a preview never reuses the settings of another view.
- Links in the usage notifications carry `?start=&end=`: the page opens on
  that window without saving it as a preference.
- Visits are reported to Betterstack, with the visitor's email and whether
  they are an admin. The `utm_*` parameters of notification links are removed
  from the address bar once read.

## Known gaps

- The Betterstack token and `environment: 'production'` are hard-coded in
  `metrics.html`: a dashboard run locally or in dev reports its visits to the
  production project.
- SARC does not fetch how much GPU memory a job fills
  (`slurm_job_memory_usage_gpu`). `gpu_memory`, the *Mem max* column of the
  job table, is how busy that memory was: the share of time it was read or
  written.
- `sarc parse slurmconfig` still fills `gpubillingdb`, the billing per GPU
  type of each cluster, but only the tests of that parse read it now. The
  cluster option `billing_is_gpu` now only decides whether that table is
  filled.
- The `jobs` endpoint still returns `billing` and accepts it as a sort key,
  though the job table no longer shows that column.
- The *GPU type RGU* column of the job table (the `gpu_type_rgu` key of the
  `jobs` endpoint) holds the DRAC weight, whereas `gpu_type_rgu` in `job_series`
  is the Mila weight.
