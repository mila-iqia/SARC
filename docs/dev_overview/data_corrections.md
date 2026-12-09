# Data corrections

SARC does not store what the clusters report as is. This page lists what is
corrected or filtered between the fetch and the database, and why.

A **run** is one execution of a Slurm job. A requeued job has several runs
under the same job ID, told apart by their submit time.

## The path of the data

```mermaid
flowchart LR
    sacct["sacct (SSH)"] -->|sarc fetch jobs| jc[(jobs cache)]
    jc -->|sarc parse jobs| sj[slurm_jobs]
    sj -.->|jobs to fetch| prom[Prometheus]
    prom -->|sarc fetch prometheus| pc[(prometheus cache)]
    pc -->|sarc parse prometheus| st[jobstatisticdb]
```

The caches keep the data exactly as fetched. When a bug in `sarc parse` is
fixed, parsing the cache again corrects the rows already in the database,
without fetching anything again. The tables are described in
[Database tables](db_tables.md).

## Jobs (sacct)

### What is fetched

`sarc fetch jobs` runs this on each cluster, over SSH (`fetch_raw` in
`sarc/scraping/jobs_utils.py`):

```
sacct [-A <accounts>] [-s <every state>] -X -S <start> -E <end> --allusers --json --duplicates
```

- `-X`: one line per job allocation, without the job steps.
- `--duplicates`: every run of a requeued job, not only the last one. Hence
  the job key in SARC: cluster, job ID and submit time.
- `-s <every state>`, when the cluster sets `sacct_states_filter`. Without
  `-s`, slurmdbd, the Slurm service that keeps the job records, picks the jobs
  of the window by their eligible time (the time a job could first start),
  and misses some; with `-s`, it picks them state by state, and finds more.
- `TZ=UTC` on the remote command (unless `ignore_tz_utc`), so that `-S` and
  `-E` are read as UTC.

Mila's production sets neither `sacct_states_filter` nor `ignore_tz_utc`
today: its sacct runs without `-s`, under `TZ=UTC`.

### Conversion

Two converters in `jobs_utils.py`: `_convert_json_job` for the `--json` output
of sacct, `_convert_json_fast` for the formats of `fastsacct`, a faster
replacement for sacct that reads the same Slurm records (a cluster uses it when
its `sacct_bin` points to it). Both apply the table below, except the rows
marked †: only `_convert_json_job` applies those.

| sacct gives | SARC stores | Why |
|---|---|---|
| text before the JSON | dropped | an SSH welcome message |
| † a Slurm version above 26.05 | parse error | the JSON layout changes between versions: better stop than misread |
| † a job without `group` | nothing | very old records, likely a configuration blunder |
| times at 0, `NO_VAL` or `INFINITE` | NULL | the "not set" and "unlimited" markers of sacct (`get_val32_sentinels`) |
| `time_limit` in minutes | seconds | like every other duration |
| a state list, e.g. `["PENDING", "REQUEUED"]` | its last item, `REQUEUED` | the flag comes after the base state. An older parser kept the first item, and requeued runs read PENDING. A run that has ended but still reads PENDING is logged. |
| a node list `cn-a[001-003]` | expanded and sorted; `None assigned` → empty | |
| a cluster name other than the configured one | the configured name, with a warning | |

The fast converter runs no version check, and a job without `group` raises
an error instead of being skipped. A JSONL stream with a line that is not
valid JSON, or a job count other than the `job_count` of its header, was cut
short: the parse stops, and nothing of that cache entry is committed.

### Filters when saving

`parse_cache_entry` in `sarc/scraping/jobs.py`:

- **Unknown cluster** in a cache key: the jobs under that key are skipped.
- **RUNNING past its time limit, and already in the database**: skipped. A
  corrupted slurmdbd on some clusters keeps finished runs RUNNING forever,
  their elapsed time growing past the limit
  ([Runs stuck in RUNNING](#runs-stuck-in-running)). Such a record must not
  overwrite what SARC already has; a run seen for the first time is still
  saved.
- **No SARC user** matches the cluster username of the job at submit time:
  skipped, and counted in a warning. Every stored job belongs to a known
  person.
- **Exact duplicates** in a batch: dropped. Slurm sometimes returns the same
  record twice, and one batch upsert cannot write a row twice.
- Everything else is upserted on (cluster, job ID, submit time): a new scrape
  of a run replaces all its columns.

### GPU type

The RGU of a job (see [Dashboard](dashboard.md)) needs a GPU name known to
the RGU table, `gpurgudb`. The Slurm names are local (`a100l`, `rtx8000`) and
sometimes wrong, so for GPU jobs only:

1. **From the nodes.** The Slurm config of the cluster, read by
   `sarc parse slurmconfig`, maps each node to its GPU (the node → GPU map,
   in `nodegpumappingdb`), as of the job start. If the nodes of the job hold
   exactly one GPU type, the job gets it; otherwise the type sacct gives in
   its TRES (the resources Slurm allocated to the job) is kept
   (`update_allocated_gpu_type_from_nodes`).
2. **Harmonized** to an IGUANE name, plus ` : <mig>` for a MIG slice (a part
   of a GPU split into several), through the `gpus_per_nodes` config of the
   cluster. IGUANE is the library that gives each GPU model one name and its
   RGU. If the nodes of the job give no name, or different ones, the type
   stays NULL.
3. **Repaired** at the end of `sarc parse jobs` by `fix_gpu_types`
   (`sarc/scraping/gpu_fixes.py`), which retries, node by node, the GPU jobs
   that have a Slurm type but no harmonized name. Nodes giving several names
   of equal RGU (an A100 PCIe and an A100 SXM, say) yield a compound name
   `"A, B"`, added to `gpurgudb` with that RGU. A harmonized name missing from
   `gpurgudb` is a configuration error: the parse stops.
4. **Overwritten** later by `sarc parse prometheus`, with the `gpu_type` label
   of the Prometheus series of the job, harmonized the same way.

## Prometheus statistics

### What is fetched

`sarc fetch prometheus` (`fetch_prometheus` in `sarc/scraping/prometheus.py`)
fetches the series of the jobs that ran and are no longer RUNNING;
[Command line commands](../admin_docs/cli.md) details the selection.
Prometheus labels the samples with the job ID, which all the runs of a
requeued job share: each run keeps only the samples between its own start and
end (`get_job_time_series_batched` in `sarc/scraping/series.py`).

The ten metrics come from the slurm-job-exporter, a program on each compute
node that publishes the metrics of the jobs running there:

| Metric | Prometheus series | Name in SARC |
|---|---|---|
| GPU utilization | `slurm_job_utilization_gpu` | `gpu_utilization` |
| SM active *| `slurm_job_sm_active_gpu` | `gpu_sm_active` |
| SM occupancy | `slurm_job_sm_occupancy_gpu` | `gpu_sm_occupancy` |
| fp16 activity | `slurm_job_fp16_gpu` | `gpu_utilization_fp16` |
| fp32 activity | `slurm_job_fp32_gpu` | `gpu_utilization_fp32` |
| fp64 activity | `slurm_job_fp64_gpu` | `gpu_utilization_fp64` |
| memory activity | `slurm_job_utilization_gpu_memory` | `gpu_memory` |
| power | `slurm_job_power_gpu` | `gpu_power` |
| CPU core usage | `slurm_job_core_usage` | `cpu_utilization` |
| system memory | `slurm_job_memory_usage` | `system_memory` |

(*) Before exporter 0.5, SM active was published as `slurm_job_utilization_gpu`
(see *SM active vs GPU utilization*, in [Corrections](#corrections)).

On each node, the exporter reads the GPU metrics with one of two NVIDIA
libraries. The library it uses is called its *mode*:

- **DCGM**, which also reads the profiling counters, or PROF: SM active, SM
  occupancy and the fp16/32/64 activity come from them, and so does memory
  activity in this mode;
- **NVML**, which reads only the basic metrics: a node in NVML mode publishes
  none of the PROF ones.

### Corrections

`compute_job_statistics` (`sarc/scraping/series.py`) reduces the samples of
each metric to mean, std, max, median, quartiles and the 5th percentile, one
`jobstatisticdb` row per metric. On the way:

- **Invalid samples are dropped**: the DCGM BLANK values (2**47 and up, meaning
  "no value") and NaN (`_filtered_points`). A metric left with no sample gets
  no row: no measurement, not a 0.
- **Units.** GPU percentages become ratios (÷ 100). CPU core usage becomes the
  share of time each core was busy, from 0 to 1. System memory becomes the
  share of the allocated memory in use, and is skipped when the allocation is
  0. Power stays in mW.
- **std divides by n, not n − 1** (`ddof=0`): the samples of a finished job
  are the whole population, and a single sample gives 0, not NaN.
- **SM active vs GPU utilization.** In DCGM mode,
  `slurm_job_utilization_gpu` carried SM active before exporter 0.5, and the
  true utilization since; in NVML mode it was always the true utilization.
  The exporter gives neither its version nor its mode, so
  `gpu_activity_series` infers them from the series of the job, checked in
  this order:

  1. The job has `slurm_job_sm_active_gpu`, which only exporter 0.5 and later
     publish. This series holds SM active, and `slurm_job_utilization_gpu`
     holds the true utilization.
  2. Otherwise, the job has `slurm_job_sm_occupancy_gpu`. DCGM reads SM
     occupancy and SM active together, so SM active was readable, yet it has
     no series of its own: the exporter is older than 0.5. So
     `slurm_job_utilization_gpu` holds SM active, and the job has no true
     utilization.
  3. Otherwise, SM active was not readable: NVML mode, or DCGM mode with PROF
     unreadable. In DCGM mode, an exporter older than 0.5 publishes no
     utilization when it cannot read SM active. So `slurm_job_utilization_gpu`,
     if present, holds the true utilization.
- **The ×100 of exporter 0.5.0.** In DCGM mode, 0.5.0 sent the utilization
  times 100: 50 % as 5000, 1 % as 100. Every other version sends 0 to 100, so
  a sample at 100 means 1 % under 0.5.0 and 100 % under any other.
  `rescale_gpu_utilization` judges each job by its samples, knowing which
  clusters ran 0.5.0, and when (`gpu_util_x100.py`):

  1. A sample above 100 comes from 0.5.0: it is divided by 100.
  2. A job whose samples are all multiples of 100, one of them above 100, ran
     0.5.0: its samples at 0 and 100 from the 0.5.0 period of its cluster are
     divided too (100 becomes 1).
  3. A job sampled only at 0 and 100, with a 100 while its cluster ran 0.5.0,
     could be at 1 % or 100 %: its utilization is dropped.
- **PROF blackout.** When SM occupancy and memory activity both
  stay at exactly 0 while the GPU draws 100 W or more, the DCGM profiling
  counters were blocked: the job worked, the zeros are false. The six
  statistics read through those counters (SM active, SM occupancy, fp16/32/64
  activity, memory activity) are dropped; true utilization and power are
  kept. The rule is `dcgm_prof_blackout` in `sarc/scraping/dcgm.py`;
  `dcgm_prof_blackout_conditions`, next to it, is its SQL version, for
  queries.

## Patches

A deployment corrects its own data with patches: Python files in the
`patches` directory of the config, which every `sarc` command loads
(`sarc/cli/__init__.py`). A patch registers functions on hooks, named points
of the parse that call them (`sarc/patch/system.py`):

- every `sarc parse` starts with the `patch_db(sess)` hook;
- `sarc parse jobs` ends with the `patch_jobs(sess)` hook;
- parsing users runs `patch_usermatch(um)` on each scraped user match, before
  it is saved (`sarc/scraping/users.py`).

No patch ships with this repository. Mila's production keeps these in its
private config repository, `sarc-config`:

- `stuck_running_jobs` (`patch_jobs`) closes the stuck runs that no script
  can date, at an end estimated by hand
  ([Runs stuck in RUNNING](#runs-stuck-in-running)).
- `user_dates` (`patch_usermatch`) makes some cluster accounts valid from an
  earlier date, so that their older jobs still find their user instead of
  being skipped (*No SARC user*, in
  [Filters when saving](#filters-when-saving)).
- `id_matches` (`patch_usermatch`, `patch_db`) merges each DRAC account with
  the Mila account of the same person, as paired by the
  [manual user matching](../admin_docs/user_matching.md).
- `mila_ldap` (`patch_usermatch`, `patch_db`) replaces the old LDAP email of a
  person by the new one, and merges the duplicate user the change may have
  created ([Merging changed emails](../admin_docs/merge_emails.md)).

The jobs of a merged user go to the one kept (`merge_users`).

Three earlier `patch_db` patches repaired past data. Each ran at every
`sarc parse` until its file was deleted, and running it again changed nothing:

- the `gpu_utilization` rows that held SM active were renamed
  `gpu_sm_active`;
- the PROF statistics of past blackouts were deleted;
- the GPU jobs parsed before their nodes were in the node → GPU map received
  their GPU type.

## One-shot repairs

Parsing the whole cache again, as for a
[DB initialisation](../admin_docs/db.md), takes days on a large cache and,
for jobs, writes back the GPU types the Prometheus parse set (*Parsing jobs
again*, in [Known gaps](#known-gaps)). Rows stored before a parser fix were
therefore repaired once, by scripts in `scripts/` that touch only the rows to
fix (usage in each docstring):

| Script | Repairs |
|---|---|
| `fix_closed_pending_jobs.py` | requeued runs stored PENDING: re-parses the cache value that last wrote each one, and writes its state |
| `estimate_stuck_running_jobs.py`, `fix_stuck_running_jobs.py`, `scrape_stuck_running_jobs.py` | [runs stuck in RUNNING](#runs-stuck-in-running) |
| `fix_gpu_util_x100.py` | `gpu_utilization` rows stored with the ×100 of exporter 0.5.0 |
| `backfill_reservation_and_job_altered.py` | `reservation` and the `JOB_ALTERED` flag, added after the jobs were fetched: read back from the cache |

The scripts that write to the database update `job_series` through its
triggers, but leave `job_series_day` behind until the next
`sarc parse jobs|prometheus` or a `sarc db refresh-series-day`.

### Runs stuck in RUNNING

A corrupted slurmdbd can keep finished runs RUNNING, or lose their record:
they stay RUNNING in SARC too. They are closed in one of two ways:

- `estimate_stuck_running_jobs.py` finds an end for each, from the cache,
  else from Prometheus, and writes it to a fix file, which
  `fix_stuck_running_jobs.py` applies: state, end and elapsed time.
- `scrape_stuck_running_jobs.py` asks the cluster instead (`sacct -j`) and
  writes the answer to the cache, for the next `sarc parse jobs` to upsert.

The runs that neither can date, their record gone from slurmdbd, are closed
in Mila's production by the `stuck_running_jobs` patch, at an end estimated by
hand: the time of the incident, or half their time limit.

An end from Prometheus or by hand is not in the cache: parsing the cache again
reopens the run, until its fix file is applied again. The patch does it by
itself, after every `sarc parse jobs`.

## Known gaps

**Jobs (sacct)**

- **Jobs with several GPU types.** When the TRES hold several
  `gres/gpu:<type>` entries, the last one sets both the type and the count:
  the GPU count is too low.
- **Jobs skipped for lack of a user** are not retried when the user appears:
  parse the cache again (`sarc parse jobs --since`).
- **Parsing jobs again** writes back the sacct or node GPU type over the one
  the Prometheus parse set, and reopens the stuck runs whose end is not in the
  cache ([Runs stuck in RUNNING](#runs-stuck-in-running)).
- **Late changes in Slurm.** sacct lists a run only in the windows that
  overlap its life, from eligible time to end. Once the regular scrapes are
  past its end, a later change of its record (a stuck run finally closed,
  say) never reaches SARC: only `sacct -j` gets it, as
  `scrape_stuck_running_jobs.py` does.
- **GPU jobs without a harmonized type** have no RGU, so they are outside
  the dashboard. A job asking for any GPU (`--gres=gpu:1`), parsed before
  its nodes were in the node → GPU map, gets a type only from its
  Prometheus series or from parsing it again. Until then it has none, and no
  log says so: `fix_gpu_types` retries and logs only the jobs that carry a
  raw type.

**Prometheus statistics**

- **`-Inf` samples** pass `_filtered_points` (`-inf < 2**47`): one of them
  makes the mean `-inf` and the std NaN.
- **CPU core usage** (`cpu_utilization`) comes from a counter, the CPU time
  used so far on each core. `_counter_rates` divides the CPU time used between
  two samples by the time between them, without any check: two samples at the
  same time give a division by zero (an infinite or NaN usage), and a counter
  that goes down gives a negative usage.
- **An empty Prometheus answer** is never retried, even if the data arrive
  later.
- **Exporter versions mixed within a job** (nodes on different versions, or
  an upgrade while it ran): the job is judged as a whole, so some samples
  can be misread, as SM active or utilization, or as 1 % or 100 %.
