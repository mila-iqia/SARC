# Health checks

A health check looks for a problem in SARC's data: for example, a cluster whose
jobs are no longer fetched, or jobs that stay RUNNING forever. Each check is a
Python class. The config lists the checks to run, with their parameters.

## Running the checks

```
SARC_CONFIG=config_file.yaml sarc health run --all
SARC_CONFIG=config_file.yaml sarc health run --check check_name1 check_name2 ...
```

- `--all` runs all the checks of the config. A check runs after the checks it
  depends on (see `depends` below).
- `--check` runs only the checks named, in the order given. A name that is not
  in the config is ignored.
- `--dry-run` runs the checks without saving their results.
- `--config FILE` uses the configuration in FILE.

Run this command periodically, for example with cron.

For each problem it finds, a check logs a message at ERROR level, called an
alert below. Then it logs its result:

- `[name] OK`: the check found no problem;
- `[name] FAILURE`: the check found problems;
- `[name] ERROR`: the check crashed. The message gives the exception.

The command exits with 0 even when checks fail: read the logs to see failures.
If `logging.slack` is set in the config, the command also posts the alerts to
Slack when it ends (the last 15 at most).

The command saves the last result of each check in the database, in the
`healthcheckstatedb` table (see [Database tables](../dev_overview/db_tables.md)).
`sarc health list` prints these results: for each check, its parameters, its
last result with its date, and the error if the check crashed.

## Configuration

The checks go under `health_monitor` in the config. For example:

```yaml
sarc:
  health_monitor:
    checks:
      cluster_response:
        $class: "sarc.alerts.usage_alerts.cluster_response:ClusterResponseCheck"
        active: true
        time_interval: 2d
      old_running_jobs:
        $class: "sarc.alerts.usage_alerts.old_running_jobs:OldRunningJobCheck"
        active: true
        since: "2025-01-01T00:00Z"
        depends: cluster_response
```

Each key under `checks` is the name of a check. `--check` and `depends` use
these names. A check has the following fields:

- `$class`: the class of the check, written `module:ClassName`.
- `active`: required. With `false`, the check is not run.
- `depends`: the name of another check, or a list of names. These checks must
  be in the config. The check runs only if the last result of each of them is
  OK; otherwise it is skipped. In this example, if `cluster_response` does not
  end with OK, `old_running_jobs` is skipped.
- the parameters of the check, described below. A parameter not given takes its
  default value.

Durations are written like `90s`, `30m`, `12h`, `1d` or `1d12h`. Dates must be
in UTC, like `"2025-01-01T00:00Z"` (the `Z` means UTC). A date without a time
zone, or in another time zone, stops the config from loading.

### Parameterized checks

A check name can contain a placeholder in braces, like `{cluster}`. The values
of the placeholder are listed under `parameterizations`:

```yaml
sarc:
  health_monitor:
    parameterizations:
      cluster: [mila, narval]
    checks:
      my_check_{cluster}:
        $class: "sarc.alerts.usage_alerts.my_module:MyCheck"
        active: true
        depends: other_check_{cluster}
```

This entry creates two checks: `my_check_mila` and `my_check_narval`. In its
code, each check reads its value with `self.parameters["cluster"]`. The
placeholder in `depends` is replaced too: `my_check_mila` depends on
`other_check_mila`.

The existing checks never read `self.parameters`. So parameterizing one of them
only creates identical copies. To run an existing check with different
parameters, write one entry for each set of parameters.

## The checks

For each check, this section gives its `$class` value, what it checks, and its
parameters with their default values.

### Fetching and storage

#### ClusterResponseCheck

`sarc.alerts.usage_alerts.cluster_response:ClusterResponseCheck`

Checks that jobs are still fetched on each cluster. `sarc fetch jobs` fetches
the jobs of a cluster period by period. The check fails if the last period
fetched for a cluster ended more than `time_interval` ago.

- `time_interval` (default `7d`).
- `cluster_names` (default: all clusters): the clusters to check. A name that
  is not in the database is ignored.

#### PrometheusStatsCoverageCheck

`sarc.alerts.usage_alerts.prometheus_stats_coverage:PrometheusStatsCoverageCheck`

Checks that jobs get their Prometheus statistics. For each cluster, the check
looks at the jobs that `sarc fetch prometheus` queried during a period of
length `time_interval`. It fails if:

- the share of these jobs that got statistics is below `min_coverage`;
- or no job was queried at all. This usually means that
  `sarc fetch prometheus` stopped running.

The period ends at the most recent fetch already parsed by
`sarc parse prometheus`, not now: a job gets its statistics only when its fetch
is parsed.

- `time_interval` (default `1d`).
- `min_coverage` (default `0.5`): the minimum share, between 0 and 1.
- `cluster_names` (default: all clusters with a `prometheus_url`): the
  clusters to check.

#### TemporaryCacheFileCheck

`sarc.alerts.usage_alerts.temporary_cache_file:TemporaryCacheFileCheck`

Fails if the cache contains a file ending with `.current`. SARC writes each
cache file under a temporary name ending with `.current`, and renames it when
the write ends, even after an error. So a `.current` file remains only if a
process was killed while writing it, or is still writing it. No parameters.

#### CacheSizeCheck

`sarc.alerts.usage_alerts.disk_space:CacheSizeCheck`

Fails if the cache folder (`cache` in the config) takes more than `limit`
bytes, or if its size cannot be read. If the config has no cache, the check
passes.

- `limit` (default `0`): the maximum size, in bytes. Always set it: with 0, the
  check fails as soon as the cache holds any data.

#### DatabaseSizeCheck

`sarc.alerts.usage_alerts.disk_space:DatabaseSizeCheck`

Fails if the database takes more than `limit` bytes on disk, indexes included.

- `limit` (default `0`): the maximum size, in bytes. Always set it: with 0, the
  check always fails.

### Jobs and users

#### OldRunningJobCheck

`sarc.alerts.usage_alerts.old_running_jobs:OldRunningJobCheck`

Fails if the database has RUNNING jobs that should have ended: they started
more than their time limit ago. Their final state was never written to the
database.

The alert gives the number of such jobs. A job can have several rows in the
database, with the same cluster and job ID. For these jobs, the alert also
gives the state of their most recent row, with a count per state.

- `since` (default: all jobs): only check the jobs submitted since this date.

#### SameJobIdCheck

`sarc.alerts.usage_alerts.same_job_id:SameJobIdCheck`

Fails if a job ID appears in several rows of the database. Only the jobs
present during the period checked count: those submitted before the end of the
period, and not ended before its start. All clusters are compared together:
two jobs with the same ID on two clusters count as a duplicate. For each
duplicated ID, the alert gives its number of rows on each cluster.

- `time_interval` (default `7d`): the length of the period; `null` for no
  limit.
- `since` (default `null`): the start of the period. Without `since`, the
  period is the last `time_interval` before now. With `since`, the period
  starts at `since` and lasts `time_interval`, or never ends if
  `time_interval` is `null`.

#### UsersCollectionCheck

`sarc.alerts.usage_alerts.users_collection:UsersCollectionCheck`

Fails if two users have the same email or the same display name. Empty values
are ignored. SARC merges users from several sources into one table: if the
merge worked, no two users have the same email or display name. No
parameters.

### GPU types

#### HarmonizedGpuTypeCheck

`sarc.alerts.usage_alerts.harmonized_gpu_types:HarmonizedGpuTypeCheck`

Fails if GPU jobs have a GPU name from Slurm (`allocated_gpu_type`) but no
harmonized GPU name (`harmonized_gpu_type`). This usually means that the Slurm
name is missing from `gpus_per_nodes`, in the config of the cluster. GPU jobs
without a GPU name from Slurm are ignored.

The check logs one alert per cluster and Slurm name. The alert gives the number
of jobs and a few of their IDs, the most recent first.

- `time_interval` (default `1d`): only check the jobs submitted during the last
  `time_interval`; `null` for all jobs.
- `report_limit` (default `5`): the number of job IDs given in each alert.
- `cluster_names` (default: all clusters): the clusters to check. A name that
  is not in the config makes the check fail.

#### PrometheusGpuTypeCheck

`sarc.alerts.usage_alerts.prometheus_gpu_types:PrometheusGpuTypeCheck`

Fails if Prometheus reports a GPU type that the Slurm config of the cluster
does not list. The check asks Prometheus for the GPU types of the jobs running
now. It compares them with the GPU types of the last `slurm.conf` parsed by
`sarc parse slurmconfig`. If no `slurm.conf` was parsed for the cluster, the
check fails. Clusters without a `prometheus_url` are not checked.

- `cluster_name` (default: all clusters): the only cluster to check. A name
  that is not in the config makes the check crash (ERROR).

### GPU measurements

#### ZeroSmOccupancyPowerCheck

`sarc.alerts.usage_alerts.zero_sm_occupancy_power:ZeroSmOccupancyPowerCheck`

Fails if GPU jobs have false zero measurements. A job is reported if:

- its `gpu_sm_occupancy` max is 0;
- its `gpu_memory` max is 0;
- and its `gpu_power` max is at least `min_power_watts`.

A GPU that draws that much power is working, so the two zeros are false: the
DCGM profiling counters were blocked. When SARC computes the statistics of a
job, it already discards the job's profiling statistics if the job matches
this rule with the default `min_power_watts`. This check makes sure that none
remain.

The check logs one alert per cluster. The alert gives the number of jobs, and a
few of them with their power, the most recent first.

- `time_interval` (default `7d`): only check the jobs submitted during the last
  `time_interval`; `null` for all jobs. The default is long because SARC
  fetches the statistics of a job only after the job has ended.
- `min_power_watts` (default `100`): the power threshold, in watts.
- `report_limit` (default `5`): the number of jobs given in each alert.
- `cluster_names` (default: all clusters): the clusters to check. A name that
  is not in the config makes the check fail.

#### NodeGpuUsageCheck

`sarc.alerts.usage_alerts.gpu_usage:NodeGpuUsageCheck`

For each node, the check computes the share of the node's GPU jobs that used
the GPU type `gpu_type`. It fails if this share is below `threshold` for a
node. All nodes that ran GPU jobs are checked, even nodes that do not have this
GPU type: their share is 0. The check also fails if the database has no jobs.

- `gpu_type` (required): the GPU type, as a harmonized name or a Slurm name.
- `time_interval` (default `1d`): only count the jobs that ran during the last
  `time_interval`; `null` for all jobs.
- `minimum_runtime` (default `5m`): ignore the jobs that ran less than this
  during the period; `null` for no minimum.
- `threshold` (default `1.0`): the minimum share, between 0 and 1.
- `min_tasks` (default `0`): a node with fewer jobs is not checked, except on
  the clusters listed in `ignore_min_tasks_for_clusters` (default `[mila]`).

#### GpuUtilPerUserCheck

`sarc.alerts.usage_alerts.gpu_util_per_user:GpuUtilPerUserCheck`

For each user, the check computes the average GPU time used by their GPU jobs.
A user is identified by their login on the cluster (`cluster_user`). The GPU
time used by a job is: median of `gpu_utilization` × number of GPUs × run time
during the period. For example, a job that uses 2 GPUs at 50 % for 1 hour used
1 GPU-hour.

The check fails if the average of a user is below `threshold`. Jobs without a
`gpu_utilization` statistic, or with a median above 1, are ignored. If all the
jobs of a user are ignored, the check fails for this user. The check also fails
if the database has no jobs.

- `threshold` (required): the minimum average GPU time, as a duration like
  `1h`.
- `time_interval` (default `7d`): only count the jobs that ran during the last
  `time_interval`; `null` for all jobs.
- `minimum_runtime` (default `5m`): ignore the jobs that ran less than this
  during the period; `null` for no minimum.

### job_series

The `job_series` table holds a copy of each job, with columns computed from
other tables. Database triggers keep it up to date. The two checks below make
sure that `job_series` matches the tables it is computed from. A difference
means that a trigger has a bug, or that a write bypassed the triggers. In the
alerts, job IDs are database IDs (`slurm_jobs.id`), not Slurm job IDs.

#### JobSeriesWholeCheck

`sarc.alerts.usage_alerts.job_series_coherence:JobSeriesWholeCheck`

Checks the whole table on three points, and logs one alert for each point that
fails:

- every job has a row in `job_series`;
- a GPU job has an RGU value in `job_series` if and only if it has a
  harmonized GPU type in `slurm_jobs`;
- `gpu_sm_occupancy_mean` is filled in `job_series` if and only if
  `jobstatisticdb` holds the `gpu_sm_occupancy` of the job.

Its only parameter is `report_limit` (default `20`): the number of job IDs
given in each alert.

#### JobSeriesRecentCheck

`sarc.alerts.usage_alerts.job_series_coherence:JobSeriesRecentCheck`

For the jobs submitted during the last `time_interval`, the check recomputes
every column of `job_series` from the other tables. It fails if a stored value
differs from the recomputed one. The check reads every job of the period, so
keep `time_interval` short.

- `time_interval` (default `1d`). `null` is not allowed.
- `report_limit` (default `20`): the number of job IDs given in the alert.

## Writing a new check

1. Create a module in `sarc/alerts/usage_alerts/`. In it, write a dataclass
   that inherits from `HealthCheck` (`sarc/alerts/common.py`). The fields of
   the class are the parameters of the check. Each field must have a default
   value: Python requires it, because the last fields of `HealthCheck` have
   default values. For a required parameter, use an empty default value, and
   make `check()` fail when the value is empty, like `gpu_type` in
   `NodeGpuUsageCheck`.
2. Write the `check()` method. For each problem found, log an alert with
   `logger.error`, and name the cluster or the object concerned. At the end,
   return `self.fail()` if a problem was found, `self.ok()` otherwise. If
   `check()` raises an exception, the result is ERROR, and the traceback is
   saved.
3. Import `sarc.config` inside `check()`, not at the top of the module.
   Loading the config imports the check classes: if a check module imported
   `sarc.config` at the top, the two imports would loop.
4. Add the check to the config, with its `$class` and `active: true` (see
   [Configuration](#configuration)). The code needs no other change: there is
   no list of checks to update.
5. Test the check. Add it to `tests/functional/usage_alerts/health-test.yaml`.
   Then write a test in the same folder that runs it with
   `cli_main(["health", "run", "--check", name])` and verifies the alerts
   logged. `test_harmonized_gpu_types.py` is an example.
6. Describe the check on this page.

Example of a check:

```python
import logging
from dataclasses import dataclass

from sqlmodel import col, func, select

from sarc.alerts.common import CheckResult, HealthCheck
from sarc.db.users import UserDB

logger = logging.getLogger(__name__)


@dataclass
class UserCountCheck(HealthCheck):
    """Fails when the users table holds fewer than `minimum` users."""

    minimum: int = 1

    def check(self) -> CheckResult:
        from sarc.config import config

        with config.db.session() as sess:
            count = sess.exec(select(func.count(col(UserDB.id)))).one()
        if count < self.minimum:
            logger.error(f"{count} users in database, minimum required: {self.minimum}")
            return self.fail()
        return self.ok()
```
