This documents some command you will need to arrange to run wherever you deploy SARC.

# database maintenance

Whenever you update the code of the application you need to run:

`SARC_CONFIG=config_file.yaml alembic upgrade head`

to update the database structure and make sure it matches with the running code. Downgrading the SARC code with a live database is not supported. If you ever need to downgrade the code, drop the database a re-create it from the caches by re-running all the parse operations.

In addition, whenever you update the code OR the config, you should run

`SARC_CONFIG=config_file.yaml python -m sarc.db`

to import some of the config data in the database (clusters, RGU reference, ...). Skipping this step can break some other operations in strange ways.

# fetch and parse split

All data fetched by sarc has a fetch and a parse step. The fetch step will gather data and store in in a cached format in the sarc cache folder with minimal processing. A subsequent parse step is needed to actually interpret the data and insert it into the database.

A table keeps track of the last cache entry that was parsed and the parse commands automatically default to that. If you specify a manual `--since` date, it will overwrite the saved date after the first successfully parsed entry.

The cache format may evolve with time, but either the code will be able to read the old format, or a conversion script will be provided to migrate from the old to the new format. We will never abandon already-fetched data.

# slurmconfig

To fetch new data into the cache for the specified clusters, run:

`SARC_CONFIG=config_file.yaml sarc fetch slurmconfig -c cluster1 cluster2 ...`

The clusters must be present in the configuration.

To parse the fetched data run:

`SARC_CONFIG=config_file.yaml sarc parse slurmconfig`

# users

To fetch users data into the cache according to what is in the config file, run:

`SARC_CONFIG=config_file.yaml sarc fetch users`

and:

`SARC_CONFIG=config_file.yaml sarc parse users`

to parse the data.

# jobs

To fetch job data into the cache for the specified clusters, in 60 minutes intervals (`-a 60`) with a maximum of 24 intervals (`--max-intervals 24`) run:

`SARC_CONFIG=config_file.yaml sarc fetch jobs -c cluster1 cluster2 ... -a 60 --max-intervals 24`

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

# health

To run the health checks of the config, run periodically:

`SARC_CONFIG=config_file.yaml sarc health run --all`

To see their last results, run:

`SARC_CONFIG=config_file.yaml sarc health list`

[Health checks](health_checks.md) describes the checks and their configuration.
