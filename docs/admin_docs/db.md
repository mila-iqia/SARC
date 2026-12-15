The sarc database is not considered the primary source of the data, the cache is. If you backup your cache, you will be able to recreate the database from it in the case of disk failure.

That being said, all the web application code reads from the database since it is much faster than searching through the cache.

# DB initialisation

Once you have a PostgreSQL database up and running and the config to connect to it, you need to initialize it. These are the commands to do so.

1.  Setup the database structure:  
    `SARC_CONFIG=config_file.yaml alembic upgrade head`
2.  Import initial data from the config:  
    `SARC_CONFIG=config_file.yaml python -m sarc.db`
3.  (optional) Import the slurmconfig cache  
    `SARC_CONFIG=config_file.yaml sarc parse slurmconfig`
4.  (optional) Import the users cache  
    `SARC_CONFIG=config_file.yaml sarc parse users`
5.  (optional) Import the jobs cache (needs users, and ideally slurmconfig)  
    `SARC_CONFIG=config_file.yaml sarc parse jobs`
6.  (optional) Import the prometheus cache (needs jobs)  
    `SARC_CONFIG=config_file.yaml sarc parse prometheus`

If you just want to play around with test data, the first two steps are enough.

See [the CLI documentation](cli.md) for more details about what those commands do.
