# SARC dev overview documentation

This documentation is a global overview of the SARC codebase, how SARC works globally.
For more precise details, always refer to the code;

Some specific topics are more detailed in the `docs/` folder, this section is only meant to have an overview of the project.

- [Database tables](db_tables.md)
- [Authentication & authorization](authentication.md)
- [The file cache](cache.md)
- [Writing a health check](health_checks.md)
- [Underusage notifications](usage_notifications.md)
- [Data corrections](data_corrections.md)
- [The patch system](patches.md)
- [Dashboard](dashboard.md)
- [User scraper plugins](user_scraper_plugins.md)
- [Report uploads](report_uploads.md)

<!-- The list above is what GitHub renders; this toctree is what puts the same
     pages in the Sphinx sidebar, and keeps them out of the orphan warnings. -->

```{toctree}
:hidden:
:maxdepth: 1

db_tables
authentication
cache
health_checks
usage_notifications
data_corrections
patches
dashboard
user_scraper_plugins
report_uploads
```
