# Scripts

The `scripts/` folder holds standalone programs that are not part of the
`sarc` command line: one-off repairs, backfills, cache tools and local
helpers. They live outside the `sarc` package on purpose — they are run by
hand, occasionally, against a production or development instance.

Most of those tools where to apply a fix to older entries that where fixed
in new code and don't have to be applied for new deployments.

Unless stated otherwise, run them from the repository root with
`SARC_CONFIG` pointing at the same configuration `sarc` runs with, e.g.:

    SARC_CONFIG=<config file> uv run python scripts/<script>.py --help

Most repair scripts dry-run by default and write only with `--no-dry-run`.

## Cache tools

- `cache_browser/cache_browser.py` —
  a curses text UI to browse a SARC cache directory: navigate the
  `YYYY/MM/DD/…` tree of ZIP entries and list the keys inside each entry.
  Takes the cache directory as an optional argument, otherwise reads it from
  the SARC config.
- `clean_stale_current_files.py` —
  cleans up abandoned cache entries stuck in their `.current` write state
  (a fetch killed before the rename that finalizes the file), which the
  `temporary_cache_file` health check reports forever. Invalid ZIPs are
  deleted, valid ones are left alone; only files older than any job timeout
  are touched. Dry run by default.

## Jobs stuck in RUNNING

A few circumstances left finished jobs stuck in RUNNING forever. Three scripts work
together on this:

- `scrape_stuck_running_jobs.py` —
  asks the clusters themselves: for every row stuck in RUNNING it runs a
  one-shot `sacct -j <job_id>` over SSH and, when the cluster reports the run
  closed, writes the raw answer into the jobs cache under the normal key
  format, so a plain `sarc parse jobs` closes the row with what slurm says.
  Writes only to the cache, never to the database. The circumstances leading
  to this were fixed in the SARC code and this should only be needed for fetches
  older than 2026-11-15 or so.
- `estimate_stuck_running_jobs.py` —
  if the slurm database becomes corrupted, guess instead: finds rows still RUNNING well
  past their time limit and asks a chain of heuristics (the jobs cache first,
  then the clusters' Prometheus) when the run really ended. Reads only;
  writes a JSON _fix file_ (`-o fix.json`) for the next script.
- `fix_stuck_running_jobs.py` —
  applies a fix file: for each entry, closes the matching row with the
  estimated end time, elapsed time and state. Re-applying a fix file is a
  no-op on rows already fixed or no longer RUNNING.

## Other one-off repairs

- `backfill_reservation_and_job_altered.py` —
  fills the `reservation` and `is_job_altered` columns of `slurm_jobs`, added
  after the data was already in the jobs cache, by rereading the whole cache
  and touching only those two fields. Additive and idempotent. This is only
  needed for older parses, the current code will add those fields.
- `fix_closed_pending_jobs.py` —
  repairs runs stored as PENDING that actually closed (a now fixed parser bug
  kept the first state of requeued jobs' sacct state list): re-parses the last
  cache value that wrote each row and stores the real state. Dry run by default.
- `fix_gpu_util_x100.py` —
  repairs `gpu_utilization` statistics stored while slurm-job-exporter 0.5.0
  in DCGM mode was publishing utilization ×100: re-runs the parse-time
  judgement on the raw cached series, rescales the rows it can and deletes
  the ambiguous ones. Dry run by default.

## Users and DRAC

- `usermatch/main.py` —
  a local web GUI for manual user matching: lists all users with their
  matching IDs, and a "Match DRAC" view to pair unmatched DRAC users with
  unmatched LDAP users and export the pairs as JSON for the manual user
  scraper.
- `usermatch/prematch.py` —
  pre-generates a matching file for that GUI: pairs DRAC and LDAP accounts by
  name, cross-checked through the DRAC allocation owners on tamia and the
  LDAP supervisors from MyMila, keeping only unambiguous pairs; a `--report`
  shows the rest for manual decisions.
- `drac_to_manual.py` —
  generates a `id_pairs` YAML block for the manual user scraper plugin by
  matching a Mila LDAP cache dump to a DRAC members CSV with a name-distance
  heuristic. Output goes to stdout.
- `generate_drac_users_aip.py` —
  connects to tamia over an SSH control master, lists the members of the
  `aip-*` allocations, matches them to a CSV of Mila professors and enriches
  the emails from the CCDB cache and MyMila dumps. Writes a CSV of members
  (`Username,Nom,Email,Allocations,PI`).

## Development helpers

- `slack_click_simulator.py` —
  simulates a click on a usage-notification button locally: POSTs a correctly
  Slack-signed `block_actions` payload to the interactivity endpoint (Slack
  cannot reach a dev machine), to exercise the whole click → feedback →
  `chat.update` chain. See
  [Underusage notifications](../dev_overview/usage_notifications.md).
