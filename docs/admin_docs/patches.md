# Patches

A patch is a Python file in your config that corrects SARC's data for your
site. It registers functions on the points of the parse that need correcting —
the _endpoints_ — and SARC calls them while it works:

```python
from sarc.patch import register


@register
def patch_usermatch(um):
    ...  # what this deployment knows about this user, and SARC's parser does not
```

Use one when the problem is yours — the DRAC username that changed, the GPU
name your scheduler invents, the runs a corrupted slurmdb left in RUNNING. When
the problem is in how SARC reads Slurm or Prometheus for everyone, fix the
parser instead and replay the cache: see
[Data corrections](../dev_overview/data_corrections.md) for what the parse
already corrects on its own, and [Scripts](../scripts/README.md) for the
one-off repairs that run once instead of at every parse.

The internals — how the files are found and executed, how the endpoints work —
are on [The patch system](../dev_overview/patches.md).

## Where the files live

Your config points at the directory:

```yaml
sarc:
  patches: patches
```

The path resolves against the config file, like every other path in it. Every
`.py` under it, at any depth, is loaded; every other file is yours to put there
— the JSON files a patch reads, and their encrypted versions.

The name of a file says nothing to SARC — a file is loaded on being a `.py`
under that directory, even one you meant as a library — and files run in path
order, which is the order their callbacks are called in.

An absent or empty directory is fine: nothing loads, nothing is corrected.

## When your patch runs

| Endpoint              | Runs                                                   | Use it for                           |
| --------------------- | ------------------------------------------------------ | ------------------------------------ |
| `patch_db(sess)`      | at the **start** of every `sarc parse`, any subcommand | rows already in the database         |
| `patch_jobs(sess)`    | at the **end** of `sarc parse jobs`                    | rows the parse wrote back over a fix |
| `patch_usermatch(um)` | in `sarc parse users`, on each user before it is saved | user data as it is parsed            |

`patch_db` is the one people reach for, and the two properties that go with it
are worth knowing before you write one: it runs on _every_ parse command, so on
a site that parses five times a day your function runs five times a day whether
or not there is anything to do; and it runs _before_ the parse, so it repairs
what is stored, not what this run is about to write.

`patch_jobs` exists because the cache is the truth for the parse: a run the
cache still says RUNNING is written back as RUNNING, over a fix you applied by
hand. This is the endpoint that closes it again after every parse.

`patch_usermatch` gets the parsed user before it reaches the database, and
changes it in place; there is no session there.

Nothing else calls your patches. The API server (`uvicorn sarc.api.main:app`)
and the scripts in `scripts/` do not load the patches directory at all: a patch
changes what ends up in the database, not what a query reads.

The two job endpoints keep the dashboard's rollup in step: `patch_jobs` runs
inside `sarc parse jobs`, which refreshes `job_series_day` when it finishes. A
`patch_db` that writes job rows during some other parse — `parse users`, say —
does not, so follow that with `sarc db refresh-series-day`
([Command line commands](cli.md#db-refresh-series-day)).

## Anatomy of a patch

```python
"""Close the runs a corrupted slurmdb left in RUNNING, from fixes.json."""

import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from sqlmodel import col, select

from sarc.db import get_meta  # every table must be known: see the note below
from sarc.db.cluster import SlurmClusterDB
from sarc.db.job import SlurmJobDB
from sarc.models.job import SlurmState
from sarc.patch import register

logger = logging.getLogger("sarc.patches.stuck_running")  # not __name__

# Refuse a file this patch cannot apply in full, at startup rather than halfway
# through a parse.
document = json.loads((Path(__file__).parent / "fixes.json").read_text())
assert document.get("version") == 1, "unsupported fix file version"

# Trigger the import of all the database table classes
get_meta()

@register
def patch_jobs(sess) -> None:
    for entry in document["jobs"]:
        cluster_id = SlurmClusterDB.id_by_name(sess, entry["cluster_name"])
        if cluster_id is None:  # a development database without this cluster
            continue
        row = sess.exec(
            select(SlurmJobDB).where(
                col(SlurmJobDB.cluster_id) == cluster_id,
                col(SlurmJobDB.job_id) == entry["job_id"],
                col(SlurmJobDB.submit_time)
                == datetime.fromisoformat(entry["submit_time"]),
            )
        ).one_or_none()
        # only RUNNING rows: re-applying this file must change nothing
        if row is None or row.job_state != SlurmState.RUNNING:
            continue
        row.job_state = SlurmState(entry["state"])
        assert row.start_time is not None  # a run stuck in RUNNING has started
        row.end_time = row.start_time + timedelta(seconds=entry["duration"])
        row.elapsed_time = entry["duration"]
        logger.info(f"closed {entry['cluster_name']}/{entry['job_id']}")
```

The shape that recurs: data read once at module level, the endpoint function
doing one query per thing to check, and every branch that could touch a row
first proving that the row still needs touching.

> [!NOTE]
> A patch that writes `slurm_jobs` should call `sarc.db.get_meta()` at module
> level. Flushing an update to that table resolves its foreign keys, and one of
> them points at `gpurgudb`, a table no other import here pulls in — without
> every table registered on the shared metadata the commit dies with
> `NoReferencedTableError`. `get_meta()` imports them all.

## Rules the loading imposes

A patch file is executed, not imported, in a namespace that holds only
`__file__`. None of what follows is exotic, but each of it bites when you meet
it cold:

- **Imports are absolute**, from what the command has installed: `sarc`,
  `sqlmodel`, `serieux`, anything in the dependencies. `from . import helpers`
  fails, and so does importing another patch file — no patch is a module. Two
  corrections needing the same helper each carry their own copy.
- **`__name__` is not your file's name** — the name lookup falls through to the
  builtins and answers `"builtins"`. So `if __name__ == "__main__"` never runs,
  and a logger made with `logging.getLogger(__name__)` is called `builtins` in
  the log. Say the names you mean.
- **`__file__` is the file's path**, which is how a patch finds its data:
  `Path(__file__).parent / "mapping.json"`. A bare relative path would be
  resolved against whatever directory the command was run from.
- **Module-level code runs on every `sarc` command**, `sarc db` and
  `sarc health run` included: read and decrypt your data file there — that is
  the right place, it fails at once when the file is wrong — but do not open a
  session or reach the network from it.
- **Everything the file defines lives as long as the registered function
  does**, and only through it: the dict you built at module level is still there
  when the endpoint is called, which is the point of loading it once.
- **Expect anything in the database.** The same config runs against development
  and staging databases, where your cluster, your users or your rows are simply
  not there: check, and skip, as the example above does.

## Correcting both directions

A patch on `patch_usermatch` changes what the _next_ scrape writes; the rows
already in the database are untouched. Most user corrections therefore come in
two halves in the same file, the way the email-mapping patch does:

```python
@register
def patch_usermatch(um):   # from now on
    ...


@register
def patch_db(sess):        # and for what is already stored
    ...
```

The second half runs at the start of every parse, so it has to be a no-op once
the database is clean: look for the rows you would change, and return when there
are none. The first half is not a problem of the same kind — the cache is never
rewritten, so replaying an old entry calls the patch on the same input again,
which is what keeps the correction applied.

To reapply a user patch to a window of the cache, replay that window:

```bash
SARC_CONFIG=config.yaml sarc parse users --since <date> --noupdate_parsed_date
```

`--noupdate_parsed_date` leaves the watermark alone, so the scheduled parse still
replays from where it was
([Command line commands](cli.md#fetch-and-parse-split)).

## Data files

A correction is usually a mapping someone maintains, and mappings change more
often than code. Keep them in JSON next to the patch, and encrypt the ones that
should not be readable by everyone who can read the config
([Config reference → Encryption](config.md#encryption)):

```bash
SERIEUX_PASSWORD=... SARC_CONFIG=config.yaml sarc encrypt file \
    --path patches/scraping/mapping.json
SERIEUX_PASSWORD=... SARC_CONFIG=config.yaml sarc encrypt append \
    --path patches/scraping/mapping.json --key <old-email> --value <new-email>
```

Reading one in a patch is `EncryptionKey` on the file's text:

```python
import os
from pathlib import Path

from serieux.features.encrypt import EncryptionKey

MAPPING = EncryptionKey(os.environ["SERIEUX_PASSWORD"]).decrypt(
    (Path(__file__).parent / "mapping.json").read_text())
```

so the parse needs `SERIEUX_PASSWORD` in its environment, which it needs for the
config anyway. `sarc encrypt rotate` picks up every encrypted file under the
`patches` directory automatically
([Config reference → Changing the master password](config.md#changing-the-master-password)).

## Deploying a patch

The patches belong to the config, not with a release of SARC. The directory
travels with it: a machine that runs a parse needs it in place, and one that
only fetches loads the files without calling them, paying only for what they
do at load time.

A patch file that raises while it loads takes the whole CLI down: `load` runs
before the arguments are even parsed, so a syntax error, a missing data file or a
typo'd endpoint name fails every command, `sarc --help` first of all, with the
traceback of your file in it. That is also the cheapest test you have:

```bash
SARC_CONFIG=config.yaml sarc --help        # loads the patches, does nothing
```

Then look at what the patch did. It logs through the logger you gave it — pass
the name to `logging.getLogger` yourself, since `__name__` in a patch file is
not the file's name — and those records land in the run's log, and in the Slack
report when `logging.slack` is configured.

> [!WARNING]
> A patch is Python with the same access as the command that loads it: the
> database, the config, the environment. There is no sandbox — it can write any
> table and read any secret the parse can. Review patch files like code, because
> that is what runs on a schedule against your production database.

## When a patch fails

An endpoint that raises aborts the command with exit code 1, and the database is
left where the transaction was: `patch_db` and `patch_jobs` commit only after
all the callbacks return, so a patch that dies halfway leaves **nothing** of its
own changes behind. A `patch_usermatch` that dies is different — `sarc parse
users` commits per cache entry, so the entries before the failing one are
already written and the watermark has moved to them.

Both mean the scheduled parse stops and reports, and will keep failing until the
patch or its data is fixed. Removing the file is always a valid emergency brake:
the parse then runs unpatched. What the patch had corrected stays corrected until
something writes those rows again — for a `patch_jobs` correction that is the
next replay of a cache window that still says RUNNING, and with nothing left to
close the rows again but the one-shot script.

Deleting a patch never undoes what `patch_db` already wrote; those changes are
rows in the database, and only a repair script takes them back.
