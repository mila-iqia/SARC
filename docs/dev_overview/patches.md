# The patch system

A deployment corrects its own data with _patches_: Python files in the
`patches` directory of its config, that register functions on _endpoints_,
named points of SARC's code that call them. The mechanism lets a site fix what
is wrong on its clusters — a directory that changed the spelling of an email,
runs a corrupted slurmdb left in RUNNING — without a fork and without waiting
for a release.

No patch ships with this repository. The code here provides the mechanism and
the endpoints; what is registered on them belongs to the config.
[Patches](../admin_docs/patches.md) is the other side: where the files go, how
they are deployed, what they repair.

## The mechanism

`sarc/patch/system.py` holds one `PatchSystem` in the module-level `system`: a
dict of endpoint name to list of callbacks.

- `create(name)` opens the endpoint. It asserts the name is free, so the same
  endpoint declared twice is a crash and not a silent override.
- `register(name, fn)` appends a callback; an unknown name raises `ValueError`.
- `call(name, args, kwargs)` runs the callbacks in registration order. Return
  values are ignored, and there is nothing around a callback — no logging, no
  per-callback error handling — so the first one that raises stops the ones
  after it, and the parse that called the endpoint with it.

`sarc/patch/__init__.py` re-exports three things on top of it, and those are
all either side needs.

### declare_patch — from SARC's side

Decorates a no-op function to turn it into the endpoint of that name:

```python
@declare_patch
def patch_jobs(sess: Session) -> None:
    pass
```

The decorator opens the endpoint and returns a dispatcher in place of the
function, so the call site reads as an ordinary call — `patch_jobs(sess)` — and
keeps the signature the type checker sees (`Callable[P, None]`). The body of
the decorated function never runs.

### register — from the patch's side

Three spellings: the bare decorator takes the endpoint from the function's
name, the other two name it explicitly.

```python
@register
def patch_jobs(sess): ...      # the endpoint is the function's name


@register("patch_db")
def repair(sess): ...          # any function name, any endpoint


register("patch_db", repair)   # not a decorator
```

The function is returned unchanged, and nothing deduplicates: a file loaded
twice in one process registers twice and runs twice, which only happens if
something calls `load` again after `main` did.

### load — where the patches come from

```python
for path in sorted(dir.rglob("*.py")):
    exec(compile(path.read_text(), path, "exec"), {"__file__": str(path)})
```

`sarc/cli/__init__.py` calls it with `config.patches` at the top of `main()`,
before the arguments are even parsed, so registration does not depend on the
command being run. What follows from the code above:

- **Order**: `sorted()` over the full paths, so a file's position among all the
  `.py` files under the directory decides where its callbacks sit. Callbacks of
  different files on one endpoint run in that order.
- **A fresh namespace per file**, holding only `__file__` (which is why a patch
  reads its data files with `Path(__file__).parent / "mapping.json"`). The
  patch is not a module: relative imports fail with
  `KeyError: "'__name__' not in globals"`, and `__name__` is not the file's
  name — the lookup falls through to the builtins and gives `"builtins"`, so
  `if __name__ == "__main__"` is quietly never true.
- **Nothing is shared between files**: no `sys.modules` entry, so one patch
  cannot import another, and names defined by one file are gone when the next
  starts. Two patches needing the same helper each carry their own copy.
- **Module-level code runs for every command**, including the ones that never
  call an endpoint (`sarc usage notify`, `sarc db`, `sarc health`): reading and
  decrypting a mapping file costs that much on each run. Nothing is cached —
  `exec` writes no `.pyc`, so a process recompiles and reruns every file.
- **A missing or empty directory loads nothing**: `rglob` on a path that does
  not exist yields nothing, which is why an absent `patches` is not an error.
- **A file that raises while loading aborts the command.** A syntax error, a
  missing import, a data file that is not there, a `register` on an endpoint
  that does not exist: `main` does not catch it, so `sarc` exits 1 without
  running anything, `--help` included. That is the load-time check a deployment
  gets for free, and the reason a broken patch takes the whole CLI down.

## The endpoints

| Endpoint              | Declared in                  | When it runs                                             | Gets            |
| --------------------- | ---------------------------- | -------------------------------------------------------- | --------------- |
| `patch_db(sess)`      | `sarc/cli/parse/__init__.py` | every `sarc parse`, before its subcommand runs             | a `Session`     |
| `patch_jobs(sess)`    | `sarc/cli/parse/jobs.py`     | at the end of `sarc parse jobs`, after the cache was replayed | a `Session`     |
| `patch_usermatch(um)` | `sarc/scraping/users.py`     | `sarc parse users`, on each `UserMatch` before it is saved  | the `UserMatch` |

`patch_db` opens its own session in `Parse.execute` and commits it as soon as
the callbacks return, before the subcommand starts. It repairs what the
database holds, not what the run is about to write; and since it runs on every
parse, its callbacks run as often as the site parses — five scheduled parses a
day is five runs, which is what makes idempotence a requirement.

`patch_jobs` is called by `ParseJobs.execute` in a second session, once
`parse_jobs` has replayed the cache into the database. That session is committed
and closed when the callbacks return, and `Parse.execute` runs
`refresh_job_series_day()` afterwards, so the job rows a patch corrected are in
the day rollup right away.

`patch_usermatch` is called by `parse_ce` as each `UserMatch` is yielded — in
the topological order that puts supervisors before their students — after the
scrapers' matches have been merged, before `update_user` turns them into rows.
It gets the object, not a session: it modifies it in place, and what it leaves
is what gets written. The cache keeps the data as fetched, so replaying a cache
entry calls the patch again on the same input.

None of the other parses — `prometheus`, `slurmconfig`, `diskusage` — calls
anything but `patch_db`.

## Adding an endpoint

1. Declare it with `@declare_patch` on a no-op function, **at module level of a
   module the CLI imports**: `sarc.cli`, one of the command modules, or anything
   they pull in. `load` runs in `main`, after those imports and before the
   command, so an endpoint declared inside a function, or in a module imported
   only when the command runs, does not exist yet — and a patch registering on
   it aborts every `sarc` command at startup.
2. Call it where the data is in the state a site would want to correct:
   `patch_db` before the parse for rows already stored, `patch_jobs` after it
   for rows the parse just rewrote over a fix, `patch_usermatch` before the
   write to correct the parsed data itself.
3. Pass what a callback needs to act, and nothing else. The name and the
   argument types are the contract for other people's files: an endpoint can be
   added freely, but renaming one or changing what it passes breaks the patches
   of every deployment that registered on it. Keep the old name as a separate
   endpoint, or drop the change.
4. Say when it runs, in the table above, and on
   [Patches](../admin_docs/patches.md) — a site decides what to write from
   those two pages.

An endpoint that nothing registers on costs one loop over an empty list.

## Testing

`tests/unittests/patches/test_system.py` covers the mechanism: `create`,
`register`, `call`, the errors, and `load` against files in a `tmp_path`.

`system` is a module-level singleton and `declare_patch` fills it at import
time, so endpoints stay registered for the whole test session. A test that
wants an endpoint of its own, or a clean one, builds a `PatchSystem` and
monkeypatches it onto the module — the `fresh_system` fixture — and registers
through it rather than through the global.

To exercise the load path end to end, go through the `cli_main` fixture: it is
`sarc.cli.main`, so it calls `load` with the test config's `patches`
(`tests/patches`, which does not exist in the repository — adding files there
loads them in every test that runs a command, which is rarely what you want;
prefer `load(tmp_path)` in a unit test).
