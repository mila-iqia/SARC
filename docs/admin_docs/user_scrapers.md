# User scrapers

SARC collects information about its users from external systems: who they are,
their email address, which cluster accounts they own and when, their status
(student, professor, staff, …) and who supervises whom.

Each external system is read by a **scraper plugin**. This page lists the
plugins that ship with SARC and the options each one accepts.

> [!NOTE]
> Running the scrapers is covered in [command line commands](cli.md).

## Configuring scrapers

All scrapers are configured under `sarc.users.scrapers`. The key is the plugin
name; the value is that plugin's own configuration:

```yaml
sarc:
  db: ...
  cache: sarc-cache
  patches: patches
  users:
    scrapers:
      mila_ldap:
        service_uri: ldaps://ldap.example.com
        private_key:
          file: users/ldap.key
          password: "~CRYPT~gAAAAAB..."
        certificate_file: users/ldap.crt
      mymila:
        tenant_id: "12345678-1234-1234-1234-123456789abc"
        client_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
        client_secret: "~CRYPT~gAAAAAB..."
        sql_endpoint: "my-warehouse.datawarehouse.fabric.microsoft.com"
```

The section can live in its own file that the root config includes (e.g.
`users: users.yaml`), which is handy because the scraper section is the one that
changes most.

Three things about this mapping that matter in practice:

- **The order of the entries matters.** When two sources describe the same
  person differently — different spelling of a name, different email — the
  _first_ entry listed wins. Declare your most trustworthy source first.
- **The key must be exactly the plugin's registered name**, because it is also
  the name the fetched data is stored under in the cache. As a result you cannot
  configure the same plugin twice under two different keys — for two CSVs or two
  directories, the plugin has to be registered under a second name, which means
  writing a small amount of code (see
  [adding a plugin](#adding-a-plugin-for-a-source-sarc-does-not-support)).
- **Paths are relative to the config file**, and any option can be loaded from a
  separate file with `$include`.

### Secrets

Options marked **encrypted** below are secrets. They may be given in clear text
but should be encrypted with serieux before the config is stored or deployed —
run
`serieux patch -m sarc.users.plugin_module:PluginConfig path/to/config.yaml:sarc.users.scrapers.plugin_name`
to patch the specific config plugin. Because of the indirection due to plugin
loading in the config, you need to patch the specific plugin config to actually
encrypt its options and the generic patch will not do it. `sarc encrypt rotate`
will properly encrypt plugin fields when the master password changes. Encrypted
values in the otherwise free-form scraper section are found automatically by that
command.

`SERIEUX_PASSWORD` must be in the environment whenever a scraper config contains
encrypted values, including at `sarc fetch users` time.

### Embedding files with `$include`

Plugins that work from a file you supply (CSV exports, JSON dumps) declare the
option as an encrypted string, and you fill it from disk with `$include`:

```yaml
drac_member:
  csv:
    $include:
      path: users/drac_members.csv
      format: txt
  csv_date: "2026-08-20"
```

The file is read at config load time and its content becomes the option's value.
This is why a manually downloaded export ends up inside a cache entry and can be
re-parsed months later without the original file.

## How and when they run

Two commands, normally driven by a scheduler:

```bash
SARC_CONFIG=/path/config.yaml sarc fetch users   # contacts the sources, writes a cache entry
SARC_CONFIG=/path/config.yaml sarc parse users   # reads cache entries, writes the database
```

`fetch users` contacts every configured source once and stores all results in a
single cache entry. `parse users` replays cache entries it has not seen yet
(it tracks the last parsed date in the database) and commits its results.

> [!IMPORTANT]
> **A fetch that fails does not fail the command.** Each scraper is isolated: a
> source that is down or misconfigured logs an error and contributes nothing to
> the cache entry, while the others are stored normally. There is no retry — the
> next scheduled run is the retry. **Check the logs**, not the exit code, when a
> source looks stale.

The consequence is that a plugin missing from the cache entry simply reports
nothing for that hour; it is not a data loss unless it persists. The users
collection health check (`sarc/alerts/usage_alerts/users_collection.py`) will
alert if a source being absent for a long time has led to duplicate users.

> [!NOTE]
> **Deleting a plugin's config section does not strand its pending cache entries.**
> Parsing resolves a plugin from the name recorded in the cache entry against the
> plugins installed in the code, not against this config section: the config is
> only needed to _fetch_. So you can drop a section as soon as you no longer want
> that source, and whatever is already cached will still be parsed.
>
> What you must not do is remove or rename **the plugin itself** while entries
> that reference it are still waiting to be parsed. `parse users` fails with
> `Invalid user scraper` on an entry naming a plugin it can no longer import, and
> it does not get past that entry, so parsing stops there. This only bites when a
> third-party plugin package is uninstalled or a builtin is dropped from the
> codebase — which is why the retired `drac_role` is special-cased in the parser.

> [!WARNING]
> **A cache entry older than the last parsed date is never read.** `parse users`
> resumes from the timestamp it recorded in the database, so a cache entry you
> generate by hand and copy into a deployed cache must be _newer_ than the newest
> entry already parsed, or SARC will ignore it without any error. When fetches run
> on a schedule, produce and place the entry between two of them.

## Available plugins

Each plugin is documented in its own section below.

| Plugin                     | Source                                   | Needs network at fetch | Typical cadence                 |
| -------------------------- | ---------------------------------------- | ---------------------- | ------------------------------- |
| `mila_ldap`                | LDAP directory over LDAPS                | yes                    | every run                       |
| `mymila`                   | MyMila data warehouse (MS SQL / Fabric)  | yes                    | every run                       |
| `drac_member`              | Alliance/DRAC CCDB membership CSV        | no (file)              | when a new export is downloaded |
| `slurm_allocation_members` | Slurm allocation member CSV              | no (file)              | when a new export is downloaded |
| `legacy_dump`              | JSON dump of the previous users database | no (file)              | one-off migration               |
| `manual`                   | nothing — hand-written id matches        | no                     | when matches change             |

> [!NOTE]
> `drac_role` was an earlier plugin that is no longer shipped. Old cache entries
> still containing it are skipped rather than breaking `parse users`.

---

## mila_ldap

Reads the organisational LDAP directory over LDAPS with a client certificate and
turns each person entry into a user with their cluster account under the `mila`
domain.

This is usually the primary source for cluster credentials, since it is the
authoritative list of accounts that exist right now.

```yaml
users:
  scrapers:
    mila_ldap:
      service_uri: ldaps://ldap.example.com
      private_key:
        file: users/ldap.key
        password: "~CRYPT~gAAAAAB..."
      certificate_file: users/ldap.crt
```

| Option             | Type             | Required | Description                                                                                                                                           |
| ------------------ | ---------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `service_uri`      | string           | yes      | LDAPS URI of the directory, e.g. `ldaps://ldap.example.com`.                                                                                          |
| `private_key`      | `PrivateKeyInfo` | yes      | Client TLS key pair: `file` is the key path, `password` (**encrypted**) decrypts it when it is passphrase-protected. Use `""` for an unencrypted key. |
| `certificate_file` | path             | yes      | Client certificate presented to the directory.                                                                                                        |

Behaviour worth knowing:

- Users are identified by their **email address, lowercased**, so a directory
  entry and a MyMila record with the same address become the same user.
- Cluster accounts are recorded under the `mila` domain. The domain, not the
  cluster, is what is stored: set `user_domain` in the cluster config to tell
  SARC which domain that cluster's accounts belong to.
- An entry marked `suspended` **closes** the account's validity period at the
  time of the fetch, rather than deleting it. History is never destroyed.
- Only entries with `objectClass=inetOrgPerson` are read, and the search base is
  the Mila directory tree, which is not configurable. **This plugin is therefore
  specific to a Mila-style directory**: another organisation's LDAP will need its
  own plugin — see [adding a plugin](#adding-a-plugin-for-a-source-sarc-does-not-support).

## mymila

Reads the institutional student/HR extract from a Microsoft Fabric (MS SQL)
data warehouse. This is the source of member types (master, PhD, postdoc,
professor, intern) and of the supervisor graph.

```yaml
users:
  scrapers:
    mymila:
      tenant_id: "12345678-1234-1234-1234-123456789abc"
      client_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
      client_secret: "~CRYPT~gAAAAAB..."
      sql_endpoint: "my-warehouse.datawarehouse.fabric.microsoft.com"
      database: wh_sarc
```

| Option          | Type                  | Required | Default   | Description                                                                                       |
| --------------- | --------------------- | -------- | --------- | ------------------------------------------------------------------------------------------------- |
| `tenant_id`     | string                | yes      | —         | Entra ID tenant. Part of the service-principal identity; not used to build the connection string. |
| `client_id`     | string                | yes      | —         | Application (client) ID of the service principal.                                                 |
| `client_secret` | string, **encrypted** | yes      | —         | Secret of the service principal.                                                                  |
| `sql_endpoint`  | string                | yes      | —         | Host of the warehouse, without the port.                                                          |
| `database`      | string                | no       | `wh_sarc` | Database name to connect to.                                                                      |

Behaviour worth knowing:

- Authentication is `ActiveDirectoryServicePrincipal`, so `client_id` and
  `client_secret` must identify a service principal with read access to the
  warehouse.
- The extract is read with a fixed query that excludes applicants and keeps only
  student and professor profiles.
- Records are keyed on the **Mila email address**, and — like `mila_ldap` — under
  the `mila_ldap` id name, which is what makes the two sources converge on one
  user without either knowing about the other.
- Supervisors are resolved from member numbers to emails within the extract.
  A supervisor that is not in the extract is skipped with a warning; that is
  normal and is not an error to act on unless it concerns a user whose
  supervision actually matters to you.
- Some known-bad member numbers are hard-excluded
  (`Invalid_MEMBER_NUM` in `sarc/users/mymila.py`).
- Because sources restate current state rather than append history, a master's
  student who becomes a PhD is merged with the already-stored period instead of
  failing on the overlap.

## drac_member

Imports the membership CSV that is downloaded by hand from the Alliance/DRAC
member dashboard. Gives users their DRAC account and the date it became valid.

```yaml
users:
  scrapers:
    drac_member:
      csv:
        $include:
          path: users/drac_members.csv
          format: txt
      csv_date: "2026-08-20"
```

| Option     | Type                  | Required | Description                                                     |
| ---------- | --------------------- | -------- | --------------------------------------------------------------- |
| `csv`      | string, **encrypted** | yes      | The membership CSV content, normally pulled in with `$include`. |
| `csv_date` | date                  | yes      | The date the export was taken, `YYYY-MM-DD`.                    |

Behaviour worth knowing:

- The expected columns are the CCDB export's: `ccri`, `username`, `name`,
  `email`, `activation_status`, `member_since`. Column names are matched
  case-insensitively.
- Users are identified by CCI (the `ccri` column without its last three
  characters), and also declare the DRAC username so they merge with
  `slurm_allocation_members`.
- `activation_status` of `activated`, `recently_renewed` or `recently_activated`
  opens the account from `member_since`. Any other status **closes** an account
  that is still open in the database, at `csv_date`.
- **`csv_date` must be the real export date.** It is used as the end bound when
  closing accounts, so a stale value writes wrong validity periods.
- Rows with an empty `ccri` are ignored.
- This plugin contacts nothing at fetch time — the data already sits in the
  config. Fetching it just snapshots the CSV into a cache entry.

## slurm_allocation_members

Imports members of Slurm allocations for whom you have no directory record at
all — typically members of project allocations that only exist on the cluster.
Needs much less than the other plugins: a name and a username.

```yaml
users:
  scrapers:
    slurm_allocation_members:
      csv:
        $include:
          path: users/tamia_aip_members.csv
          format: txt
      domain: drac
```

| Option   | Type                  | Required | Default | Description                                                                                                                                                |
| -------- | --------------------- | -------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `csv`    | string, **encrypted** | yes      | —       | The member CSV content.                                                                                                                                    |
| `domain` | string                | no       | `drac`  | Which identity domain these accounts belong to — the key used in `associated_accounts`. Set it to the `user_domain` of the cluster the allocations run on. |

The CSV columns are `Slurm_Username,Nom,Email,Allocations`; `Allocations` is
ignored (SARC does not store allocation membership) and `Email` may be empty.
Only `Slurm_Username` and `Nom` are strictly needed. Such a CSV can be generated
with a script such as `scripts/generate_drac_users_aip.py`.

Behaviour worth knowing:

- Members are identified by cluster username, which is also how they merge with
  the `drac_member` user for the same person, and with any user already holding
  that username in the database.
- **The CSV carries no dates, so the accounts are recorded as valid without
  bounds** and stay valid until something else closes them.
- Members with no email are created with an empty email; a later source that
  knows the address fills it in.

## manual

Does not scrape anything. It declares that a set of ids, known under different
plugins, is the same person — the escape hatch for cases no source can link.

```yaml
users:
  scrapers:
    manual: manual_a.yaml
```

and in `manual_a.yaml`:

```yaml
id_pairs:
  jdoe:
    - name: drac_member
      mid: "1234567"
    - name: mila_ldap
      mid: john.doe@mila.quebec
  other-person:
    - name: slurm_allocation_members
      mid: jsmith
```

| Option     | Type                                      | Required | Description                                                                                                                                                          |
| ---------- | ----------------------------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id_pairs` | mapping of string → list of `{name, mid}` | yes      | For each group, the ids that denote the same person. The group key is a label of your choice; it is also stored as the group's own id, so keep it stable and unique. |

Behaviour worth knowing:

- The `name` of each id must be a plugin name SARC can resolve — normally one of
  the plugins in the table above, or the `drac_username` id name used by the
  matching patch. A wrong name is not an error: it silently creates a group that
  never merges with anything.
- `manual` contributes no names, emails or accounts. It only links. If the ids it
  lists belong to users that already exist in the database, those users are
  merged; if they do not exist yet, nothing is created (a user with no display
  name is refused).

## legacy_dump

One-off import of a JSON dump from the previous users database, used when
migrating from an older existing instance that has data from before the plugin
system that is uncached. This should never be used for any deployment that has
user cache data as the database can be rebuilt from that.

## Fixing scraper-related problems

- The parse fails on an insert because someone changed their email: see
  [Merging changed emails](merge_emails.md).
- Errors in the parse log mentioning overlapping dates or a supervisor that is
  not found. For a user already in the database, the error is logged and the
  run continues: every other user is still updated, but the user in the log
  message is **not** fully updated. For a new user, the same error stops
  `sarc parse users`: nothing from the current cache entry is saved, and the
  next run fails on the same entry. Fix the underlying identity conflict (the
  link above) and let the next run pick the data up.

## Adding a plugin for a source SARC does not support

Your site's directory, HR system or allocation provider will not necessarily be
one of the plugins above. Writing one is a supported extension point: a plugin is
a single Python class, and it does not have to be part of SARC — a private
package that declares a `sarc.user_scraper` entry point is loaded like a builtin.

The developer documentation covers the plugin interface, the `UserMatch` data
model, how identity resolution between sources works, the fetch/parse contract
and a worked example:
[User scraper plugins](../dev_overview/user_scraper_plugins.md).

> [!Tip]
> Before writing a new plugin, check whether an existing one can already read
> your source: the file-based plugins (`drac_member`,
> `slurm_allocation_members`, `legacy_dump`) only need a CSV or JSON export, so a
> small script that converts your source into one of those shapes is often enough
> and needs no code in SARC at all.
