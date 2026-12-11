# Report uploads

`POST /upload-report` lets **anyone** hand SARC a Markdown report. It is saved
under the configured storage directory, in a subdirectory for the category the
caller picked; admins read what landed back at `/reports`.

The endpoint is public on purpose — the caller is usually a scheduled job or a
script rather than a signed-in person — so its protection is not auth but
**validation plus rate limiting**. This page is the dev-facing overview; the
exact behavior is in `sarc/api/reports.py`.

## Components at a glance

| Piece | Where |
|---|---|
| `POST /upload-report` | `sarc/api/reports.py` (`upload_report`) |
| Sliding-window rate limiter | `sarc/api/reports.py` (`RateLimiter`, module-level `limiter`) |
| Admin browse/download pages | `sarc/api/reports.py` (`browser_router`) |
| The page: one Jinja template, three modes | `sarc/api/reports.html` |
| Limits, whitelist, storage location | `ReportUploadConfig` in `sarc/config.py` |
| Tests | `tests/functional/api/test_upload_report.py` |

## The endpoint

| | |
|---|---|
| Method and path | `POST /upload-report` |
| Authentication | **none** — a guest may call it (see [Authentication & authorization](authentication.md)) |
| Request body | `multipart/form-data` with one `file` part, whose name ends in `.md` |
| Query parameter | `category` — **required**, must be on the configured whitelist |
| Success | `201` and `{"filename": …, "category": …, "size": …}` |

```bash
curl -X POST 'https://sarc.mila.quebec/upload-report?category=codebase-optimization' \
     -F 'file=@gpu-audit.md;type=text/markdown'
```

```json
{
  "filename": "gpu-audit-20261211T143012-9f19c2ab.md",
  "category": "codebase-optimization",
  "size": 4211
}
```

`filename` is the name the report was saved under, *inside* the category's
directory — it is not a path, and it is not the name that was uploaded.

> [!NOTE]
> `SarcClient` has no method for this endpoint: it is posted as raw HTTP, with
> no token.

## What happens to a request

The checks run in a deliberate order: what can be answered without touching the
limiter runs first, and everything past the limiter is charged for.

```mermaid
flowchart TD
    REQ["POST /upload-report?category=…<br/>multipart file"] --> P{"category and file<br/>present?"}
    P -->|no| E422["422<br/><i>no slot spent</i>"]
    P -->|yes| EXT{"filename ends<br/>in .md?"}
    EXT -->|no| E400a["400<br/><i>no slot spent</i>"]
    EXT -->|yes| LIM{"a slot free for this IP<br/>and globally?"}
    LIM -->|no| E429["429 + Retry-After"]
    LIM -->|yes| CAT{"category on the<br/>whitelist?"}
    CAT -->|no| E400b["400<br/><i>slot spent</i>"]
    CAT -->|yes| SIZE["drain the body in 64 KiB chunks"] --> LIM2{"over max_size?"}
    LIM2 -->|yes| E413["413<br/><i>slot spent</i>"]
    LIM2 -->|no| ROOT{"storage<br/>configured?"}
    ROOT -->|no| E503["503<br/><i>slot spent</i>"]
    ROOT -->|yes| WRITE["write the file,<br/>log the upload"] --> OK["201 + filename"]
```

| # | Check | Rejected with | Costs a rate-limit slot? | Why it sits here |
|---|---|---|---|---|
| 1 | `category` and `file` present | 422 | no | FastAPI validates the request shape before the handler runs |
| 2 | filename ends in `.md` (case-insensitive) | 400 | **no** | free and stateless, so a wrong file type costs nothing and the body is never read |
| 3 | a slot for the client IP **and** globally | 429 + `Retry-After` | — | |
| 4 | `category` whitelisted | 400 | yes | category fishing is charged like any other failed upload, and refused before the body is touched |
| 5 | body ≤ `max_size` | 413 | yes | enforced *while streaming*, so an oversize upload never lands in memory in full |
| 6 | `config.storage` set | 503 | yes | reports have nowhere to go without a storage directory |
| 7 | write under `<storage>/<subdirectory>/<category>/` | 201 | yes | |

**Slots are consumed by attempts, not by successes.** A request that passes the
limiter and then fails — oversize, bad category, no storage — has used its
slot, so spamming bad uploads is no cheaper than uploading. The only free passes
are the shape validation and the extension check, both of which happen before a
slot is asked for.

## Where reports land

```
<config.storage>/<report_upload.subdirectory>/<category>/<stem>-<UTC timestamp>-<8 hex>.md
/var/lib/sarc/storage/reports/codebase-optimization/gpu-audit-20261211T143012-9f19c2ab.md
```

The uploaded filename is reduced to a safe stem (`_safe_stem`) before the unique
suffix is added:

1. `Path(name).name` — the directory part is dropped, so `../../etc/passwd.md`
   arrives as `passwd.md`;
2. every run of characters outside `[A-Za-z0-9._-]` becomes `-`;
3. leading/trailing `-` and `.` are stripped (no hidden files, no dangling
   separators), then the stem is truncated to 100 characters — an empty result
   becomes `report`;
4. `-<%Y%m%dT%H%M%S>` (UTC) and `-<8 hex of a uuid4>` are appended.

The saved name cannot escape the category directory, and two uploads never
overwrite each other — though there is **no deduplication**: the same report
posted twice is stored twice, under two names.

The category's directory is created on demand. And the check is on the *name*,
not the content: whatever bytes arrive inside a `*.md` are written as received,
and nothing rewrites or parses the Markdown on the way in.

> [!NOTE]
> The filesystem is the only record. Uploads are not entered in any table —
> the file's mtime *is* the upload time — and nothing prunes old reports, so
> the directory grows until something outside SARC cleans it up.

## Rate limiting

`RateLimiter` is a sliding-window log limiter with two budgets, both of which
must have room for a request to pass:

- **per key**, the client's IP (`"unknown"` when the request has no peer
  address) — `max_per_ip` attempts per `window_seconds`;
- **global**, all callers together — `max_total` attempts per `window_seconds`.

Each window is a `deque` of accepted timestamps, pruned on every call; keys
idle for a whole window are swept at most once per window, so memory tracks the
recent request rate rather than the number of callers. The whole thing is
guarded by one lock.

Details worth knowing:

- **Limits are read from config on every request.** A live config change to
  `max_per_ip`/`max_total`/`window_seconds` takes effect immediately; only the
  recorded timestamps are state.
- **`Retry-After`** is the seconds until a slot may free — the latest expiry
  among the saturated windows, rounded up, at least 1.
- **A limit ≤ 0 blocks everything**, which makes `max_per_ip: 0` an effective
  kill switch for uploads without a deploy.
- **The state is per process.** Multiple API workers each keep their own
  windows, so `n` workers accept roughly `n ×` the configured budget. Tighten
  the numbers if the API runs with more than one worker.
- **The key is the TCP peer address.** Behind a reverse proxy that is the
  proxy's address unless the forwarding headers are unwrapped (e.g. uvicorn's
  `--proxy-headers`), in which case all callers share one bucket — size
  `max_per_ip` with the deployment in mind, or rely on `max_total`.

## Reading reports back: `/reports`

The same module serves a minimalist admin-only browser — one Jinja template, no
client-side state, always two links deep:

| URL | Shows |
|---|---|
| `/reports` | the categories present on disk, with report counts and last-upload times |
| `/reports?category=…` | that category's reports, newest first |
| `/reports?category=…&file=…` | one report, rendered from Markdown |
| `/reports/download?category=…&file=…` | the file itself, as a `text/markdown` attachment |

Access is the same pattern as `/dash` (see
[Authentication & authorization](authentication.md)): a router-level redirect
dependency runs before `require_admin`, so an anonymous browser gets a 307 to
`/login` and a signed-in non-admin gets a 403.

Since the content is written by anyone and read here by admins, the renderer is
the XSS boundary: mistune runs with `escape=True` (raw HTML in a report renders
as text, `javascript:` links are dead) and the template's single `| safe` is
only for that output. The `category` and `file` query parameters get the same
containment treatment as uploaded names — they must be plain names resolving
inside the reports root, or the page is a 404.

Two asymmetries with the upload side, both deliberate:

- **404, not 400**, for an unknown category here: a bad category is just a page
  that does not exist, and the message should not hint at a whitelist.
- **The listing comes from disk, not the whitelist.** Drop a directory in by
  hand and it becomes browsable (hidden ones, starting with `.`, do not); a
  configured category nobody has uploaded to yet simply has no directory, and
  404s. Removing a category from the config stops new uploads to it but leaves
  what is already there browsable.

## Configuration

`ReportUploadConfig`, under `server.report_upload` (see the reference
deployment in `config/cloud/api.yaml`):

```yaml
sarc:
  storage: /var/lib/sarc/storage
  server:
    report_upload:
      subdirectory: reports
      categories: ["general"]
      max_size: 204800
      max_per_ip: 1
      max_total: 30
      window_seconds: 60
```

| Key | Default | Meaning |
|---|---|---|
| `subdirectory` | `reports` | directory under `storage` that holds everything |
| `categories` | `["general"]` | whitelist of accepted `category` values; each is one subdirectory |
| `max_size` | `204800` (200 KiB) | largest report accepted, in bytes |
| `max_per_ip` | `1` | attempts per client IP per window |
| `max_total` | `30` | attempts from all clients per window |
| `window_seconds` | `60` | the sliding window both limits are measured over |

`storage` itself is the top-level key that turns the feature on: with no storage
directory, uploads and `/reports` both answer 503.

Category names are validated when the config is loaded, not per request: an
entry that is `.`, `..`, or contains a path separator raises a
`ConfigurationError`, because a whitelist entry that could traverse would defeat
the containment checks.

## Pointers

- **Code:** `sarc/api/reports.py` — endpoint, limiter, admin browser;
  `sarc/api/reports.html` — the template.
- **Config:** `ReportUploadConfig` in `sarc/config.py`.
- **Auth context:** [Authentication & authorization](authentication.md) — the
  endpoint in the guest-access row, the router gate pattern in `/reports`.
- **Tests:** `tests/functional/api/test_upload_report.py` — functional tests per
  status code and per limiter behavior; the limiter clock is monkeypatched
  through `reports._now`, and the module-level limiter is reset per test.
