# Authentication & authorization

This page describes how the SARC API authenticates callers and how you, as a
developer, apply auth to an endpoint. For how to *configure* a running instance
(grant lists, secrets, service accounts), see the admin page
[Authentication & access control](../admin_docs/authentication.md).

## The big picture

SARC does not implement OAuth itself: all of it is delegated to the
[`easy_oauth`](https://pypi.org/project/easy-oauth/) library, which provides an
`OAuthManager` built on `authlib`. Key facts:

- **Identity is an email address**, obtained from a Google (OIDC) login — there
  are no local accounts, passwords, or API-key tables.
- Two ways to arrive at the API: a **browser session cookie** (set by the
  `/login` → `/auth` OAuth dance) or an `Authorization: Bearer <token>` header
  (token issued by `GET /token`).
- The bearer token is **not a JWT**: it is an `itsdangerous`-signed opaque
  string wrapping either a Google *refresh token* (for people) or a signed
  `[email@service, caps, salt]` payload (for **service accounts**).
- Authorization is a **capability model**: named capabilities (`query`,
  `user_management`, the synthetic `admin`, ...) form an implication graph, and
  grants live in a YAML file (`permissions.yaml`), not in the database.
- Non-admin users are **data-scoped**: `Requestor.scope()` restricts every
  query to the caller's own rows.

| Concern | Where |
|---|---|
| Mounting auth on the FastAPI app | `sarc/api/app.py` (`create_app` → `config.server.auth.install(app)`) |
| Auth config model (`server.auth`) | `sarc/config.py` (`ServerConfig`) |
| Capability helpers used by endpoints | `sarc/api/v0.py` (`hascap`, `can_query`, `requestor`, `is_admin`, `require_admin`, `Requestor`) |
| Browser login-redirect gates | `sarc/api/metrics.py` (`/dash`), `sarc/api/reports.py` (`/reports`) |
| OAuth flows, token routes, capability routes | the `easy_oauth` package (`easy_oauth/manager.py`, `easy_oauth/cap.py`) |
| Identity → DB row matching | `sarc/db/users.py` (`MatchingID`), lookup in `requestor()` |

## Startup: how auth gets mounted

```python
# sarc/api/app.py
def create_app(with_auth: bool = True) -> FastAPI:
    app = FastAPI()
    app.include_router(v0_router)
    app.include_router(metrics_router)
    ...
    if with_auth:
        auth_config = config.server.auth
        if auth_config is not None:
            auth_config.install(app)
    return app
```

`install(app)` adds a `SessionMiddleware` (cookie sessions, 14-day max age) and
registers the auth routes on the app: `/login`, `/auth` (OAuth callback),
`/logout`, `/token`, `/revoke_token`, and the `/manage_capabilities/*` routes.
SARC itself adds **no auth middleware and no exception handlers** — every 401 /
403 / 307 is a plain `HTTPException` raised inside a dependency.

`with_auth=False` exists only for OpenAPI generation
(`docs/_generate_openapi.py`). Setting `server.auth: null` in the config
disables authentication entirely (see gotchas below).

## How a request becomes an identity

This is `OAuthManager.get_user()`, in order:

1. **`force_user` set** (dev/testing backdoor): everyone is that user.
2. **`Authorization: Bearer <opaque>` header present:**
   - The token is decoded with `itsdangerous.URLSafeSerializer(secret_key)`.
     Bad signature / garbage ⇒ **401 "Malformed authorization"**.
   - If the payload is a list `[email, caps, salt]` whose email ends in
     `@service`, it is a **service token**: the identity is that service
     account and the capability list *frozen inside the token* is stashed on
     `request.state.service_caps`.
   - Otherwise the payload is a Google **refresh token**: it is exchanged at
     the IdP token endpoint (with an in-memory cache) and the `email` from the
     returned `id_token` is the identity. A provider rejection ⇒ **401 "Invalid
     user"**.
3. **No header**: fall back to the browser session cookie
   (`request.session["user"]`), set by the `/auth` callback.
4. None of the above ⇒ **guest** (`email` is `None`).

`get_email_capability(cap)` then turns the email into a permission decision:

| Situation | Result |
|---|---|
| Capability granted (via `permissions.yaml` ∪ `user_overrides` ∪ `default_capabilities`) | yields the email |
| Service token | cap must be both in the token's frozen caps **and** still granted to that email (`check_service`) — removing a grant kills the token immediately |
| Authenticated but missing the capability | **403** `"{cap} capability required"` |
| Unauthenticated | **401** "Authentication required" |

There is a second, browser-friendly variant, `ensure_email()`: an anonymous
caller gets a **307 redirect to `/login`** (with the target URL remembered in
the session) instead of a 401. This is what powers the human-friendly `/dash`
and `/reports` pages.

## Capabilities

`easy_oauth`'s `CapabilitySet` is an implication graph of named capabilities:

- `graph` (config): capability names and what each implies.
- `auto_admin: true` (default): registers a synthetic **`admin`** capability
  that implies *everything*, so grant lists never need to spell out implied
  caps.
- `default_capabilities`: granted to **every authenticated user** (production
  grants `query` to everyone signed in with a `mila.quebec` Google account).
- `guest_capabilities`: granted to **unauthenticated** callers (production:
  none).
- `user_overrides`: inline per-email grants in the main config.
- `user_file`: the YAML grant file (`permissions.yaml`), file-backed and
  rewritten when changed through the management routes.

### Who can do what

| Caller | Requirements | Visibility |
|---|---|---|
| **guest** | — | Public endpoints only (`POST /upload-report`, `POST /slack/interactivity`, `GET /v0/health/list`, `/docs`); anything requiring `query` ⇒ 401 (or 307 → `/login` on browser pages) |
| **user** | authenticated + `query` (the default) + a `UserDB` row whose `mila_ldap` matching id equals their email | **Self-scoped**: sees only their own jobs/users; admin-only endpoints ⇒ 403 |
| **admin** | the `admin` capability (from `permissions.yaml`) | Everything, unscoped |
| **user manager** | the `user_management` capability | Also the `/manage_capabilities/*` routes |
| **service account** (`x@service`) | a service token minted by a user manager | Whatever caps were frozen into its token (and still granted) |

The "must be in the database" part is important: `requestor()` matches the
email against `MatchingID(plugin_name="mila_ldap", match_id=email)`. An
authenticated person with the `query` capability but no scraped user row gets
a **403**.

## Applying auth to an endpoint

All the building blocks live in `sarc/api/v0.py`:

```python
def hascap(cap):
    async def check(request: Request, cfg: Config = Depends(config_dep)):
        if not cfg.server.auth:
            yield "__admin__"          # auth disabled ⇒ everyone is admin
        else:
            async for name in cfg.server.auth.get_email_capability(cap)(request):
                yield name
    return check

can_query = hascap("query")

def is_admin(user, cfg) -> bool: ...        # checks the "admin" capability
def require_admin(admin=Depends(is_admin)): # 403 unless admin

def requestor(email, admin, sess) -> Requestor:
    """can_query + admin check + DB row lookup.
    403 if the caller is authenticated but unknown and not admin."""
```

`Requestor` carries `email`, the caller's `UserDB` row (if any) and
`is_admin`, plus the key method:

```python
def scope(self) -> int | Literal["admin"]:
    """Non-admin → their own UserDB id (every query is filtered to it);
    admin → the sentinel "admin" (no filtering)."""
```

### The four patterns

**1. Scoped queries — depend on `requestor` and use `scope()`.** For anything
returning user-owned data. The requestor is threaded through the query
parameter models (e.g. `job_query_params` has
`requestor: Requestor = Depends(requestor)`), and `JobQuery.get_query()` /
`JobSeriesQuery.apply_filters()` / `UserQuery.get_query()` apply
`req.scope()` as a hard WHERE filter — request filters can only *narrow*,
never widen, the caller's scope.

```python
@router.get("/job/query")
def query_jobs(query_opt: JobQueryType, list_opt: ListOptionsType, ...):
    # auth is implicit in JobQueryType; the rows returned are already scoped
```

**2. Gate-only — `dependencies=[...]` on the decorator.** When the handler
doesn't need the identity:

```python
@router.get("/job/id/{id}", dependencies=[Depends(require_admin)])
@router.get("/cluster/list", dependencies=[Depends(requestor)])   # login + known user
```

**3. Router-level gate for whole sections.** `/dash` and `/reports` put the
gate on the router. Order matters: FastAPI resolves router dependencies in
list order, so the redirect dependency runs first and turns anonymous
*browsers* into a 307 login redirect before `requestor` produces its
401/403 semantics:

```python
# sarc/api/metrics.py
async def _dash_login_redirect(request: Request) -> None:
    auth = config.server.auth
    if auth is None:
        return
    await auth.ensure_email(request)  # anonymous ⇒ 307 to /login


router = APIRouter(
    prefix="/dash",
    dependencies=[Depends(_dash_login_redirect), Depends(requestor)],
    include_in_schema=False,
)
```

**4. Public endpoints — no dependency at all.** e.g. `GET /v0/health/list`,
or endpoints that establish trust differently:

- `POST /upload-report` is unauthenticated; its protection is a sliding-window
  **rate limiter** (`ReportUploadConfig`: per-IP + global limits, 429 +
  `Retry-After`) plus file-type/size/category validation. Note the limiter is
  **per-process** — tighten limits if you run multiple workers.
- `POST /slack/interactivity` verifies Slack's **`v0` HMAC-SHA256 request
  signature** (`sarc/api/slack.py`) with a 300 s replay window; missing
  signing secret ⇒ 503, bad signature ⇒ 401.

### Expected status codes

The access matrix, as enforced by `tests/functional/api/test_auth.py`
(`user` = authenticated, has `query`, has a DB row; `not_in_db` = authenticated
but unknown person):

| Endpoint style | admin | user | not_in_db | guest |
|---|---|---|---|---|
| `requestor` + `get_query()` (scoped) | 200 | 200 | 403 | 401 |
| `dependencies=[Depends(requestor)]` | 200/404 | 200/404 | 403 | 401 |
| `dependencies=[Depends(require_admin)]` | 200/404 | 403 | 403 | 401 |
| browser pages (`/dash`, `/reports`) guest | — | — | — | 307 → `/login` |

### Checklist for a new endpoint

1. Does it expose user-owned data? Depend on `requestor` and apply
   `requestor.scope()` in your query filters (mirror `JobQuery.get_query`).
2. Admin-only? Use `dependencies=[Depends(require_admin)]`.
3. Just needs a logged-in known user? `dependencies=[Depends(requestor)]`.
4. Brand-new browser page under `/dash` or `/reports`? It inherits the
   router-level gate; add nothing.
5. Intentionally public? Add no dependency, and say so in the docstring —
   reviewers should treat an endpoint without an auth dependency as suspect by
   default.
6. Cover it in `tests/functional/api/test_auth.py`'s matrix style (admin /
   user / not_in_db / guest), using the `app.client(email)` fixture.

## Gotchas

- **`server.auth: null` makes everyone admin** — `hascap` literally yields
  `"__admin__"` and `is_admin` returns `True`. Dev only; never ship it.
- The identity → user match is **hard-coded to the `mila_ldap` scraper**'s
  matching id. A person scraped under another plugin only cannot query their
  own data (403) even with the `query` capability.
- Bearer tokens are signed with `secret_key`: **rotating `secret_key`
  invalidates every issued token**, and `SERIEUX_PASSWORD` is what protects
  `secret_key` inside the config files.
- The service-account check (`check_service`) re-validates against the grant
  file on every request, so removing a capability from `permissions.yaml`
  revokes the corresponding service tokens immediately — but there is no way
  to revoke a *user's* token other than `/revoke_token` or removing their
  capabilities.
- `/docs`, `/openapi.json` and `GET /v0/health/list` are reachable by guests
  by design.
- Admin "view as" on the dashboard (`?as_user=email`, `sarc/api/metrics.py`)
  fails closed: non-admin ⇒ 403, unknown email ⇒ 404, never a silent fallback
  to the admin's unscoped view.

## Testing with auth

`tests/functional/api/conftest.py` runs `easy_oauth.testing.utils.OAuthMock` —
a fake Google OIDC provider — and overlays its `server_metadata_url` onto the
test config, then installs the manager exactly like `create_app` does. In
tests, drive the identity with `app.client(email)` (which calls
`set_email(email)` on the mock and obtains a real bearer token through
`/token`); `None` means guest. The test capability config lives in
`tests/sarc-test.yaml` (`user_overrides: {admin@admin.admin: [admin]}`).
