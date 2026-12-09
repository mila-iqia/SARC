# Authentication & access control

This page describes how to configure authentication and manage access on a
SARC instance. For how auth is implemented and applied to endpoints in the
code, see the developer page
[Authentication & authorization](../dev_overview/authentication.md).

## What you are configuring

SARC delegates all authentication to the
[`easy_oauth`](https://pypi.org/project/easy-oauth/) library: an OAuth2/OIDC
client (built on `authlib`) pointed at Google's OpenID Connect endpoints.
There are **no local accounts, passwords or API keys** — a user is whoever
Google says they are (an email address), and an "API key" is a long-lived
signed refresh token obtained from the server itself.

Everything lives under the `server.auth` key of the main config
(see [sarc-ref.yaml](../../config/sarc-ref.yaml)); setting it to `null`
**disables authentication entirely** and makes every caller an admin — never
do this in production.

A complete, working example:

```yaml
sarc:
  server:
    auth:
      server_metadata_url: https://accounts.google.com/.well-known/openid-configuration
      secret_key: "~CRYPT~gAAAA..." # session + token signing key
      client_id: "~CRYPT~gAAAA..." # Google OAuth client id
      client_secret: "~CRYPT~gAAAA..." # Google OAuth client secret
      client_kwargs:
        scope: "openid email"
        prompt: "select_account"
        hd: "mila.quebec" # restrict to the Workspace domain
      capabilities:
        graph:
          query: []
          user_management: []
        guest_capabilities: []
        default_capabilities: [query]
        user_file: "permissions.yaml"
    report_upload: # not auth, but the other gate on the API
      categories: ["codebase-optimization"]
      max_size: 524288
      max_per_ip: 5
      max_total: 200
```

> [!NOTE]
> The `~CRYPT~...` values are field-level encrypted secrets (serieux); see
> [Encryption](config.md). `client_id`, `client_secret` and
> `secret_key` are `Secret` fields.

### The `auth` keys

| Key                           | Meaning                                                                                                                          |
| ----------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `server_metadata_url`         | OIDC discovery document of the identity provider. Google: `https://accounts.google.com/.well-known/openid-configuration`         |
| `client_id` / `client_secret` | The OAuth client registered with the provider. In Google Cloud, its authorized redirect URI must be `https://<host>/auth`        |
| `secret_key`                  | Signing key for session cookies **and** for issued API tokens. Rotating it invalidates every issued token and logs everyone out  |
| `client_kwargs`               | Passed to the authlib client: `scope` (`openid email` is what SARC needs), `prompt`, and `hd` to pin the Google Workspace domain |
| `force_user`                  | Dev/testing backdoor: pretend every request is this user. Never in production                                                    |
| `prefix`                      | Optional URL prefix for the auth routes (unused in SARC)                                                                         |
| `capabilities`                | The authorization model — see below                                                                                              |

Setting up the Google side (one-time): create an OAuth 2.0 Client ID
(Web application) in a project on the Mila Google Workspace, add
`https://<sarc-host>/auth` as an authorized redirect URI, and put the
resulting id/secret into the config (encrypted).

## The capability model

Access is decided by **capabilities** — named permissions in an implication
graph. SARC uses three:

| Capability        | Grants                                                                                                                                 |
| ----------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `query`           | The REST API (`/v0/...`) and dashboard (`/dash`). Non-admins only see **their own** data (see "Users must exist in the DB" below)      |
| `admin`           | Synthetic, always exists (`auto_admin: true`): implies every other capability. Unscoped data access, `/reports`, admin dashboard pages |
| `user_management` | Permission to call the `/manage_capabilities/*` routes (grant/remove capabilities for others, mint service tokens)                     |

You can define more capabilities in `graph` (each entry maps a capability name
to the list of capabilities it implies). Config knobs:

- `default_capabilities` — granted to **every authenticated user**. Production
  uses `[query]`, so anyone signed in with a `mila.quebec` Google account can
  query their own data with no per-person grant.
- `guest_capabilities` — granted to **unauthenticated** callers. Production:
  `[]` (only genuinely public endpoints remain reachable).
- `user_overrides` — inline `email: [caps]` grants in the main config; they
  are added on top of the grant file. Good for bootstrap (the first admin),
  but prefer the grant file for routine management.
- `user_file` — path (relative to the config file) of the **grant file**, the
  routine place to manage people.

## Managing grants: `permissions.yaml`

The grant file is a flat YAML map of email → capability list:

```yaml
olivier.breuleux@mila.quebec:
  - admin
paperoni@service:
  - admin
```

Two ways to change it:

1. **Edit the file and restart/reload the API.** Because it is a regular YAML
   file, this is the simplest way, and it is also the _only_ way to add the
   very first admin (bootstrap) if nobody holds `user_management` yet.
   `admin` implies everything, so `[- admin]` is all an admin needs.
2. **Through the HTTP API**, at runtime, by a caller holding the
   `user_management` capability (browser session or bearer token). These routes
   exist only if `user_management` is in the capability graph, and they rewrite
   the grant file:

| Route                            | Method | Body / params                           | Effect                                                         |
| -------------------------------- | ------ | --------------------------------------- | -------------------------------------------------------------- |
| `/manage_capabilities/add`       | POST   | `{"email": ..., "capability": ...}`     | Grant one capability                                           |
| `/manage_capabilities/remove`    | POST   | `{"email": ..., "capability": ...}`     | Remove one capability                                          |
| `/manage_capabilities/set`       | POST   | `{"email": ..., "capabilities": [...]}` | Replace the email's grants                                     |
| `/manage_capabilities/list_user` | GET    | `?email=` (optional)                    | Own grants, or any email's with `user_management`              |
| `/manage_capabilities/list`      | GET    | —                                       | All grants + the capability graph (`user_management` required) |

Removing capabilities is also how you **revoke a service-account token**:
service tokens are re-checked against this file on every request.

### Users must exist in the DB

The `query` capability alone is not enough to see data: a caller's email must
match a user row scraped by the `mila_ldap` scraper (its matching id equals
their email). An authenticated person who is not in the database yet gets a
**403** on `/v0` queries and `/dash`. This normally resolves itself once the
user scraper has run; if a legitimate user is rejected, check their
scraping/matching (see [user scrapers](user_scrapers.md) and
[manual user matching](user_matching.md)).

## Tokens: issuing and revoking

The auth manager installs these routes on the API (this is the full list):

| Route                         | Purpose                                                                                        |
| ----------------------------- | ---------------------------------------------------------------------------------------------- |
| `GET /login`                  | Start the Google login (browser sessions). `?offline_token=true` also requests a refresh token |
| `GET /auth`                   | OAuth callback (Google's redirect target)                                                      |
| `GET /logout`                 | Clear the session cookie                                                                       |
| `GET /token`                  | **Issue an API token** (see below)                                                             |
| `GET/POST /revoke_token`      | Revoke a token at Google (GET shows an HTML form)                                              |
| `POST /manage_capabilities/*` | Grant management (above)                                                                       |

### User tokens

Anybody logged in in a browser visits `https://<sarc-host>/token` (if not
logged in, they are bounced through Google consent to obtain an _offline_
token) and receives:

```json
{ "refresh_token": "<opaque signed token>" }
```

That string is the API credential: callers send it as
`Authorization: Bearer <token>` (this is exactly what
[`SarcClient`](../api.rst) does). It works until it is revoked
at Google or the server's `secret_key` changes; the server itself caches the
identity and refreshes it with Google.

Revoke one: `POST /revoke_token` with the token in the `Authorization` header
or as `{"token": ...}` in the JSON body (or visit `/revoke_token` for the
form). Revoking with no token revokes the current browser session's token.

### Service accounts

For machines (e.g. `paperoni@service`), a holder of `user_management` mints a
dedicated token:

1. Add the service identity to the grant file:
   `paperoni@service: [admin]` (give it the _minimum_ capability it needs).
2. As an authorized manager (browser session), call
   `GET /token?user=paperoni@service` — the name must end with `@service`.
3. The answer contains `{"service_token": ..., "capabilities": [...]}`; the
   granted capabilities are **frozen inside the token**. Give `service_token`
   to the machine as its bearer token.

A manager can only mint capabilities they themselves hold, and each request
re-checks the grant file: removing the email's entry there **revokes the
service token immediately**. (You cannot revoke a service token via
`/revoke_token` — it says so explicitly.)

## Secrets and key rotation

- The master key that decrypts `~CRYPT~` config values is the
  **`SERIEUX_PASSWORD`** environment variable.
- `sarc encrypt file / append / rotate` encrypt, add and re-encrypt secrets;
  see [Config reference](config.md).
- `secret_key`, `client_id` and `client_secret` are the auth-specific secrets.
  Rotating `client_id`/`client_secret` means re-registering the OAuth client
  at Google; rotating `secret_key` invalidates **all issued API tokens and all
  browser sessions** — announce it to token holders (e.g. service accounts)
  beforehand.

## Environment variables

| Variable           | Purpose                                                     |
| ------------------ | ----------------------------------------------------------- |
| `SARC_CONFIG`      | Path of the main config YAML (which pulls in `server.auth`) |
| `SERIEUX_PASSWORD` | Master password decrypting the `~CRYPT~` values             |
| `PORT`             | Uvicorn port (from the `Procfile`)                          |

## Turning auth off (development)

Set `server.auth: null` (or omit it) and the API starts with no
authentication: every request is treated as admin. Useful locally; the
`create_app(with_auth=False)` variant of the same switch is what the OpenAPI
doc generation uses. Also never commit configs that rely on `force_user` or a
null auth.

## Quick recipes

**Add an admin:** append to `permissions.yaml` (or have a `user_management`
holder call `/manage_capabilities/add` with `{"email": "x@mila.quebec",
"capability": "admin"}`):

```yaml
x@mila.quebec:
  - admin
```

**Give someone access to a new capability `reports_review`:** add it to the
`graph` under `server.auth.capabilities`, then grant it in the file or via the
API. Remember implied capabilities never need to be listed alongside.

**Onboard a machine client:** grant `theirapp@service: [query]` (minimum),
mint with `GET /token?user=theirapp@service`, hand out the `service_token`,
and remove the grant to revoke.

**Lock down to a different domain:** change `client_kwargs.hd` — but note user
data visibility is separately governed by what the user scrapers know.
