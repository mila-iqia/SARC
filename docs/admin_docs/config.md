# Config reference

It contains links and configuration infos for various purpose:

- db credentials
- ldap credentials
- configuration settings for cluster users scraping, see [user scrapers](user_scrapers.md)
- clusters configurations
  - ssh credentials, with an optional second factor, see
    [SSH second factor](#second-factor-on-the-ssh-connection-password)
  - (optionnal) prometheus credentials, see
    [Prometheus headers](#credentials-for-the-prometheus-endpoint-prometheus_headers)
  - (optional) diskusage scrapers, see [Command line commands](cli.md)
  - various settings

see [sarc-ref.yaml](../../config/sarc-ref.yaml) for reference.

## Clusters

Every option of a `sarc.clusters.<name>` section is described in
[sarc-ref.yaml](../../config/sarc-ref.yaml), except the two groups below.

### Second factor on the SSH connection: `password`

`private_key` is what gets SARC onto a login node. Clusters that also ask for a
password on top of the key — a fixed one, or a rotating code from an authenticator —
need the `password` option, which has three shapes:

| Shape            | What is sent as the SSH password                              |
| ---------------- | ------------------------------------------------------------- |
| absent or `null` | nothing: key-only authentication                              |
| `otp_secret`     | the TOTP code that secret produces at that moment (`OTPInfo`) |
| `selector`       | that string, verbatim (`StaticInfo`)                          |

The shape is chosen by which key is present, `otp_secret` or `selector`. Anything else
(both keys, a bare string, another key) is rejected while the config is read, so the
mistake surfaces there rather than at connection time.

```yaml
clusters:
  mila:
    host: login.server.mila.quebec
    private_key:
      file: mila.key
      password: "~CRYPT~gAAAAAB..." # passphrase of the key itself
    user_domain: mila
    password:
      otp_secret: "~CRYPT~gAAAAAB..." # second factor: a rotating code
    # password:
    #   selector: "hunter2" # ... or a password that never changes
```

Things worth knowing:

- **`password` is the login password, not the key passphrase**, which stays in
  `private_key.password`.
- **`otp_secret` is the base32 seed, not the six digits**: the `secret=` parameter of
  the `otpauth://` URL the identity provider hands out when the account is enrolled.
  Codes are standard TOTP (`pyotp` defaults — SHA-1, 6 digits, 30-second step), and a
  seed that is too short (under 112 bits) or is not valid base32 is refused by `pyotp`
  when the connection is made rather than when the config is read.
- **The code is generated once per connection**, when SARC first connects to that
  cluster, and every command of the run reuses that connection. SARC never
  re-authenticates a live connection, so the clock of the machine running SARC has to be
  in sync with the identity provider — a skewed clock looks exactly like a wrong
  password. A connection a long run has to reopen is reopened with the code generated at
  the start, which is then long expired: an authentication failure partway through a
  long fetch points at this.
- **The cluster has to ask for the second factor** (e.g.
  `AuthenticationMethods publickey,keyboard-interactive`). SARC never prompts: it
  answers the request with the password configured above and fails authentication if
  there is none.
- **`otp_secret` is encrypted by the patch pass below; `selector` is not** — it is
  indented for use when the remote cluster asks you to select between options, not to
  send an actual secret password. If the cluster requires you to actually send a password,
  open a feature request or send a patch to support that with an encrypted config option.

### Credentials for the Prometheus endpoint: `prometheus_headers`

`prometheus_url` points at the endpoint serving a cluster's job statistics and
`prometheus_headers` is the mapping of headers SARC adds to every request it sends
there — which is where that endpoint's credentials go:

```yaml
clusters:
  mila:
    prometheus_url: https://prometheus.server.mila.quebec:9090/
    prometheus_headers:
      Authorization: "~CRYPT~gAAAAAB..." # e.g. "Basic <base64 user:password>"
    prometheus_check_ssl: true # false for a self-signed certificate
```

- **Any header works**, which covers the usual ways of fronting a Prometheus: the
  `Authorization: Basic ...` or `Bearer ...` a reverse proxy expects, an API-token
  header from a managed service, a tenancy header such as `X-Scope-OrgID`. Header names
  are plain text; **each value is a secret**, encrypted by the patch pass below.
- **The option is optional**: leave it out (or `{}`) for an endpoint that needs no
  authentication. It is only used together with `prometheus_url`.
- **`SERIEUX_PASSWORD` has to be in the environment of whatever queries the endpoint** —
  `sarc fetch prometheus`, the Prometheus health checks — since the values are
  decrypted when the config is read, not on first use.
- **A cluster without `prometheus_url` simply has no job statistics**: `sarc fetch
prometheus` logs an error and skips it, and the Prometheus health checks ignore it.
  `prometheus_headers` on its own does nothing.

## Encryption

Some fields contains secrets and are marked as encrypted in the config code. They will be read as plain-text if provided as such so make sure to run:

`SERIEUX_PASSWORD='secretpass' serieux patch -m sarc.config:Config path/to/config.yaml:sarc`

to actually encrypt the secrets in the config file before exposing the config after edits.

### Changing the master password

`sarc encrypt rotate` re-encrypts a config and everything encrypted with the same master password using a new password:

```
SERIEUX_PASSWORD=<current password> uv run sarc encrypt rotate
```

The config defaults to `$SARC_CONFIG` (other files can be passed with `--file file1 file2 ...`). The new password is prompted for (or passed with `--new_password`). The command walks the config with serieux (all `Secret` fields, all included files, and encrypted values in otherwise untyped sections such as the user scrapers) and re-encrypts each value in place, preserving comments and formatting. The `sarc.client` section and whole-file encrypted files found in the config's `patches` directory (e.g. scraping `mapping.json` files) are rotated automatically; additional whole-file encrypted files can be passed with `--extra`. Use `--dry_run` to see what would be changed without writing anything. Everything is decrypted and verified before anything is written, so a wrong current password leaves all files untouched.

The if you use several root configs (files with a top-level `sarc:` key, e.g. `api.yaml`, `job.yaml`, `health_check.yaml`, ...) that share subfiles (`users.yaml`, the cluster files, ...). Those other roots are discovered automatically next to the given config and rotated in the same pass, so a shared file is re-encrypted exactly once and never decrypted with a stale password (pass `--single_root` to rotate only the given file). A root that fails to load (e.g. one referencing a file that does not exist here) is skipped with a warning; a failure on the main config aborts the whole rotation.
