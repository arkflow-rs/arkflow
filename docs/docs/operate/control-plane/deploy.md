---
sidebar_position: 2
---

# Control plane deployment

For Kubernetes installations the [Helm chart](../helm.md) in `control-plane` mode is the recommended path — it renders the Hub, Console, and an optional in-chart agent with a generated shared node credential. Without a cluster, run `cargo run -p arkflow-server --bin arkflow-server` as the Hub and start each compute node
with `health_check.hub_urls`, `node_id`, and `node_token`. Then build the console with
`cd console && npm ci && npm run build`, and serve
`console/dist` from a protected reverse proxy. The development Vite server
proxies `/api` and `/metrics` to `127.0.0.1:8080`; production should preserve
the same-origin paths and set `VITE_API_BASE` only when the API prefix differs.
`VITE_API_TOKEN` is only a build-time default for the console: when the API
answers `401` and no OIDC login flow is configured, the console asks for a
bearer credential and keeps it in `sessionStorage` (never `localStorage`), so
production builds do not have to bake a token into the bundle. Set
`VITE_API_TOKEN` only in a controlled build
environment when the ArkFlow listener has an operator credential configured.
The compatibility credential
may be a raw token (admin) or `principal|role|secret`, for example
`readonly|viewer|viewer-secret`; viewer credentials can read resources and
audit history but cannot mutate Streams, nodes, or rollouts. A value that
contains `|` but fails to parse (unknown role, empty field, wrong field
count) refuses Hub startup with a redacted message instead of silently
becoming an admin credential.

### Startup configuration file

Besides environment variables, `arkflow-server` accepts `--config <FILE>` —
a YAML, JSON, or TOML file carrying the full startup configuration,
including fields no environment variable can set (`api_prefix`, health
paths, `cors_origins`, `session_ttl_ms`, logging, tracing). The precedence
rule is: **an environment variable that is explicitly set overrides the
file**, everything else falls back to the file value and then the built-in
default, so existing env-only deployments (including the Helm chart, which
needs no changes) behave exactly as before. Secret references
(`${env:VAR}`, `${file:PATH}`, `${secret:NAME}`) resolve while the file
loads; unknown top-level keys fail startup naming the key. The full field
reference, an example file, and the exit-code contract live in the
[CLI reference](../../reference/cli.md#arkflow-server).

Env-only and file-based configuration can be mixed freely: keep the small
deployment-specific values (tokens) in the environment via secret
references, and put the deployment topology (address, TLS paths, storage,
tracing endpoint) in a mounted file.

### Storage backends

The Hub persists its control-plane state (nodes, jobs, intents, operations,
audit history) in SQLite by default. `ARKFLOW_HUB_STORAGE` selects the backend
by scheme:

- A filesystem path (or unset) opens the SQLite store — WAL journal,
  `synchronous=NORMAL`, `busy_timeout=5s` — with zero additional setup.
- A URL starting with `postgres://` or `postgresql://` opens the PostgreSQL
  backend: a sqlx pool (8 connections, 5s acquire timeout) that probes
  connectivity and applies the idempotent `cp_*` DDL at startup, so an empty
  database converges on first boot. A unreachable database fails Hub startup
  rather than surfacing on the first command.

Both backends implement the same storage contract behind one FIFO actor, so
reconciliation, rollout, and outbox ordering semantics are backend-independent.
PostgreSQL is also the prerequisite for the Hub HA lease election described
next.

To move an existing SQLite deployment onto PostgreSQL, stop the Hub first
(migration requires the source to be quiescent), then run:

```bash
arkflow-server migrate --from sqlite:/var/lib/arkflow/hub.sqlite \
                       --to postgres://user:pass@db/hub
```

The tool copies every `cp_*` table in foreign-key order in 1000-row
transactions, resets identity sequences above the migrated max ids, and exits
non-zero on any row-count mismatch. Point `ARKFLOW_HUB_STORAGE` at the
PostgreSQL URL and restart the Hub only after a successful migration. Fresh
PostgreSQL deployments never need the tool — startup DDL creates the schema.

### Backup and restore

`arkflow-server backup` produces a consistent snapshot of the control-plane
store as a single SQLite database file; `arkflow-server restore` imports one
into an empty store. Both are offline CLI subcommands — they never contact a
running Hub.

```bash
arkflow-server backup --from /var/lib/arkflow/hub.sqlite --to /backups/hub-2026-10-31.sqlite
arkflow-server backup --from postgres://user:pass@db/hub --to /backups/hub-2026-10-31.sqlite
arkflow-server restore --from /backups/hub-2026-10-31.sqlite --to /var/lib/arkflow/hub.sqlite
arkflow-server restore --from /backups/hub-2026-10-31.sqlite --to postgres://user:pass@db/hub-restored
```

The store argument follows the same scheme dispatch as `ARKFLOW_HUB_STORAGE`
(`postgres://` URL or SQLite path), so both source and target backends work
in every combination: a snapshot is always a SQLite database file regardless
of the source backend.

Consistency semantics:

- **SQLite source**: the snapshot is produced by `VACUUM INTO` on the storage
  actor's serialized connection — the captured row counts and the file copy
  share one lock window. Running `backup` against a store that a Hub in
  another process is actively writing can fail the row-count verification
  when a write lands mid-copy; retry while writes are quiesced or stop the
  Hub. A failed attempt leaves no partial file behind.
- **PostgreSQL source**: every table is read inside a single
  `REPEATABLE READ` transaction, so the snapshot reflects one point in time
  across all tables. The long read holds an MVCC snapshot; schedule backups
  off-peak. The target database must already exist — the tool creates
  tables, not databases.
- Every per-table row count is verified before the command reports success;
  any mismatch fails the command with the offending table named.

Snapshot properties:

- The lease table (`cp_hub_lease`) is never copied: a restored Hub rebuilds
  its lease through the existing compare-and-swap path, so no stale fencing
  epoch survives the restore.
- The managed identity tables `cp_users` and `cp_credentials` are copied —
  users, roles, scopes, OIDC bindings, revocation thresholds, and credential
  hashes survive a disaster recovery. Browser sessions (`cp_sessions`) are
  deliberately excluded: a session id is a live bearer secret, and restoring
  old login state after a disaster is a security anti-pattern.
- The snapshot carries the schema version of the source store. A snapshot
  newer than the running binary is refused at restore time; an older one is
  upgraded through the normal open-time migration path before copying.

Restore requirements:

- The target must be EMPTY. `restore` checks every business table first and
  refuses — naming each non-empty table — if any already holds rows, without
  writing anything.
- Stop every Hub instance against the target database first — an idle Hub
  holds no locks and is not detected, so this rule stays with the operator.
  What the restore does enforce: SQLite runs as one immediate transaction
  and PostgreSQL locks every business table `ACCESS EXCLUSIVE ... NOWAIT`
  for its single transaction — a Hub transaction active at that moment
  fails the restore with a busy error, no writer can interleave while it
  runs, and any failure rolls the whole restore back so a retry starts
  from a clean, empty target.
- Identity sequences are reset above the restored max ids, so a restored
  store accepts new events and outbox rows immediately; unprocessed
  reconciliation intents replay through the existing recovery path once a
  Hub starts on the restored store.
- A SQLite target must already be a control-plane database (or a fresh
  path) — the command refuses to create `cp_*` tables inside an unrelated
  SQLite file.

Scheduling: the tool performs a single consistent snapshot; recurring
backups, rotation, and retention are the scheduler's job (cron, Kubernetes
CronJob).

**Snapshot sensitivity**: a snapshot contains everything the store does,
including configuration-version payloads verbatim and the managed identity
tables (user metadata, audit history, and credential *hashes* — never a
plaintext token). Secret references (`secret:`/`env:`/`file:`) stay unresolved,
but any literal credential an operator typed into a configuration is present
in the clear. Treat snapshot files with the same care as the database itself
(filesystem permissions, encrypted storage).

### TLS

**Control plane.** Set both `ARKFLOW_HUB_TLS_CERT` and `ARKFLOW_HUB_TLS_KEY`
(PEM file paths) and the Hub serves every request over TLS — routes, auth,
and readiness semantics are unchanged. Only one of the two fails startup.
To enforce **mTLS**, also set `ARKFLOW_HUB_TLS_CA` (PEM trust bundle) and
optionally `ARKFLOW_HUB_TLS_CLIENT_AUTH`:

| Variable | Default | Description |
| --- | --- | --- |
| `ARKFLOW_HUB_TLS_CA` | unset | PEM root/intermediate CA bundle for verifying client certificates on the Hub listener. |
| `ARKFLOW_HUB_TLS_CLIENT_AUTH` | `agent_required` (when CA is set) | `agent_required` requires a verified client cert on `/api/v1/agent/*` while keeping `/health`, `/readiness`, `/liveness`, and operator/Console paths reachable over TLS; `required` requires a client cert on every endpoint; `none` disables client cert verification. Setting a client-auth mode other than `none` without `ARKFLOW_HUB_TLS_CA` or TLS cert/key fails startup. |

On the Agent side, set `ARKFLOW_AGENT_TLS_CA` (or `health_check.tls_ca`) to trust
the Hub CA and `ARKFLOW_AGENT_TLS_CERT` + `ARKFLOW_AGENT_TLS_KEY` (paired;
setting only one fails startup) to present a client certificate during
`/api/v1/agent/*` calls. When a peer certificate carries a Subject Alternative
Name URI `urn:arkflow:node:<node_id>`, the Hub strictly binds `/api/v1/agent/*`
requests to `<node_id>` (mismatches fail closed with `401`). Certificates
without a `urn:arkflow:node:` SAN still authenticate via the Hub CA plus the
node's credential.

**Data plane (cross-node shuffle).** Set `ARKFLOW_DATA_PLANE_TLS_CERT`,
`ARKFLOW_DATA_PLANE_TLS_KEY`, and `ARKFLOW_DATA_PLANE_TLS_CA` together — the
node's certificate, its private key, and the fleet CA — and every
cross-node connection runs mTLS: each side must present a certificate
chaining to the fleet CA before any frame (including the HMAC session
handshake) is exchanged. Node certificates must carry `DNS:arkflow-data-plane`
and may additionally include `URI:urn:arkflow:node:<node_id>` so peers bind the
transport certificate directly to the expected source/destination node id
(certificates without `urn:arkflow:node:` remain accepted for rolling
compatibility). A partial set of variables is ignored with a warning. Generate
a fleet CA and certificates with OpenSSL, for example:

```bash
# Fleet CA
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem \
  -subj "/CN=arkflow-fleet-ca" -days 3650
# Hub server cert
openssl req -newkey rsa:2048 -nodes -keyout hub.key -out hub.csr \
  -subj "/CN=arkflow-hub"
openssl x509 -req -in hub.csr -CA ca.pem -CAkey ca.key -out hub.pem \
  -days 365 -extfile <(echo "subjectAltName=DNS:arkflow-hub,DNS:localhost,IP:127.0.0.1")
# Per node (repeat per compute node; add URI:urn:arkflow:node:<node_id> for strict SAN binding)
openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr \
  -subj "/CN=arkflow-node"
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -out node.pem \
  -days 365 -extfile <(echo "subjectAltName=DNS:arkflow-data-plane,URI:urn:arkflow:node:node-a")
```

Enable TLS on every compute node before relying on split placement:
during a rolling enable, plaintext and TLS nodes cannot talk to each other
(connections fail closed). Certificate rotation means restarting the
process (automatic renewal is out of scope).

### Node identity and per-node credentials

On a durable Hub (SQLite or PostgreSQL, schema v7 `cp_node_credentials`), each
compute node authenticates with a **per-node opaque credential**
(`arkn_<credential_id>_<secret>`), hashed at rest as
`SHA-256(credential_id ‖ 0x00 ‖ secret)` and compared in constant time. Every
per-node credential is strictly bound to one `node_id` — presenting node A's
credential with `node_id = node-b` fails closed with `401` and emits a
`node_identity_mismatch` audit record under the `"node"` category.

Two enrollment models are supported:

1. **Bootstrap enrollment (default for zero-touch bring-up):** when a node with
   no active per-node credentials registers using the shared bootstrap
   `node_token`, the Hub mints a `"bootstrap"` per-node credential and returns it
   once in `RegisterResponse.node_credential`. The Agent retains this
   credential in memory for subsequent reconnects and, when
   `ARKFLOW_NODE_CREDENTIAL_FILE` (or `health_check.node_credential_file`) is
   configured, atomically persists it with mode `0600` across restarts. Once a
   `node_id` holds at least one active per-node credential, further shared
   `node_token` registrations for that `node_id` are rejected (`401`, audited
   as `bootstrap_blocked_enrolled_node`).
2. **Pre-provisioned / zero-bootstrap enrollment:** operators with
   `ManageNodes` privilege can pre-issue per-node credentials via
   `POST /api/v1/nodes/{node_id}/credentials`, rotate via
   `POST /api/v1/node-credentials/{credential_id}/rotate`, and revoke via
   `DELETE /api/v1/node-credentials/{credential_id}` (revocation and rotation
   immediately invalidate active sessions backed by that credential). Up to 8
   active credentials are permitted per node.

Control-plane bootstrap/break-glass switches on the Hub:

| Variable | Default | Description |
| --- | --- | --- |
| `ARKFLOW_HUB_NODE_BOOTSTRAP_DISABLED` | `false` | Set `true` to disable shared `node_token` bootstrap enrollment entirely; every node must present a pre-provisioned `arkn_*` credential. |
| `ARKFLOW_ALLOW_SHARED_NODE_TOKEN_BREAK_GLASS` | `false` | Emergency recovery override: allows already-enrolled nodes to re-register using the shared `node_token` (audited). Keep `false` in normal operation. |

### Data plane authentication and secrets

Cross-node shuffle frames are authenticated at the application layer (wire
protocol v2) independently of TLS: the session handshake exchanges fresh
nonces in both directions and derives per-connection, per-direction session
keys; every subsequent frame (data, signal, receipt) carries a truncated HMAC
tag over its header, payload, and a connection-level monotonic sequence number,
verified before any payload parsing. Forged, modified, or replayed frames fail
closed as deterministic protocol errors.

**Per-edge Hub-provisioned secrets & mTLS.** For `split` jobs, the Hub caches a
fresh 32-byte random secret per directed node pair `(src_node, dst_node)` and
`(job_id, generation)` and delivers **only** the edges touching a given node in
`job_start.payload.edge_secrets` (secrets are evicted when the job stops or
advances generation). Inbound handshake authentication resolves the matching
per-edge secret and verifies the MAC before claiming replay nonces, isolating
each edge from unrelated nodes in the same job. Agents running data-plane mTLS
(`ARKFLOW_DATA_PLANE_TLS_*`) start in `hub_provisioned` mode automatically and
no longer require a fleet-wide `ARKFLOW_DATA_PLANE_SECRET` (nodes without mTLS
and without `ARKFLOW_DATA_PLANE_SECRET` still run colocated-only with a startup
warning). The shared `ARKFLOW_DATA_PLANE_SECRET` env remains supported as a
fallback when configuring static fleet keys (note: without per-edge Hub keys
and mTLS, every node sharing `ARKFLOW_DATA_PLANE_SECRET` holds the same
key material). The value of `ARKFLOW_DATA_PLANE_SECRET` is used **as written**
— `${secret:...}` / `${env:...}` references are not expanded inside it.

**Upgrade window.** The v2 wire format is not interoperable with v1: in a
mixed-version fleet the data-plane handshake fails closed. Stop distributed
jobs, upgrade Hub and every Agent, and restart.

**Optional tuning** — every variable is optional; unset keeps the default:

| Variable | Default | Description |
| --- | --- | --- |
| `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` | `256` | Inbound connection cap per node; overflow is counted and warned (throttled). |
| `ARKFLOW_DATA_PLANE_RECONNECT_ATTEMPTS` | `5` | Transparent reconnect redials per failed edge; `0` = immediate fail-closed. |
| `ARKFLOW_DATA_PLANE_RECONNECT_GRACE_MS` | `10000` | How long a lost downstream edge waits for re-registration before reporting failure. |
| `ARKFLOW_DATA_PLANE_REGISTRATION_GRACE_MS` | `10000` | Route-registration budget per authenticated inbound connection. |
| `ARKFLOW_DATA_PLANE_MAX_FRAME_LEN_BYTES` | `268435456` | Single-frame payload cap (256 MiB), enforced on both the send and receive side. Must stay within `1024..=268435456` — the protocol handshake needs several hundred bytes, so smaller caps cannot carry any traffic. |

These settings are read only when a data port is configured AND an explicit
secret is present (the manager is constructed on that path). Malformed
values (non-integers, or integers above the `u32` frame-cap ceiling such as
`4294967296`) fail agent startup. Values that parse but fail manager
validation (a frame cap below `1024` or above `268435456`, such as
`268435457`, or a connection cap above Tokio's permit ceiling) degrade the
node to colocated-only with a warning.

### Rate limiting

Both control planes rate-limit requests per credential over the versioned API
(health probes, `/metrics`, and the OIDC login flow are exempt). Buckets are
token buckets keyed on a hashed credential: one bucket per operator
credential or browser session, one per agent node. The bucket table is
capacity-bounded — traffic presenting more distinct credentials than the
bound shares one slow catch-all bucket, so a forged-credential flood cannot
grow memory. Over-limit requests get `429` with a `Retry-After` header and
are counted by the `arkflow_control_plane_rate_limit_rejections_total`
metric.

Hub environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `ARKFLOW_RATE_LIMIT_ENABLED` | `true` | Master switch; `false` restores unlimited handling exactly. |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_RPS` | `100` | Token refill per second per operator credential or browser session. |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_BURST` | `200` | Burst capacity of a principal bucket. |
| `ARKFLOW_RATE_LIMIT_NODE_RPS` | `500` | Token refill per second per agent node; must cover the register/heartbeat/report/commands/observations cadence. |
| `ARKFLOW_RATE_LIMIT_NODE_BURST` | `1000` | Burst capacity of a node bucket. |

A standalone (local-plane) node configures the same knobs under
`health_check.rate_limit` (the control-API section is flattened into
`health_check`):

```yaml validate=full
health_check:
  rate_limit:
      enabled: true
      principal_rps: 100
      principal_burst: 200
      node_rps: 500
      node_burst: 1000
```

Defaults sit two orders of magnitude above legitimate traffic (including the
default 1s agent polling cadence); misconfigured non-positive or non-finite
values fall back to the defaults with a startup warning.

### Hub high availability (lease election)

Multiple Hub processes can share one PostgreSQL database; a singleton lease
row (`cp_hub_lease`) elects exactly one leader through compare-and-swap with a
monotonic fencing epoch. Enable it with environment variables on every Hub
instance pointed at the same database:

| Variable | Required | Description |
|----------|----------|-------------|
| `ARKFLOW_HUB_HA_ENABLED` | yes | Set `true` to join the election. Off by default; a disabled Hub is a plain single instance. |
| `ARKFLOW_HUB_STORAGE` | yes | Must be a PostgreSQL URL for multi-instance HA (SQLite works for development and testing only and logs a warning). |
| `ARKFLOW_HUB_HA_LEASE_TTL_MS` | no | Lease lifetime, default `15000`. Renewal runs at TTL/3; the failover window is bounded by the TTL plus one probe. Minimum 1000. |
| `ARKFLOW_HUB_HA_ADVERTISE_URL` | no | API base URL the leader advertises to Agents (for example `http://hub-a:8080`). Persisted with the lease row and echoed by standbys as the `leader_url` hint so Agents jump straight to the elected leader. Must be an absolute `http(s)://` URL with a host. Set it on every instance that may lead. |
| `ARKFLOW_HUB_HA_HOLDER_ID` | no | Explicit holder identity; defaults to `host:pid:boot-ms`. Must be unique per Hub process: two Hubs sharing one holder id would renew each other's lease and both act as leader — leave it unset unless you have a naming scheme that guarantees uniqueness. |

Behavior:

- The **leader** renews the lease every TTL/3 and runs all periodic work
  (node sweeps, reconciliation, retention). On graceful shutdown it releases
  the lease immediately so a standby can take over without waiting out the
  TTL.
- A **standby** serves only `/health`, `/readiness`, `/liveness`, and the
  metrics export; every operator and agent route answers `503 hub_standby`
  (carrying a `leader_url` hint when the leader advertises one). Its readiness
  reports not-ready with the role. A load balancer or VIP in front of the
  instances remains useful for operator and console traffic; Agents do not
  need it — see Agent multi-Hub failover below.
- On takeover the promoted standby **reloads the durable control-plane view
  (jobs, versions, checkpoints, operations, rollouts) before serving** and
  clears the node registry; Agents re-register through their existing
  reconnect loop. A leader that loses the lease (renewal failure or storage
  outage) steps down at once and stops dispatching.

Operational assumptions: clocks must be NTP-aligned (the TTL must dwarf the
skew), and the failover window is bounded by the lease TTL plus one probe
(default ≈ 15s + 5s). Fencing epochs make each takeover observable
(`/api/v1/system` reports `ha.role` and `ha.epoch`; readiness carries the same
block; transitions appear in the event stream as `hub.leadership`).

**Storage-level write fencing.** Every control-plane write is wrapped in a
fencing envelope that carries the holder's lease epoch and re-checks it
against the lease row when the write executes. When a takeover bumps the
epoch, writes still in flight from the old leader are rejected with an
explicit `stale leader` error instead of landing; the operator/agent HTTP
routes surface that rejection as `503` with problem code `stale_leader` —
retry against the elected leader. With HA disabled
(`ARKFLOW_HUB_HA_ENABLED` unset) writes run unfenced, exactly as in
single-instance mode.

### Agent multi-Hub failover

Agents discover and follow the elected leader on their own — no load balancer
required. Configure every candidate Hub address in `hub_urls` (a list;
`health_check.hub_url` was renamed and made a list in this release — a config
that still declares the old key fails validation with a migration hint):

```yaml validate=full
health_check:
  hub_urls: ["http://hub-a:8080", "http://hub-b:8080"]
  node_id: node-a
  node_token: replace-with-node-token
```

Failover semantics:

- Candidates are tried in order; the address that last accepted a
  registration is pinned as the preferred candidate for later reconnects.
- A `503 hub_standby` answer means "reachable but not the leader": the Agent
  advances to the next candidate immediately, without burning the exponential
  backoff. Only a full failed cycle across every candidate applies the
  (jittered) exponential backoff.
- When each Hub sets `ARKFLOW_HUB_HA_ADVERTISE_URL`, a standby's 503 carries a
  `leader_url` hint and the Agent jumps straight to the elected leader — one
  probe instead of a full scan. The hint target is trusted because it comes
  from an already-configured Hub; if it is unreachable the Agent falls back to
  the configured list.
- Switching never disturbs the data plane: local Streams/Jobs and the shuffle
  listener keep running, the Agent re-registers with its stable `boot_id`,
  re-delivers parked job observations, and replays cached command results.
- Observability: each report carries the connected Hub
  (`connected_hub`) and a cumulative `hub_failovers` metric; every switch logs
  the reason (`standby_advance` / transport failure / `leader_hint`) and the
  from/to addresses.

A single-entry `hub_urls` list behaves exactly like the former single-address
configuration — including the bounded, jittered reconnect backoff.

### OIDC JWT federation

Instead of (or alongside) the static operator credential, the Hub accepts
bearer JWTs issued by your organization's OIDC identity provider. Configure
it with environment variables:

| Variable | Required | Description |
|----------|----------|-------------|
| `ARKFLOW_OIDC_ISSUER` | yes | Token issuer; must match the token's `iss` claim. |
| `ARKFLOW_OIDC_AUDIENCE` | yes | Expected `aud` claim for the Hub. |
| `ARKFLOW_OIDC_JWKS_URL` | no | JWKS endpoint; defaults to `{issuer}/.well-known/jwks.json`. |
| `ARKFLOW_OIDC_JWKS_REFRESH_MS` | no | Periodic whole-table JWKS refresh cadence in milliseconds (default 3600000, minimum 1000). The refresh revokes signing keys the provider rotated away; a failed refresh keeps the previous keys and logs a warning. |
| `ARKFLOW_OIDC_ROLE_CLAIM` | no | Claim carrying the role(s); defaults to `roles`. |
| `ARKFLOW_OIDC_SCOPES_CLAIM` | no | Claim carrying resource scopes; defaults to `scopes`. |
| `ARKFLOW_OIDC_MANAGED_USERS_ONLY` | no | Set `true` to require every federated subject to be bound to a Hub user (`oidc_subject`); unbound subjects get `401` instead of claim-mapped access. Default `false`. See [Users and credentials](./users-and-credentials.md#oidc-binding-and-revocation). |
| `ARKFLOW_OIDC_CLIENT_ID` | login | OAuth2 client id for the browser authorization-code flow. |
| `ARKFLOW_OIDC_CLIENT_SECRET` | login | OAuth2 client secret. |
| `ARKFLOW_OIDC_REDIRECT_URI` | login | Registered redirect URI, e.g. `https://hub.example.com/api/v1/auth/oidc/callback`. |

When the three client variables are configured, the Hub discovers the IdP's
authorization/token endpoints at startup and serves a browser login flow:

- `GET /api/v1/auth/oidc/login` — redirects to the identity provider with a
  random `state`, a PKCE S256 `code_challenge`, and an `nonce`, all bound to
  an HttpOnly cookie. The IdP must support PKCE (RFC 7636, `S256`) and echo
  the `nonce` claim in the id_token.
- `GET /api/v1/auth/oidc/callback?code&state` — exchanges the code (with the
  PKCE verifier) for an id_token, checks the `nonce` claim, validates the
  token through the same pipeline as bearer JWTs, creates an 8-hour
  server-side session, and sets an HttpOnly `arkflow_session` cookie
  (`Secure` is added when the redirect URI is https).
- `GET /api/v1/auth/oidc/logout` — deletes the server-side session and
  clears the cookie.

Browser sessions participate in the same RBAC model as every other
credential: the role comes from the role claim unless the subject is bound to a
managed user, in which case the directory's role and scopes are authoritative
(see [Users and credentials](./users-and-credentials.md)). The Console
integrates automatically: it probes `GET /api/v1/auth/oidc/status` (a public
endpoint reporting `login_enabled`, `authenticated`, and the principal),
redirects to the login flow on a 401, and shows a sign-out control for
authenticated sessions. `VITE_API_TOKEN` deployments keep working unchanged —
with a static token configured the console never redirects — and the console
can also accept a bearer token at runtime instead of at build time. Sessions
are persisted in the control-plane database when the Hub has durable storage
(`cp_sessions`, schema v6): they survive Hub restarts, are deleted on logout,
and are invalidated immediately when the user is disabled, deleted, or
`POST /api/v1/users/{id}/revoke-tokens` is called. A volatile Hub keeps the
old in-memory behavior and signs everyone out on restart. Backup and restore
exclude `cp_sessions` on purpose, so a disaster recovery never resurrects
logins. Without the client variables the Hub stays bearer-only and the login
routes are absent.

Claims map onto the existing RBAC model: `sub` becomes the principal id,
the role claim accepts an array or a single string (`admin`, `operator`, or
`viewer` — the highest matching role wins), and the scopes claim (array or
comma-separated) uses the same `type=id` grammar as static credentials,
for example `["node=node-a", "stream"]`. Only asymmetric algorithms
(ES256/RS256) are accepted; signature, expiry, issuer, and audience are all
validated, and the JWKS is cached with on-demand refresh when an unknown key
id appears. A subject bound to a managed user (`oidc_subject`) is governed by
the directory instead: role and scopes come from the user record, a disabled
user is rejected with `401`, a token whose `iat` predates the user's
`tokens_valid_after_ms` (60-second clock-skew tolerance) is rejected, and a
bound token without `iat` is rejected outright. Set
`ARKFLOW_OIDC_MANAGED_USERS_ONLY=true` to require that every federated subject
be bound. Prefer short-lived tokens at your identity provider, and use the
managed directory's `revoke-tokens` for central revocation of already-issued
JWTs and sessions. The static credential still works when configured, so
you can keep break-glass automation tokens while human access moves to the
identity provider.

The included `console/Dockerfile` builds static assets and serves them through
Nginx. Its `/api/` and `/metrics` locations proxy to an `arkflow-hub:8080`
service; deploy it on a private network with TLS and an authentication layer.
Do not expose the API or the token-bearing console directly to the public
internet. The ArkFlow default bind address is local-only.

Pass the token to the image build explicitly as a build argument —
`docker build --build-arg VITE_API_TOKEN=... .` — never through a local
`.env` file: `.dockerignore` excludes `.env*` (except `.env.example`) so
credential files cannot enter the build context or image layers. Because
Vite inlines `VITE_API_TOKEN` into the public JavaScript bundle, anyone who
can load the console can extract it; use it only on trusted networks and
prefer OIDC authentication in production (leave the token unset).

### Check the connection in the console

On a token-based Hub, enter your operator credential in this tab. Never paste it in a URL or include it in a screenshot.

<ControlPlaneScreenshot step="operator-sign-in" alt="Empty runtime credential prompt and Use credential button" />

Open Settings to check which backend the console is reading. This only confirms the connection, not that an Agent has registered.

<ControlPlaneScreenshot step="connection" alt="Settings shows the API version, backend and refresh interval" />

## Migration from the health-centric console

The old UI treated the backend as a health and aggregate-stream monitor. The
resource-oriented console uses `/api/v1/system`, `/nodes`, `/streams`,
`/operations`, `/events`, `/components`, and node-scoped
`/nodes/{node_id}/configuration` (a fleet-level `/api/v1/configuration`
endpoint exists only on the standalone node plane, not on the Hub). Lifecycle
requests are asynchronous and must be polled by operation ID. Existing
`/health`, `/readiness`, `/liveness`, `/metrics`, `/status`, and `/config*`
routes remain as compatibility aliases, but new integrations should use the
resource endpoints. Configuration versions, operations, audit records, and
bounded event history are durable in Hub mode. Rollouts are available under
`/api/v1/rollouts`; use the action endpoint to pause, resume, cancel, or create
a rollback. The authenticated `/api/v1/events/stream` SSE endpoint supports
filters and `Last-Event-ID`; clients must reload REST snapshots after a
`resync` event.

For reverse proxies, preserve `Authorization`, `X-Correlation-ID`, and the
SSE `text/event-stream` response without buffering. Do not put credentials in
query parameters.

## Upgrading a mixed fleet

**The 0.6 → 0.7 transition is not a rolling upgrade for distributed jobs.**
Polling can work while the v1/v2 data planes cannot interoperate. Stop distributed
jobs, fence old Hub writers and keep an old-version backup as described in the
[0.7.0 release notes](/docs/releases/0.7.0). Resume jobs only after the Hub and
all Agents have been upgraded and are ready.

**Hub replicas sharing a database.** Before serving rollout reads and writes
on the new release, drain older Hub replicas and make sure none can still
write to the shared database. The upgrade preserves existing rollouts and
initializes their revision to zero. Older Hub writers do not advance that
revision, so mixed-version Hub writers cannot preserve rollout ordering.
If you roll back the Hub, reload any open console tabs once traffic has
switched. The console toolbar's Refresh does not clear cached revisions.

Agents present their session credential only in the `Authorization: Bearer`
header. The Hub still accepts the legacy query parameter so Agents from older
releases keep polling after the Hub is upgraded, but an upgraded Agent requires
a Hub from the same release or later: in a rolling upgrade, upgrade the Hub
before upgrading any Agent. Agent reconnects use randomized backoff, so a Hub
restart does not produce synchronized re-registration bursts. The Hub
session TTL (`health_check.agent_session_ttl_ms`, one hour by default) bounds
how long a leaked session credential can authenticate; Agents re-register
transparently when it elapses, so keep it comfortably above the longest
expected command (for example a long checkpoint) to avoid result resubmission.

Registration and polling do not make an Agent eligible for a **configuration rollout**.
The Agent must register with a nonempty process `boot_id` and send reports with
an increasing `report_seq`. The Hub rejects a new rollout targeting a known
incompatible Agent. If a target joins later with an incompatible Agent, the Hub
pauses the rollout before dispatching its configuration. Before restarting an
already-enrolled Agent, verify that its per-node credential will survive the
restart (for example, in the file configured by `ARKFLOW_NODE_CREDENTIAL_FILE`).
If the credential was not saved, follow [Node identity and per-node credentials](#node-identity-and-per-node-credentials)
to provision a replacement; the shared bootstrap token is not a replacement.
Resume the existing rollout only after the upgraded Agent re-registers and reports.
