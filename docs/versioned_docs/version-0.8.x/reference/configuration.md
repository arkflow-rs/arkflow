---
sidebar_position: 1
---

# Top-level configuration

An ArkFlow configuration describes the engine: logging, the health-check /
control-plane server, the list of streams to run, and optional streaming
`jobs` executed by the unified kernel. The file format is selected by
extension — `.yaml`/`.yml`, `.json`, or `.toml` are all accepted.

```yaml validate=full
logging:
  level: info

health_check:
  enabled: true
  address: "127.0.0.1:8080"

streams:
  - id: orders
    input:
      type: memory        # any registered input — see the component pages
    pipeline:
      processors: []      # optional processors
    output:
      type: drop          # any registered output

jobs: []      # optional declarative streaming jobs, see "job" below
```

## Top-level fields

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `streams` | array&lt;[stream](#stream)&gt; | yes* | — | Streams to run. |
| `jobs` | array&lt;[job](#job)&gt; | no | `[]` | Declarative streaming jobs (DAG + time + state + checkpoint) run by the unified kernel. |
| `job_failure_policy` | string or object | no | `fail_fast` | Failure isolation policy for the `jobs` above (see [`job_failure_policy`](#job_failure_policy)). |
| `logging` | object | no | see below | Logging configuration. |
| `health_check` | object | no | see below | Health-check and control-plane server. |

\* Both `streams` and `jobs` default to empty lists; a jobs-only configuration is valid (declare `streams: []` or omit it).

## `logging`

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `level` | string | no | `info` | Log level: `trace`, `debug`, `info`, `warn`, `error`. |
| `file_path` | string | no | — | Write logs to this file instead of stdout. |
| `format` | string | no | `plain` | Log format: `plain` or `json`. |

## `health_check`

Runs an HTTP server with `/health`, `/readiness`, and `/liveness` endpoints
(useful for Kubernetes). The same server also hosts the optional control-plane
API and the Hub agent when `hub_urls` is set (see
[Control plane](../operate/control-plane/overview.md)).

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | no | `true` | Start the health-check / control-plane server. |
| `address` | string | no | `127.0.0.1:8080` | Listen address. |
| `health_path` | string | no | `/health` | Overall health endpoint path. |
| `readiness_path` | string | no | `/readiness` | Readiness endpoint path. |
| `liveness_path` | string | no | `/liveness` | Liveness endpoint path. |
| `api_prefix` | string | no | `/api/v1` | Prefix for the versioned control-plane API. |
| `api_token` | string | no | — | Optional Bearer token protecting the versioned control-plane API: with it set, every `/api/v1` endpoint — reads included — answers `401` without a valid `Authorization: Bearer` header. |
| `insecure_local` | boolean | no | `false` | Explicitly allow the standalone control API to bind a non-loopback `address` without `api_token`. Startup refuses that combination by default; when set, the process starts and logs an error-level warning. Never use this on shared networks. |
| `cors_origins` | array&lt;string&gt; | no | `[]` | Browser origins allowed to call the control API. Empty denies cross-origin calls. |
| `approval_required` | boolean | no | `false` | Require a second principal's approval before any configuration rollout is created: all rollout creation routes (batch create, node-level apply and rollback) reject direct creation and publishing goes through `/api/v1/config-approvals` (see [the approval gate](../operate/control-plane/reconciliation.md#configuration-approval-gate)). Requires at least two operator identities — a single credential cannot approve its own submission. |
| `approval_ttl_ms` | integer | no | `86400000` | How long a pending approval request stays decidable before it expires (milliseconds). |
| `hub_urls` | array&lt;string&gt; | no | `[]` | Hub addresses for compute-node agent mode, tried in order as failover candidates (see [Agent multi-Hub failover](../operate/control-plane/deploy.md#agent-multi-hub-failover)). Empty ⇒ standalone mode. **Breaking change:** replaces the former single-string `hub_url` field; a config that still declares `hub_url` fails validation with a migration hint — rewrite `hub_url: "http://hub:8080"` as `hub_urls: ["http://hub:8080"]`. |
| `node_id` | string | no | — | Stable identity this process reports to its Hub. |
| `node_token` | string | no | — | Shared node registration credential. Never included in reports. |
| `agent_lease_ttl_ms` | integer | no | `15000` | Lease duration (ms) a compute node advertises to its Hub. |
| `agent_session_ttl_ms` | integer | no | `3600000` | Hard lifetime (ms) of a Hub-issued agent session credential; the Agent re-registers transparently when it elapses. |
| `data_port` | integer | no | — | Data-plane listen port for cross-node shuffle. When absent the node runs without a network data plane and never advertises the `network_shuffle` capability. Set together with `data_host` on every node participating in a `split` placement. |
| `data_host` | string | no | — | Routable host peers use to reach this node's data plane (e.g. a LAN IP). Required together with `data_port` for split placement. |
| `observability` | object | no | see below | Process-level Prometheus metrics and health probes (see [Observability](../operate/observability.md)). |
| `rate_limit` | object | no | see below | Per-credential request rate limiting for the versioned control-plane API (see [`health_check.rate_limit`](#health_checkrate_limit)). |

### `health_check.rate_limit`

Per-credential request rate limiting for the versioned control-plane API:
one token bucket per credential identity (operator credentials and browser
sessions share operator buckets; agent nodes get separate buckets).
Defaults sit orders of magnitude above legitimate deployment traffic — the
limiter protects against runaway clients, not legitimate load. Rate-limited
requests answer `429` (see the [API reference](./api.md)).

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | no | `true` | Master switch; `false` restores the pre-limiting behavior exactly. |
| `principal_rps` | number | no | `100` | Token refill rate per second for operator-credential buckets. |
| `principal_burst` | number | no | `200` | Burst capacity of an operator-credential bucket. |
| `node_rps` | number | no | `500` | Token refill rate per second for agent-node buckets; must cover the register/heartbeat/report/commands/observations cadence of one node. |
| `node_burst` | number | no | `1000` | Burst capacity of an agent-node bucket. |

Non-positive or non-finite values fall back to the defaults with a startup
warning.

### `health_check.observability`

Exports process-level observability endpoints. They stay available even when
`health_check.enabled` is `false` — a pure data-plane deployment (no
control-plane API, no Hub) still exposes metrics and probes. The listener
binds loopback by default; for production, set an explicit address or rely on
host/firewall policy. These endpoints are unauthenticated by design — do not
expose this listener to untrusted networks. When the control-plane server is
enabled, its router serves the same endpoints and no second listener is
started.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | no | `true` | Start the observability listener (unless the control-plane server already serves the endpoints). |
| `address` | string | no | `127.0.0.1:8081` | Listen address. |
| `metrics_path` | string | no | `/metrics` | Prometheus exposition endpoint (format 0.0.4). |
| `ready_path` | string | no | `/ready` | Readiness probe: success once the engine finished starting the configured Streams and Jobs. |
| `live_path` | string | no | `/live` | Liveness probe: success while the process is running. |
| `tracing` | object | no | — | OTel trace export (OTLP HTTP-JSON; disabled by default): `enabled`, `endpoint`, `service_name`. See [Tracing](../operate/observability.md#tracing). |

### Standalone Hub startup safety

The standalone `arkflow-server` control plane is fail-closed by default. Set
`ARKFLOW_HUB_STORAGE` to a durable SQLite path, `ARKFLOW_OPERATOR_TOKEN` for
operator APIs, and `ARKFLOW_NODE_TOKEN` for Agent registration before binding
the Hub beyond loopback. For explicitly local development only, set
`ARKFLOW_HUB_INSECURE_LOCAL=1` while keeping `ARKFLOW_HUB_ADDRESS` on a
loopback address; this permits volatile state and omitted credentials. The Hub
restores durable state before binding its listener, so a recovery error leaves
the server unavailable rather than serving a partial view.

The standalone `arkflow` engine applies the same boundary to its local
control API: a non-loopback `health_check.address` without
`health_check.api_token` refuses to start. Set the token, or explicitly opt
in with `health_check.insecure_local: true` (the engine then starts and logs
an error-level warning). With a token configured, every `/api/v1` endpoint —
reads included — requires the Bearer token; the health probes and the
top-level `/metrics` stay open for probes and scrapers.

### Hub identity environment variables

The Hub's managed user directory and OIDC federation are configured by
environment, not by the engine configuration file:

| Variable | Default | Description |
|----------|---------|-------------|
| `ARKFLOW_OPERATOR_TOKEN` | — | Static operator credential and break-glass access. Accepts a raw admin token or the structured `principal\|role\|secret` form; held in constant-time comparison. |
| `ARKFLOW_HUB_STORAGE` | — | Durable store required by the managed identity API. Without it the Hub is volatile: `/api/v1/users*` and `/api/v1/credentials*` answer `503 identity_store_unavailable`, and managed credentials never authenticate. |
| `ARKFLOW_OIDC_ISSUER` / `ARKFLOW_OIDC_AUDIENCE` | — | Enable OIDC JWT federation; see [deployment](../operate/control-plane/deploy.md#oidc-jwt-federation). |
| `ARKFLOW_OIDC_MANAGED_USERS_ONLY` | `false` | Require every federated subject to be bound to a managed user (`oidc_subject`). Unbound subjects are rejected with `401` when enabled; the default keeps claim-mapped access. |

The identity lifecycle (issuing one-time credentials, rotating and revoking
them, binding OIDC subjects, and revoking already-issued JWTs) is documented
in [Users and credentials](../operate/control-plane/users-and-credentials.md);
the complete startup environment list is in the
[CLI reference](./cli.md#startup-environment-variables).

:::note
When the control-plane server is enabled, `/ready` and `/live` are also
mounted on the server address next to the legacy `/health`, `/readiness`, and
`/liveness` endpoints (which keep their original semantics).
:::

## Secret references {#secret-references}

Sensitive values (passwords, tokens, key material) do not have to be written
into the configuration file. Any **string value** may embed a reference that
is resolved once, when the configuration is materialized — for file configs
(`--config`), for `--validate`, and for configurations applied through the
control plane. The stored/applied configuration keeps the reference text;
only the running process holds the resolved value in memory.

| Syntax | Meaning |
|--------|---------|
| `${env:VAR}` | Value of environment variable `VAR`; error if unset. |
| `${env:VAR:-default}` | Value of `VAR`, or `default` when unset **or empty** (`${env:VAR:-}` allows an explicit empty value). |
| `${file:/path}` | Content of the file at `/path` with trailing newlines stripped (e.g. a mounted Kubernetes secret). |
| `${secret:NAME}` | Value of environment variable `ARKFLOW_SECRET_<NAME>` (verbatim name) — a dedicated namespace for credentials. Supports `:-` defaults. In hub-dispatched deployments the Hub pre-resolves these references at rollout dispatch, so agents never need the secret environment. |
| `$${` | Escape for a literal `${`. |

Rules and guarantees:

- References may appear anywhere inside a string value, including nested
  maps/arrays (`host=${env:HOST};port=${env:PORT}` works).
- `${...}` forms with unknown schemes are left verbatim (forward
  compatibility); keys and non-string values are never touched.
- Resolved values are not rescanned: a secret whose value contains `${...}`
  stays literal (no injection).
- Resolution errors name the configuration path and the reference — never
  the secret value.

```yaml validate=full
logging:
  level: info

health_check:
  api_token: "${env:ARKFLOW_API_TOKEN:-}"

streams: []
```

If `ARKFLOW_API_TOKEN` is unset, the process fails at startup with an error
like `Failed to resolve secret reference at health_check.api_token:
environment variable 'ARKFLOW_API_TOKEN' is not set (reference:
${env:ARKFLOW_API_TOKEN})`.

:::note
Resolution is strict everywhere a configuration is materialized. In a
Hub–Agent deployment, a configuration referencing node-local secrets must be
validated/applied where those secrets resolve (the standalone
single-process deployment is unaffected). A central secret store is planned
for a later Hub release.
:::

## stream

Each entry in `streams` is one independent processing pipeline. Stream fields
are documented in depth in the [Components](./component-inventory.md) section;
the shape is:

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `id` | string | no | `stream-<index>` | Stable stream identifier (must be unique; used for WAL identity and Hub reporting). |
| `input` | object | yes | — | [Input](./component-inventory.md) component (source). |
| `pipeline` | object | yes | — | Processor pipeline. |
| `output` | object | yes | — | Output component (sink). |
| `error_output` | object | no | — | Output that receives batches a processor failed on. |
| `dlq` | object | no | — | [Dead-letter queue settings](/docs/build/dead-letter-queues) (`max_payload_bytes`, `max_consecutive_errors`); requires `error_output`. |
| `buffer` | object | no | — | Buffer / windowing strategy between input and processors. |
| `durability` | object | no | — | Per-stream WAL durability (see [Delivery semantics](/docs/build/delivery-semantics)). |
| `state` | object | no | — | State contract for legacy windows. Declare `durability: ephemeral` for a non-recoverable window, or use a `jobs` entry with checkpoints for durable state. |
| `temporary` | array&lt;object&gt; | no | — | Temporary storage tables for joins. |

### `pipeline`

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `thread_num` | integer | no | CPU core count | Number of processor worker tasks. |
| `processors` | array&lt;object&gt; | yes | — | Ordered list of processor components. |

### `dlq`

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `max_payload_bytes` | integer | no | `65536` | Maximum byte length of `__dlq_payload` and `__dlq_error_msg` in the dead-letter envelope. |
| `max_consecutive_errors` | integer | no | *(unset)* | Consecutive disposed records that trip an operator's circuit breaker. Omit to disable. |

`on_error` is an engine-level key on processors (`fail`/`dlq`/`drop`/`error_column`),
outputs and input codecs (`fail`/`dlq`/`drop`; `skip` is accepted as an alias
of `drop`). See [Dead Letter Queues](/docs/build/dead-letter-queues).

## job

Each entry in `jobs` is a declarative streaming job: an operator DAG with
explicit event-time, state, checkpoint, and recovery settings. Jobs run
locally through the same unified kernel as streams, and the same job shape is
what the Hub distributes to compute nodes (see
[Distributed jobs](/docs/build/distributed-jobs)).

```yaml validate=full
jobs:
  - id: local-job
    version: 1
    parallelism: 1
    max_parallelism: 128
    operators:
      - { id: source, kind: source }
      - { id: sink, kind: sink }
    edges:
      - { id: e1, from: source, to: sink, partitioned: true }
    sources:
      - operator_id: source
        input_type: generate
        config: { type: generate, context: '{"value": 1}', interval: 1s, batch_size: 10 }
        time:
          mode: processing_time
    sinks:
      - operator_id: sink
        output_type: stdout
    recovery: latest_checkpoint
```

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `id` | string | yes | — | Stable job identifier; must be unique across `jobs`. |
| `version` | integer | yes | — | Job version; state-format compatibility on recovery is evaluated against it. |
| `parallelism` | integer | no | `1` | Default task parallelism. |
| `max_parallelism` | integer | no | `128` | Upper bound used for key-group partitioning. |
| `operators` | array&lt;object&gt; | yes | — | DAG nodes: `id`, `kind` (`source`, `map`, `filter`, `aggregate`, `window`, `join`, `sink`, `udf`); a `join` operator requires exactly two inbound edges (see [Stream-stream join](../build/distributed-jobs.md#stream-stream-join)). |
| `edges` | array&lt;object&gt; | no | `[]` | DAG edges: `id`, `from`, `to`, `partitioned` (key-group routing instead of same-subtask). |
| `sources` | array&lt;object&gt; | no | `[]` | Attach a component input to a `source` operator: `operator_id`, `input_type`, `config`, `time`. |
| `sinks` | array&lt;object&gt; | no | `[]` | Attach a component output to a `sink` operator: `operator_id`, `output_type`, `config`. |
| `state` | object | no | — | `backend` (e.g. `embedded_kv`), `durability` (`durable` by default or explicit `ephemeral`), optional stable `root` (or `ARKFLOW_STATE_ROOT`), `namespace`, `ttl_ms`, `format_version`, `max_pending_transactions` (positive; default 4096; raise it when a window sees very high per-window key cardinality, since one transaction is held per open window group or unacknowledged output), `max_staged_bytes` (positive; default 64MB; raise it when rarely-firing high-cardinality windows stage more uncommitted state than the default allows, since staged bytes track the live window state until the fired output acknowledges), optional positive `max_bytes` live-state budget. Required by stateful operators; durable state also requires `checkpoint`. |
| `checkpoint` | object | no | — | `interval_ms`, `retention`, `object_store_uri` (e.g. `file://...` or `s3://...`). |
| `recovery` | string | no | `latest_checkpoint` | `latest_checkpoint`, `latest_savepoint`, or `fail`. |
| `rescale` | boolean | no | `false` | Opt in to rescaling recovery: keyed state from an artifact written under a different parallelism is redistributed across the new task set by key-group ownership instead of failing closed (see [Distributed jobs](/docs/build/distributed-jobs)). |
| `placement` | string | no | `colocated` | Task placement across compute nodes: `colocated` (default) or `split` (cross-node edges via the shuffle data plane). |
| `rebalance` | object | no | — | Opt-in pressure rebalance: the Hub migrates the job away from a node reporting sustained resource pressure. Absent behaves like `off`. |
| `resources` | object | no | — | Optional per-task resource requests (`cpu_millicores`, `memory_bytes`); participates in placement accounting and Agent runtime sizing when declared. |

### `time` (source event-time declaration)

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `mode` | string | yes | — | `event_time` or `processing_time`. |
| `timestamp_field` | string | no | — | Field read as the event timestamp when `mode: event_time`. |
| `watermark` | object | yes for `event_time` sources; forbidden on `processing_time` sources | — | `strategy` (`bounded_out_of_orderness` (default) or `monotonous`), `out_of_orderness_ms`, `idle_timeout_ms`. Validation rejects an event-time source without one, and rejects one on a processing-time source. |
| `allowed_lateness_ms` | integer | no | `0` | How far past the watermark late events are still accepted. |
| `late_event_policy` | string | no | `drop` | What happens to late events: `drop`, `route`, or `update`. |
| `late_event_route` | string | no | — | Operator receiving routed late events when the policy is `route`. |

:::note
Intermediate operator kinds (`map`, `filter`, `aggregate`, `window`, `join`,
`udf`) are primarily produced by the streaming SQL compiler and the console
DAG orchestrator today. Always run `--validate` before deploying: it performs
the same deep build checks as startup and rejects unsupported operators or
state backends explicitly. `./target/release/arkflow schema` emits the
JSON Schema for editor completion.
:::

:::caution

In the current release the **jobs fragment** of the emitted JSON Schema has
known inaccuracies: the operator `kind` enum omits `filter` and `udf`;
`edges`/`sources`/`sinks` are marked required although they default to `[]`;
`recovery` is shown defaulting to `fail` instead of `latest_checkpoint`;
`max_parallelism` is shown defaulting to `1` instead of `128`; and
`placement` is typed as a free-form object instead of the
`colocated|split` enum. Treat **this page** as authoritative for `jobs`
fields until the schema is regenerated.

:::

## job_failure_policy

Controls what happens when a locally declared job fails to start (its
connectors cannot connect) or fails at runtime. It only applies to the
top-level `jobs:` section of a standalone process — distributed jobs deployed
through the Hub keep their own reconciliation lifecycle, and `streams:` keep
their independent supervision.

| Policy | Behavior |
|--------|----------|
| `fail_fast` (default) | Any job startup or runtime failure tears down all sibling jobs and streams and exits the engine with an error. This is the v1.0 default: a single-container job is expected to be restarted by an external orchestrator (systemd, Kubernetes). |
| `isolate` | A failing job is marked terminally `Failed` (error logged, counters exported) and the engine keeps running: sibling jobs and streams are untouched. |
| `restart` | A failing job is restarted by its own supervision loop with bounded exponential backoff. Siblings are never blocked or torn down. |

`restart` accepts the string shorthand (default parameters) or an object form
for tuning:

```yaml validate=fragment wrap=engine
job_failure_policy:
  mode: restart
  max_restarts: 5          # consecutive restart attempts before the job is terminally Failed
  initial_backoff_ms: 1000 # first restart delay; doubled per consecutive failure
  max_backoff_ms: 30000    # backoff ceiling; also the healthy-run window that resets the backoff step
```

Backoff schedule: `initial_backoff_ms`, `2 × initial_backoff_ms`, `4 × …`,
capped at `max_backoff_ms`. When a restart attempt gets past startup and runs
healthy for at least `max_backoff_ms`, the previous fault counts as recovered:
the backoff step and the consecutive-failure counter reset. Normal completion
(a finite source reaching end-of-stream) and engine shutdown never trigger a
restart, and the backoff wait aborts immediately when the engine is shutting
down. After `max_restarts` consecutive failures the job becomes terminally
`Failed` and is isolated — the same end state as `isolate`.

Static validation runs before startup in every mode: syntax errors, duplicate
job ids, unknown components, and invalid policy parameters
(`max_restarts: 0`, zero backoffs, `max_backoff_ms < initial_backoff_ms`, or
restart parameters under `fail_fast`/`isolate`) are rejected up front.

Readiness note: if the configuration declares jobs but no streams and every
job fails at startup under `isolate`, `/ready` stays not-ready while the
process stays alive for troubleshooting.

:::note
Omitting `job_failure_policy` is equivalent to `fail_fast` — existing
configurations behave exactly as before. For multi-job single-process
deployments, prefer `restart` (self-healing) or `isolate` (external
orchestration per job is not an option and one bad job must not take down
healthy ones).
:::

## Validate before running

Always validate a config first:

```bash
./target/release/arkflow --config config.yaml --validate
```

Or emit the full JSON Schema and point your editor at it for field-level
completion:

```bash
./target/release/arkflow schema > arkflow.schema.json
```

A pre-generated schema ships with the documentation at
[`/config-schema.json`](/config-schema.json); see
[IDE auto-completion](./ide-schema.md) for editor setup.
