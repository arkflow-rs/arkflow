---
sidebar_position: 6
title: Observability
description: Metrics, events, logging, and dashboards for running ArkFlow in production.
---

# Observability

ArkFlow is observable on three channels: **Prometheus metrics**, a structured
**event log** (with a live SSE stream), and **tracing logs**. All three are
available on a single node and, with the control plane, aggregated across the
fleet.

## Reading order for operators

Set up in this order and most incidents diagnose themselves: scrape
`/metrics` and alert on the [suggested alerts](#suggested-alerts) below
before anything else; ship JSON logs (`logging.format: json`) to something
that can grep them; enable the event log query in your runbooks; add OTel
tracing last, and only if you need cross-node spans. Every channel works
alone — none is a prerequisite for another.

## Metrics

Both the engine node and the Hub expose Prometheus text exposition at
`GET /metrics`. Scrape them with any Prometheus-compatible collector:

```yaml validate=foreign reason="Prometheus scrape config"
scrape_configs:
  - job_name: arkflow
    static_configs:
      # Engine nodes: dedicated observability listener (default 127.0.0.1:8081).
      # Hub: the control-plane API server (default 127.0.0.1:8080).
      - targets: ["node-a.example:8081", "hub.example:8080"]
```

### Data-plane metrics

Every process exports metrics for the data plane it runs: legacy Streams under
`arkflow_stream_*`, and unified-kernel Jobs under `arkflow_job_*`. All series
carry `# HELP`/`# TYPE` metadata; monotonically increasing counters are typed
`counter` and named with a `_total` suffix, backlog and latency series are
`gauges`.

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `arkflow_job_chain_batches_in_total` / `_batches_out_total` | counter | `job`, `chain` | Batches accepted / emitted per chain. |
| `arkflow_job_chain_rows_total` | counter | `job`, `chain` | Rows flowing through the chain. |
| `arkflow_job_chain_errors_total` | counter | `job`, `chain` | Processing errors. |
| `arkflow_job_chain_in_flight` | gauge | `job`, `chain` | Envelopes parked on the chain's outbound edges (backlog). |
| `arkflow_job_chain_mean_latency_us` | gauge | `job`, `chain` | Mean per-batch processing time (µs). |
| `arkflow_job_chain_ai_requests_total` / `_ai_retries_total` / `_ai_errors_total` | counter | `job`, `chain` | Logical AI calls started (`llm`/`embedding`, incl. validation retries), transient HTTP retries, and terminal AI call failures. |
| `arkflow_job_chain_ai_tokens_in_total` / `_ai_tokens_out_total` | counter | `job`, `chain` | Cumulative input / output tokens (`usage` preferred, `ceil(chars / 4)` fallback). |
| `arkflow_job_chain_ai_latency_us_total` | counter | `job`, `chain` | Cumulative end-to-end logical AI call latency (µs). |
| `arkflow_job_chain_ai_rate_limit_wait_us_total` / `_ai_rate_limit_timeouts_total` | counter | `job`, `chain` | Time spent waiting for AI rate-limit / token-budget tokens (µs) and wait timeout count. |
| `arkflow_job_chain_ai_circuit_open_total` / `_ai_circuit_rejected_total` | counter | `job`, `chain` | AI circuit-breaker transitions to open and requests rejected while open or half-open saturated. |
| `arkflow_job_chain_ai_validation_failures_total` | counter | `job`, `chain` | `llm` `output_schema` validation failures (including attempts retried via `validation_retries`). |
| `arkflow_job_checkpoint_duration_ms` | gauge | `job` | Last checkpoint duration. |
| `arkflow_job_checkpoint_failures_total` | counter | `job` | Failed checkpoints. |
| `arkflow_job_watermark_lag_ms` | gauge | `job` | Max watermark lag across sources. |
| `arkflow_job_late_events_total` | counter | `job` | Late events dropped/routed/updated. |
| `arkflow_job_wal_flush_failures_total` | counter | `job` | Background flush failures of the Job's input WAL (0 without a WAL). |
| `arkflow_job_restarts_total` | counter | `job` | Restart attempts initiated by `job_failure_policy: restart` for a locally declared Job (0 for healthy jobs). |
| `arkflow_job_failures_total` | counter | `job` | Startup or runtime failures of a locally declared Job under `job_failure_policy` supervision (0 for healthy jobs). |
| `arkflow_data_plane_rejected_connections_total` | counter | — (Hub: `node`) | Cumulative shuffle connections rejected by a node's bounded-resource limits (connection cap, queue full, handshake permits). Exported only while the node runs a data plane; a colocated-only node exports no series. |
| `arkflow_stream_input_messages` / `_output_messages` / `_restarts` / `_checkpoint_failures` / `_late_events` | counter | `stream_id` | Legacy Stream counters (names unchanged). |
| `arkflow_stream_wal_flush_failures_total` | counter | `stream_id` | Background flush failures of the Stream's input WAL (0 without durability). |
| `arkflow_stream_in_flight` / `_mean_latency_us` / `_checkpoint_duration_ms` / `_watermark_lag_ms` | gauge | `stream_id` | Legacy Stream gauges. |
| `arkflow_stream_ai_requests_total` / `_ai_tokens_in_total` / `_ai_tokens_out_total` / `_ai_errors_total` | counter | `stream_id` | Stream-level aggregated AI call, token, and error counters summed across `kernel_chains`. |
| `arkflow_stream_ai_rate_limit_wait_us_total` / `_ai_circuit_rejected_total` | counter | `stream_id` | Stream-level aggregated AI rate-limit wait time (µs) and circuit-breaker rejections. |
| `arkflow_stream_ai_mean_latency_us` | gauge | `stream_id` | Stream-level mean end-to-end AI call latency in µs (`ai_latency_us_total / ai_requests_total`, `0` when no calls completed). |

Labels use fixed vocabularies — Job/chain/Stream identifiers plus an optional
`node` label. Message content, correlation IDs, and error text never become
labels, so cardinality stays bounded by the configured workload
(O(jobs × chains) per process). Counters reset when the process restarts, a
Stream is re-registered, or a Stream is restarted in place (the restart opens
a new WAL, so the same `stream_id` series starts again from zero). Stopping a
Stream keeps its last reported total. Use `rate()`/`increase()` over stable
windows.

### Readiness and liveness

Every process exposes `GET /ready` and `GET /live` (paths configurable under
`health_check.observability`):

- `/ready` succeeds once the engine finished starting the configured Streams
  and Jobs; while starting — or after a startup failure — it responds `503`
  with a stable `not_ready` status.
- `/live` succeeds while the process is running and does not depend on any
  external system.

When the control-plane API server is enabled it serves the same endpoints on
its address; the legacy `/health`, `/readiness`, and `/liveness` paths keep
their original semantics for compatibility. When the API server is disabled,
a dedicated listener (default `127.0.0.1:8081`) keeps `/metrics`, `/ready`,
and `/live` available — so a pure data-plane deployment can still be scraped
and probed. See [`health_check.observability`](../reference/configuration.md#health_checkobservability).

### Hub fleet export

The Hub re-exports the kernel Job data-plane vocabulary (`arkflow_job_*`) reported
by its Agents on its own `/metrics` endpoint, with an extra `node` label
distinguishing reporters. Stream-level series (`arkflow_stream_*`) are exported
only by the engine node running the Stream — scrape engine nodes directly for
Stream metrics (and note the dedicated observability port `8081` applies only
when the local API server is disabled or in agent mode; otherwise `/metrics` is
served on the API address, default `127.0.0.1:8080`). Job series are exported
only for Agents with a live lease — an Agent that stops reporting (expired lease
or deregistration) drops out of the exposition; the raw `arkflow_node_metric`
series keep their last reported values. When an operator token is configured
the endpoint requires it (`Authorization: Bearer <operator token>`); a
token-less Hub exists only in the `ARKFLOW_HUB_INSECURE_LOCAL` loopback
development mode — a production
Hub always has credentials and always authenticates this endpoint.

Hub-side metric families:

| Metric | Meaning |
|--------|---------|
| `arkflow_control_plane_ready` | 1 when the Hub finished recovery and accepts writes. |
| `arkflow_command_duration_bucket{command,le}` / `_count` / `_sum` | Enqueue-to-acknowledgement latency per command type. |
| `arkflow_command_total{command,outcome}` | Dispatch counters. Outcome classes include `succeeded`, `failed`, `timed_out`, `node_unavailable`, `capacity`, `rejected`, `cancelled`, `superseded`, `acknowledged`, and `expired`. |
| `arkflow_reconciliation_runs_total` / `_failures_total` | Reconcile loop activity and failures. |
| `arkflow_outbox_pending` / `arkflow_outbox_claimed` | Command outbox depth. |
| `arkflow_stale_nodes` / `arkflow_active_attempts` / `arkflow_non_terminal_intents` | Fleet convergence posture. |
| `arkflow_nodes_state{state}` / `arkflow_nodes_maintenance_state{state}` | Node counts by lifecycle/maintenance state. |
| `arkflow_intents_state{state}` / `arkflow_attempts_state{state}` / `arkflow_rollouts_state{state}` | Intent/attempt/rollout counts by state. |
| `arkflow_node_compatibility{...}` / `arkflow_node_capability{...}` | Per-node protocol compatibility and declared capabilities (e.g. `network_shuffle`). |
| `arkflow_node_metric{node_id,metric}` | Last stream/processing metric value reported by each node. |
| `arkflow_data_plane_rejected_connections_total{node}` | Data-plane connection rejections per reporting node (live lease required; the series drops when the lease expires). |
| `arkflow_job_*{node,job,chain}` | The data-plane vocabulary above, per reporting node. |

## Events

Every accepted or rejected mutation, node state transition, and convergence
change is recorded in the event log:

```bash
# Query the fleet event log
curl -H "Authorization: Bearer $TOKEN" \
  "https://hub.example/api/v1/events?node_id=node-a&page_size=50"

# Or subscribe to live events over SSE
curl -N -H "Authorization: Bearer $TOKEN" \
  "https://hub.example/api/v1/events/stream"
```

A single node exposes the same channel locally at `GET /events`. The console
[Events view](./control-plane/console.md) renders both the query and the
live stream.

## Logging

The engine logs through `tracing`. Level and output are configuration
settings (not CLI flags):

```yaml validate=fragment wrap=engine
logging:
  level: info        # trace | debug | info | warn | error
  format: json       # json | plain
  file_path: /var/log/arkflow/arkflow.log   # omit for stdout
```

`json` format is the right choice for shippers (Vector, Fluent Bit, Loki);
`plain` is for interactive debugging. When `file_path` cannot be opened the
engine falls back to stdout logging and says so on stderr.

### Hub process logging (`arkflow-server`)

The Hub binary initializes a tracing subscriber at startup — with no
configuration it already logs to the console at `info` level, so election,
lease, session, and webhook output is visible. (The HTTP middleware
`TraceLayer` emits at `debug` by default: HTTP spans and per-request events
appear only when the level allows them, e.g. `RUST_LOG=tower_http=debug`.)
Level, file, and format follow the same shape as the engine, either through
the `--config` startup file or through environment variables:

```yaml validate=foreign reason="arkflow-server --config startup file; parsed by the server binary, not the engine parser"
logging:
  level: info
  format: json
  file_path: /var/log/arkflow/hub.log
observability:
  tracing:
    enabled: true
    endpoint: "http://localhost:4318/v1/traces"
    service_name: "arkflow-hub"
```

Level precedence is `RUST_LOG` > `ARKFLOW_LOG_LEVEL` > `logging.level` >
default `info`; an unparsable `RUST_LOG` warns and falls back. The
environment variables `ARKFLOW_LOG_LEVEL`, `ARKFLOW_OTEL_TRACING_ENABLED`,
`ARKFLOW_OTEL_ENDPOINT`, and `ARKFLOW_OTEL_SERVICE_NAME` mirror the file
fields for env-only deployments (Helm's env-only configuration keeps
working unchanged). See the
[CLI reference](../reference/cli.md#arkflow-server) for the full variable
table and the `--config` file schema.

## Tracing

Enable OTel trace export under `health_check.observability.tracing`. Spans
are exported over OTLP HTTP-JSON with a batch exporter; turning the section
off (the default) changes nothing.

```yaml validate=fragment wrap=engine
health_check:
  observability:
    tracing:
      enabled: true
      endpoint: "http://localhost:4318/v1/traces"
      service_name: "arkflow"
```

The v1 span model is a lifecycle skeleton per Job execution:

- `job.run` — the root span for one graph execution, with a `chains`
  attribute (number of chains).
- `chain.run` — one child span per chain (attribute `task`, the chain's
  entry task id), covering startup through resource close.
- `chain.batch` — one child of `chain.run` per batch processed through the
  chain (attributes `rows`, the batch row count, and `task`). An operator
  failure inside the batch is recorded as an event on this span with the
  failing `operator` id.
- `chain.barrier` — one child per aligned checkpoint barrier (attributes
  `task`, `checkpoint_id`, `generation`). When a barrier crosses a node
  boundary it carries a W3C `traceparent`, so the receiving node's
  `chain.barrier` span parents to the upstream trace instead of re-rooting;
  nodes with tracing off forward the value untouched. Data frames do not
  carry trace context.

Known v1 boundaries: there are no worker-pool spans (pool context
propagation is future work). Exporter failures never affect the data plane.

### Hub process tracing (`arkflow-server`)

When `observability.tracing` is enabled (through the `--config` startup
file or `ARKFLOW_OTEL_TRACING_ENABLED=1`), the Hub exports its HTTP spans
over OTLP/HTTP-JSON to the configured endpoint. The effective log level
gates span export the same way it gates log output — spans below the level
are not exported. Exporter build failures warn and disable export without
preventing startup; on graceful shutdown (Ctrl-C) buffered spans are
flushed before exit. With tracing off (the default) no OTel objects are
built and no OTLP requests are made. When a collector also receives engine
traces, set `service_name: arkflow-hub` (or `ARKFLOW_OTEL_SERVICE_NAME`)
to tell the two processes apart.

## Operational status for dashboards

`GET /api/v1/operations/status` returns a bounded summary designed for
status pages and alerts: dispatch health, pending operations, and fleet
convergence. Alert on its fields rather than scraping raw operations lists.

## Suggested alerts

- Node heartbeat/lease lost (node offline or partitioned).
- `arkflow_command_total{outcome="timed_out"|"failed"}` increasing.
- A stream's convergence stuck in `pending`/`applying` beyond your rollout
  budget, or `degraded`/`blocked` at all.
- Hub readiness probe failing (storage/recovery impaired).
- `arkflow_job_chain_errors_total` increasing, `arkflow_job_checkpoint_failures_total`
  increasing, or `arkflow_job_watermark_lag_ms` trending up.
- `arkflow_job_wal_flush_failures_total` or
  `arkflow_stream_wal_flush_failures_total` increasing: WAL appends are not
  reaching storage, so staged entries are not durable and would be lost on a
  crash. Isolated increments during a storage blip are retried automatically;
  a sustained increase (the process also escalates its log to error level
  after 8 consecutive failures) means the store is not making progress.
- `arkflow_data_plane_rejected_connections_total` increasing: the node's
  shuffle data plane is refusing connections at a bounded-resource limit —
  usually a split placement sized past the node's
  `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS`. The Hub admission gate normally
  rejects oversized placements before dispatch, so sustained growth here
  points at runtime pressure (or a stale assignment); re-check the
  [sizing formula](/docs/build/distributed-jobs#sizing-the-shuffle-data-plane).

## Three observability incidents (and their fixes)

**1. Alert: "throughput dropped to zero" — the pipeline is fine.**
Counters **reset when the process restarts** (or a Stream re-registers).
A `rate()` over a window containing a restart reads as a crash-shaped dip.
Query with `increase()` over stable windows, and treat a reset boundary
(from the restart event in the log) as the window edge, not an incident.

**2. `/ready` is 503 but `/live` is 200 — is the node broken?**
They answer different questions: `/live` means "the process runs"; `/ready`
means "the engine finished starting its Streams and Jobs". A 503 on
`/ready` with a live process is a startup that has not converged (or
failed) — read the log tail, not the pod. Alert on `/ready`; use `/live`
only for restart policy.

**3. Prometheus storage balloons after adding jobs.**
Cardinality is bounded by design (labels are Job/chain/Stream ids plus
`node` — never message content), but it still scales with your workload
count: O(jobs × chains) series per process. Ten thousand one-chain jobs is
a storage decision, not an engine leak. Aggregate in Prometheus
(`recording rules`) or place limits at the scraper before blaming the
engine.

## Related pages

- [HTTP API reference](../reference/api.md) — every metrics/events route.
- [Recovery](./recovery.md) — what to do when these signals fire.
- [Troubleshooting](./troubleshooting.md) — symptom-first diagnosis and log signatures.
