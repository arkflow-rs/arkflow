---
sidebar_position: 3
description: Write and run streaming jobs — from a local YAML job to a Hub-managed distributed deployment.
---

# Streaming jobs

Every ArkFlow workload runs through the same unified execution kernel, which
provides pipeline parallelism with backpressure, asynchronous barrier
checkpoints, event-time/watermark processing, keyed state, and columnar
window operators. You reach that kernel through three configuration levels:

| Mode | Where it is declared | Where it runs | Use it for |
| --- | --- | --- | --- |
| Stream | `streams:` | Single process | Linear pipelines and existing configs; add `durability` for crash safety. |
| Local job | `jobs:` | Single process | Stateful DAG jobs with explicit time, state, checkpoint, and recovery settings. |
| Distributed job | Hub API / console | Multiple compute nodes | Horizontal scale, savepoints, centralized operations. |

Local jobs and the Hub share a JobSpec shape, but component adapters and
storage paths can differ. See the [single-Agent walkthrough](../get-started/distributed-job.md)
before submitting this example, and [Distributed jobs](./distributed-jobs.md)
for the runtime contract.

## When to write a job (and when not to)

Write a job when any of these is true: two sources need to join on event
time; aggregation must close on **event time** with watermarks instead of wall
clock; keyed state must survive restarts via checkpoints; or the topology
branches. A stream cannot express these — the compiler rejects window joins
and legacy window buffers rather than guessing.

Keep a stream when the path is linear and stateless (or its "state" is just
the WAL). The anti-pattern to avoid: reaching for a job when a stream plus a
`durability` block would do — jobs carry operator graphs, state backends,
and checkpoint machinery that a stateless pipeline pays for without using:

```yaml validate=foreign reason="anti-pattern illustration — a stateless pass-through declared as a Job; a Stream with durability is the right shape"
jobs:
  - id: pointless-job
    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - {id: e1, from: source, to: sink, partitioned: true}
    sources:
      - operator_id: source
        input_type: generate
        config: {type: generate, context: 'x', interval: 1s}
    sinks:
      - operator_id: sink
        output_type: stdout
    state:
      backend: embedded_kv
      durability: durable
      root: ./data/arkflow-state
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "./data/checkpoints"
```

## Minimal runnable: a local job

A job is a directed acyclic graph: `operators` connected by `edges`, with
component `sources` and `sinks` attached to the graph's `source` and `sink`
operators:

```yaml validate=full
streams: []
jobs:
  - id: sensor-window-job
    version: 1
    parallelism: 1
    max_parallelism: 128

    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - id: e1
        from: source
        to: sink
        partitioned: true

    sources:
      - operator_id: source
        input_type: generate
        config:
          type: generate
          context: '{ "sensor": "temp_1", "value": 10, "ts": 1757000000000 }'
          interval: 100ms
          batch_size: 10
        codec:
          type: json
        time:
          mode: event_time
          timestamp_field: ts
          watermark:
            strategy: bounded_out_of_orderness
            out_of_orderness_ms: 2000
            idle_timeout_ms: 60000
          allowed_lateness_ms: 5000
          late_event_policy: update

    sinks:
      - operator_id: sink
        output_type: stdout
        config: {}
        codec:
          type: json

    state:
      backend: embedded_kv
      ttl_ms: 3600000
      format_version: 1
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "./data/checkpoints"
    recovery: latest_checkpoint
```

This example is maintained as [`examples/jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml).
Field-by-field reference: [Top-level configuration → job](../reference/configuration.md#job).

```bash
./target/release/arkflow --config examples/jobs_local.yaml --validate
./target/release/arkflow --config examples/jobs_local.yaml
```

`--validate` catches unknown components, unsupported state backends and
illegal graph edges, but it does not process records. Run the example and
look for JSON lines with `sensor`, `value` and `ts`. The source decodes JSON
to expose `ts`; stdout needs its own JSON encoder. This graph has no window
operator, so it prints rows, not aggregates. `./target/release/arkflow schema`
emits the configuration's JSON Schema.

Key points:

- `parallelism` (default `1`) sets task parallelism; `max_parallelism`
  (default `128`) bounds the key-group space used by `partitioned` edges.
- `partitioned: true` routes by key-group ownership, so the same key always
  reaches the same downstream task regardless of which source partition or
  upstream subtask delivered it.
- Operator `kind` is one of `source`, `map`, `filter`, `aggregate`,
  `window`, `join`, `sink`, or `udf`. A `join` operator requires exactly
  two inbound edges and runs as a full DAG join operator — see
  [Stream-stream join](./distributed-jobs.md#stream-stream-join).
- Event-time sources declare `mode`, a `timestamp_field`, watermark
  parameters, and a late-event policy (`drop`, `route`, or `update`).
- Multi-input vertices aggregate watermarks across their inputs: an input
  that has not emitted a watermark for 5 minutes is treated as idle and
  excluded from the aggregation, so a silent input (for example a
  processing-time source mixed into an event-time fan-in) cannot freeze
  window firing and state cleanup forever. An idle input that resumes with
  a stale watermark is clamped to the monotonic downstream frontier; its
  late rows follow the configured late policy.
- Sources feeding one window are tracked **independently per source chain**,
  even when two chains read the same topic/partition (for example one Kafka
  topic consumed by two consumer groups into one window). The window fires
  on the minimum across all chains, so a fast chain cannot close a window
  the slow one still has events for. Checkpoints persist each partition's
  watermark under its raw `(topic, partition)` shape, so a later graph
  re-grouping still restores the stored progress into every gate.
- Rows held by an event-time gate while waiting for their window to open
  are bounded (1,048,576 rows per gate). If the bound is exceeded while the
  watermark is stalled, the oldest held deliveries are aborted as a last
  resort against unbounded growth, and a throttled warning reports the
  cumulative eviction. Semantics: an abort rolls back the WHOLE fan-out
  delivery — a sibling acknowledgement still held downstream may fail when
  the stall resolves, failing and restarting the task (at-least-once); rows
  replayed after a restart land behind the recovered watermark and follow
  the configured late policy (a Drop policy discards them).
- `resources` (optional) declares per-task requests — `cpu_millicores`
  and/or `memory_bytes`. The Job's total request is the per-task value times
  the planned task count. Declared Jobs participate in placement accounting:
  candidates are ranked by EFFECTIVE headroom (reported gauges minus the
  declared allocations already placed), and a placement only fits where
  `(allocated + share)` fits the node's capacity (CPU within
  `node_cpu_cores × 1000`; memory within 90% of `node_memory_total_bytes`) —
  no feasible node surfaces an explicit insufficient-capacity error instead
  of stacking. A declared `cpu_millicores` additionally runs the Job on a
  dedicated runtime with `ceil(millicores/1000)` worker threads (min 1), so
  one Job cannot occupy the Agent's shared workers. This is worker-level
  isolation, not a cgroup/container hard limit: Jobs still share the Agent
  process. Undeclared Jobs (the default) keep byte-identical behavior.
- `rescale: true` (default `false`) opts into rescaling recovery: a restart
  under a changed `parallelism` (or task set that keeps every operator with
  saved state in the new plan) redistributes keyed state by key-group
  ownership instead of failing closed. See
  [Distributed Jobs → Rescaling on recovery](distributed-jobs.md#rescaling-on-recovery).

## The same event, four stages through a DAG

One sensor reading crossing the job graph above — with the checkpoint
behavior each stage pays:

**Stage 1 — source ingest.** The `generate` source emits a batch and stamps
event time from `ts`; the watermark tracker advances to
`max(ts) − out_of_orderness_ms`. The source position rides in the delivery.

**Stage 2 — partitioned edge.** The `partitioned: true` edge hashes the
key-group and routes the batch to the owning subtask — with `parallelism: 1`
that is trivially the only task, but the routing (and its checkpointed
key-group map) is what makes a later rescale safe.

**Stage 3 — event-time gate.** Rows wait until their window can fire. The
gate holds at most 1,048,576 rows per gate; its watermark comes from the
minimum across source chains, minus idle inputs. A row later than
`allowed_lateness_ms` follows `late_event_policy` — `update` re-fires the
corrected window, `route` sends it to the late side output, `drop` discards
it.

**Stage 4 — sink write and barrier.** The sink writes the batch; the
acknowledgement only settles when the next **checkpoint barrier** has passed
every operator, so a crash between write and checkpoint replays the delivery
and can repeat an external write. Only a [supported Kafka source/output
pairing](./exactly-once.md) commits the source offset with the output. Checkpoints write state to `object_store_uri` every `interval_ms`.

## Production configuration

The local job above already carries the production skeleton — the parts you
tune, not add: checkpoint interval against replay-window tolerance, `state
ttl_ms` against key cardinality, `resources` for placement fairness, and
`late_event_policy` against business semantics. A fleet deployment swaps
submit mechanics for Hub API calls:

```bash
ARKFLOW_NODE_TOKEN=replace-with-node-token ./target/release/arkflow-server  # the Hub
./target/release/arkflow --config examples/control_plane_node.yaml  # node-a; repeat with node-b
```

Each node config sets `health_check.hub_urls` (a list — in an HA deployment
list every Hub instance so the node can fail over to the elected leader),
`node_id`, `node_token`, and `agent_lease_ttl_ms`; the node registers with the Hub and reports heartbeat
and observation state. Nodes that will participate in a `split` placement
(see [What scales](#what-scales--and-how)) additionally set
`health_check.data_port` (enables the shuffle data-plane listener) and
`health_check.data_host` (the routable address peers use), which the node
advertises as its `network_shuffle` capability.

### Submit flow

All routes are Bearer-authenticated (`health_check.api_token` on the Hub):

```bash
H=http://127.0.0.1:8080/api/v1
A="Authorization: Bearer operator-secret"
```

1. **Validate first.** Validation builds the real plan against the target
   nodes and rejects unsupported operators or state backends before anything
   is created:

   ```bash
   curl -s -H "$A" -X POST $H/jobs/validate \
     -d '{"spec": <JobSpec>, "node_ids": ["node-a", "node-b"]}'
   ```

2. **Submit stopped, inspect, then run.** Creation is a desired-state write
   and returns `202 Accepted`:

   ```bash
   curl -s -H "$A" -X POST $H/jobs \
     -d '{"spec": <JobSpec>, "desired_state": "stopped"}'

   curl -s -H "$A" $H/jobs/sensor-window-job/plan     # explain the physical plan
   curl -s -H "$A" $H/jobs/sensor-window-job/detail   # assignments and convergence

   curl -s -H "$A" -X PUT $H/jobs/sensor-window-job/desired-state \
     -d '{"state":"running"}'
   ```

   `PUT desired-state` applies a generation compare-and-swap internally: a
   stale generation is rejected rather than silently overwriting newer
   intent. Unlike the stream desired-state route it does not implement the
   `If-Match` / `Idempotency-Key` headers (see
   [HTTP API v1](../reference/api.md)).

3. **Checkpoint and savepoint.** Both write checksummed recovery artifacts to
   the job's `object_store_uri`; a checkpoint requires every planned task to
   participate in the same valid cut:

   ```bash
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/checkpoints -d '{}'
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/savepoints  -d '{}'
   ```

4. **Upgrade and roll back.** Upgrades require the job to be stopped and
   converged, and select a completed savepoint with a compatible state format;
   rollback restores the previous version:

   ```bash
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/upgrades -d '{"spec": <v2>}'

   curl -s -H "$A" -X POST \
     $H/jobs/sensor-window-job/upgrades/<upgrade_id>/rollback
   ```

The console Job workbench drives the same flow visually: build the DAG in the
orchestrator, validate, diff versions, publish, then observe watermark lag,
checkpoint duration, and recovery progress on the Runtime page.

### Failure and recovery

The Hub fences task attempts with job generations: a node that loses
reachability is re-placed onto other nodes, and when it returns it receives a
stop command instead of running a duplicate. On restart, the job restores
state, source positions, and per-partition watermarks from the recovery
artifact selected by its `recovery` policy (`latest_checkpoint`,
`latest_savepoint`, or `fail`). Recovery is rejected up front when the
artifact's state format is incompatible with the job version, so a bad
restore cannot corrupt state. Kill-and-restart recovery is exercised
end-to-end by the two-node smoke test in `crates/arkflow-server/tests/`.

### Pause and resume

Stopping a Job and starting it again restores from the last completed recovery
artifact, so everything processed after that artifact is replayed by source
position. **Pausing** is the operator-facing "freeze and continue later"
operation: the Hub first captures a recovery artifact at the pause generation,
then stops the Job, and resume starts from that artifact without the operator
naming a checkpoint.

```bash
# Pause: capture, then stop. Answers 202 with the Job record; the Job reports
# `reconciling` until every target node observed the stop.
curl -s -H "$A" -X POST $H/jobs/sensor-window-job/actions/pause

# Resume: bump the generation and restore from the pause artifact.
curl -s -H "$A" -X POST $H/jobs/sensor-window-job/actions/resume

# The desired-state resource accepts the third value as well.
curl -s -H "$A" -X PUT $H/jobs/sensor-window-job/desired-state \
  -d '{"state":"paused"}'
```

A pause is accepted only for a Job whose desired and observed state are both
`running` and that is converged, with no active upgrade orchestration and no
pause already in flight. Job creation continues to accept only `running` and
`stopped`; `paused` is a lifecycle value, not an initial state.

The pause sequence and its boundaries:

| Boundary | Behaviour |
| --- | --- |
| Capture | The artifact kind follows `spec.recovery`: `latest_checkpoint` captures a checkpoint (pinned against retention while the pause lasts), `latest_savepoint` captures a savepoint. `recovery: fail` has no selectable artifact, so pause is rejected with `pause_requires_recovery_policy`. |
| Ordering | The stop is dispatched only after the capture completes. A Job whose spec declares no `checkpoint` configuration skips the capture and stops directly; its resume is an ordinary cold start. |
| Convergence | `desired_state = paused` converges only when `pause_phase = paused` and every target assignment is observed `stopped` — convergence is phase-defined, not string equality. While the phase is `capturing` or `stopping` the Job reports `reconciling`. |
| Offline nodes | A stop cannot reach an offline node, so the pause stays `reconciling` (the intent is durable) and dispatch resumes when the node returns. An operator can `stop` the Job to settle it as stopped and clear the pause bookkeeping. |
| Failure | A failed capture or the five-minute capture deadline (with a bounded number of re-dispatch rounds across Hub restarts) aborts the pause: the Job returns to `desired_state = running`, the pre-pause recovery pointer is restored, and `last_error` records `pause_savepoint_failed` or `pause_savepoint_timeout`. |
| Resume | `resume` is accepted only in the `paused` phase. It bumps the generation, keeps the recovery pointer on the pause artifact, and runs the ordinary recovery start; the pause phase clears only after the Job converges to observed `running`. |
| Replay window | Events processed after the pause artifact's barrier and before teardown completes are replayed on resume: non-transactional sinks may observe duplicates; only a [supported Kafka pairing](./exactly-once.md) commits offsets with the output. A Job without checkpoint configuration has no artifact and resumes with a cold start. |
| Upgrade | Upgrades are rejected while a pause phase is present (`job_paused`); pause is rejected while an upgrade orchestration is active (`orchestration_in_progress`). See [Atomic job upgrades → Pause: orchestration vs. Job](../operate/control-plane/job-upgrades.md#pause-orchestration-vs-job). |

Pause and resume require a Hub with durable storage: a volatile Hub answers
`503 pause_requires_durable_storage`. The Job record
exposes the additive fields `pause_phase`, `pause_artifact_id`,
`pause_prev_checkpoint_id`, `pause_retry_count`, `paused_at_ms`, and
`paused_by`; phase transitions also appear on `GET /events/stream` as
`job.pause_requested`, `job.paused`, `job.resume_requested`, `job.resumed`,
and `job.pause_failed`. While a Job is paused, `start` and `restart` are
treated as `resume`, and `stop` settles it as stopped. Route and error-code
reference: [HTTP API → Job pause and resume](../reference/api.md#job-pause-and-resume).

## What scales — and how

Task placement has two modes, selected by the job's `placement` field:

- **`colocated` (default)** — an assignment never splits an edge between two
  nodes; adjacent operators sit on the same node and an operator's
  intermediate data never leaves it. This scales well with source-partition
  parallelism (for example, a 20-partition Kafka topic consumed half by each
  of two nodes), independent subtasks, and many jobs per fleet. Computations
  that need a shuffle across the whole stream should pass through an external
  system instead — for example, re-partition by key into an intermediate
  Kafka topic and run a second job on it.
- **`split` (opt-in)** — the Hub round-robins the physical tasks across the
  target nodes in deterministic plan order, and edges whose endpoints land on
  different nodes become remote network edges over the shuffle data plane:
  partitioned edges route records by key-group to the owning subtask over
  bounded TCP channels with the same FIFO/barrier/ack semantics as local
  edges. Side edges (error sinks and late-event routes) must stay co-located,
  and the Hub dispatches a `split` placement only to nodes advertising the
  `network_shuffle` capability (set `health_check.data_port` and
  `health_check.data_host` on every participating node) — otherwise
  validation or dispatch fails closed. Deployments that never set these
  fields keep colocated behavior unchanged: no data-plane listener, no
  capability, identical placement.

Either way the operational model stays light: one Hub, N nodes, and a data
plane only on the nodes you opt in.

## Three job incidents (and their fixes)

**1. Windows never fire; state grows until the eviction warning.**
The watermark never advances past the window end. Root cause: one source
partition went quiet (or the timestamp field is wrong — e.g. milliseconds
read as seconds), and the chain watermark is the minimum across active
partitions. Fix: give silent partitions an `idle_timeout_ms`, and verify the
timestamp field units.

```diff
         time:
           mode: event_time
           timestamp_field: ts
           watermark:
             strategy: bounded_out_of_orderness
             out_of_orderness_ms: 2000
-            idle_timeout_ms: 60000
+            idle_timeout_ms: 10000
```

**2. Restart replays hours of data; the sink cannot absorb it.**
The recovery artifact is older than expected. Root cause: checkpoints were
failing (`arkflow_job_checkpoint_failures_total` increasing), so the newest
valid artifact is hours back — the job replays from there. Fix the checkpoint
cause first (writable `object_store_uri`, task participation), and keep
`retention` high enough that a valid artifact always exists.

**3. `insufficient capacity` on submit although nodes look idle.**
A declared `resources` request multiplied by task count no longer fits any
node's effective headroom — other Jobs' declared allocations already
occupy the accounting. The error is the placement gate working as designed;
lower the request, add a node, or drop the declaration (undeclared Jobs
behave as before).

## Checklist

- [ ] `--validate` passes on the configuration.
- [ ] `parallelism`/`max_parallelism` match the source's real parallelism
      (for Kafka, the partition count).
- [ ] Stateful operators declare a `state` backend; `checkpoint` points at a
      persistent `object_store_uri`.
- [ ] Distributed jobs validate against the target `node_ids` before the
      first submit.
- [ ] Pause/resume rehearsed: the pause artifact kind matches
      `spec.recovery`, and the replay window (artifact barrier → teardown) is
      acceptable for non-transactional sinks.
- [ ] Upgrade path tested: savepoint → stop → upgrade → verify → (rollback).
