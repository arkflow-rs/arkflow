---
sidebar_position: 1
---

# Architecture

ArkFlow is a stream processing engine: it reads data from sources, transforms
it through a chain of processors, and writes it to sinks — all defined in a
single YAML configuration file. This page describes the runtime concepts the
rest of the documentation builds on: what the engine is, what a stream is,
how a record travels, and which concurrency rules govern it.

Read it once before wiring production pipelines — most field incidents trace
back to one of these four concepts being assumed rather than known.

<ScrollTutorial
  nodes={[
    {type: 'SOURCE', name: 'input', desc: 'kafka · mqtt · http · …'},
    {type: 'WAL', name: 'durability', desc: 'persist before process'},
    {type: 'BUFFER', name: 'window', desc: 'tumbling · session'},
    {type: 'PIPELINE', name: 'processors', desc: 'json_to_arrow · sql · …'},
    {type: 'SINK', name: 'output', desc: 'ordered · bounded', accent: true},
  ]}
>

```yaml validate=full title=stream-anatomy.yaml
streams:
  - id: anatomy
    input:
      type: generate
      context: '{ "value": 10, "sensor": "temp_1" }'
      interval: 1s
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
    output:
      type: stdout
```

<TutorialStep title="Engine" focusLines={[1, 2]} litNodes={[0, 4]}>

The **engine** is the top-level process: it loads a configuration and runs one
or more **streams** concurrently, plus an HTTP health-check / control-plane
server. Each stream is independent; streams share only the process and its
component registry (inputs, outputs, processors, buffers, codecs).

</TutorialStep>

<TutorialStep title="Stream anatomy" focusLines={[3, 4, 5, 6, 7, 8]} litNodes={[0, 1, 2, 3, 4]}>

A **stream** wires input → durability → buffer → pipeline → output. The
optional WAL persists at the input boundary; buffers hold batches on purpose
(windows); the pipeline applies processors; the output writes with ordered
delivery and an optional `error_output` for failures.

</TutorialStep>

<TutorialStep title="Message model" focusLines={[9, 10, 11, 12]} litNodes={[2, 3]}>

Data flows as a `MessageBatch` — a thin wrapper around an Apache Arrow
`RecordBatch`. Columnar Arrow gives the engine high throughput and lets SQL
processors run directly on the data without reserializing.

</TutorialStep>

<TutorialStep title="Concurrency model" focusLines={[13, 14]} litNodes={[3, 4]}>

Each stream runs cooperative async tasks on the Tokio multi-threaded runtime:
one input worker, several processor workers (`pipeline.thread_num`), one
output worker with ordered delivery — joined through bounded channels
(capacity 1024) and a shared shutdown token.

</TutorialStep>

</ScrollTutorial>

## When these concepts matter (and when they don't)

The concepts on this page answer the questions that decide incidents:
**engine** — what a config file turns into; **stream** — where a failure is
contained; **message model** — why a column is missing or mis-typed;
**concurrency** — why latency appears without CPU load. If you are writing a
linear pipeline and nothing has gone wrong yet, the [stream
anatomy](/docs/build/streams) is all you need; come back here when behavior
surprises you, or before you size a production deployment.

One habit to avoid: reasoning about ArkFlow as a set of independent
plugins loosely sharing a process. Streams are independent, but they share
the process's memory, the Tokio runtime, and the bounded-channel budget — a
runaway stream can starve its neighbors.

## Minimal runnable: watch one batch cross the engine

The anatomy config above is runnable as-is. Run it and add a probe at each
position — the same four positions every incident lives in:

```bash
./target/release/arkflow --config stream-anatomy.yaml
# input → WAL(off) → buffer(none) → pipeline(json_to_arrow) → output(stdout)
```

What one generated row becomes on its way through:

| Position | Component | State of the data |
| --- | --- | --- |
| read | `generate` | One binary payload: `{"value": 10, "sensor": "temp_1"}` |
| persist | *no WAL* | Nothing on disk; a crash replays nothing — acceptable for synthetic data, not for webhooks |
| buffer | *none* | The bounded channel (1024) is the only queue |
| transform | `json_to_arrow` | An Arrow `RecordBatch`: `value` (Int64), `sensor` (Utf8) |
| write | `stdout` | The batch, re-encoded per codec (default JSON), one line per row |

## The record's journey, stage by stage

**Stage 1 — ingest.** The input worker aggregates source records into a
`MessageBatch`. Partitioned sources attach **metadata columns**, prefixed
`__meta_` and queryable like any column:

| Column | Populated by |
| --- | --- |
| `__meta_source` | Every input (which input produced the message) |
| `__meta_partition` / `__meta_offset` | Partitioned sources (Kafka) |
| `__meta_key` / `__meta_timestamp` | Sources that carry a key/timestamp |
| `__meta_ingest_time` | Engine ingest time |
| `__meta_ext` | Extended key/value map (e.g. Kafka headers → `header_<key>`) |

**Stage 2 — durability (optional).** With `durability.enabled`, the batch is
appended to the WAL *before* the pipeline sees it; the source's committed
position advances only after the output confirms. Skip it and the source's
own replayability is your only safety net.

**Stage 3 — buffer (optional).** In compiled Streams the `memory` buffer is a
pass-through — the bounded channel already buffers. `tumbling_window` and
`session_window` compile to window operators; the legacy `sliding_window`
and `join` buffers are rejected by the compiler with a migration hint.

**Stage 4 — pipeline and write.** Processor chains transform the batch
(SQL/VRL/Python run on Arrow directly). The output worker writes batches
**strictly in input order** using sequence numbers, then the source ack
advances. A failed batch routes to `error_output` — the difference between
a resilient pipeline and a 3 a.m. incident.

## Production runtime configuration

The engine-level settings that matter in production sit beside the streams:

```yaml validate=fragment wrap=engine title=engine-level.yaml
logging:
  level: info
  format: json
health_check:
  observability:
    enabled: true          # /metrics /ready /live, default 127.0.0.1:8081
    metrics_path: /metrics
```

- **Logging** (`tracing`, JSON for shippers) and the **health server** are
  engine settings, not CLI flags — see
  [observability](/docs/operate/observability).
- **Secret references** (`${env:VAR}`, `${file:...}`) keep credentials out of
  the YAML — see [secret references](/docs/reference/configuration#secret-references).
- **Backpressure** is not configured; it is the 1024-batch bounded channel,
  always on. What you configure is `thread_num` (parallel chains) and window
  sizes — see [backpressure](/docs/build/backpressure).

## Three runtime misconceptions (and their fixes)

**1. "Metadata columns are special and I must strip them before output."**
They are ordinary Arrow columns; sinks re-encode per codec and select what
they need. The actual pitfall runs the other way: a SQL `SELECT *` carries
`__meta_*` into your sink, and a downstream consumer chokes on unexpected
columns.

```diff
-        - type: sql
-          query: "SELECT * FROM flow"
+        - type: sql
+          query: "SELECT sensor, value FROM flow"
```

**2. "Two streams in one config are isolated."**
They share the process: runtime threads, memory, and — if both use the same
paths — WAL/state directories. Two streams writing `./data/wal` is a
configuration error waiting for a restart to surface. Give each stream its
own path (or namespace by stream id).

**3. "A window buffer is just batching, so `thread_num: 8` will parallelize
it."**
A window buffer compiles to a single-parallelism keyed operator — the
compiler rejects an explicit `thread_num` above one on window-buffered
streams instead of silently clamping. Parallelize by splitting the work into
a Job DAG with `partitioned: true` edges, not by threading a windowed chain.

## Next steps

- [Streams](/docs/build/streams) — the YAML surface of everything above.
- [Backpressure & ordered delivery](/docs/build/backpressure) — the channel rules in depth.
- [Delivery semantics](/docs/build/delivery-semantics) — what "acknowledged" means.
