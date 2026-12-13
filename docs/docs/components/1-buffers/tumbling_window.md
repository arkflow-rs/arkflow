---
components: [tumbling_window]
description: ArkFlow documentation page.
---

<TrackMark track="iot-windowing" />

# Tumbling Window

The Tumbling Window buffer groups messages into fixed-size, non-overlapping
time windows. Every `interval`, all messages accumulated in the current
window are emitted together as one batch — each message belongs to exactly
one window.

## When to use it (and when not to)

Use it when a pipeline needs periodic rollups — one batch per minute, one
aggregate per batch — with **processing-time** semantics: the window closes
when your server's clock says so, not when the events say so. Sensor
sampling, per-minute counters, batching a chatty source for a bulk sink.

Do not use it when correctness depends on event time. A processing-time
window cannot honor watermarks, cannot correct for out-of-order arrival, and
cannot fire deterministically across restarts. The anti-pattern to name:
a legacy `join` on a window buffer — the stream compiler rejects it outright:

```yaml validate=foreign reason="anti-pattern illustration — legacy join on a window buffer; the stream compiler rejects it"
buffer:
  type: tumbling_window
  interval: 5s
  join:
    query: "SELECT a.id, a.name, b.value FROM input1 a JOIN input2 b ON a.id = b.id"
    codec:
      type: json
```

Compiling fails with `legacy window buffers with 'join' cannot compile`;
run a Job with the DAG `join` operator instead (see
[Stream-stream join](/docs/build/distributed-jobs#stream-stream-join)) or use
the SQL processor's per-batch joins against temporary tables. And when
windows must close on event time, use the Job DAG `window` operator
(watermark trigger).

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `tumbling_window` |
| interval | duration | yes | — | Fixed duration of each window. When it elapses, all accumulated messages are emitted. Examples: `1ms`, `1s`, `1m`, `1h` |
| join | object | no | — | Legacy SQL join configuration; rejected by the stream compiler (see the warning below) |

:::warning Legacy `join` — rejected by the stream compiler

Declaring `join` on a `tumbling_window` buffer fails compilation with
`legacy window buffers with 'join' cannot compile`. Stream-stream join is not
supported in Stream configs; run a Job with the DAG `join` operator instead
(see [Stream-stream join](/docs/build/distributed-jobs#stream-stream-join)),
or use the SQL processor's per-batch joins against temporary tables.

:::

## Minimal runnable example

```yaml validate=fragment wrap=buffer
buffer:
  type: "tumbling_window"
  interval: "1s"
```

A window buffer is stateful — the compiler requires an explicit state
declaration. For development runs where losing window contents on restart is
acceptable:

```yaml validate=fragment wrap=stream
state:
  backend: embedded_kv
  durability: ephemeral
buffer:
  type: tumbling_window
  interval: 2s
```

Forgetting the `state` block fails validation with `stateful or Window Jobs
require an explicit state specification` — the engine refuses to guess
whether your window is disposable.

## The same data, four stages

Four sensor readings through a 2-second tumbling window (file source, so the
dataset is fixed and the run reproducible):

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Ingest | `file` input | Four rows arrive as one batch: temp_1 = {21.5, 19.8}, temp_2 = {23.1, 24.6} |
| 2. Accumulate | window buffer | The batch parks in the open window; nothing is emitted yet |
| 3. Fire | window closes at `interval` | The window emits the whole accumulated batch downstream |
| 4. Aggregate | `sql GROUP BY sensor` | Per-sensor aggregates computed over the fired batch, then delivered |

```text title="stdout — real output"
{"sensor":"temp_1","samples":2,"min_v":19.8,"max_v":21.5}
{"sensor":"temp_2","samples":2,"min_v":23.1,"max_v":24.6}
```

One window, one batch, one aggregate per key — the shape every downstream
consumer of a windowed pipeline can rely on. A windowed chain is
single-threaded by design: the compiler rejects `thread_num` above one here,
because keyed window state and ordered firing cannot be parallelized that
way.

## Production configuration

Ephemeral state is for laptops. A production window recovers after restart —
which means a **Job** with checkpoints (streams compile window buffers to
non-recoverable operators; the durable form is the DAG `window` operator):

```yaml validate=full
streams: []
jobs:
  - id: sensor-window-prod
    version: 1
    parallelism: 1
    max_parallelism: 128
    operators:
      - id: source
        kind: source
      - id: window
        kind: window
        config:
          kind: tumbling
          size_ms: 60000
          timestamp_field: ts
          key_field: sensor
          value_fields: [value]
          trigger: watermark
          watermark_field: ts
      - id: sink
        kind: sink
    edges:
      - {id: e1, from: source, to: window, partitioned: true}
      - {id: e2, from: window, to: sink}
    sources:
      - operator_id: source
        input_type: kafka
        config:
          type: kafka
          brokers: [broker1.example.com:9094]
          topics: [sensors]
          consumer_group: arkflow-windows
          security:
            protocol: sasl_ssl
            sasl:
              mechanism: scram-sha-256
              username: "${env:KAFKA_USER}"
              password: "${env:KAFKA_PASSWORD}"
            tls:
              ca: /etc/arkflow/certs/ca.crt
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
    state:
      backend: embedded_kv
      durability: durable
      root: /var/lib/arkflow/state
      ttl_ms: 3600000
      format_version: 1
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "file:///var/lib/arkflow/checkpoints"
    recovery: latest_checkpoint
```

This is the full production ladder: TLS+SASL at the broker, event-time
windows that fire on watermarks, durable keyed state, checkpointed recovery,
a late-event policy that updates instead of dropping. The stream-buffer form
remains right for development and for workloads where a lost window is
harmless.

## Three window incidents (and their fixes)

**1. `stateful or Window Jobs require an explicit state specification` at
validation.**
The window is stateful; the compiler wants you to say out loud whether
losing it on restart is acceptable. Development: `state.durability:
ephemeral`. Production: move the window into a Job with `durability: durable`
and checkpoints (see above).

**2. Windows emit "late" data — aggregates don't match the wall clock.**
Processing-time windows fire on the host clock; a paused consumer, a GC
pause, or a backlog replay shifts which events land in which window. That is
expected for `tumbling_window` buffers — switch to the Job DAG `window`
operator with `trigger: watermark` when windows must close on event time.

**3. Downstream sinks see giant bursts every `interval`.**
The window releases everything at once; a sink that handles steady flow can
choke on the burst and stall the input (the bounded channel fills). Size the
window against sink throughput — the trade is spelled out in
[backpressure](/docs/build/backpressure) — or flatten the burst downstream:

```diff
     pipeline:
       processors:
         - type: sql
           query: "SELECT sensor, avg(value) FROM flow GROUP BY sensor"
+        - type: batch
+          count: 100        # release in 100-row chunks instead of one burst
+          timeout_ms: 1000
```

## Related

- [Session window](/docs/components/buffers/session_window) — gap-based grouping.
- [Event time and watermarks](/docs/concepts/event-time-and-watermarks) — the Job-side semantics.
- [Windowed aggregation recipe](/docs/build/recipes/windowed-aggregation) — end-to-end case.
