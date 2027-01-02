---
sidebar_position: 2
title: Streams
description: The anatomy of an ArkFlow stream — input, processors, output, and error output.
---

<TrackMark track="quickstart" />

# Streams

A stream is one declarative YAML data path: an **input** consumes records, an
optional **pipeline** transforms them, and an **output** delivers the result.
Everything runs on the unified execution kernel — the same YAML compiles to a
`JobSpec`, so what you read here also holds for [jobs](jobs.md).

## When to reach for a stream (and when not to)

A stream is the right shape when data flows in one direction — consume,
transform, deliver — with no branching. Order processing, log enrichment,
webhook fan-out, database CDC into a warehouse: all linear, all streams.

Reach for a [job](jobs.md) instead when you need any of the things a linear
path cannot express: joins between two sources, event-time windows with
watermarks, keyed state with checkpoints, or multi-step DAGs. A common
anti-pattern is forcing joins into a stream with the SQL processor's per-batch
temporary-table lookups — that works for small dimension tables, but two
*streaming* sources joined on event time is job territory:

```yaml validate=foreign reason="anti-pattern illustration — a legacy sliding_window buffer that the stream compiler rejects; use a Job DAG instead"
streams:
  - input:
      type: kafka
      brokers: [localhost:9092]
      topics: [orders]
      consumer_group: arkflow
    pipeline:
      processors: []
    buffer:
      type: sliding_window
      interval: 1m
    output:
      type: stdout
```

Compiling this fails with `legacy window buffers with 'join'/'sliding_window'
cannot compile` — the compiler refuses rather than guessing, and the migration
path is a Job with the DAG `window`/`join` operators.

## Minimal runnable example

Input → processors → output, with an `error_output` alongside:

```yaml validate=full
streams:
  - id: orders-to-mysql        # unique stream id
    input:
      type: kafka              # registered input type
      brokers: [localhost:9092]
      topics: [shop.orders]
      consumer_group: arkflow-orders
      start_from_latest: false
    pipeline:
      thread_num: 4            # parallel processing chains
      processors:
        - type: json_to_arrow  # decode into columnar batches
        - type: sql            # DataFusion SQL over the batch
          query: "SELECT * FROM flow WHERE status = 'PAID'"
    output:
      type: sql
      output_type:
        type: mysql
        uri: mysql://root@localhost:3306/arkflow
      table_name: orders
    error_output:              # side sink for poisoned records
      type: stdout
```

This is runnable today: `examples/case_order_stream_sql.yaml` in the
repository is exactly this pipeline, and it is validated by CI.

```bash
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

`--validate` checks the config's structure — stream ids, job graphs, engine
settings — and is silent on success. Component-level errors (an unknown
`type`, a missing required field) surface at startup, when the registry
instantiates the component; they fail fast with the component named.

## The same data, four stages

One batch of order events, watched through the four positions a stream has:

**Stage 1 — the input reads.** Kafka delivers records; the input aggregates
them into one batch and attaches metadata columns (`__meta_source`,
`__meta_partition`, `__meta_offset`, `__meta_key`, …):

```text title="after input.read() — one MessageBatch"
payload (json bytes)                __meta_partition  __meta_offset
{"order_id":"a1","status":"PAID"}                  0             0
{"order_id":"a2","status":"NEW"}                   0             1
{"order_id":"a3","status":"PAID"}                  0             2
```

**Stage 2 — `json_to_arrow` decodes.** The payload bytes become Arrow
columns; metadata columns stay alongside:

```text
order_id (Utf8)  status (Utf8)   __meta_offset
a1               PAID                        0
a2               NEW                         1
a3               PAID                        2
```

**Stage 3 — SQL filters.** The batch is registered as the table `flow`; the
query projects and filters per batch:

```text
order_id (Utf8)  status (Utf8)
a1               PAID
a3               PAID
```

**Stage 4 — the output writes.** The MySQL output inserts the surviving rows;
the input's committed offset advances only after that insert is acknowledged.
If stage 3 had failed, the batch would route to `error_output` instead — the
stream keeps running.

The same walkthrough for every component lives on its page under
[Components](/docs/components) — each page shows its own four stages on a
real dataset.

## Production configuration

The minimal example holds, but production adds three things: durability for
non-replayable sources, an explicit error policy, and TLS on the network
hops. One complete stream, nothing omitted:

```yaml validate=full
streams:
  - id: orders-prod
    input:
      type: kafka
      brokers:
        - broker1.example.com:9094
      topics: [shop.orders]
      consumer_group: arkflow-orders
      security:                  # TLS + SASL to the broker
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "arkflow"
          password: "change-me"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
          on_error: dlq          # poison records → dead-letter rows
    output:
      type: sql
      output_type:
        type: mysql
        uri: mysql://orders@db.example:3306/arkflow?ssl-mode=VERIFY_IDENTITY
      table_name: orders
    error_output:
      type: kafka
      brokers: [dlq-broker.example.com:9094]
      topic:
        type: value
        value: stream-dead-letters
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:                  # WAL: source acks only after sink confirms
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

What each addition buys: `security` encrypts and authenticates the broker
hop; in production, swap the placeholder credentials for `${env:...}` secret references to keep them out of the file;
`on_error: dlq` routes poison records into the fixed dead-letter envelope
instead of failing the batch; `durability` makes the WAL the source's commit
point, so a crash replays instead of losing. Kafka is replayable, so the WAL
here covers the sink-side crash window (read → written but not acked); for
webhooks or Modbus, where the source cannot re-deliver, the same block is
what stands between you and data loss. The full durability ladder — WAL,
exactly-once Kafka outputs, checkpointed jobs — is
[delivery semantics](delivery-semantics.md).

## Three field incidents (and their fixes)

**1. "column not found" right after adding a SQL processor.**
The query references `status`, the error says no such column. Root cause: the
SQL processor received the raw JSON bytes — JSON only becomes queryable
columns after `json_to_arrow`. Symptom in logs: `SQL ... Invalid column
reference`.

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT * FROM flow WHERE status = 'PAID'"
```

**2. `legacy window buffers with 'join' cannot compile` after an upgrade.**
A config that ran on an older binary now refuses to start. Root cause: the
unified kernel compiles streams and refuses legacy buffer semantics it
cannot honor. The fix is a real migration, not a flag — moving the window or
join into a Job DAG:

```diff
-streams:
-  - input: {type: kafka, brokers: [localhost:9092], topics: [orders], consumer_group: g}
-    pipeline: {processors: []}
-    buffer:
-      type: sliding_window
-      interval: 1m
-    output: {type: stdout}
+jobs:
+  - id: orders-windowed
+    operators:
+      - id: source
+        kind: source
+      - id: window
+        kind: window
+        config:
+          kind: tumbling
+          size_ms: 60000
+          timestamp_field: ts
+          key_field: customer_id
+          value_fields: [amount]
+          trigger: watermark
+          watermark_field: ts
+      - id: sink
+        kind: sink
+    edges:
+      - {id: e1, from: source, to: window, partitioned: true}
+      - {id: e2, from: window, to: sink}
+    sources:
+      - operator_id: source
+        input_type: kafka
+        config: {brokers: [localhost:9092], topics: [orders], consumer_group: g}
+    sinks:
+      - operator_id: sink
+        output_type: stdout
```

**3. One malformed message took the whole stream down.**
The log shows a processor error, then the stream exits. Root cause: with no
`error_output` configured, a failed processor has nowhere to route the bad
batch — it fails, and the stream stops (legacy fail behavior). A poison
message in a mostly-clean topic is enough. Declare an `error_output` and an
explicit policy:

```diff
     output:
       type: sql
       output_type: {type: mysql, uri: mysql://root@localhost:3306/arkflow}
       table_name: orders
+    error_output:
+      type: stdout
     pipeline:
       processors:
         - type: json_to_arrow
         - type: sql
           query: "SELECT * FROM flow WHERE status = 'PAID'"
+          on_error: dlq
```

`on_error: dlq` wraps each failed record into the dead-letter envelope so the
good rows around it still flow — see [DLQ](dead-letter-queues.md). Ordering
note: raising `pipeline.thread_num` does not reorder output — the output
worker writes batches strictly in input order via sequence numbers — but a
slow batch holds later ones back (head-of-line), which is a latency cost, not
a correctness one ([backpressure](backpressure.md)).

## Next steps

- [Streaming jobs](jobs.md) — multi-step DAGs with event time and state.
- [Components](/docs/components) — browse all 53 registered components.
- [Top-level configuration](/docs/reference/configuration) — every engine option.
