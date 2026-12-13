---
title: Quickstart
sidebar_position: 2
---

<TrackMark track="quickstart" />

# Quickstart

This guide runs a real pipeline end to end: data arrives as JSON, becomes
Arrow columns, gets filtered with SQL, and lands on your console. By the end
you will have validated a config through the engine kernel, fed it varied
data, and watched each stage transform it.

**When to start here:** you are evaluating ArkFlow, or adding a new pipeline
and want the core loop in your head before wiring real sources. **When to
skip ahead:** if you already know stream processing and only need the
deployment side, go straight to [Install](./1-install.md) and
[Durable pipeline](./3-durable-pipeline.md). This is not the page for
production hardening — every claim here is revisited with the safety rails on
in [production configuration](#production-configuration).

<ScrollTutorial
  tryInPlayground
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'synthetic readings'},
    {type: 'PROCESSOR', name: 'json_to_arrow', desc: 'bytes → Arrow columns'},
    {type: 'PROCESSOR', name: 'sql', desc: 'value >= 10'},
    {type: 'SINK', name: 'stdout', desc: 'console', accent: true},
  ]}
>

```yaml validate=fragment wrap=engine title=config.yaml
logging:
  level: info

streams:
  - input:
      type: "generate"
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 10
      count: 10
    pipeline:
      thread_num: 4
      processors:
        - type: "json_to_arrow"
        - type: "sql"
          query: "SELECT sensor, value FROM flow WHERE value >= 10"
    output:
      type: "stdout"
      codec:
        type: json
    error_output:
      type: "stdout"
```

<TutorialStep title="Create a config" focusLines={[5, 6, 7, 8, 9, 10]} litNodes={[0]}>

Save this as `config.yaml`, or press **Try in Playground** to run the
single-table SQL filter in your browser. To see a mix of accepted and
filtered readings, choose **SQL filter** in the [Playground](/playground).
You can paste one JSON message per line under **Input data** to replace
the source without editing YAML. Shared links contain the YAML, not the
separate input data. Remove secrets first.

What this does:

- `generate` emits ten synthetic JSON records. Remove `count` to generate continuously.
- `json_to_arrow` parses the raw bytes into Arrow columns so SQL can read them.
- `sql` keeps only rows where `value >= 10`.
- `stdout` writes each batch to the console; `error_output` captures failures.

</TutorialStep>

<TutorialStep title="Validate" focusLines={[13, 14, 15, 16]} litNodes={[1, 2]}>

```bash
./target/release/arkflow --config config.yaml --validate
```

Validation compiles the stream through the real engine kernel — a typo in a
component type (`kafak`) or a missing required field fails here, with the
failing stream named, before any data flows. Success is silent.

</TutorialStep>

<TutorialStep title="Run" focusLines={[17, 18, 19, 20, 21, 22]} litNodes={[3]}>

```bash
./target/release/arkflow --config config.yaml
```

The filtered JSON rows appear on the console. If you removed `count`, stop
with `Ctrl+C`. The pipeline holds no state, so restarting begins a new run.

</TutorialStep>

</ScrollTutorial>

## The same data, four stages

`generate` repeats one row — fine for mechanics, but filtering gets
interesting when rows differ. Replace the source with the built-in HTTP
input and POST four readings yourself:

```yaml validate=fragment wrap=input title=feed-it-yourself.yaml
input:
  type: http
  address: "127.0.0.1:8080"
  path: "/data"
```

Run the stream, then POST four readings (two warm, one cold, one warm):

```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000000000, "sensor": "temp_1", "value": 21.5}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000001000, "sensor": "temp_2", "value": 23.1}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000002000, "sensor": "temp_1", "value": 9.8}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000003000, "sensor": "temp_2", "value": 24.6}' \
  http://127.0.0.1:8080/data
```

The four stages, with the data at each:

| Stage | Component | What the data looks like |
| --- | --- | --- |
| 1. Ingest | `http` | Four JSON strings arrive; requests without `Content-Type: application/json` are rejected at the door |
| 2. Decode | `json_to_arrow` | Strings become columns: `sensor` (Utf8), `value` (Float64), `timestamp` (Int64) |
| 3. Filter | `sql` | `WHERE value >= 10` drops the 9.8 reading; output order is not guaranteed without `ORDER BY` |
| 4. Deliver | `stdout` | One JSON line per surviving row |

Stage 4 prints these rows as JSON lines (order may vary):

```text
{"sensor":"temp_1","value":21.5}
{"sensor":"temp_2","value":23.1}
{"sensor":"temp_2","value":24.6}
```

Change the query to `SELECT sensor, avg(value) FROM flow GROUP BY sensor` and
run the four POSTs again to compute per-sensor averages within each input batch.
The SQL processor does not accumulate results across requests; use a stateful
window for cross-batch aggregation. Every component
page under [Components](/docs/components) shows the same four-stage walkthrough
with its own data.

## Production configuration

The tutorial stream holds no state and talks plaintext. A production-shaped
version of the same pipeline adds a WAL (crash-safe ingestion), a dead-letter
policy (poison records instead of a dead stream), and TLS on network hops.
The complete annotated config lives in [Streams → Production
configuration](/docs/build/streams#production-configuration); the one-minute
version of the idea:

```yaml validate=fragment wrap=stream title=the-three-rails.yaml
durability:
  enabled: true
  path: "./data/wal"
  sync: "group_commit"
error_output:
  type: stdout
dlq:
  max_payload_bytes: 65536
```

With `durability` set, a message is fsynced to the WAL before processing and
the source acknowledges only after the output confirms — a crash replays
instead of losing. Walk the full setup in
[Durable pipeline](./3-durable-pipeline.md) (15 minutes, kill -9 included).

## Three first-day failures (and their fixes)

**1. `SQL ... Invalid column reference` right after adding the query.**
The SQL processor received raw JSON bytes — the query runs on Arrow columns,
which only exist after `json_to_arrow`. Stage 2 exists in this pipeline for
exactly this reason.

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT * FROM flow WHERE value >= 10"
```

**2. `Expected request with Content-Type: application/json` and your POST
vanishes.**
The HTTP input enforces the media type before the handler runs; `curl -d`
alone sends `application/x-www-form-urlencoded` and gets rejected at the
door. The message never entered the stream — nothing is lost or half-sent,
but nothing was processed either.

```diff
-curl -X POST -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
+curl -X POST -H 'Content-Type: application/json' \
+  -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
```

**3. You killed the engine mid-run, restarted, and the counter jumped.**
Nothing is haunted — at-least-once is the contract. In-flight messages that
had not been acknowledged replay after a restart, so downstream may see
duplicates. Make sinks idempotent (keyed upserts), or use a transactional
Kafka output for exactly-once — see [delivery semantics](/docs/build/delivery-semantics).

## Where to go next

- [Durable pipeline](./3-durable-pipeline.md) — the same pipeline, crash-proofed.
- [Streams](/docs/build/streams) — the anatomy behind every step you just ran.
- [Components](/docs/components) — all 53 registered inputs, processors, outputs.
