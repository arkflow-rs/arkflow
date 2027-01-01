---
components: [generate]
sidebar_label: Generate
layout: workbench
hide_table_of_contents: true
---

# Generate

The Generate input produces synthetic text messages at a fixed interval — the
engine's built-in test bench. Each read returns up to `batch_size` copies of the
same `context` string. If `count` is set, the last batch contains only the
remaining messages; the next read returns EOF without waiting another interval.

<Topology
  title="pipeline position"
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'context · interval', accent: true},
    {type: 'PIPELINE', name: 'processors', desc: 'JSON · Arrow · SQL'},
    {type: 'SINK', name: 'output', desc: 'stdout · kafka · …'},
  ]}
  edgeLabels={['synthetic batches']}
/>

<Workbench>
<WorkbenchMain>

## When to use it (and when not to)

Generate exists for three jobs: **testing** (a pipeline you can validate and
run with zero infrastructure), **demos** (reproducible output on stage), and
**benchmarks** (steady, bounded load — the bundled `benchmark` example suite
uses it as the source). A JSON string as `context` makes every message
directly consumable by `json_to_arrow` or the SQL processor.

It is not a production source — the same string forever is not telemetry.
The production-shaped version of every generate-based config in these docs
is the same pipeline with the input swapped (Kafka, MQTT, HTTP) — generate's
job is to prove the rest of the pipeline before you get there.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | Constant value `"generate"` |
| context | string | yes | — | Payload text for each message |
| interval | duration | yes | — | Interval between reads, e.g. `1ms`, `1s`, `1m` (the first read is immediate) |
| count | integer | no | — | Total number of messages; returns EOF once reached. Unset means unlimited |
| batch_size | integer | no | `1` | Number of messages returned per read; must be in `1..=1000000` (build fails outside that range) |

## Minimal runnable example

```yaml validate=fragment wrap=input
input:
  type: "generate"
  context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
  interval: 1ms
  batch_size: 1000
  count: 10000
```

The context is emitted verbatim — ArkFlow does not check that it parses.
Anything downstream that decodes JSON will fail on a non-JSON context, which
makes generate a valid poison-message generator for DLQ tests too.

</WorkbenchMain>
<WorkbenchPanel>

### Sandbox

The panel below runs the real engine in your browser: it validates the config
and compiles the stream's DAG. Edit the YAML and press Run — nothing leaves
this page.

<Playground height={360}>

```yaml validate=full
streams:
  - input:
      type: generate
      context: '{ "sensor": "temp_1", "value": 21.5 }'
      interval: 1s
      count: 100
      batch_size: 10
    pipeline:
      processors: []
    output:
      type: stdout
      append_newline: true
```

</Playground>

</WorkbenchPanel>
</Workbench>

## The same data, four stages

Generate's four-stage walkthrough — `context: '{ "sensor": "temp_1", "value": 10 }'`,
`batch_size: 4`, `count: 4`, through the standard decode → filter chain:

| Stage | Component | State of the data |
| --- | --- | --- |
| 1. Ingest | `generate` | One immediate batch of 4 identical binary payloads; the next read returns EOF |
| 2. Decode | `json_to_arrow` | Columns `sensor` (Utf8), `value` (Int64) — inferred from the identical rows |
| 3. Filter | `sql WHERE value >= 10` | All four rows survive (value = 10) |
| 4. Deliver | `stdout` via `arrow_to_json` | Four identical JSON lines |

```text title="stdout — real output"
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
```

Identical rows are the honest picture of generate: perfect for mechanics
(schema, filtering, plumbing), useless for variety — feed real data via
[HTTP](/docs/components/inputs/http) when the demo needs rows that differ.

## Production shape

Generate has no production configuration — the production step is the swap.
A generate-based test pipeline converts to real ingestion by replacing one
block:

```diff
     input:
-      type: generate
-      context: '{ "sensor": "temp_1", "value": 10 }'
-      interval: 1s
-      batch_size: 10
+      type: kafka
+      brokers: [broker1.example.com:9092]
+      topics: [sensors]
+      consumer_group: arkflow-demo
```

Everything downstream — the decode, the query, the sink — is unchanged;
that is the point of proving the pipeline on generate first.

## Three generate incidents (and their fixes)

**1. The pipeline stops after a while — silently.**
`count` was set (or inherited from a copied config); the input hit its
message budget and returned EOF, and the stream shut down cleanly. Decide
per environment: benchmarks want `count` (bounded runs), demos and tests
usually want it unset (endless until Ctrl+C).

```diff
       context: '{ "sensor": "temp_1", "value": 10 }'
       interval: 1s
       batch_size: 10
-      count: 10000   # input ends with EOF after this many messages
```

**2. `generate input 'batch_size' 2000000 is outside the supported range 1..=1000000`.**
Values outside `1..=1000000` fail validation. The bound is a guard, not a
tuning suggestion — a million-row batch is a memory decision, not a
throughput lever; raise the interval or the count instead.

**3. Downstream `json_to_arrow` fails with a parse error, generate looks
blameless.**
`context` is emitted verbatim — a typo'd or truncated JSON string flows
happily into the decoder that rejects it. Paste the exact `context` string
into a JSON linter; if you *meant* to test malformed data, that failure is
the DLQ path — give the stream an `error_output` and an
[`on_error` policy](/docs/build/dead-letter-queues).
