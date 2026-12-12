---
sidebar_position: 2
---

<TrackMark track="quickstart" />

# Quickstart

This guide runs a tiny pipeline that generates synthetic JSON readings, filters
them with SQL, and prints the result to the console.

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
    pipeline:
      thread_num: 4
      processors:
        - type: "json_to_arrow"
        - type: "sql"
          query: "SELECT * FROM flow WHERE value >= 10"
    output:
      type: "stdout"
    error_output:
      type: "stdout"
```

<TutorialStep title="Create a config" focusLines={[5, 6, 7, 8, 9]} litNodes={[0]}>

Save this as `config.yaml` — or press **Try in Playground** on the panel to
open it in the in-browser engine.

What this does:

- `generate` emits one batch of synthetic JSON every second.
- `json_to_arrow` parses the raw bytes into Arrow columns so SQL can read them.
- `sql` keeps only rows where `value >= 10`.
- `stdout` writes each batch to the console; `error_output` captures failures.

</TutorialStep>

<TutorialStep title="Validate" focusLines={[12, 13, 14, 15]} litNodes={[1, 2]}>

```bash
./target/release/arkflow --config config.yaml --validate
```

Validation compiles the stream through the real engine kernel — a typo in a
component type or field fails here, before any data flows.

</TutorialStep>

<TutorialStep title="Run" focusLines={[16, 17, 18, 19]} litNodes={[3]}>

```bash
./target/release/arkflow --config config.yaml
```

Filtered batches stream to the console. Stop with `Ctrl+C`; the pipeline holds
no state, so a restart simply begins a new run.

</TutorialStep>

</ScrollTutorial>

## Key parameters

<ParamField name="generate.context" type="string" required>

Payload text for each message — any string; JSON here so the SQL stage can
parse it with `json_to_arrow`.

</ParamField>

<ParamField name="generate.interval" type="duration" required>

Interval between reads, e.g. `1ms`, `1s`, `1m`. The first read is immediate.

</ParamField>

<ParamField name="generate.batch_size" type="integer" default="1">

Number of messages returned per read; must be in `1..=1000000`.

</ParamField>

<ParamField name="pipeline.thread_num" type="integer" default="1">

Processor worker threads. With more than one, the output worker still writes
batches in input order — see
[backpressure and ordered delivery](../build/backpressure.md).

</ParamField>

<ParamField name="sql.query" type="string" required>

SQL statement executed against the incoming batch. The batch is registered as
the table `flow` unless `table_name` overrides it.

</ParamField>

## Where to go next

- [Concepts](../build/architecture.md) — understand streams, pipelines, and data flow.
- [Configuration reference](../reference/configuration.md) — the full top-level YAML structure.
- [Components](../reference/component-inventory.md) — pick a real input and output.
