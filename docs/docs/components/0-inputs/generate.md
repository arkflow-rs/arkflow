---
components: [generate]
sidebar_label: Generate
layout: workbench
hide_table_of_contents: true
---

# Generate

The Generate input produces synthetic text messages at a fixed interval, primarily for testing, demos, and benchmarking. Each read returns `batch_size` copies of the same `context` string.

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

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | Constant value `"generate"` |
| context | string | yes | — | Payload text for each message |
| interval | duration | yes | — | Interval between reads, e.g. `1ms`, `1s`, `1m` (the first read is immediate) |
| count | integer | no | — | Total number of messages; returns EOF once reached. Unset means unlimited |
| batch_size | integer | no | `1` | Number of messages returned per read; must be in `1..=1000000` (build fails outside that range) |

## Examples

```yaml validate=fragment wrap=input
input:
  type: "generate"
  context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
  interval: 1ms
  batch_size: 1000
  count: 10000
```

The context is emitted verbatim — a JSON string makes each message directly
consumable by `json_to_arrow` or the SQL processor downstream.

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
