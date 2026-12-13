---
sidebar_position: 1
---

# Architecture

ArkFlow is a stream processing engine: it reads data from sources, transforms
it through a chain of processors, and writes it to sinks — all defined in a
single YAML configuration file. This page describes the runtime concepts that
the rest of the documentation builds on.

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

## Engine

The **engine** is the top-level process. It loads a configuration and runs one
or more **streams** concurrently, plus an HTTP health-check / control-plane
server. Each stream is independent; they share only the process and its
component registry (inputs, outputs, processors, buffers, codecs).

## Stream

A **stream** is the unit of data processing. It wires together:

```mermaid
flowchart LR
    I["Input<br/>(Kafka, MQTT, HTTP, …)"] --> W["WAL<br/>(optional durability)"]
    W --> B["Buffer / window"]
    B --> P1["Processor"] --> P2["Processor"] --> Pn["…"]
    Pn --> O["Output<br/>(ordered, bounded channel)"]
    P1 -. failures .-> E["error_output / DLQ"]
    O -->|ack| A["ack: WAL cursor + source offset"]
    A -. advances .-> W
```

- **Input** — reads raw messages from a source (Kafka, MQTT, HTTP, file, …).
- **Buffer** — optional windowing between the input and the processors. In
  compiled Streams the plain `memory` buffer is a no-op pass-through (bounded
  channels already provide buffering), `tumbling_window`/`session_window`
  compile to a processing-time window operator, and the legacy
  `sliding_window` and `join` buffers are rejected by the stream compiler
  with a migration error.
- **Pipeline** — an ordered list of **processors** applied to each batch, run by
  `thread_num` worker tasks in parallel.
- **Output** — writes each processed batch to a sink. An optional
  `error_output` receives batches a processor failed on (as raw batches, or wrapped in the dead-letter envelope under an [`on_error` policy](/docs/build/dead-letter-queues)).
- **Durability** — an optional per-stream write-ahead log (WAL) that persists
  messages at the input boundary so they survive crashes (see
  [Delivery semantics](./delivery-semantics.md)).

## Message model

Data flows through a stream as a `MessageBatch` — a thin wrapper around an
[Apache Arrow](https://arrow.apache.org/) `RecordBatch`. Columnar Arrow gives
the engine high throughput and lets SQL processors run directly on the data
without reserializing. Inputs may also attach standardized **metadata columns**
(see [Metadata](./metadata.md)).

## Concurrency model

Each stream runs as a set of cooperative async tasks on the Tokio multi-threaded
runtime:

- one **input worker** reading from the source,
- several **processor workers** (configurable via `pipeline.thread_num`),
- one **output worker** writing to the sink with ordered delivery.

They communicate through bounded `flume` channels (capacity 1024) and shut
down together via a `CancellationToken`. Compiled streams run through the
unified execution kernel, which joins its processor and collector workers on
shutdown (a `TaskTracker` additionally tracks the fan-in reader tasks of
`multiple_inputs`).

Continue to [Backpressure & ordered delivery](./backpressure.md).
