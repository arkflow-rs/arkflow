---
title: Durable pipeline
sidebar_position: 3
description: Walk through WAL-backed durable ingestion — survive a crash without losing messages.
---

<TrackMark track="quickstart" />

# Tutorial: build a durable pipeline

In the [quickstart](./2-quickstart.md) you built a running
pipeline. Real pipelines face a harder requirement: a crash between *reading*
a message and *writing it out* must not lose the message. This tutorial adds
WAL-backed durability to a pipeline and proves it survives a hard kill.

**Time:** about 15 minutes.
**Prerequisites:** the [quickstart](./2-quickstart.md)
completed; no other services required (the source is synthetic, the sink is
stdout).

<ScrollTutorial
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'synthetic readings'},
    {type: 'WAL', name: 'durability', desc: 'persist first', accent: true},
    {type: 'PIPELINE', name: 'processors', desc: 'json_to_arrow → arrow_to_json'},
    {type: 'SINK', name: 'stdout', desc: 'ack only after write'},
  ]}
>

```yaml validate=fragment wrap=engine title=durable.yaml
logging:
  level: info

streams:
  - input:
      type: generate
      context: '{ "value": 10, "sensor": "temp_1" }'
      interval: 1ns
      batch_size: 1
      count: 1000

    durability:
      enabled: true
      path: "./data/wal"
      sync: "group_commit"

    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: arrow_to_json

    output:
      type: stdout
```

<TutorialStep title="What you will build" focusLines={[12, 13, 14, 15, 16]} litNodes={[0, 1, 2, 3]}>

Every message is persisted to a local write-ahead log **before** it enters the
pipeline. The output acknowledges, and only then does the source mark the
message done. If the process dies in between, the unacknowledged messages are
replayed from the WAL on restart — that is *at-least-once* delivery.

</TutorialStep>

<TutorialStep title="Write the configuration" focusLines={[8, 9, 10, 17, 18, 19, 20]} litNodes={[0, 1]}>

Create `durable.yaml` with the config on the panel. The `durability` block is
the only new part compared to the quickstart: `path` is where the WAL lives,
and `sync: group_commit` batches disk syncs for throughput (use `per_entry`
when every message must be on disk immediately).

</TutorialStep>

<TutorialStep title="Validate, then run" focusLines={[22, 23, 24, 25, 26, 27, 28]} litNodes={[2]}>

```bash title="terminal"
./target/release/arkflow --config durable.yaml --validate
./target/release/arkflow --config durable.yaml
```

You should see a steady stream of JSON messages on stdout, and a `./data/wal`
directory appear. A variant of this configuration ships as
[`examples/durability_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example.yaml)
(with a smaller `count: 10` for CI) and is validated by CI.

</TutorialStep>

<TutorialStep title="Kill it hard, watch the replay" focusLines={[17, 18, 19, 20]} litNodes={[1, 3]}>

In another terminal:

```bash title="terminal"
pkill -9 arkflow
./target/release/arkflow --config durable.yaml
```

On startup, ArkFlow detects unacknowledged WAL entries and replays them. The
`count: 1000` messages all reach the output — possibly a few duplicated
(messages in flight at the moment of the crash may be delivered again, which
is exactly what at-least-once means).

Checkpoints of what you learned:

- **Where is durability configured?** On the stream, under `durability:`.
- **When is the input acknowledged?** Only after the output confirms the write.
- **What happens to in-flight messages at a crash?** They are replayed from
  the WAL, so downstream may see duplicates.

</TutorialStep>

</ScrollTutorial>

## Where to go next

- [Delivery semantics](../build/delivery-semantics.md) — at-least-once vs
  opt-in exactly-once for transactional sinks.
- [WAL optimization](../build/wal.md) — how `sync` modes trade
  latency for throughput.
- [Case: durable webhook collection](../build/recipes/10-case-webhook-durable.md) — the same
  pattern with a real HTTP source and a Kafka sink.
