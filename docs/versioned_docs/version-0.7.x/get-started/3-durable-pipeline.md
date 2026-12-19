---
sidebar_position: 3
description: Walk through WAL-backed durable ingestion — survive a crash without losing messages.
---

# Tutorial: build a durable pipeline

In the [quickstart](./2-quickstart.md) you built a running
pipeline. Real pipelines face a harder requirement: a crash between *reading*
a message and *writing it out* must not lose the message. This tutorial adds
WAL-backed durability to a pipeline and proves it survives a hard kill.

**Time:** about 15 minutes.
**Prerequisites:** the [quickstart](./2-quickstart.md)
completed; no other services required (the source is synthetic, the sink is
stdout).

## What you will build

```
┌────────┐   persist    ┌─────┐   process   ┌────────┐  ack   ┌────────┐
│ Input  │─────────────▶│ WAL │────────────▶│ Output │───────▶│ Replay │
└────────┘   first      └─────┘             └────────┘  only  └────────┘
                                              confirms        on crash
```

Every message is persisted to a local write-ahead log **before** it enters
the pipeline. The output acknowledges, and only then does the source mark the
message done. If the process dies in between, the unacknowledged messages are
replayed from the WAL on restart — that is *at-least-once* delivery.

## 1. Write the configuration

Create `durable.yaml`:

```yaml validate=fragment wrap=engine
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

The `durability` block is the only new part compared to the quickstart:
`path` is where the WAL lives, and `sync: group_commit` batches disk syncs
for throughput (use `per_entry` when every message must be on disk
immediately).

## 2. Validate, then run

```bash
./target/release/arkflow --config durable.yaml --validate
./target/release/arkflow --config durable.yaml
```

You should see a steady stream of JSON messages on stdout, and a `./data/wal`
directory appear. A variant of this configuration ships as
[`examples/durability_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example.yaml)
(with a smaller `count: 10` for CI) and is validated by CI.

## 3. Stop only the demo process {#3-kill-it-hard}

Press Ctrl+C to stop the foreground demo from the previous step. In a test
directory, run the following in one shell:

```bash
./target/release/arkflow --config durable.yaml &
demo_pid=$!
sleep 1
kill -KILL "$demo_pid"
wait "$demo_pid" || true
./target/release/arkflow --config durable.yaml
```

If there are unacknowledged WAL entries, startup logs
`WAL recovery: replaying entries`. This sample also generates new records on
restart, so output alone cannot prove replay. For a repeatable check that
replays the same ID with **no fresh input**, use the
[local WAL drill](/docs/get-started/durable-pipeline).

## 4. Verify what you learned

- **Where is the durability configured?** On the stream, under `durability:`.
- **When is the input acknowledged?** Only after the output confirms the write.
- **What happens to in-flight messages at a crash?** They are replayed from
  the WAL, so downstream may see duplicates.

## Where to go next

- [Delivery semantics](../build/delivery-semantics.md) — at-least-once vs
  opt-in exactly-once for transactional sinks.
- [WAL optimization](../build/wal.md) — how `sync` modes trade
  latency for throughput.
- [Case: durable webhook collection](../build/recipes/10-case-webhook-durable.md) — the same
  pattern with a real HTTP source and a Kafka sink.
