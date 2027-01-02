---
title: Durable pipeline
sidebar_position: 3
description: Verify local WAL replay after a process crash with a uniquely identified record.
---

<TrackMark track="quickstart" />

# Tutorial: verify a durable pipeline

The [quickstart](./2-quickstart.md) moves records through memory. This exercise
tests one precise failure: **the HTTP sink receives the request, but the
engine dies before it gets a response.** On restart the input is empty, so
seeing the same unique ID again demonstrates replay, not fresh sample data.

## 1. Run the local drill

You need the native [ArkFlow CLI](./1-install.md) and Python 3 (standard
library only). Download and review [`verify_local_wal_replay.py`](https://github.com/arkflow-rs/arkflow/blob/main/examples/verify_local_wal_replay.py),
then run it against your CLI:

```bash
arkflow --version &&
  python3 verify_local_wal_replay.py "$(command -v arkflow)"
```

In a current source checkout, the script is at
`examples/verify_local_wal_replay.py`. It also works with the `v0.6.0` engine;
you do not need to rebuild Next. It uses a temporary directory and an
ephemeral loopback port. It kills **only the demo process it started** and
does not touch your running engine, live data, or WAL.

Expect two lines. First, the sink sees `before-crash-…` without returning HTTP
success. Then ArkFlow starts with an empty memory input, sends **the same ID**
again, and gets HTTP 204. The script also requires
`WAL recovery: replaying entries` in the restart log and exits nonzero if
a check fails.

## 2. Understand the cut

The stream's relevant configuration is:

```yaml validate=fragment wrap=durability
durability:
  enabled: true
  path: "./wal"
  sync: "per_entry"
```

`per_entry` syncs each record to the local WAL before handing it to the
pipeline. Before the crash, the sink received the request but the engine did
not get an acknowledgement. ArkFlow therefore replays the unacknowledged
record on restart. Seeing the same record twice is evidence of replay, not
exactly-once delivery.

## 3. Before using this in production

- Pass a stable event ID and use it to deduplicate or apply an idempotent
  update at the receiver. An HTTP request or success response alone is not
  proof of a durable business-side commit.
- Put the WAL on a persistent volume. This drill tests **process loss with the
  same disk**, not host or disk loss, power loss, failover, broker redelivery,
  or checkpoints that save operator state.
- Choose `per_entry` or `group_commit` based on your latency and throughput
  needs. Group commit batches syncs rather than syncing each record immediately.

## Where to go next

- [Delivery semantics](../build/delivery-semantics.md) — how replay and sink acknowledgements affect duplicates.
- [WAL optimization](../build/wal.md) — how `sync` modes trade
  latency for throughput.
- [Case: durable webhook collection](../build/recipes/10-case-webhook-durable.md) — the same
  pattern with a real HTTP source and a Kafka sink.
