---
description: How at-least-once, exactly-once, WAL, acknowledgements, and checkpoints fit together — and how every input behaves across crashes.
---

# Input Delivery Semantics

How ArkFlow handles messages across crashes depends on whether an input can
**re-deliver** a message that has not yet been acknowledged. This page classifies
every input and explains the at-least-once delivery contract.

## The four durability mechanisms

ArkFlow's delivery contract is **at-least-once by default**, with optional
exactly-once effects for transactional Kafka sinks. Four mechanisms carry that
contract, and they answer different questions:

| Mechanism | Question it answers |
| --- | --- |
| Source acknowledgement | Has the output confirmed this input? Offsets commit only after the output write. |
| WAL | If the process dies before acknowledgement, can the input be replayed? |
| Checkpoint / savepoint | Where do state and source positions restart from? |
| Exactly-once output | Can a sink commit a whole batch atomically and fence zombies? |

They compose; none of them replaces another.

```mermaid
flowchart LR
    SRC["source read"] --> PROC["process"]
    PROC --> SINK["sink write_batch"]
    SINK -->|confirmed| ACK["ack source<br/>(offset advances)"]
    ACK --> STATE["state journal commit"]
    STATE --> CKPT["checkpoint:<br/>positions + watermarks + state refs"]
    SRC -. crash before ack .-> WAL["WAL replays input<br/>(non-replayable sources)"]
    WAL --> PROC
    CKPT -. restart .-> SRC
```

## Background: the ack-after-output rule

For every input, the source is only acknowledged **after** the downstream output
confirms the write. This means a crash between reading a message and writing it
out does not silently drop the message — *provided the source can re-deliver it*.

## Replayable vs non-replayable inputs

A **replayable** source can re-deliver an unacknowledged message after a crash
(typically because it retains the message and tracks an offset/position that is
only advanced on ack). A **non-replayable** source discards a message as soon as
it is read, so a crash after read and before output loses it unless the message
is persisted locally first.

| Input | Replayable? | Source-side ack |
|-------|-------------|-----------------|
| **Kafka** | Yes | `store_offset` on ack only; `enable.auto.offset.store=false` |
| **MQTT** | Yes (QoS ≥ 1) | manual ack (`set_manual_acks(true)`); default QoS 1 |
| **NATS (JetStream)** | Yes | `message.ack()` on ack only |
| **Pulsar** | Yes | `consumer.ack()` on ack only |
| **Redis (List / Pub/Sub)** | **No** (Lists are consumed destructively; Pub/Sub is fire-and-forget; Streams consumer groups are not implemented) | none |
| **SQL** | **No** (one-shot `SELECT` — the configured query is executed once and its rows are emitted as batches) | none |
| **HTTP (server)** | **No** (webhook) | none — fire-and-forget |
| **HTTP (client poll)** | **No** | none |
| **File** | **No** (read-once stream) | none |
| **Generate** | **No** | none |
| **Modbus** | **No** | none |
| **Memory** | **No** | none |
| **WebSocket** | **No** | none |

## What this means for durability

- **Replayable sources** are crash-safe by design: the source only commits/acks
  on ack, so on restart it re-delivers any in-flight messages that were never
  confirmed. No local persistence is needed. The Kafka input, for example, sets
  `enable.auto.offset.store=false` so the offset advances only inside `ack()`.
- **Non-replayable sources** need a durable write-ahead log (WAL) at the input
  boundary so the message body survives a crash and can be replayed on restart.
  Enable it per stream with the `durability:` option (see
  [WAL Durability & Performance](./wal.md)).

## At-least-once contract

ArkFlow provides **at-least-once** delivery. After a crash and recovery,
in-flight messages MAY be delivered more than once. Outputs MUST tolerate
duplicates (for example, UPSERT-style SQL/InfluxDB sinks are naturally
idempotent; HTTP and Kafka outputs should expect possible duplicates).

**Exactly-once delivery is available opt-in** for transactional sinks. A Kafka
output configured with `exactly_once: true` commits each acknowledged batch as a
single Kafka transaction, so a `read_committed` downstream consumer observes it
atomically. This eliminates in-transaction partial writes and zombie-producer
duplicates; residual duplicates at the post-commit boundary still require
downstream idempotency. See [Exactly-once delivery](./exactly-once.md) for the
full contract and its honest boundary.

## Cancellation safety

The engine may abandon a pending `Input::read` — when an idle tick, a
barrier, or shutdown needs the source chain to make progress, the in-flight
read future is dropped and re-issued later. For the channel-based inputs
shipped with the engine (MQTT, Pulsar, NATS, Redis, WebSocket, HTTP), that
abandonment never loses a message: each delivery enters the input's internal
channel only after codec decoding has completed and its ack handle is
attached, and `read()` waits on that single claim point. If a read is
dropped mid-flight, the next `read()` returns exactly that delivery, once.
A decoding failure travels through the same channel and surfaces as a
`read()` error on the engine's normal failure path.

In short: cancelling a read never drops a decoded message and never
re-delivers one — duplicates still come only from the at-least-once
contract above.

## Single-node boundary

The durable WAL protects against **process crashes** (kill, panic, power loss
to the process). With the default local (`redb`) backend it lives on the
local disk of the node running the stream, so the loss of the node itself
(disk failure, host termination) also loses the WAL; the object-store backend
(see [WAL](./wal.md)) persists segments and the manifest to S3-compatible
storage, surviving node loss. High availability across nodes (replicated WAL
/ consensus) is out of scope. For HA-grade durability with the local backend,
run on replicated storage or front the stream with a durable, replayable
source (e.g. Kafka).

## S3 WAL manifest write coordination

Note: segment seals are now serialized in the S3 WAL store, so the
`parallel_put.workers > 1` contention described below no longer occurs in
this codebase (the knob is accepted but has no effect and the store warns
when it is set). The ETag coordination remains in place as defense in depth
for any writer that ever runs concurrently.

Each seal rewrites the small `manifest.json` that
records the ack cursor and the sealed-segment list. Concurrent rewrites are
coordinated with ETag-based optimistic concurrency: each PUT carries the ETag
it read, and on a mismatch the writer re-reads, re-applies its change, and
retries (up to 8 attempts).

This coordination requires the object-store backend to support conditional
PUT (`If-Match` / if-none-exists). S3 and S3-compatible stores (and the
in-memory test backend) support it. A backend that does not support
conditional PUT falls back to an unconditional write, which is safe only with
a single writer.

This is invisible to single-writer setups (`parallel_put.workers = 1`, the
default): there is no contention, the first PUT succeeds, and no retries
occur. The at-least-once contract is unchanged.

## Choosing a configuration

| Requirement | Configuration |
| --- | --- |
| Tolerate duplicates; simplest operation | Replayable source; no WAL; at-least-once sink. |
| Survive process crash with a non-replayable source | Enable stream `durability` (local WAL). |
| Survive node loss | Object-store WAL plus a replayable source where possible. |
| No duplicate rows for a transactional Kafka downstream | `exactly_once: true` + stable `transactional_id`. |
| Close the commit/offset gap for Kafka→Kafka | Add the L3 input/output pairing. |
| Stateful job that must resume where it stopped | Checkpointing with a complete task set. |

## WAL recovery failure (fail-fast)

If a durability-enabled stream fails to recover its WAL at startup — either
because the WAL file is unreadable, or because replaying a pending entry into
the downstream buffer/channel fails — the stream **fails to start** rather
than silently continuing with potentially lost data (fail-fast).

In practice:

- the embedded redb store fails on open when the database file is unreadable
  or was written by an unsupported older format (redb-2 files are rejected
  since the redb 4 upgrade), so most WAL
  corruptions surface as `StreamConfig::build` returning `Err` — the stream
  never reaches the running state.
- If the WAL opens cleanly but replaying a pending entry cannot be forwarded
  (for example, the configured buffer rejects the write), `Stream::run`
  returns `Err` without reading new input.

Operations should monitor stream startup failures. Recovery requires human
intervention: either delete the WAL file at the configured `durability.path`
(accepting that any pending entries are lost) or restore it from a backup.
Rely on k8s/systemd restart strategies to keep retrying, but a persistent
WAL corruption will not self-heal.

The previous behavior — log the failure and continue reading new input with
the unacked entries effectively dropped — was a silent at-least-once
violation and is no longer the case.

## Related pages

- [WAL durability and performance](./wal.md)
- [Exactly-once delivery](./exactly-once.md)
- [Backpressure & ordered delivery](./backpressure.md)
- [Distributed Jobs](./distributed-jobs.md) — checkpoints across nodes
- [Recovery runbook](/docs/operate/recovery)
