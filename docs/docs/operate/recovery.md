---
sidebar_position: 7
title: Recovery
description: Runbook for crash recovery — WAL replay, checkpoint restore, and rollback procedures.
---

<TrackMark track="unattended-ops" />

# Recovery

ArkFlow has two independent recovery mechanisms, and knowing which one covers
your failure is half the runbook:

| Mechanism | Protects | Trigger |
|-----------|----------|---------|
| **WAL replay** | Records persisted in a durable WAL | Automatic on startup |
| **Checkpoint / savepoint restore** | Stateful job state: source positions, watermarks, keyed state, window state | Automatic on restart (checkpoints) or explicit (savepoints) |

## What happens automatically

### Stream crash (WAL replay)

A durability-enabled stream appends records it reads to the WAL before
passing them to the pipeline. The [WAL sync policy](../build/wal.md)
determines when writes are durable: `per_entry` synchronizes each append;
batching modes group writes. The WAL cursor only advances through the
highest **contiguous** acknowledged sequence. An HTTP input acknowledgement
at queue admission is earlier than this WAL boundary.

On restart the engine:

1. Reconciles WAL entries already covered by the restored source position and
   advances the cursor past that covered prefix.
2. Replays every WAL entry past the committed cursor before streams resume.

Persisted, unacknowledged records can be replayed and may reach the receiver
again. Use the [local WAL drill](../get-started/3-durable-pipeline.md) to see
the boundary, and [exactly-once delivery](../build/exactly-once.md) for the
scope of transactional Kafka delivery.

Out-of-order and fan-out acknowledgements never skip a gap: if sequence N+1
acks before N, the durable cursor stays before N until the gap closes.

### Stateful job crash (checkpoint restore)

A completed checkpoint identifies the job version, task assignments, source
positions, watermark state, state snapshots, format versions, and integrity
checksums — all from **one acknowledged cut**. In-flight records whose
downstream acknowledgement had not completed at barrier injection are
excluded from the cut and replayed from the recorded source position on
restore.

On compute-node restart the job restores from the last **valid** checkpoint,
replays the required source range, and reports recovery progress before
becoming healthy. Incomplete, corrupt, checksum-invalid, or task-set-
incomplete checkpoints are never selected; the previous valid checkpoint is
retained until its replacement is durably committed (manifests are written
through a temporary file and an atomic replace).

Source reconnects resume from the source's acknowledged cursor — explicitly
carried offsets, not `auto.offset.reset` — so recovery is deterministic.

## Operator procedures

### Trigger a checkpoint or savepoint

```bash
# Barrier checkpoint (automatic recovery point)
curl -X POST -H "Authorization: Bearer $TOKEN" \
  https://hub.example/api/v1/jobs/{id}/checkpoints

# Savepoint (explicit, kept for upgrade/rollback)
curl -X POST -H "Authorization: Bearer $TOKEN" \
  https://hub.example/api/v1/jobs/{id}/savepoints

# List recovery artifacts
curl -H "Authorization: Bearer $TOKEN" \
  https://hub.example/api/v1/jobs/{id}/checkpoints
```

### Roll a job back to a savepoint

Upgrades require the job to be stopped and converged. If a new version
misbehaves, roll back to a compatible savepoint:

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" \
  https://hub.example/api/v1/jobs/{id}/upgrades/{upgrade_id}/rollback
```

Recovery artifacts are bound to the job version and state format version; an
incompatible artifact is rejected before restore instead of corrupting state.

### Verify recovery completed

1. Watch convergence on the job detail: the job reports recovery progress
   before becoming healthy.
2. Check `GET /api/v1/jobs/{id}/detail` for restored source positions.
3. Confirm checkpoint health — after a failed snapshot round the previous
   valid checkpoint remains selected and the job reports degraded checkpoint
   health; investigate rather than waiting for it to self-heal.

## Failure scenarios

| Symptom | Cause | Action |
|---------|-------|--------|
| Data repeats after restart | At-least-once replay from WAL/source cursor | Expected; deduplicate downstream or enable exactly-once output. |
| Data lost after restart | Durability was not enabled for the stream | Enable durability; without a WAL the source commit is the only guarantee. |
| Job stuck "recovering" | Checkpoint restore or source replay in progress | Inspect `detail`; large state or deep replay windows take time. |
| Checkpoint rounds keep failing | A task cannot snapshot or checksums mismatch | Check node disk/object-store health; the last valid checkpoint is still in force. |
| Repeating `WAL acknowledgement parked for >60s ...` errors | The lowest unacknowledged sequence's owner stalled or died without recording a failure | Inspect the task that owns the sequence named in the error; the delivery is retried or replayed once that owner settles or the stream restarts. |
| Rollback rejected as incompatible | Savepoint belongs to another version or state format | Use an artifact from the compatible version history. |

## Graceful shutdown

On a graceful shutdown, a durability-enabled stream's WAL close no longer
fails the stream just because an acknowledgement was parked behind an
earlier in-flight source commit: the parked acknowledgement gets a bounded
drain window (30 seconds) to settle once the earlier delivery completes.
If the window expires without settling, the stream surfaces the
`WAL closed while acknowledgement was pending` error and the usual WAL
replay covers the unacknowledged delivery on restart — at-least-once
semantics are unchanged either way.

## Parked acknowledgements while the stream runs

The close-time drain window above has a running-time counterpart. While the
stream is up, an acknowledgement for sequence N+1 whose predecessor N has
not settled yet is *parked*: it waits instead of skipping the gap, so the
durable cursor never moves past an unacknowledged sequence. That wait is
bounded by a 60-second park lease. If the lease expires — the owner of the
lowest unsettled sequence stalled or died without recording a failure —
the parked acknowledgement surfaces an explicit retryable error instead of
waiting forever:

```text
WAL acknowledgement parked for >60s waiting for sequence N; the gap owner appears stalled
```

The lease deliberately writes no failure fence: an owner that was merely
slow (for example waiting out one object-store segment seal) is never
blocked from settling, and once it does, a retry of the parked
acknowledgement proceeds normally with no added delay. If the owner is
truly dead, the error repeats on every retry — a visible periodic failure
rather than a silent stall with no errors and no progress. Investigate the
task that owns the sequence named in the error; on restart, the usual WAL
replay covers the unsettled entries.

## TLS support matrix

Every network component's encrypted-transport enablement, in one place:

| Component | TLS enablement |
|-----------|----------------|
| kafka (input/output) | rdkafka `security.protocol` / `security.protocol` config |
| mqtt (input/output) | `tls` block (`enabled`, `ca`, `client_cert`, `client_key`) |
| nats (input/output) | `tls://` URL scheme (negotiated natively by async-nats) |
| pulsar (input/output) | `pulsar+ssl://` URL scheme |
| redis (input/output/temporary) | `rediss://` URL scheme |
| sql (output) | sqlx TLS (Postgres `sslmode`, MySQL `ssl-mode`) via connection string |
| mongodb (output) | `mongodb+srv` / `tls=true` connection string |
| http (input/output) | `https://` URL (TLS terminated by reqwest/hyper) |
| websocket (input) | `wss://` URL |
| qdrant / milvus / pgvector / sql (outputs) and embedding / llm / vector_search / pgvector_search / milvus_search (processors) | `https://` endpoint (reqwest / sqlx TLS) |
| secret references | `${secret:NAME}` resolved from the Hub environment at dispatch; `env:`/`file:` resolve node-local |

Components without network capability (memory, generate, drop, stdout,
batch/json/sql/vrl/python processors) have no TLS surface.

## WAL backends

The local filesystem store is the default. For shared or remote durability,
the `object_store` WAL backend writes to S3-compatible storage — see
[S3 WAL backend performance](../develop/s3-wal-performance.md) for the
design and measured trade-offs.

## Related pages

- [WAL durability & performance](/docs/build/wal) — how the WAL is structured and tuned.
- [Delivery semantics](/docs/build/delivery-semantics) — the guarantee ladder.
- [HTTP API reference](../reference/api.md) — every recovery route shown above.
- [Troubleshooting](/docs/operate/troubleshooting) — symptom-first diagnosis for WAL and checkpoint failures.
