---
components: [qdrant]
description: ArkFlow documentation page.
---

# Qdrant

The `qdrant` output upserts each batch's rows as [Qdrant](https://qdrant.tech/) points over the REST API. Each row becomes one point: the vector comes from a `FixedSizeList(Float32)`/`List(Float32)` column (typically produced by the [embedding processor](../2-processors/embedding.md)), an optional id column keys the point, and every remaining column lands in the point payload.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `qdrant` |
| url | string | yes | — | Qdrant base URL (e.g. `http://localhost:6333`). |
| collection | string | yes | — | Target collection name. |
| vector_field | string | no | `embedding` | Column holding the vector. |
| id_field | string | no | — | Column used as the point id (unsigned integer or string). When omitted, a deterministic UUID is derived from each row's vector and payload content: identical rows share one id, and replays no longer duplicate points. |
| payload_fields | array | no | all other columns | Columns included in the point payload. |
| api_key | string | no | — | Sent as `Authorization: Bearer`. Supports [secret references](/docs/reference/configuration#secret-references). |
| timeout_ms | integer | no | `30000` | HTTP request timeout. |
| retry_count | integer | no | `3` | Retry attempts for connection errors and 5xx responses; 4xx responses fail immediately. |
| headers | map | no | — | Extra HTTP headers. |

## Semantics

- Each `write_batch` call is one flush: all of its rows are validated locally up front (a locally detected data error in any message fails the whole flush with **zero HTTP requests sent**; errors only Qdrant can detect, such as a vector dimension mismatch, require a request and come back as a 4xx), then written through `PUT /collections/{collection}/points?wait=true` — one bounded request per slice of at most 1,000 points. A flush of up to 1,000 points is a single request; Qdrant applies requests per shard, so even a single request can be partially applied across shards (e.g. an inconsistent shard failure) — replaying the batch converges via the point ids (deterministic or from `id_field`) and idempotent upsert. Rows written without `id_field` **before** this deterministic-id behavior keep their random ids: replaying such a row after an upgrade inserts a new point under the content-derived id instead of replacing the old one.
- Any slice failure aborts immediately — remaining slices are not attempted. If the failure happens after the first slice (only possible above 1,000 points) and the error is returned by this output, it reports the committed prefix (`partial batch written (N of M points in chunks 1..=k of t already committed; safe to replay idempotently)`) and keeps its usual error classification; a kernel sink-write timeout can cancel the flush and surface a generic error without that count. A transport failure while a request is in flight (e.g. a timeout after the server received it) leaves the outcome unknown: the request may have been applied — treat flushes as at-least-once and replay.
- Upserts are idempotent per point id: with an `id_field`, redelivery overwrites the same point (at-least-once friendly). Without one, the point id is a deterministic UUID derived from the row content (vector bytes plus payload JSON, `-0.0` normalized, keys order-insensitive), so retries, restarts, and replays reuse the same id instead of inserting duplicate points. Two rows with fully identical vector **and** payload map to the same id — configure `id_field` if such rows must stay distinct.
- The vector's dimension must match the collection's; mismatches are returned by Qdrant as a 4xx and fail the batch (routed to `error_output` when configured — see [Dead Letter Queues](/docs/build/dead-letter-queues)).
- Requests to loopback endpoints (a local Qdrant instance) always bypass the system proxy.

### Batch atomicity and idempotency {#batch-atomicity-and-idempotency}

One `write_batch` is delivered as **row-level upserts, not a single atomic
transaction**: a batch is sliced into ≤1,000-point requests, and a failure
mid-batch leaves the earlier slices applied. The batch is then **not
acknowledged**, so the source redelivers the whole batch after recovery.
Idempotency is therefore per point id, not per batch:

- With `id_field`, re-applying the batch overwrites the same points — the
  net result converges to the correct state (at-least-once friendly).
- Without `id_field`, redelivery inserts new UUID points — duplicates on every
  retry. Streaming ingestion should always set an id column.

There is no cross-output or batch-level transaction in this version; consumers
that need all-or-nothing semantics must deduplicate on the point id downstream.

## Example

```yaml validate=fragment wrap=output
output:
  type: "qdrant"
  url: "http://localhost:6333"
  collection: "documents"
  vector_field: "embedding"
  id_field: "doc_id"
```

### Complete Pipeline Example

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-upserts
    input:
      type: memory
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: qdrant
      url: "http://localhost:6333"
      collection: "documents"
      vector_field: "embedding"
      id_field: "doc_id"
```

## Notes

- Retries for 429/5xx/transport failures run through the shared bounded-backoff retry implementation (delays cap at 5s for any configured `retry_count`).
