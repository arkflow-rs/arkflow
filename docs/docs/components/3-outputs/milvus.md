---
components: [milvus]
description: ArkFlow documentation page.
---

# Milvus

The `milvus` output upserts each batch's rows into a [Milvus](https://milvus.io/) collection over the REST v2 vectordb API (Milvus **2.4+**). It pairs with the [embedding processor](/docs/components/processors/embedding): a Float32 list column becomes the vector, every remaining column packs into a JSON payload field, and a required id column keys the row.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `milvus` |
| url | string | yes | — | Milvus base URL (e.g. `http://localhost:19530`). |
| collection | string | yes | — | Target collection (schema must already exist). |
| vector_field | string | no | `embedding` | Field carrying the vector (`FixedSizeList`/`List` of Float32). |
| id_field | string | yes | — | Field carrying the row id (integer or string). Required: the REST v2 upsert API needs a primary key on every row, so auto-id collections are not supported (the builder rejects a missing `id_field`). |
| payload_field | string | no | `payload` | JSON field receiving every remaining column as a per-row object. Set to `""` to disable. |
| api_key | string | no | — | Sent as `Authorization: Bearer`; Milvus convention is `<user>:<password>`. Supports [secret references](/docs/reference/configuration#secret-references). |
| timeout_ms | integer | no | `30000` | HTTP request timeout. |
| retry_count | integer | no | `0` | Retry attempts for connection errors and 5xx responses (exponential backoff starting at 100ms). Batches above 1000 rows are split into multiple requests regardless. |
| headers | map | no | — | Extra HTTP headers. |

## Collection schema

Create the collection before running; the payload field must be a JSON type
(or enable the dynamic field and keep `payload_field` on the dynamic key):

```bash
# via curl, once:
curl -s http://localhost:19530/v2/vectordb/collections/create -d '{
  "collectionName": "documents",
  "dimension": 1536
}'
```

Each flush of up to 1,000 rows produces one upsert request carrying all of them; larger flushes are split into sequential 1,000-row requests:

```json
{"collectionName": "documents", "data": [
  {"doc_id": 1, "embedding": [0.1, "..."], "payload": {"text": "..."}}
]}
```

:::note
Milvus reports failures as HTTP 200 with a non-zero `code` in the body —
this output treats that as an error and surfaces `code` plus `message`.
Each `write_batch` call is one flush: all of its messages are validated
locally up front, so a locally detected data error in any message fails
the whole flush with zero HTTP requests sent, and duplicate primary keys
across its messages keep only the last row (Milvus rejects duplicate keys
in a single request). Server-side schema errors, such as a vector
dimension mismatch, can reject a request after earlier requests succeed.
Any slice failure aborts immediately; above 1,000 rows the error reports
the committed prefix (`partial batch written (N of M rows in chunks
1..=k of t already committed; safe to replay idempotently via the
id_field primary-key upsert)`). Milvus applies upserts per shard, so even
a within-limit request can be partially applied, and a transport failure
while a request is in flight leaves the outcome unknown — treat flushes
as at-least-once and replay by primary key. Requests to loopback
endpoints always bypass the system proxy.
:::

### Batch atomicity and idempotency {#batch-atomicity-and-idempotency}

One `write_batch` is delivered as **row-level upserts, not a single atomic
transaction**: a batch is split into sequential 1,000-row requests, and a
failure mid-batch leaves the earlier requests applied. The batch is then **not
acknowledged**, so the source redelivers the whole batch after recovery.
Idempotency is per row id, not per batch:

- With `id_field`, re-applying the batch overwrites the same rows — the net
  result converges (at-least-once friendly).
- Without `id_field` (auto-id), every redelivery inserts new rows — duplicates
  on every retry. Streaming ingestion should always set an id column.

There is no cross-output or batch-level transaction in this version; consumers
that need all-or-nothing semantics must deduplicate on the row id downstream.

## Example

```yaml validate=fragment wrap=output
output:
  type: "milvus"
  url: "http://localhost:19530"
  collection: "documents"
  vector_field: "embedding"
  id_field: "doc_id"
  api_key: "${env:MILVUS_CREDENTIALS:-}"
```

### Complete Pipeline Example

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-to-milvus
    input:
      type: memory
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "text"
    output:
      type: milvus
      url: "http://localhost:19530"
      collection: "documents"
      vector_field: "embedding"
      id_field: "doc_id"
```

## Notes

- Retries for 429/5xx/transport failures run through the shared
  bounded-backoff retry implementation (`retry_count`, default 0; delays
  cap at 5s for any configured count).
