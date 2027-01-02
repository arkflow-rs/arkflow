---
sidebar_position: 17
description: Split streaming Kafka JSON documents with text_chunk, embed concurrently with dimensions, and upsert idempotently into Qdrant (with Milvus/pgvector variants).
---

<TrackMark track="ai-rag" />

# Recipe: incremental document indexing

**Goal.** Turn a Kafka stream of raw documents (`{doc_id, title, text}`) into overlapping, retrieval-ready chunks embedded and upserted into a vector store — with deterministic chunk IDs for idempotent replay and per-row DLQ isolation for malformed or oversized inputs.

**Prerequisites.**

- Kafka topic carrying JSON documents with `doc_id`, `title`, and `text` fields.
- An OpenAI-compatible embeddings endpoint (`api_base` + `${env:EMBEDDING_API_KEY}`).
- A running vector store (Qdrant on `:6333`, or Milvus / PostgreSQL + pgvector) with a collection/table matching the configured embedding `dimensions` (e.g. `1536`).

## Pipeline architecture

```text
Kafka (json codec -> Arrow columns, on_error: dlq)
  -> text_chunk (field: text, chunk_size: 800, chunk_overlap: 80, on_error: dlq)
  -> sql (chunk_id = arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8'))
  -> embedding (field: chunk, concurrency: 2, dimensions: 1536, rate_limit, circuit_breaker)
  -> qdrant (id_field: chunk_id, payload_fields: [doc_id, title, chunk_index, chunk_count, chunk])
```

Key primitives exercised:

- **Kafka JSON codec** decodes JSON messages directly into Arrow columns (`doc_id`, `title`, `text`) with row-level decode error isolation (`codec.on_error: dlq`), so no `json_to_arrow` processor is needed. (Add `json_to_arrow` only when the input delivers raw binary payloads without a codec, such as `memory` or codec-less Kafka.)
- **`text_chunk`** expands each document into 1..=`max_chunks_per_row` chunk rows while preserving `doc_id`, `title`, and `__meta_*` columns, appending `chunk`, `chunk_index`, and `chunk_count`. Null text or rows exceeding `max_chunks_per_row` route to `error_output` under `on_error: dlq`.
- **Deterministic Qdrant-compatible UUID `chunk_id`**: Qdrant accepts only unsigned 64-bit integers or UUID strings as point IDs, and the `qdrant` output requires a `Utf8`/`LargeUtf8` Arrow column. Hashing `(doc_id, chunk_index)` with `md5(...)` and casting from `Utf8View` to `Utf8` produces a deterministic 32-character hex UUID string accepted by Qdrant so Kafka replays or restarts overwrite the same point rather than creating duplicates.
- **`embedding`** runs with `concurrency: 2` per worker (order-preserving concurrent chunk requests), forwards `dimensions: 1536` for truncatable embedding models, and protects upstream quotas with `rate_limit` + `circuit_breaker`.

## Complete configuration

The full offline-validated config lives in
[`examples/recipe_17_incremental_doc_indexing.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_17_incremental_doc_indexing.yaml)
(registered as `recipe-17-incremental-doc-indexing`).

```yaml validate=full
logging:
  level: info

streams:
  - id: doc-incremental-index
    input:
      type: kafka
      brokers:
        - localhost:9092
      topics:
        - docs.articles
      consumer_group: arkflow-doc-indexer
      start_from_latest: false
      codec:
        type: json
        on_error: dlq
    pipeline:
      thread_num: 4
      processors:
        - type: text_chunk
          field: text
          chunk_field: chunk
          index_field: chunk_index
          count_field: chunk_count
          chunk_size: 800
          chunk_overlap: 80
          strategy: recursive
          trim: true
          max_chunks_per_row: 1024
          on_error: dlq
        - type: sql
          query: "SELECT *, arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8') AS chunk_id FROM flow"
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:EMBEDDING_API_KEY:-}"
          field: chunk
          batch_size: 32
          concurrency: 2
          dimensions: 1536
          rate_limit:
            requests_per_minute: 300
            tokens_per_minute: 200000
            max_wait_ms: 30000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
    output:
      type: qdrant
      url: "http://localhost:6333"
      collection: doc_chunks
      vector_field: embedding
      id_field: chunk_id
      payload_fields:
        - doc_id
        - title
        - chunk_index
        - chunk_count
        - chunk
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
```

## Vector store variants

### Milvus variant

Swap the `output` block to target a Milvus collection whose primary key is `chunk_id` (`VARCHAR`), vector field is `embedding` (`FLOAT_VECTOR(1536)`), and schema includes the JSON `payload` field (default `payload_field: payload`, or enable Milvus dynamic fields — see [Milvus output](/docs/components/outputs/milvus)):

```yaml validate=fragment wrap=output
output:
  type: milvus
  url: "http://localhost:19530"
  collection: doc_chunks
  vector_field: embedding
  id_field: chunk_id
```

### pgvector variant

Swap the `output` block to upsert into a PostgreSQL table `(chunk_id TEXT PRIMARY KEY, embedding vector(1536), payload JSONB)`:

```yaml validate=fragment wrap=output
output:
  type: pgvector
  url: "postgres://arkflow:${env:PGPASSWORD:-}@localhost:5432/rag"
  table: doc_chunks
  vector_field: embedding
  id_field: chunk_id
```

## Idempotent replay, updates, and sizing notes

- **Append-only / immutable documents vs shrinking updates**: deterministic `chunk_id = arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8')` guarantees idempotent convergence for immutable documents (and updates whose chunk count stays the same). Because `qdrant` / `milvus` / `pgvector` outputs only upsert the incoming rows, **if a mutable document shrinks from 3 chunks to 1 chunk, old chunks at index 1 and 2 remain in the store** unless cleaned up separately. For mutable shrinking documents, either delete existing points by `doc_id` filter before re-indexing, or add a document revision/version prefix (`md5(concat(doc_version, '#', doc_id, '#', cast(chunk_index as varchar)))`) and garbage-collect older versions out of band.
- **Expansion sizing**: under `strategy: fixed`, a document expands to `ceil((chars - overlap) / (chunk_size - overlap))` chunks. Under `strategy: recursive`, separator boundaries can yield shorter chunks and therefore more rows than the fixed-window estimate (bounded by `max_chunks_per_row`). Size `max_chunks_per_row` accordingly so pathological payloads route to DLQ instead of exhausting memory or API budget.
- **Token budgeting**: `tokens_per_minute` settles from provider `usage.total_tokens` when returned, or falls back to client-side `ceil(chars / 4)` estimation; concurrent workers and embedding batch requests (each carrying up to `batch_size` chunks) can cause bounded transient overspend up to `thread_num × concurrency × max_request_tokens`.

## Verify

1. Validate offline:
   ```bash
   ./target/release/arkflow --config examples/recipe_17_incremental_doc_indexing.yaml --validate
   ```
2. Publish a multi-paragraph JSON document to `docs.articles`.
3. Inspect Qdrant points (or query with [vector_search](/docs/components/processors/vector-search)) and confirm each point carries `chunk_id`, `doc_id`, `title`, `chunk_index`, `chunk_count`, and `chunk`.

## Related pages

- [Text Chunk processor](/docs/components/processors/text_chunk)
- [Embedding processor](/docs/components/processors/embedding)
- [Qdrant output](/docs/components/outputs/qdrant)
- [Recipe: vector RAG pipeline](./13-vector-rag-pipeline.md)
- [Recipe: governed RAG Q&A](./19-governed-rag-qa.md)
