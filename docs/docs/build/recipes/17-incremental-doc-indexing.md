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
Kafka (json, on_error: dlq)
  -> json_to_arrow
  -> text_chunk (field: text, chunk_size: 800, chunk_overlap: 80, on_error: dlq)
  -> sql (chunk_id = concat(doc_id, '#', cast(chunk_index as string)))
  -> embedding (field: chunk, concurrency: 2, dimensions: 1536, rate_limit, circuit_breaker)
  -> qdrant (id_field: chunk_id, payload_fields: [doc_id, title, chunk_index, chunk_count, chunk])
```

Key primitives exercised:

- **`text_chunk`** expands each document into 1..=`max_chunks_per_row` chunk rows while preserving `doc_id`, `title`, and `__meta_*` columns, appending `chunk`, `chunk_index`, and `chunk_count`. Null text or rows exceeding `max_chunks_per_row` route to `error_output` under `on_error: dlq`.
- **Deterministic `chunk_id`** (`doc_id#chunk_index`) guarantees that Kafka replays or restarts overwrite the same point rather than creating duplicate chunks.
- **`embedding`** runs with `concurrency: 2` (order-preserving concurrent chunk requests), forwards `dimensions: 1536` for truncatable embedding models, and protects upstream quotas with `rate_limit` + `circuit_breaker`.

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
        - type: json_to_arrow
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
          query: "SELECT *, concat(doc_id, '#', cast(chunk_index as string)) AS chunk_id FROM flow"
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

Swap the `output` block to target a Milvus collection whose primary key is `chunk_id` (`VARCHAR`) and vector field is `embedding` (`FLOAT_VECTOR(1536)`):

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

## Idempotent replay and sizing notes

- **Replay convergence**: because every chunk carries `chunk_id = concat(doc_id, '#', cast(chunk_index as string))`, replaying the same document after a retry or restart upserts the same point IDs in place. If you change `chunk_size` or `chunk_overlap`, bump a version prefix in `chunk_id` (e.g. `v2#doc-1#0`) and re-index cleanly.
- **Expansion sizing**: a single long document expands into `ceil((chars - overlap) / (chunk_size - overlap))` rows. Keep `max_chunks_per_row` bounded so pathological multi-megabyte payloads route to DLQ instead of exhausting memory or API budget.
- **Token budgeting**: `tokens_per_minute` settles from provider `usage.total_tokens` when returned, or falls back to client-side `ceil(chars / 4)` estimation; concurrent chunks can cause bounded transient overspend up to `concurrency × max_chunk_tokens`.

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
