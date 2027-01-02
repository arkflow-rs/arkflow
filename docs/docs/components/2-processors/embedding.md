---
components: [embedding]
description: ArkFlow documentation page.
---

# Embedding

The `embedding` processor batch-embeds a text column of the incoming batch through an OpenAI-compatible embeddings API and appends the vectors as a `FixedSizeList(Float32, dim)` column. Any endpoint that speaks the OpenAI `/embeddings` protocol works: OpenAI, Azure OpenAI (via `headers`), vLLM, Ollama, or TEI-compatible gateways.

It pairs with the [text_chunk processor](./text_chunk.md) and the [Qdrant output](../3-outputs/qdrant.md) (as well as [Milvus](../3-outputs/milvus.md) and [pgvector](../3-outputs/pgvector.md)) to form a streaming RAG / semantic-search ingestion pipeline.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `embedding` |
| api_base | string | yes | — | API base URL; the request path is `{api_base}/embeddings`. |
| model | string | yes | — | Embedding model name (e.g. `text-embedding-3-small`). |
| api_key | string | no | — | Sent as `Authorization: Bearer`. Supports [secret references](/docs/reference/configuration#secret-references). |
| field | string | yes | — | Input UTF-8 column to embed. Rows must be non-null. |
| target_field | string | no | `embedding` | Name of the appended vector column. |
| batch_size | integer | no | `32` | Maximum rows per HTTP request. |
| concurrency | integer | no | `1` | Maximum in-flight batch requests (`1..=64`). Default `1` keeps sequential chunk requests; `> 1` issues chunk requests concurrently and reassembles vectors strictly in input row order. |
| dimensions | integer | no | — | Optional positive integer sent as `dimensions` in the `/embeddings` request body (for Matryoshka / truncatable embedding models). Omitted from the request body when unset. |
| timeout_ms | integer | no | `30000` | HTTP request timeout. |
| retry_count | integer | no | `3` | Retries for transient failures (429/5xx/transport). `0` disables retrying. |
| headers | map | no | — | Extra HTTP headers (e.g. Azure's `api-key`). |
| rate_limit | object | no | — | Optional per-instance request-rate and client-side token-budget limiter (`requests_per_minute`, `tokens_per_minute`, `max_wait_ms`). |
| circuit_breaker | object | no | — | Optional per-instance circuit breaker (`failure_threshold`, `cooldown_ms`, `half_open_max_calls`). |

### Concurrency, dimensions, usage, and governance

- **Order-preserving concurrency**: with `concurrency: 1` (default), chunks execute sequentially per worker with at most `thread_num` HTTP requests in flight across the pipeline. With `concurrency > 1`, each pipeline worker may keep up to `concurrency` chunks in flight simultaneously (up to `pipeline.thread_num × concurrency` total in-flight requests across workers, all sharing the processor instance's `rate_limit` and `circuit_breaker`), and results are stitched back strictly by chunk index so output rows match input order.
- **Matryoshka dimensions**: when `dimensions` is set (e.g. `dimensions: 256` or `512`), the request body includes `"dimensions": <N>`; when omitted, the key is not sent. Ensure your target vector collection uses the matching dimension.
- **Rate limit, token budget, and circuit breaker**: `embedding` shares the same per-instance `rate_limit` (`requests_per_minute`, `tokens_per_minute`, `max_wait_ms`) and `circuit_breaker` (`failure_threshold`, `cooldown_ms`, `half_open_max_calls`) runtime as [`llm`](./llm.md). Response `usage.prompt_tokens` / `usage.total_tokens` are extracted when present; when `usage` is omitted, input tokens are estimated client-side as `ceil(chars / 4)` (Unicode scalar values). Concurrent pipeline workers and in-flight batch requests (each carrying up to `batch_size` chunks) share the token bucket and can cause transient overspend up to `thread_num × concurrency × max_request_tokens`; quotas are scoped per processor instance (not shared across streams).
- **Metrics**: every chunk call updates Prometheus AI series — Jobs export all 11 `arkflow_job_chain_ai_*` counters (`job`/`chain`, plus `node` on Hub export), while Streams export the 7 `arkflow_stream_ai_*` aggregate series (`requests_total`, `tokens_in_total`, `tokens_out_total`, `errors_total`, `mean_latency_us` gauge, `rate_limit_wait_us_total`, `circuit_rejected_total`; per-chain retries, rate-limit timeouts, circuit-open, and validation-failure counters are also exposed in Stream status under `metrics.kernel_chains`). See [Observability](/docs/operate/observability).

:::note
Requests to loopback endpoints (a local vLLM/Ollama instance, for example)
always bypass the system proxy.
:::

## Error semantics

Transient HTTP failures (429, 5xx, connection errors) are retried with
capped exponential backoff (`retry_count`, default 3); authentication and
other 4xx rejections fail immediately, and parse/validation failures are
not retried. Rate-limit wait timeouts and open circuit-breaker rejections
fail immediately without triggering `retry_count` (and deterministic 4xx /
parse errors never count toward the circuit breaker).

A failed API call after retries or governance rejection, or an inconsistent response (vector count or dimension mismatch, null input text), surfaces as a processing error: with `on_error` omitted, the failed batch flows to the stream's `error_output` when configured; with explicit `on_error: fail`, the operator fails directly without routing to `error_output`; with explicit `on_error: dlq` or `drop`, the kernel bisects the batch (re-invoking the processor on halves) to isolate failing rows (see [Dead Letter Queues](/docs/build/dead-letter-queues)). Set `retry_count: 0` when you need single-attempt behavior without API-spend multiplication.

## Example

```yaml validate=fragment wrap=processors
- type: "embedding"
  api_base: "https://api.openai.com/v1"
  model: "text-embedding-3-small"
  api_key: "${env:OPENAI_API_KEY:-}"
  field: "chunk"
  batch_size: 32
  concurrency: 2
  dimensions: 512
  rate_limit:
    requests_per_minute: 300
    tokens_per_minute: 200000
    max_wait_ms: 30000
  circuit_breaker:
    failure_threshold: 5
    cooldown_ms: 30000
    half_open_max_calls: 1
```

### Complete Pipeline Example

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-embedder
    input:
      type: kafka
      brokers:
        - broker1.example.com:9092
      topics:
        - documents
      consumer_group: arkflow-embedder
      start_from_latest: false
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: text_chunk
          field: text
          chunk_size: 800
          chunk_overlap: 80
        - type: embedding
          api_base: "https://api.openai.com/v1"
          model: "text-embedding-3-small"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "chunk"
          batch_size: 32
          concurrency: 2
    output:
      type: stdout
```

## Related pages

- [Text Chunk processor](./text_chunk.md)
- [LLM processor](./llm.md)
- [Recipe: incremental document indexing](/docs/build/recipes/incremental-doc-indexing)
- [Recipe: governed RAG Q&A](/docs/build/recipes/governed-rag-qa)
- [Observability](/docs/operate/observability)
