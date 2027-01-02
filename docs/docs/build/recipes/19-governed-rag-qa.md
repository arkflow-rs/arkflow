---
sidebar_position: 19
description: Build an online RAG Q&A pipeline protected by RPM/TPM rate limits, circuit breaking, DLQ degradation, and Prometheus AI observability metrics.
---

<TrackMark track="ai-rag" />

# Recipe: governed RAG Q&A with token budget and circuit breaker

**Goal.** Serve online retrieval-augmented Q&A over a stream of incoming questions (`embedding` → `vector_search` → `sql` → `llm`) while enforcing per-instance request-rate and token-budget bounds, tripping a circuit breaker on sustained upstream failures, degrading rejected rows cleanly to DLQ, and exporting AI token/latency metrics to Prometheus.

**Prerequisites.**

- Documents already indexed in Qdrant (follow [Recipe: incremental document indexing](./17-incremental-doc-indexing.md) or [Recipe: vector RAG pipeline](./13-vector-rag-pipeline.md)).
- OpenAI-compatible embeddings and chat completions endpoints.
- Optional: Prometheus scraping ArkFlow's `/metrics` endpoint (default observability listener `127.0.0.1:8081`).

## How governance protects an online RAG stream

- **Rate limiting (`rate_limit`)**: both `embedding` and `llm` enforce `requests_per_minute` (1 request token per HTTP attempt, including retries) and client-side approximate `tokens_per_minute` (settled from provider `usage.total_tokens` or `ceil(chars / 4)` fallback; negative balance waits until refilled to `>= 0`). Setting a tight `max_wait_ms` (e.g. `5000` on the interactive `llm` stage) guarantees interactive latency stays bounded — if quota is exhausted beyond `max_wait_ms`, the call fails immediately without burning `retry_count`.
- **Circuit breaking (`circuit_breaker`)**: after `failure_threshold: 5` consecutive logical calls exhaust their transient retries (429/5xx/transport/timeout), the breaker opens for `cooldown_ms: 30000`. While open, incoming questions fail fast with zero HTTP traffic and zero rate-limit wait until a half-open probe succeeds. Deterministic 4xx and parse errors never trip the breaker.
- **DLQ degradation (`on_error: dlq` + `error_output`)**: on `llm`, rate-limit timeouts, circuit-open rejections, and API errors isolate per row into `error_output` so downstream alerting, fallback answers, or replay workers can handle degraded questions cleanly.
- **Observability**: every logical call updates `arkflow_job_chain_ai_*` (Jobs) and `arkflow_stream_ai_*` (Streams) with fixed low-cardinality labels (`job`/`chain`, `stream_id`, and `node` on Hub export — never model names or prompts).

## Complete configuration

The full offline-validated config lives in
[`examples/recipe_19_governed_rag_qa.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_19_governed_rag_qa.yaml)
(registered as `recipe-19-governed-rag-qa`). Replace `input.type: memory` with `input.type: http` (see [HTTP ingestion](./4-http-ingestion.md)) when exposing an online question endpoint.

```yaml validate=full
logging:
  level: info

streams:
  - id: governed-rag-qa
    input:
      type: memory
      messages:
        - |
          {"question_id": "q-1", "text": "How does ArkFlow handle AI rate limits and circuit breaking?"}
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:EMBEDDING_API_KEY:-}"
          field: text
          batch_size: 16
          concurrency: 2
          rate_limit:
            requests_per_minute: 300
            tokens_per_minute: 200000
            max_wait_ms: 10000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
        - type: vector_search
          url: "http://localhost:6333"
          collection: doc_chunks
          vector_field: embedding
          top_k: 5
          target_field: matches
          concurrency: 4
        - type: sql
          query: "SELECT *, concat('Question: ', text, ' | Passages: ', matches) AS rag_prompt FROM flow"
        - type: llm
          api_base: "http://localhost:9997/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: rag_prompt
          target_field: answer
          system_prompt: "Answer the user's question using only the provided passages."
          concurrency: 4
          rate_limit:
            requests_per_minute: 120
            tokens_per_minute: 100000
            max_wait_ms: 5000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
          on_error: dlq
        - type: arrow_to_json
    output:
      type: stdout
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 50
```

## Monitoring AI cost, latency, and degradation

Scrape `GET /metrics` and query the exported AI series (see [Observability](/docs/operate/observability) for the full table):

```promql
# Token throughput per minute (input + output)
sum by (job, chain) (rate(arkflow_job_chain_ai_tokens_in_total[5m]))
sum by (job, chain) (rate(arkflow_job_chain_ai_tokens_out_total[5m]))

# Stream-level aggregate AI mean latency (µs) and rate-limit wait
arkflow_stream_ai_mean_latency_us
rate(arkflow_stream_ai_rate_limit_wait_us_total[5m])

# Alert on circuit-breaker trips, rejections, or rate-limit timeouts
increase(arkflow_job_chain_ai_circuit_open_total[5m]) > 0
increase(arkflow_job_chain_ai_circuit_rejected_total[5m]) > 0
increase(arkflow_job_chain_ai_rate_limit_timeouts_total[5m]) > 0
```

## Operational boundaries

- **Client-side approximation**: `tokens_per_minute` uses provider `usage` when present and falls back to `ceil(chars / 4)` otherwise; concurrent calls can cause bounded transient overspend (`<= concurrency × max_single_call_tokens`).
- **Per-instance scope**: `rate_limit` and `circuit_breaker` are scoped per processor instance (not shared across streams or nodes). Enforce organization-wide hard quotas at your provider gateway.
- **Retrieval processors**: `vector_search`, `milvus_search`, and `pgvector_search` retain their existing `concurrency` and `retry_count` settings and are not part of the AI governance layer in this release.

## Verify

1. Validate offline:
   ```bash
   ./target/release/arkflow --config examples/recipe_19_governed_rag_qa.yaml --validate
   ```
2. Send test questions and scrape `/metrics` to verify `arkflow_stream_ai_requests_total`, `arkflow_stream_ai_tokens_in_total`, `arkflow_stream_ai_tokens_out_total`, and `arkflow_stream_ai_mean_latency_us`.
3. Simulate upstream 503 outages or low `tokens_per_minute` to verify fast-fail degradation into `error_output` and increment of `_ai_circuit_open_total` / `_ai_circuit_rejected_total` / `_ai_rate_limit_timeouts_total`.

## Related pages

- [LLM processor](/docs/components/processors/llm)
- [Embedding processor](/docs/components/processors/embedding)
- [Recipe: incremental document indexing](./17-incremental-doc-indexing.md)
- [Observability](/docs/operate/observability)
- [Dead Letter Queues](/docs/build/dead-letter-queues)
