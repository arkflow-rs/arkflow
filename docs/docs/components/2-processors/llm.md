---
components: [llm]
description: ArkFlow documentation page.
---

# LLM

The `llm` processor sends each row of a text column to an OpenAI-compatible chat completions API and appends the completion as a Utf8 column. Use it for in-stream summarization, translation, rewriting, classification, or structured extraction. Any endpoint that speaks the OpenAI `/chat/completions` protocol works: OpenAI, Azure OpenAI (via `headers`), vLLM, or Ollama gateways.

It pairs naturally with [text_chunk](./text_chunk.md), [SQL](/docs/components/processors/sql) (prepare the prompt column first), and the [embedding processor](embedding.md) (embed what the model produced).

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `llm` |
| api_base | string | yes | — | API base URL; the request path is `{api_base}/chat/completions`. |
| model | string | yes | — | Chat model name (e.g. `gpt-4o-mini`). |
| field | string | conditional | — | Input UTF-8 column to send. Rows must be non-null. Required unless `prompt_template` references at least one column via `{{column_name}}`. |
| target_field | string | no | `response` | Name of the appended completion column. |
| system_prompt | string | no | — | System message prepended to each request. |
| prompt_template | string | no | — | User-message template supporting `{{value}}` (resolved to `field`) and `{{column_name}}` placeholders for any column in the batch. Non-string columns are formatted as text; NULLs render as empty string. When omitted the row text is the user message. |
| temperature | number | no | — | Sampling temperature; omitted from the request when unset. |
| max_tokens | integer | no | — | Completion token cap; omitted from the request when unset. |
| concurrency | integer | no | `4` | Maximum in-flight requests; results are always filled back in row order. |
| api_key | string | no | — | Sent as `Authorization: Bearer`. Supports [secret references](/docs/reference/configuration#secret-references). |
| timeout_ms | integer | no | `30000` | HTTP request timeout. |
| retry_count | integer | no | `3` | Retries for transient failures (429/5xx/transport). `0` disables retrying. |
| headers | map | no | — | Extra HTTP headers (e.g. Azure's `api-key`). |
| stream | boolean | no | `false` | Request SSE streaming and assemble the deltas into the row's final completion text. Useful behind providers or gateways that time out non-streaming long completions. The processor still emits one complete text per row. |
| tools | array | no | — | OpenAI [tools definition](https://platform.openai.com/docs/guides/function-calling) passed through verbatim for function calling. |
| tool_calls_column | string | no | — | When set, appends this column with the response's tool calls as JSON text (empty string when there are none). Streamed tool-call deltas are merged by index. |
| response_format | object | no | — | OpenAI [response_format](https://platform.openai.com/docs/guides/structured-outputs) specification passed through verbatim for structured output. |
| output_schema | object | no | — | JSON Schema object compiled at build time and validated locally against each row's completion text (strict JSON parsing, no Markdown fences). |
| validation_retries | integer | no | `0` | Maximum structured-output correction retries per row (`0..=5`). Values `> 0` require `output_schema`. |
| rate_limit | object | no | — | Optional per-instance request-rate and token-budget limiter (`requests_per_minute`, `tokens_per_minute`, `max_wait_ms`). |
| circuit_breaker | object | no | — | Optional per-instance circuit breaker (`failure_threshold`, `cooldown_ms`, `half_open_max_calls`). |

### Governance: `rate_limit` and `circuit_breaker`

Both blocks are optional and scoped to each processor instance (omitting both preserves existing behavior unchanged):

| Block / Field | Type | Domain / Default | Description |
|---------------|------|------------------|-------------|
| `rate_limit.requests_per_minute` | integer | `>= 1` (unset = unlimited) | Continuous token bucket (capacity = quota, refills at `rpm / 60` per second). Every HTTP attempt — including `retry_count` retries — acquires 1 request token before sending. |
| `rate_limit.tokens_per_minute` | integer | `>= 1` (unset = unlimited) | Client-side approximate token budget (capacity = quota, starts full, refills at `tpm / 60` per second). Deducted after each successful response from provider `usage.total_tokens`, or `ceil(chars / 4)` input + output estimation when `usage` is absent. Balance may go negative; subsequent calls wait until balance refills to `>= 0`. |
| `rate_limit.max_wait_ms` | integer | `0..=300000`, default `30000` | Upper bound on waiting for rate-limit or token-budget capacity per HTTP attempt (`0` fails immediately when capacity is unavailable; each `retry_count` retry acquires anew). Wait timeouts return `Error::Process` and never trigger `retry_count`. |
| `circuit_breaker.failure_threshold` | integer | `1..=100`, default `5` | Consecutive logical calls whose transient retries (429/5xx/transport/timeout) are exhausted before opening the circuit. Deterministic 4xx and parse/validation errors never count toward the breaker. |
| `circuit_breaker.cooldown_ms` | integer | `1000..=3600000`, default `30000` | Time spent failing fast (no HTTP, no rate-limit wait, no retries) before transitioning to half-open. |
| `circuit_breaker.half_open_max_calls` | integer | `1..=10`, default `1` | Probe calls allowed in half-open state; all must succeed to close and reset the failure counter, while any transient failure immediately re-opens and restarts cooldown. |

:::caution Client-side token budget approximation
Token budgeting is a client-side approximation, not a hard gateway quota:
- When a provider omits `usage`, ArkFlow estimates input and output tokens as `ceil(chars / 4)` (Unicode scalar values, no embedded tokenizer files).
- Concurrent pipeline workers (`pipeline.thread_num`) share the processor instance's rate limiter and token bucket; up to `thread_num × concurrency` calls can be in flight simultaneously, causing transient overspend of up to `thread_num × concurrency × max_single_call_tokens` before responses settle back into the bucket. Requests that time out after the provider already processed them may also be billed upstream without being settled locally.
- Quotas are per processor instance (not shared across streams or nodes); enforce hard organization-wide limits at your model gateway.
:::

### Structured output validation and correction retries

Pair `response_format` (passed through verbatim to the provider — `output_schema` is never auto-injected into the request body) with `output_schema` and `validation_retries`:

- When `output_schema` is configured, ArkFlow compiles the JSON Schema at build time (invalid schemas fail fast with a config error) and validates every row's final text — including assembled SSE output when `stream: true` — as strict JSON (Markdown code fences or surrounding prose are rejected).
- On validation failure with retries remaining, ArkFlow issues a new logical call appending the previous raw response as `assistant` and a `user` correction turn containing up to 3 validation errors (JSON path + message, bounded to 500 characters, without repeating the schema).
- Each correction call counts as a full logical call (concurrency slot, rate-limit/tokens, circuit breaker, `retry_count` for transient HTTP errors, and metrics). Keep `validation_retries` small (1–2) and pair with `response_format` to control token spend.
- If all `1 + validation_retries` attempts fail validation, the row fails: under `on_error: dlq|drop|error_column` only that row is marked in `__arkflow_row_error` while other rows succeed; without a row-isolation policy the batch fails with `Error::Process`.

### Observability metrics

Every logical call (including validation correction calls) updates low-cardinality Prometheus series (`job`/`chain` or `stream_id`, never model name or endpoint): Jobs export all 11 `arkflow_job_chain_ai_*` counters, while Streams export the 7 `arkflow_stream_ai_*` aggregate series (`requests_total`, `tokens_in_total`, `tokens_out_total`, `errors_total`, `mean_latency_us` gauge, `rate_limit_wait_us_total`, `circuit_rejected_total`; per-chain retries, rate-limit timeouts, circuit-open, and validation-failure counters are also exposed in Stream status under `metrics.kernel_chains`). See [Observability](/docs/operate/observability).

## Example

```yaml validate=fragment wrap=processors
- type: "llm"
  api_base: "https://api.openai.com/v1"
  model: "gpt-4o-mini"
  api_key: "${env:OPENAI_API_KEY:-}"
  field: "text"
  target_field: "extracted"
  system_prompt: "Extract category (billing|outage|other), urgency (1-5), and summary as JSON."
  response_format:
    type: json_object
  output_schema:
    type: object
    additionalProperties: false
    properties:
      category:
        type: string
        enum: [billing, outage, other]
      urgency:
        type: integer
        minimum: 1
        maximum: 5
      summary:
        type: string
    required: [category, urgency, summary]
  validation_retries: 2
  concurrency: 4
  rate_limit:
    requests_per_minute: 300
    tokens_per_minute: 150000
    max_wait_ms: 15000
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
  - id: support-tagger
    input:
      type: memory
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: llm
          api_base: "https://api.openai.com/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "text"
          system_prompt: "Classify the support ticket with a single word: billing, bug, or feature."
          target_field: "category"
          temperature: 0
    output:
      type: stdout
```

## Related pages

- [Recipe: event structured extraction & semantic routing](/docs/build/recipes/event-structured-extraction)
- [Recipe: governed RAG Q&A with token budget and circuit breaker](/docs/build/recipes/governed-rag-qa)
- [Observability](/docs/operate/observability)
- [Dead Letter Queues](/docs/build/dead-letter-queues)
