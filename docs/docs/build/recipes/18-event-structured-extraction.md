---
sidebar_position: 18
description: Extract schema-validated JSON from Kafka events with llm (output_schema + validation_retries), route with SQL, alert via webhook, and isolate failures to DLQ.
---

<TrackMark track="ai-rag" />

# Recipe: event structured extraction and semantic routing

**Goal.** Consume free-text operational or support events from Kafka, extract a strictly validated JSON structure (`{category, urgency, summary}`) with local JSON Schema validation and bounded correction retries, route high-urgency events with SQL to a webhook, and isolate unrecoverable rows to a dead-letter queue without stalling the stream.

**Prerequisites.**

- Kafka topic (`support.events`) with JSON events containing `event_id` and `text`.
- An OpenAI-compatible chat completions endpoint (`api_base` + `${env:OPENAI_API_KEY}`).
- An alerting webhook endpoint accepting JSON `POST` requests.

## How structured validation works

1. **Provider hint + local enforcement**: `response_format: { type: json_object }` is forwarded verbatim to the model API (`output_schema` is never auto-injected into the request body).
2. **Deterministic local validation**: `llm` compiles `output_schema` at build time via pure-Rust `jsonschema` and parses every completion strictly as standard JSON (Markdown fences or surrounding prose fail validation).
3. **Bounded correction retries**: on validation failure with `validation_retries: 2`, ArkFlow sends a follow-up turn containing the previous raw assistant response and a concise user correction prompt (up to 3 validation errors with JSON paths, bounded to 500 characters, without repeating the schema). Each correction attempt counts as a full logical call under `concurrency`, `rate_limit`, `circuit_breaker`, and metrics.
4. **Row-level DLQ isolation**: if a row still fails after `1 + validation_retries` attempts — or hits a rate-limit timeout or open circuit breaker — `on_error: dlq` routes only that row to `error_output` while all other events continue uninterrupted, up to the configured DLQ safety cap (`dlq.max_consecutive_errors: 100`; if 100 consecutive rows dead-letter, for example during a sustained outage while the circuit stays open, the DLQ breaker trips and fails the operator). (Omitting `on_error` fails the entire batch on the first unrecoverable row.)

## Complete configuration

The full offline-validated config lives in
[`examples/recipe_18_event_structured_extraction.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_18_event_structured_extraction.yaml)
(registered as `recipe-18-event-structured-extraction`).

```yaml validate=full
logging:
  level: info

streams:
  - id: event-structured-triage
    input:
      type: kafka
      brokers:
        - localhost:9092
      topics:
        - support.events
      consumer_group: arkflow-event-triage
      start_from_latest: false
      codec:
        type: json
        on_error: dlq
    pipeline:
      thread_num: 4
      processors:
        - type: llm
          api_base: "http://localhost:9997/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: text
          target_field: extracted
          system_prompt: >-
            Extract category (billing, outage, security, or other), integer urgency
            (1 to 5), and a concise one-sentence summary as a JSON object matching the
            schema. Return raw JSON only.
          response_format:
            type: json_object
          output_schema:
            type: object
            additionalProperties: false
            properties:
              category:
                type: string
                enum: [billing, outage, security, other]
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
          on_error: dlq
        - type: sql
          query: >-
            SELECT event_id,
                   json_get_str(extracted, 'category') AS category,
                   json_get_int(extracted, 'urgency') AS urgency,
                   json_get_str(extracted, 'summary') AS summary
            FROM flow
            WHERE json_get_str(extracted, 'category') IN ('outage', 'security')
               OR json_get_int(extracted, 'urgency') >= 4
        - type: arrow_to_json
    output:
      type: http
      url: "https://alerts.example.com/webhook"
      method: POST
      timeout_ms: 5000
      retry_count: 3
      headers:
        Content-Type: "application/json"
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
```

To route non-urgent events to a separate summary log instead of dropping them in the SQL `WHERE` filter, emit all rows with their extracted columns from SQL and fan out to a Kafka topic or `stdout` sink via downstream Job DAG edges.

## Cost and retry guidance

- Keep `validation_retries` small (typically `1` or `2`) and always pair `output_schema` with `response_format` so the first attempt succeeds most of the time.
- Because this config declares a Stream, monitor `arkflow_stream_ai_errors_total` on `/metrics` and inspect `metrics.kernel_chains.<chain>.ai_validation_failures_total` in the Stream status API (or deploy as a Job to scrape `arkflow_job_chain_ai_validation_failures_total` and `arkflow_job_chain_ai_errors_total` directly — Streams do not currently export a dedicated `arkflow_stream_ai_validation_failures_total` series). A spike in validation failures usually means the prompt or schema needs tightening.

## Verify

1. Validate offline:
   ```bash
   ./target/release/arkflow --config examples/recipe_18_event_structured_extraction.yaml --validate
   ```
2. Publish both an outage event (`urgency >= 4`) and a low-urgency billing question to `support.events`.
3. Confirm only the high-urgency / outage / security event hits the webhook, while malformed model outputs route cleanly to `error_output` as structured DLQ envelopes.

## Related pages

- [LLM processor](/docs/components/processors/llm)
- [SQL scalar functions (`json_get_str` / `json_get_int`)](/docs/sql/scalar_functions)
- [Dead Letter Queues](/docs/build/dead-letter-queues)
- [Observability](/docs/operate/observability)
