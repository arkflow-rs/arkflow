---
components: [output/http]
description: ArkFlow documentation page.
---

# HTTP

The HTTP output sends each message as an HTTP request to a configured URL. It supports custom headers, retry of transient failures (transport errors, `429`, `5xx`) with capped exponential backoff — other `4xx` responses fail on the first attempt — and Basic or Bearer authentication.

## When to use it (and when not to)

Use the HTTP output when the destination is an API you cannot change: an
internal service, a SaaS ingestion endpoint, an alerting webhook. It is the
push mirror of the [HTTP input](/docs/components/inputs/http).

Know the boundary: one message per request. A webhook endpoint that accepts
batches, or a firehose of tiny messages, pays one HTTP round trip per row —
Kafka or a database sink moves that volume at a fraction of the cost. The
anti-pattern:

```yaml validate=fragment wrap=output
output:
  type: http
  url: "http://api.internal/ingest-one-row"   # one round trip per row at
  method: POST                                # stream volume — put a batch
  timeout_ms: 5000                            # API or Kafka here instead
```

## Minimal runnable example

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/post/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 3
  headers:
    Content-Type: "application/json"
```

`netcat`/`ncat -l 8080` behind the URL shows the exact requests as they
leave — the fastest way to verify payload shape while building the flow.

## The same data, four stages

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Arrive | pipeline | An Arrow batch from the processors |
| 2. Encode | codec / body_field | Per row: payload bytes (codec encoding, or the column named by `body_field`) |
| 3. Request | output worker | One POST per row, in input order; headers applied; retries on transport errors, `429`, `5xx` with capped backoff (`100 × 2^(attempt-1)` ms) |
| 4. Confirm | response | `2xx` settles the row's slice of the batch ack; a final `4xx` (non-transient) fails the delivery after retries are exhausted |

Stage 4's asymmetry is the operational contract: transient failures are
absorbed by retries, deterministic rejections (`4xx`) surface loudly instead
of being silently absorbed.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | Fixed value `"http"` |
| url | string | yes | — | Destination URL. |
| method | string | no | `POST` | HTTP method: `GET`, `POST`, `PUT`, `DELETE`, `PATCH`. Defaults to `POST`. |
| timeout_ms | integer | yes | — | Request timeout in milliseconds. |
| retry_count | integer | no | `3` | Number of retry attempts on failure. Only transient failures (transport errors, `429`, `5xx`) are retried; other `4xx` responses fail immediately. |
| headers | `map<string, string>` | no | — | Custom HTTP headers. |
| body_field | string | no | — | Record field whose value is used as the request body. |
| auth | object | no | — | Authentication configuration (see below). |

### auth

`auth` is an externally tagged object: the key selects the variant (`Basic`
or `Bearer`) and its value carries the fields.

| Variant key | Fields | Required | Description |
|-------|------|----------|---------|-------------|
| `Basic` | username, password | yes | Basic authentication. |
| `Bearer` | token | yes | Bearer-token authentication. |

## Examples

### Basic HTTP Request

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/post/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 3
  headers:
    Content-Type: "application/json"
```

### With Basic Authentication

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 1
  auth:
    Basic:
      username: "user"
      password: "pass"
```

### With Bearer Token

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/api/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 1
  auth:
    Bearer:
      token: "your-token"
```

## Three HTTP-output incidents (and their fixes)

**1. The destination throttles; deliveries fail after bursts.**
`429` is retried with capped backoff, but a sustained rate above the
endpoint's budget exhausts retries. Slow the source or batch at the sink
side — the output has no client-side rate limiter by design; backpressure
from slow responses is what bounds it.

**2. One poison record fails the whole delivery after 3 retries.**
A `4xx` is deterministic — the endpoint will reject that payload every
time. Route it to the DLQ instead of retrying:

```diff
   output:
     type: http
     url: "https://api.example/ingest"
     timeout_ms: 5000
+    on_error: dlq
```

**3. `timeout_ms` missing — validation rejects the config.**
There is no default timeout; every HTTP output must name one. Pick it from
the endpoint's own SLA (a fast internal API wants hundreds of milliseconds,
a slow SaaS wants tens of seconds) — a timeout longer than the pipeline can
tolerate stalls becomes head-of-line backpressure on the whole stream.

## Notes

- `Content-Type: application/json` is added automatically when not set in `headers`.
- Retries use exponential backoff (`100 * 2^(attempt-1)` ms) and require the request body to be cloneable.
