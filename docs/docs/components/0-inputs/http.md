---
components: [input/http]
sidebar_label: HTTP
---

# HTTP

The HTTP input runs an Axum HTTP server and accepts POST requests at
`address`+`path`. Each request body becomes one message in the stream — the
webhook door for anything that can POST JSON. Optional CORS and Basic/Bearer
authentication are supported.

## When to use it (and when not to)

Use the HTTP input when producers push: SaaS webhooks, internal services,
scripts. No client library, no broker, `curl` is the whole SDK — which is
also why it is the quickest source to end-to-end-test a pipeline with.

Know its two boundaries. **Boundary one — push, not pull.** If the upstream
cannot reach your network (NAT, firewalls), use a broker-based input and let
the engine pull. **Boundary two — one request, one message.** There is no
request coalescing: a burst of webhooks is a burst of single-message
batches, and per-batch SQL sees them one at a time. The anti-pattern is
treating the HTTP input as a bulk file-transfer endpoint — large batches
belong to Kafka or the `file` input:

```yaml validate=foreign reason="anti-pattern illustration — using the push-based HTTP input as a bulk loader"
input:
  type: http
  address: "0.0.0.0:8080"
  path: "/bulk-load"     # one POST per row × 1M rows = one process hammering
                         # itself; bulk data belongs to the file input or Kafka
```

Bind failures surface synchronously: if the listen address cannot be bound
(the port is already in use), `connect` fails with an explicit error instead
of starting silently; if the listener stops at runtime, reads report a
disconnection so the engine can re-bind. As a channel-based input it follows
the engine's cancellation-safety contract: dropping a pending read never
loses an already-decoded message (see
[Input Delivery Semantics](../../build/delivery-semantics.md#cancellation-safety)).

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | Constant value `"http"` |
| address | string | yes | — | Listen address, e.g. `0.0.0.0:8080` |
| path | string | yes | — | URL path that receives messages, e.g. `/data` |
| cors_enabled | boolean | no | `false` | Whether to enable CORS |
| auth | object | no | — | Authentication configuration, see table below |

### auth

`auth` is a tagged enum (distinguished by the `type` field) with two mutually
exclusive forms:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| type | string | yes | `"basic"` or `"bearer"` |
| username | string | yes (basic) | Basic auth username |
| password | string | yes (basic) | Basic auth password |
| token | string | yes (bearer) | Bearer token |

## Minimal runnable example

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  cors_enabled: true
```

```bash
./target/release/arkflow --config http-demo.yaml &
curl -X POST -H 'Content-Type: application/json' \
  -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
```

With auth variants:

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  auth:
    type: "bearer"
    token: "your-token"
```

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  auth:
    type: "basic"
    username: "user"
    password: "pass"
```

## The same data, four stages

The quickstart's four POSTs, seen from the input's side:

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Accept | Axum handler | `POST /data` with `Content-Type: application/json`; wrong media type → rejected **before** the handler (`Expected request with Content-Type: application/json`); unparseable body → rejected at the door (4xx) — malformed JSON never becomes a stream message |
| 2. Decode | body → message | Parsed JSON is re-serialized to bytes and handed to the stream as one binary payload |
| 3. Transform | pipeline | `json_to_arrow` → SQL as usual (the payload is bytes here, so the decode processor is needed) |
| 4. Respond | handler → client | `200 OK` once the message is queued into the engine — HTTP-level success, delivery guarantee handled by the pipeline's ack chain downstream |

Stage 1's door behavior is a feature: poison payloads are rejected at the
HTTP layer with a status code the sender can see, instead of entering the
stream and needing DLQ routing. DLQ on this input covers failures *after*
acceptance (processor transforms, sink writes).

## Production configuration

Webhook collection with auth, durability, and a dead-letter net — the
[Case: durable webhook](/docs/build/recipes/case-webhook-durable) recipe is
the full walkthrough:

```yaml validate=full
streams:
  - id: webhook-prod
    input:
      type: http
      address: "0.0.0.0:8080"
      path: "/webhook"
      auth:
        type: bearer
        token: "${env:WEBHOOK_TOKEN}"
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: "SELECT * FROM flow"
    output:
      type: kafka
      brokers: [broker1.example.com:9094]
      topic:
        type: value
        value: webhooks.raw
    error_output:
      type: kafka
      brokers: [broker1.example.com:9094]
      topic:
        type: value
        value: webhooks.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

Webhooks are the canonical non-replayable source: the sender will not
re-send on your crash, so the WAL is what makes ingestion crash-safe. TLS
termination happens at your ingress (load balancer / reverse proxy); the
input itself listens plain inside the trust boundary.

## Three HTTP-input incidents (and their fixes)

**1. `port is already in use` at startup.**
Another process holds the address — bind failure is synchronous and fatal,
by design (a half-started listener would silently drop webhooks).

```bash
lsof -i :8080   # find the holder; stop it or move address to :8081
```

**2. Sender reports `415`/`Expected request with Content-Type:
application/json`.**
The media type is enforced before the handler; `curl -d` without a header
sends `application/x-www-form-urlencoded`. The sender must declare
`Content-Type: application/json` — the message never entered the stream, so
nothing needs cleaning up.

**3. CORS preflight `OPTIONS` fails from a browser client.**
CORS is off by default; browsers preflight cross-origin POSTs and the input
rejects the preflight. Enable it:

```diff
   input:
     type: http
     address: "0.0.0.0:8080"
     path: "/data"
+    cors_enabled: true
```

## Related

- [HTTP output](/docs/components/outputs/http) — the pull-to-push mirror.
- [Delivery semantics](/docs/build/delivery-semantics) — what the ack chain owes a webhook sender.
