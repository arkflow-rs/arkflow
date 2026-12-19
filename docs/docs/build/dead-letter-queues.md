---
title: Dead Letter Queues
description: The structured DLQ — operator-level on_error policies, the dead-letter envelope, payload truncation, and the consecutive-error circuit breaker.
---

<TrackMark track="cdc-warehouse" />

# Dead Letter Queues (DLQ)

A poison message should never take a healthy pipeline down with it — and it
should never disappear silently either. ArkFlow's structured DLQ gives every
operator an explicit error policy, routes failed records to the stream's
`error_output` in **one fixed envelope schema**, bounds what a single failure
can write, and trips a circuit breaker before a bad stream can empty itself
into the DLQ unnoticed.

## When you need it (and when you don't)

Any pipeline whose input is not schema-guaranteed needs this page: webhooks
(anyone can POST anything), JSON from other teams, compacted-topic
tombstones. The DLQ is what stands between "one malformed record" and "the
on-call wakes up".

Skip it only when the input cannot fail you — generate into stdout demos —
or when a *fatal* stream is the desired behavior (compliance pipelines that
must stop, not divert, on any anomaly). The anti-pattern is `on_error: drop`
as a quiet default: dropped records are invisible by design, so a producer
regression can eat data for days before anyone counts the gap:

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
      on_error: drop   # works, but nobody sees the loss — prefer dlq with
                       # an alert on arkflow_job_chain_dlq_routed_total
```

<ConceptScope concept="dlq" />

```yaml validate=fragment wrap=stream
error_output:
  type: kafka
  brokers: [localhost:9092]
  topic:
    type: value
    value: dead-letters
dlq:
  max_payload_bytes: 65536
  max_consecutive_errors: 100
  sink_retry_max_attempts: 30
  sink_retry_max_backoff_ms: 5000
```

## The `on_error` policy

Every processor, the input codec, and the output accept an `on_error` key:

| Value | Meaning |
|-------|---------|
| *(omitted)* | **Legacy behavior.** Processors route the failed batch to `error_output` when one is configured (otherwise fail); codecs and outputs fail. |
| `fail` | Fail the operator. Never routes to `error_output`, even when one is configured. |
| `dlq` | Route failed records to `error_output` as dead-letter envelope rows. |
| `drop` | Discard failed records (with a warning) and continue. Valid without `error_output`. |
| `error_column` | **Processors only.** Failed rows continue downstream with the reason in an `__error` column. Requires a processor that implements the row-error protocol. |

The input codec also accepts `skip` as an alias of `drop` (the legacy
plugin-level spelling). The codec policy is engine-level: it applies to
**every** codec, not just the ones that implement isolation themselves.

```yaml validate=full
streams:
  - id: on-error-example
    input:
      type: kafka
      brokers: [localhost:9092]
      topics: [orders]
      consumer_group: arkflow-on-error
    pipeline:
      processors:
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE amount > 5"
          on_error: dlq
    output:
      type: stdout
    error_output:
      type: stdout
```

The minimal contract is two keys: an `on_error: dlq` somewhere, and an
`error_output` for the envelope to land in. Validation rejects the first
without the second (`on_error: dlq` without `error_output` is a
configuration error), so the DLQ can never be configured into a black hole.

## The same record, four stages

One malformed row riding the DLQ path:

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Fail | processor | The batch fails (e.g. SQL: column missing); the good rows are not lost — the kernel bisects the batch, re-invoking on halves until failing rows are isolated |
| 2. Envelope | dlq stage | Each failing row is wrapped: payload + `__dlq_operator` (`processor:sql`), `__dlq_error_kind` (`transform_error`), message, timestamp |
| 3. Route | error edge | Envelope rows flow to `error_output` alongside the good rows' main delivery |
| 4. Settle | fan-out ack | The source cursor and WAL position advance only after **both** the main sink and the DLQ sink confirm — a record is never "delivered to neither" |

Stages 1 and 4 are the two halves most systems miss: bisection means one
poison row in a 10,000-row batch costs the good 9,999 nothing, and the
fan-out ack means the DLQ itself can never become the loss point.

## What gets routed

- **Codec failures.** Under `on_error: dlq`, a message that fails to decode is
  carried through the pipeline as a marker row and routed to `error_output`
  with its **raw bytes**; messages that decode keep flowing. One bad message
  never discards the good batch around it.
- **Processor failures.** A processor without row support is re-invoked on
  halves of the failing batch until the failing rows are isolated (good rows
  are never probed again individually). Processors that implement the
  row-error protocol — `llm` ships with it in V1 — report failing rows
  directly, so nothing is re-invoked at all.
- **Output failures.** Failures are classified by their error variant:
  outage-class errors (lost connection, authentication, the sink-write
  timeout) **stay fatal** under every policy — an outage must never be
  converted into dead letters, the remedy is restart and replay. Deterministic
  failures and rate limits, once the connector's own retries are exhausted,
  are dead-lettered (or dropped).

## The dead-letter envelope

In a stream where **any** operator declares `on_error: dlq`, every delivery
routed to `error_output` — including legacy-routed ones — is wrapped into one
row per failed record with this fixed schema:

| Column | Type | Content |
|--------|------|---------|
| `__dlq_job_id` | Utf8 | The stream/Job identifier. |
| `__dlq_operator` | Utf8 | `<kind>:<name or type>` — `codec:json`, `processor:llm-1`, `output:clickhouse`. |
| `__dlq_error_kind` | Utf8 | `parse_error`, `transform_error`, `sink_error`, or `timeout`. |
| `__dlq_error_msg` | Utf8 | The error text, truncated. |
| `__dlq_timestamp_ms` | Int64 | Wall-clock routing time. |
| `__dlq_payload` | Binary | Raw bytes at the codec stage; the failed row as a JSON object otherwise (`__meta_*` included). |
| `__dlq_truncated` | Boolean | Set when payload or message was cut. |

## Truncation

`dlq.max_payload_bytes` (default `65536`) bounds both `__dlq_payload` and
`__dlq_error_msg`, so an oversized poison pill cannot break the DLQ sink
itself. Raw payloads cut on a byte boundary; JSON payloads on a UTF-8
boundary.

## Delivery guarantees

When one delivery splits into a main part and a DLQ part, both parts share a
fan-out acknowledgement: **the source cursor and the WAL position advance only
after both the main sink and the DLQ sink confirm their writes.** A slow DLQ
sink backpressures the pipeline through the bounded error edge; a failing one
is retried with capped backoff before the job fails — and a delivery that
never reached the DLQ is never acknowledged. The retry budget is
configurable: `dlq.sink_retry_max_attempts` (default 30) bounds the attempts
and `dlq.sink_retry_max_backoff_ms` (default 5000) caps the exponential
backoff (100 ms doubling). Every retry taken increments
`arkflow_job_chain_dlq_sink_retries_total`.

**When the DLQ retries are exhausted, the job fails (fatal) and the loss
boundary depends on the source's acknowledgement semantics** — the DLQ is a
delivery aid, not a zero-loss guarantee:

- **Kafka and other acknowledgement-based sources:** the failed delivery is
  not acknowledged. Replay still requires the records to be retained and the
  source to restart at or before them. With explicit Kafka partition assignment,
  group offsets are not used: a restored checkpoint supplies the position for
  each included partition. With `start_from_latest: true`, a partition without
  a restored position starts at its current end, potentially skipping both the
  failed record and later arrivals. See [delivery semantics](/docs/build/delivery-semantics).
- **Sources with `NoopAck` (such as the one-shot `file` input):** there is no
  source offset to resume from. An unacknowledged batch retained in a durable
  WAL can replay. Without a WAL, an unchanged file can be reread from the start
  (with possible duplicates); if neither the input nor its WAL copy is available,
  the batch can be lost.

The error-sink chain increments `arkflow_job_chain_dlq_retry_exhausted_total`
when its write retries run out. This signals a failed delivery, not proof of
data loss.

## Circuit breaker

`dlq.max_consecutive_errors` (unset by default — the breaker is off) bounds
silent diversion. The streak folds in row order per delivery: any
successfully processed record resets it, each disposed record — routed,
dropped, or legacy-routed — extends it, and interleaved failures never build
a streak. When a delivery would cross the threshold, **nothing from that
delivery is routed or dropped**: the operator fails (the `fail` behavior), an
error-level log names the operator and threshold, and the
`circuit_breaker_trips` counter increments.

## Metrics

Each chain exports `arkflow_job_chain_dlq_routed_total`,
`arkflow_job_chain_dlq_dropped_total`,
`arkflow_job_chain_dlq_sink_retries_total` (write retries actually taken,
bounded by the configured budget),
`arkflow_job_chain_dlq_retry_exhausted_total` (retries that ran out of
attempts; the job fails, and replay depends on the source or WAL) and
`arkflow_job_chain_circuit_breaker_trips_total`, labeled by Job and chain
only. See [Observability](/docs/operate/observability).

## Three DLQ incidents (and their fixes)

**1. The DLQ sink is down and now the whole stream stalls.**
The DLQ is on the ack path by design — a dead-letter record that cannot be
written is not yet disposed of. A failing DLQ sink is retried with capped
backoff (default 30 attempts, `dlq.sink_retry_max_attempts`) before the job
fails. That is the correct behavior (the alternative is silent loss); fix the
sink, or route the envelope somewhere that stays up.

**2. `circuit_breaker_trips` fired and the stream failed with no obvious
poison message.**
The breaker counts **consecutive** disposed records (routed or dropped);
any successful record resets it, interleaved failures never build a streak.
A trip means an unbroken run of `max_consecutive_errors` bad records —
typically a producer regression, not a one-off. The error log names the
operator; the envelope rows already in the DLQ show what changed.

**3. Envelope payloads are truncated and the team assumes data corruption.**
`dlq.max_payload_bytes` (default 65536) bounds both `__dlq_payload` and
`__dlq_error_msg`, with `__dlq_truncated: true` marking the cut — the bound
exists so an oversized poison pill cannot break the DLQ sink itself. Raise
it if full payloads matter, and alert on `__dlq_truncated` instead of
treating truncation as corruption.

## Validation

`--validate` rejects: `on_error: dlq` without `error_output`, a `dlq` block
without `error_output`, a policy other than `fail` on `error_output` itself
or on an output-side codec, `max_payload_bytes: 0`,
`max_consecutive_errors: 0`, `sink_retry_max_attempts: 0`,
`sink_retry_max_backoff_ms: 0`, and `error_column` on a processor that does
not implement the row-error protocol.

## Payload serialization

The envelope payload carries the failed row as one JSON object. Columns whose
Arrow type arrow-json cannot encode (exotic types such as `Duration` or
`Interval` on older Arrow versions) degrade to their Arrow display string, and
a null cell keeps its column name as JSON `null` — a failure in one row's
serialization never tears down the envelope or the stream.

## Rollback

Older binaries parse the new keys as unknown and ignore them. Before rolling
back, remove `on_error` and `dlq` from the configuration.
