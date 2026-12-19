---
components: [output/kafka]
description: ArkFlow documentation page.
---

# Kafka

The Kafka output produces messages to an Apache Kafka topic using librdkafka. It supports key-based partitioning, compression, configurable acknowledgments, and optional exactly-once transactional production.

## When to use it (and when not to)

The Kafka output is the paired answer to the Kafka input: processed data
lands back on the bus for downstream consumers, with key-based partitioning
preserving per-key order and — with `exactly_once` — producer transactions
closing the duplicate window. Use it when downstream systems already speak
Kafka; use the [SQL output](/docs/components/outputs/sql) when the
destination is a database, and [HTTP](/docs/components/outputs/http) when it
is a webhook-style API.

One boundary to know before designing keys: a `key` expression must yield a
**non-null string for every row** — a NULL key on any row fails the batch.
Deterministic keys (`COALESCE(expr, 'fallback')`) are the pattern; the
anti-pattern is keying on a field that is only sometimes present.

## Minimal runnable example

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "my-topic"
  key:
    type: "value"
    value: "my-key"
  compression: "snappy"
```

Consume the topic from another terminal (`kafka-console-consumer.sh`) while
the stream runs and watch the processed rows arrive.

## The same data, four stages

Paid orders flowing to a per-region topic:

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Arrive | pipeline | An Arrow batch: `order_id`, `region`, `amount` |
| 2. Encode | codec / `value_field` | Each row becomes its message payload (default: codec encoding of the batch) |
| 3. Route | `topic` / `key` expressions | Per row: topic from `region`, key from `order_id` — partitioning derives from the key |
| 4. Produce | librdkafka | Messages sent; broker acks per `acks` (default `all` semantics via librdkafka when unset); with `exactly_once`, inside a producer transaction |

Stage 4 is where the delivery knobs live: `acks` trades latency against
durability, and the transactional mode is what makes a crash between produce
and upstream ack invisible downstream.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | Fixed value `"kafka"` |
| brokers | `array<string>` | yes | — | List of Kafka broker addresses. |
| topic | object | yes | — | Destination topic (expression; see below). |
| key | object | no | — | Message key for partitioning (expression; see below). |
| client_id | string | no | — | Client identifier. |
| compression | string | no | — | One of `none`, `gzip`, `snappy`, `lz4`. |
| acks | string | no | — | Acknowledgment level: `0`, `1`, or `all`. |
| value_field | string | no | — | Binary or string column whose per-row value becomes that message's payload (a null value or a missing column is an error). When unset, the codec encoding of the batch applies. |
| exactly_once | boolean | no | `false` | Enable exactly-once transactional production (L2). |
| transactional_id | string | no | — | Stable transactional id; required when `exactly_once` is `true`. |
| offset_commit_group | string | no | — | L3 exactly-once: consumer group of a paired same-process Kafka input (with `transactional_offsets: true`) whose source offsets commit inside this output's producer transactions. Requires `exactly_once`. |
| security | object | no | — | SASL authentication and TLS settings; omit entirely for plaintext. See [Security](#security). |

### Security

The `security` block is identical for the Kafka input and output. The effective protocol is the explicitly declared `protocol`, or — when omitted — inferred from which sub-blocks are present: both `sasl`+`tls` → `sasl_ssl`, only `sasl` → `sasl_plaintext`, only `tls` → `ssl`, neither → `plaintext`.

| Field | Type | Description |
|-------|------|-------------|
| protocol | string | `plaintext` \| `ssl` \| `sasl_plaintext` \| `sasl_ssl`. Explicit declaration wins over inference; contradicting it with a provided sub-block is a configuration error. |
| sasl.mechanism | string | `plain` \| `scram-sha-256` \| `scram-sha-512` |
| sasl.username / sasl.password | string | Credentials; required and non-empty for `plain`/`scram-*` mechanisms |
| tls.ca | string | CA certificate verifying the broker: a file path **or inline PEM text** (auto-detected via the `-----BEGIN` marker) |
| tls.cert / tls.key | string | Client certificate and private key for mTLS: file path or inline PEM |
| tls.key_password | string | Password protecting the client private key |
| tls.insecure_skip_verify | boolean | `true` disables broker certificate verification — development/testing only |

:::warning
When written literally, `sasl.username`, `sasl.password`, and `tls.*` values
are stored as plain text in the configuration. Prefer
[secret references](../../reference/configuration.md#secret-references)
(`${env:KAFKA_PASSWORD}`, `${file:...}`) so credentials stay out of the
config file; guard the configuration file and any control-plane storage
accordingly.
:::

Inconsistent blocks fail fast at configuration validation time (before any stream starts): a `sasl_*` protocol without a `sasl` block, missing SCRAM credentials, or an explicit `plaintext` protocol alongside a `sasl`/`tls` block are all rejected.

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "broker1.example.com:9094"
  topic:
    type: "value"
    value: "events-out"
  security:
    protocol: sasl_ssl
    sasl:
      mechanism: scram-sha-512
      username: arkflow
      password: change-me
    tls:
      ca: /etc/arkflow/certs/ca.crt
      cert: /etc/arkflow/certs/client.crt
      key: /etc/arkflow/certs/client.key
```

### Expression objects

`topic` and `key` are `Expr<String>` objects with one of these shapes:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| type | string | yes | `value` (static) or `expr` (SQL expression). |
| value | string | yes (`value`) | Static string value. |
| expr | string | yes (`expr`) | SQL expression evaluated per message. |

An expression must yield a non-null string for every row: a NULL result for any row fails the batch with the expression and the row named (wrap it in `COALESCE(expr, 'fallback')` or filter such rows upstream).

## Examples

### Static topic and key

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "my-topic"
  key:
    type: "value"
    value: "my-key"
  client_id: "my-client"
  compression: "snappy"
  acks: "1"
```

### Dynamic topic via SQL expression

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "expr"
    expr: "concat('1','x')"
  acks: "all"
  value_field: "message"
```

### Exactly-once production

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "events"
  exactly_once: true
  transactional_id: "arkflow-events-tx"
  acks: "all"
```

### Exactly-once with in-transaction source-offset commit (L3)

Pair `offset_commit_group` with a same-process Kafka input that declares
`transactional_offsets: true` on the same consumer group (see the
[Kafka input](../0-inputs/kafka.md)):

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "orders-copy"
  exactly_once: true
  transactional_id: "arkflow-orders-copy-0"
  offset_commit_group: "orders-copy-group"
  acks: "all"
```

## Three Kafka-output incidents (and their fixes)

**1. Batches fail with "expression ... NULL result" under load.**
The `key` (or `topic`) expression evaluated to NULL for one row — every row
must produce a non-null string. Wrap the expression:

```diff
   key:
     type: expr
-    expr: customer_id
+    expr: "COALESCE(customer_id, 'unknown')"
```

**2. After a redeploy, consumers see re-sent messages despite
`exactly_once`.**
The transactional identity broke: `transactional_id` must be **stable across
redeploys** of the same logical producer — a new id makes the broker treat
the producer as a different one, and previously prepared (uncommitted)
transactions from the old id stall detection. Pin the id per job, not per
host.

**3. Sink throughput is a fraction of the source rate.**
The output exposes no producer-side batching knobs by design — the lever it
does expose is `compression` (`none`/`gzip`/`snappy`/`lz4`). Uncompressed
small messages cost the most broker bandwidth; enable `snappy` (or `lz4`)
and compare against the source rate before adding brokers.

## Notes

- When `exactly_once: true`, `transactional_id` must be a non-empty value that is stable across restarts so the broker can fence stale producer epochs (zombie fencing). The builder rejects the configuration otherwise.
- With exactly-once enabled, each acknowledged message batch is produced inside one Kafka transaction (begin → send → commit). On failure the transaction is aborted and the batch is replayed.
- With `offset_commit_group`, source offsets derived from the batches' `__meta_partition`/`__meta_offset` columns are committed inside the same transaction (`send_offsets_to_transaction`), closing the residual commit-then-crash duplicate window. Per partition the commit is **clamped to the paired input's contiguous acknowledged frontier** (`min(batch max offset + 1, frontier next)`, never below what this producer already sent), so records still settling in other branches of the graph can never be transactionally skipped — any crash replays at least the unsettled part, and the bound is at-least-once with at most one batch of tail duplication (the commit lags the writes by one batch). The pairing is process-internal and validated at startup: a `transactional_offsets` input whose group no output claims fails startup with a configuration error, and the named group must have a live same-process Kafka input with `transactional_offsets: true` (otherwise the write fails). A multi-topic input cannot pair (the builder rejects it); a metadata-free batch — one whose `__meta_partition`/`__meta_offset` columns were dropped by a rebuilding processor — simply contributes no offsets: the writes proceed, but those records sit outside the L3 guarantee and can be replayed (duplicated) after a restart because the transactional input no longer commits offsets itself. A row that carries position metadata for a different source topic (a fan-in graph merging a second Kafka input into the same batch) fails the whole `write_batch` with an explicit data error: folding foreign-topic offsets into the group's topic would transactionally skip records the group never consumed.
- See [Exactly-once processing](../../build/exactly-once.md) for the end-to-end delivery-semantics contract.
