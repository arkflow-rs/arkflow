---
sidebar_position: 2
description: Move Kafka Connect pipelines to ArkFlow — connector mapping, config conversion, and verification.
---

# Migrating from Kafka Connect

A Connect pipeline moves records between systems with per-record transforms.
The same shape maps onto ArkFlow: the connector's source becomes an ArkFlow
input, the sink becomes an output, and Single Message Transforms (SMTs) become
processors. What you gain is state (windows, joins), SQL, and engine-wide
delivery semantics.

## Prerequisites

- Inventory every Connect connector: source/sink, topic(s), serialization
  (JSON/Avro/Protobuf + Schema Registry), and every SMT in the chain.
- Note the delivery behavior you rely on: Connect source connectors commit
  offsets their own way; ArkFlow gives you at-least-once with WAL/checkpoint
  options (see [delivery semantics](/docs/build/delivery-semantics)).

## Connector → component mapping

| Kafka Connect | ArkFlow component |
| --- | --- |
| `KafkaSourceConnector` / Kafka sink | [Kafka input](/docs/components/inputs/kafka) / [Kafka output](/docs/components/outputs/kafka) |
| JDBC source/sink | [SQL input](/docs/components/inputs/sql) / [SQL output](/docs/components/outputs/sql) (UPSERT) |
| Debezium source | Kafka input + [debezium_json codec](/docs/components/codecs/debezium) — see the [CDC recipe](/docs/build/recipes/cdc-debezium) |
| S3 / file sink | Use [Iceberg output](/docs/components/outputs/iceberg) to append to an existing Iceberg table on S3-compatible storage. There is no built-in sink for arbitrary S3 objects or local files; [file input](/docs/components/inputs/file) is read-only. |
| Elasticsearch sink | [HTTP output](/docs/components/outputs/http) against the ES REST API |
| HTTP source/sink | [HTTP input](/docs/components/inputs/http) / [HTTP output](/docs/components/outputs/http) |
| MongoDB sink | [MongoDB output](/docs/components/outputs/mongodb) |
| Redis sink | [Redis output](/docs/components/outputs/redis) |

A Connect connector with no direct counterpart is a signal to check the
[component catalog](/docs/components) or write a small plugin — not to force a
mapping.

## SMT → processor mapping

| SMT | ArkFlow processor |
| --- | --- |
| `LowerCaseFieldName` / rename | [SQL](/docs/components/processors/sql) (`SELECT a AS b, ...`) or [JSON](/docs/components/processors/json) |
| `InsertField` / `TimestampConverter` | [SQL](/docs/components/processors/sql) with expressions |
| `Filter` / `MatchesField` | [SQL](/docs/components/processors/sql) `WHERE` |
| `Flatten` | [SQL](/docs/components/processors/sql) (struct expansion) or [VRL](/docs/components/processors/vrl) |
| `Cast` | [SQL](/docs/components/processors/sql) `CAST` |
| Scripted / custom logic | [Python](/docs/components/processors/python) or [VRL](/docs/components/processors/vrl) |

## Serialization

- **JSON**: the `json` codec — usually the default; no extra config.
- **Avro/Protobuf with Schema Registry**: the
  [schema-registry codecs](/docs/components/codecs/schema-registry) decode by
  subject; see the registered `schema-registry` examples.
- **Debezium envelopes**: the `debezium_json` codec produces business columns
  plus `op`/`ts_ms` metadata — the
  [CDC recipe](/docs/build/recipes/cdc-debezium) shows the full config.

## Converted configuration

A Connect pipeline of `postgres → Debezium → Kafka topic orders → JDBC sink`
becomes two ArkFlow configs (or one Hub job): the CDC producer into Kafka (see
the Debezium recipe), and the consumer side:

```yaml validate=fragment wrap=input
input:
  type: kafka
  brokers: ["localhost:9092"]
  topics: ["shop.users"]
  consumer_group: arkflow-cdc
  start_from_latest: false
  codec:
    type: debezium_json
```

```yaml validate=fragment wrap=output
output:
  type: sql
  output_type:
    type: postgres
    uri: "postgres://user:${secret:PG_PASSWORD:-}@db:5432/app"
  table_name: users
  upsert: true
  upsert_keys: ["id"]
```

`upsert_keys` makes the sink idempotent — the at-least-once counterpart of
Connect's offset bookkeeping.

## Verification

1. Run both pipelines in parallel over a replay window; compare sink row
   counts and checksums for a few keys.
2. Kill the ArkFlow process mid-stream and verify recovery resumes without a
   gap at the sink (at-least-once duplicates are expected — confirm the UPSERT
   absorbs them).
3. Compare `error_output`/DLQ traffic with Connect's dead-letter queue behavior.

## Unsupported cases

State this explicitly in your migration plan:

- Connect connectors with their own transactional semantics do not map 1:1;
  ArkFlow's guarantee is at-least-once (plus transactional Kafka output).
- Incremental snapshotting like Debezium's incremental snapshots is not built
  in; snapshot tables via a SQL input batch and CDC after.
- Connect's distributed worker rebalancing has no counterpart; ArkFlow scales
  via consumer groups and job placement.

## Related pages

- [Comparison](/docs/about/comparison)
- [CDC recipe](/docs/build/recipes/cdc-debezium)
- [Replay and backfill](/docs/operate/replay-and-backfill)
- [Input delivery semantics](/docs/build/delivery-semantics)
