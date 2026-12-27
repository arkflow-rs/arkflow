---
sidebar_position: 2
description: Ingest database change events with Debezium, JSON or Schema Registry encoded.
---

<TrackMark track="cdc-warehouse" />

# How to: ingest CDC with Debezium

Stream row-level changes from your database into ArkFlow using
[Debezium](https://debezium.io/): Debezium writes change events to Kafka,
and ArkFlow decodes each envelope into a columnar batch you can query with
SQL.

**Prerequisites**

- A Debezium Kafka Connect connector publishing to a topic such as
  `shop.users` (see the [Debezium connector docs](https://debezium.io/documentation/))
- Kafka reachable at `localhost:9092`
- Optionally, a Confluent Schema Registry at `localhost:8081` (Protobuf
  messages only)

## JSON-encoded envelopes

The pipeline is a Kafka input with the `debezium_json` **input codec**, so
envelopes are decoded before the pipeline runs. A complete, CI-validated
configuration ships as
[`examples/cdc_debezium.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/cdc_debezium.yaml):

```yaml validate=full
streams:
  - input:
      type: kafka
      brokers:
        - localhost:9092
      topics:
        - shop.users
      consumer_group: arkflow-cdc
      start_from_latest: true
      codec:
        type: debezium_json

    pipeline:
      thread_num: 4
      processors:
        - type: sql
          query: |
            SELECT op, id, name, source_db, source_table, ts_ms FROM flow

    output:
      type: stdout
      codec:
        type: json
```

The decoded batch contains the business columns (from `after`, or `before`
on deletes) plus `op`, `ts_ms`, `source_db`, `source_table`, `before`, and
`source`.
The SQL projection produces columns rather than a raw `__value__` payload;
configure the JSON output codec to print one JSON object per row.

## Protobuf envelopes via Schema Registry

When Debezium is configured with the Confluent Protobuf converter, use the
`schema_registry` codec instead — validated as
`examples/howto_cdc_schema_registry.yaml`:

```yaml validate=fragment wrap=codec
      codec:
        type: schema_registry
        registry_url: "http://localhost:8081"
        message_type: "shop.Users"
```

## Run and verify

```bash
./target/release/arkflow --config cdc.yaml
```

With the JSON pipeline shown above saved as `cdc.yaml`, updating a row prints
`"op":"u"` with its new values. Deleting the row prints `"op":"d"` with its last
values from `before`.

If you run `examples/cdc_debezium.yaml` instead, its SQL filter
`WHERE op IN ('c', 'u')` prints only creates and updates. To see deletes too,
add `'d'` to that list or use the unfiltered query above.

## Delivery semantics

The CDC offset is the Kafka input's ack-gated offset — **at-least-once**.
After a crash an event may be replayed, so keep downstream idempotent (for
example, UPSERT keyed on the primary key). See
[delivery semantics](../delivery-semantics.md).
