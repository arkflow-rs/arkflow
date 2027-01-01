---
components: [arrow_to_json, json_to_arrow]
description: ArkFlow documentation page.
---

# JSON

Two processors bridge JSON bytes and Apache Arrow columns: `json_to_arrow`
decodes JSON payloads into a columnar batch (schema inferred per batch), and
`arrow_to_json` serializes a batch back into JSON bytes. They are the glue
between byte-oriented sources (HTTP, Kafka, files) and column-oriented
processing (SQL, VRL, typed outputs).

## When to use it (and when not to)

Use `json_to_arrow` as the first processor after any source that delivers raw
JSON bytes — it is the entry ticket to the SQL processor and every typed
downstream. Use `arrow_to_json` as the last processor before a sink that
expects JSON lines.

Skip the pair when the source already delivers typed data: the `file` input
(json/csv/parquet) decodes through DataFusion and yields Arrow columns
directly — feeding it through `json_to_arrow` fails with `not found column`,
because there is no binary payload column to decode. That accidental
anti-pattern is common enough to name:

```yaml validate=foreign reason="anti-pattern illustration — the file input already yields Arrow columns; json_to_arrow finds no binary payload column and fails"
streams:
  - input:
      type: file
      input_type:
        type: json
        path: ./data/events.json
    pipeline:
      processors:
        - type: json_to_arrow   # ← fails: input is already columnar
        - type: sql
          query: "SELECT * FROM flow"
    output:
      type: stdout
```

## Configuration

Both types share the same configuration fields.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `json_to_arrow` \| `arrow_to_json` |
| value_field | string | no | engine default binary value field | Name of the binary column holding JSON data (used by `json_to_arrow`) |
| fields_to_include | array&lt;string&gt; | no | — | Restrict the output to the listed column names. When omitted, all fields are included |

```yaml validate=fragment wrap=processors
- type: "json_to_arrow"
  value_field: "data"
  fields_to_include:
    - "field1"
    - "field2"
```

```yaml validate=fragment wrap=processors
- type: "arrow_to_json"
  fields_to_include:
    - "field1"
    - "field2"
```

## Minimal runnable example

```bash
cat > config.yaml <<'EOF'
streams:
  - input:
      type: generate
      context: '{ "sensor": "temp_1", "value": 10 }'
      interval: 1s
      batch_size: 2
      count: 2
    pipeline:
      processors:
        - type: json_to_arrow
        - type: arrow_to_json
    output:
      type: stdout
      append_newline: true
EOF
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

```text title="stdout — real output"
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
```

`arrow_to_json` omits null-valued fields. For example, `{"id":1,"note":null}`
round-trips as `{"id":1}`; an explicit null and an absent field are not
distinguishable in the JSON output.

## The same data, four stages

One batch of four identical readings, tracked through the pair — the point
of interest is stage 2, where JSON types become Arrow types:

```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"sensor": "temp_1", "count": 10, "score": 21.5, "tags": [1,2], "meta": {"a": 1}}' \
  http://127.0.0.1:8080/data   # with an http source; or generate × 4
```

**Stage 1 — bytes arrive.** One JSON object per message; the batch carries
four copies of the same payload.

**Stage 2 — `json_to_arrow` infers the schema.** Types are inferred over the
whole batch — every column from every message, nulls don't pin a type. The
mapping, verified with `arrow_typeof` on the batch above:

```text
{"sensor_t":"Utf8","count_t":"Int64","score_t":"Float64","tags_t":"List(Int64)","meta_t":"Struct(\"a\": Int64)"}
```

| JSON | Arrow | Notes |
|-----------|------------|--------|
| null | Null | Type-neutral: a null does not pin the column type |
| boolean | Boolean | |
| number (integer) | Int64 | Values beyond `i64::MAX` become Float64 |
| number (float) | Float64 | |
| string | Utf8 | |
| array | `List(<element type>)` | Element type inferred from first non-null element; mixed int/float elements widen to `List(Float64)`; incompatible mixes coerce to Utf8 (JSON text) |
| object | `Struct(<fields>)` | Fields inferred recursively |

Ints and floats mixed **within one batch** widen the column to Float64 rather
than truncating fractional values. Float64 cannot represent every Int64
exactly, so large integers can lose precision. A field appearing in later
messages within the batch still becomes a column, null-filled for earlier
rows. Each batch is inferred independently, so types can vary across
batches.

**Stage 3 — SQL sees a table.** The batch is registered as `flow`; columns
are queryable, including the nested `List`/`Struct` shapes via DataFusion's
array functions.

**Stage 4 — `arrow_to_json` writes.** The batch serializes back to one JSON
object per row, fields in schema order, restricted by `fields_to_include`
when set.

## Production configuration

Here the Kafka input’s JSON codec already produces Arrow columns. Pass them
straight to SQL, then use `arrow_to_json` before the Kafka output:

```yaml validate=full
streams:
  - id: events-json-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [events.raw]
      consumer_group: arkflow-events
      codec:
        type: json
        on_error: dlq        # undecodable bytes → dead-letter rows
      security:
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "<source-user>"
          password: "<source-password>"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      processors:
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value IS NOT NULL"
          on_error: dlq
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      security: &sink_security
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "<sink-user>"
          password: "<sink-password>"
        tls:
          ca: /etc/arkflow/certs/sink-ca.crt
      topic:
        type: value
        value: events.clean
    error_output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      security: *sink_security
      topic:
        type: value
        value: events.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

Before deploying, replace the credential placeholders with environment or mounted-file references (for example, `${env:KAFKA_SINK_PASSWORD}`) and supply the CA for each cluster. The clean and dead-letter outputs share `sink_security` because they write to the same cluster.

The input codec’s `on_error: dlq` covers JSON decoding; the SQL processor’s
policy covers transformation. Use `json_to_arrow` only for a source that
still delivers JSON bytes, not after the JSON codec.

## Three field incidents (and their fixes)

**1. "My integer column came back Float64."**
One message in the batch carried `21.5` where the rest carry integers —
batch-wide inference widens the column to Float64. If exact Int64 values
are required, normalize the data at the producer before schema inference:
a later cast cannot recover integer precision lost during widening.

For example, if the business rule intentionally discards the fractional
part, send `{"value":21}` instead of `{"value":21.5}` and keep unavailable
readings as `{"value":null}`, not zero. Those two normalized records in one
batch infer an Int64 column with a null in the second row. If every record in a batch has
`{"value":null}`, that column is inferred as Null, not Int64. Neither
`json_to_arrow` nor the JSON codec lets you set a fixed type for it.

Avoid an unconditional VRL integer conversion as a general schema fix:
it can turn nulls into zero, and the VRL processor rejects decoded List
or Struct columns.

**2. `not found column` on a file-source stream.**
The `file` input already yields Arrow columns; `json_to_arrow` looks for a
binary payload column, finds none, and fails. Drop the processor — go
straight to SQL. (Same for parquet/csv sources.)

**3. A field that appears in some messages is NULL for others — or a query
fails on the missing column.**
If at least one row in a batch contains `my_field`, the other rows can have
NULL in that column. If **no row in the batch** contains it, the inferred
schema has no such column. `WHERE my_field IS NOT NULL` filters nulls in an
existing column; it cannot make a missing column available. If SQL needs
the field, supply it consistently before inference (for example, have the
producer include it in every record) or query only fields present in every
batch.

## Related

- [SQL processor](/docs/components/processors/sql) — what the columns enable.
- [JSON codec](/docs/components/codecs/json) — the same bridge at the input boundary.
