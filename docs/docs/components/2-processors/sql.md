---
components: [processor/sql]
description: ArkFlow documentation page.
---

# SQL

The SQL processor runs a DataFusion query against each incoming batch. The
batch is registered as a temporary table (`flow` by default), so filtering,
projection, joins against small dimension tables, and whole-batch aggregation
are all one `query` string away.

## When to use it (and when not to)

SQL is the highest-leverage processor in the catalog: filter, project, join,
aggregate — declarative, cached, and columnar all the way down. Reach for it
whenever the transform can be described as a query over the current batch.

Know the two boundaries. **Boundary one — batch scope.** Each query sees one
batch, nothing more: `GROUP BY` aggregates within the batch, not across the
stream. The anti-pattern:

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
    - type: sql
      query: "SELECT count(*) AS running_total FROM flow"
      # NOT a running total — one count per batch, reset every batch.
      # Streaming accumulation needs a Job window/aggregate operator.
```

**Boundary two — plan stability.** The analyzed/optimized plan is cached per
schema, which is why the next section's rules about `now()` matter.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `sql` |
| query | string | yes | — | SQL query executed against the incoming batch |
| table_name | string | no | `flow` | Table name referencing the incoming batch inside the query |
| temporary_list | array&lt;object&gt; | no | — | Additional temporary data sources referenceable in the query |
| pool_size | integer | no | `4` | Number of pooled DataFusion session contexts (the historical hard-coded value; raising it lets more batches query concurrently) |
| memory_limit_bytes | integer | no | unlimited | DataFusion memory pool cap **per pooled context** (combined pool reservations are bounded by `pool_size` × this limit, not total process memory). Memory-reserving operators — the buffered side of a CROSS JOIN, hash joins, hash aggregates, sorts — fail with a structured resources-exhausted error when a reservation exceeds the limit |
| query_timeout_ms | integer | no | no timeout | Per-batch query deadline; an over-deadline query is cancelled and surfaces as a processing error instead of parking the worker |

### Resource-bound examples

```yaml validate=fragment wrap=processors
- type: "sql"
  query: "SELECT a.id, d.name FROM flow a JOIN dim d ON a.id = d.id"
  pool_size: 8
  memory_limit_bytes: 536870912   # 512 MiB per pooled context
  query_timeout_ms: 5000
```

:::note
The memory cap covers DataFusion's pool-reserving operators. Enormous query
**outputs** are streamed and collected by the processor outside the pool —
bound batch sizes at the source, and size `memory_limit_bytes` for the
scratch space of joins/aggregations/sorts, not for the result. A CROSS JOIN
whose buffered side exceeds the cap fails with a structured error. Even if the buffered
side fits, a large result can still exhaust process memory. Bound join cardinality as
well as the input batch size.
:::

### `temporary_list` item

Each entry registers one external source as a named table.

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| name | string | yes | — | Name of the temporary source registered with the engine |
| table_name | string | yes | — | Table name for this source inside the SQL query |
| key | object | yes | — | Key used to look up data in the temporary source |

### `key`

Tagged union (`type` selects the variant):

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `expr` \| `value` |
| expr | string | no | — | Expression evaluated per row against the batch (`type: expr`) |
| value | string | no | — | Static string value (`type: value`) |

## Minimal runnable example

```yaml validate=fragment wrap=processors
- type: "sql"
  query: "SELECT id, name, age FROM flow WHERE age > 18"
  table_name: "flow"
```

Wrapped into a stream (generate source so it runs offline):

```yaml validate=full
streams:
  - id: sql-demo
    input:
      type: generate
      context: '{ "id": 1, "name": "chen", "age": 21 }'
      interval: 1s
      batch_size: 2
      count: 2
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT id, name, age FROM flow WHERE age > 18"
        - type: arrow_to_json
    output:
      type: stdout
      append_newline: true
```

```bash
./target/release/arkflow --config sql-demo.yaml --validate && \
./target/release/arkflow --config sql-demo.yaml
```

```text title="stdout — real output"
{"id":1,"name":"chen","age":21}
{"id":1,"name":"chen","age":21}
```

## The same data, four stages

Four sensor readings through one SQL filter+projection (HTTP source, one
reading per request):

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Ingest | `http` | Four JSON strings, one batch per POST |
| 2. Decode | `json_to_arrow` | `sensor` (Utf8), `value` (Float64), `timestamp` (Int64) |
| 3. Transform | `sql` | `SELECT sensor, value FROM flow WHERE value >= 20 ORDER BY value` — the 19.8 row drops; ordering applied within the batch |
| 4. Deliver | `arrow_to_json` → `stdout` | Sorted, projected rows |

```text title="stdout — real output"
{"sensor":"temp_1","value":21.5}
{"sensor":"temp_2","value":23.1}
{"sensor":"temp_2","value":24.6}
```

Aggregation works the same way per batch — the
[tumbling window](/docs/components/buffers/tumbling_window) page shows the
identical dataset aggregated per fired window.

## Production configuration

SQL in a production stream: decode, query with an explicit projection (never
`SELECT *` — metadata columns travel with it), dead-letter policy, TLS at the
broker, WAL for the crash window:

```yaml validate=full
streams:
  - id: orders-sql-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [orders]
      consumer_group: arkflow-orders
      security:
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "arkflow"
          password: "change-me"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
          on_error: dlq
        - type: arrow_to_json
    output:
      type: sql
      output_type:
        type: mysql
        uri: "mysql://orders@db.example:3306/arkflow?ssl-mode=VERIFY_IDENTITY"
      table_name: orders
    error_output:
      type: kafka
      brokers: [dlq-broker.example.com:9094]
      topic:
        type: value
        value: orders-dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

Performance properties worth knowing before tuning: the statement is fixed
per processor, so its analyzed/optimized plans are cached per worker context
and reused while the batch schema is unchanged; queries containing `now()`,
`current_date`, `current_time`, or `current_timestamp` skip optimized-plan
caching and re-optimize per batch, so each batch observes the time it is
processed. Queries run on a small pool of DataFusion `SessionContext`s
(four), so concurrent pipeline workers execute in parallel; a worker waits up
to 10 seconds for a free context before failing.

## Three SQL incidents (and their fixes)

**1. `Invalid column reference` (or `not found column`) on the first batch.**
The query named a column the batch does not have — usually raw JSON bytes
that never met `json_to_arrow`, or a field that only some messages carry.

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
```

**2. Aggregates "reset" every batch.**
Per-batch scope is the semantics, not a bug. Move the accumulation into a
Job: the DAG `window`/`aggregate` operators hold keyed state across batches,
with checkpoints. (Recipe:
[windowed aggregation](/docs/build/recipes/windowed-aggregation).)

**3. The dashboard's "rows per second" went flat after adding `now()` to the
query.**
Time functions defeat plan caching — every batch re-optimizes the plan. If
the query needs the processing timestamp, project it from the metadata
column instead:

```diff
-        - type: sql
-          query: "SELECT value, now() AS processed_at FROM flow"
+        - type: sql
+          query: "SELECT value, __meta_ingest_time AS processed_at FROM flow"
```

## Related

- [SQL language reference](/docs/sql) — the full DataFusion dialect.
- [temporary_list joins](#temporary_list-item) — per-batch dimension lookups.
