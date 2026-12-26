---
components: [vrl]
description: ArkFlow documentation page.
---

# VRL

The VRL processor transforms batches with Vector Remap Language (VRL) — the
same expression language Vector uses for observability pipelines. Each batch
is mapped to VRL objects; the statement's result is projected back into a
columnar batch. Syntax reference:
[vector.dev/docs/reference/vrl](https://vector.dev/docs/reference/vrl/).

## When to use it (and when not to)

VRL is the right tool for **row-wise reshaping**: rename and derive fields,
coerce types, parse strings, conditional logic per record — in one readable
program instead of a processor pile-up. Teams that already run Vector can
reuse their remap programs almost verbatim; VRL experience transfers.

Know the boundary before you reach for it on hot paths. VRL is a row-wise
interpreter; the SQL processor plans once per schema and runs columnar.
Batch-shaped transforms (filters, aggregations, joins) are SQL or Job
operator territory — the anti-pattern is a VRL program doing per-row work
that one query would do set-at-a-time:

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
    - type: vrl
      statement: |
        .v = to_int(.value) ?? 0
        if .v >= 20 {
          .high = true
        }
        .
      # Marking rows one-by-one to filter downstream is per-row VRL work;
      # filtering a batch is one set operation — see the sql processor.
      # VRL earns its keep on row-wise reshaping.
```

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `vrl` |
| statement | string | yes | — | VRL program run on each row; its result is the output row |
| timezone | string | no | — | Time zone for parsing/formatting times in the program (e.g. `UTC`, `Asia/Shanghai`) |

Input columns map to VRL values with explicit errors instead of silent loss:
a `UInt64` value exceeding `i64::MAX` fails the batch (VRL integers are
i64 — no silent wraparound), and column types outside the supported set
(e.g. `List`/`Struct`) fail with the column name and type. Remove or flatten
such columns first (SQL projection).

## Minimal runnable example

```yaml validate=fragment wrap=processors
- type: "vrl"
  statement: ".v2, err = .value * 2; ."
```

Wrapped into a stream:

```yaml validate=full
streams:
  - id: vrl-demo
    input:
      type: "generate"
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 1
      count: 1

    pipeline:
      thread_num: 4
      processors:
        - type: "json_to_arrow"
        - type: "vrl"
          statement: ".v2, err = .value * 2; ."
          timezone: "UTC"
        - type: "arrow_to_json"

    output:
      type: "stdout"
```

## The same data, four stages

Save the configuration above as `vrl-demo.yaml`. Run it with the native
engine (with the VRL processor enabled). It generates one reading; after
the row appears, press Ctrl+C to stop the engine.

```bash
./target/release/arkflow --config vrl-demo.yaml
```

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Ingest | `generate` | `{"timestamp":1625000000000,"value":10,"sensor":"temp_1"}` |
| 2. Decode | `json_to_arrow` | Columns `sensor`, `value`, `timestamp` |
| 3. Transform | `vrl` | Each row runs the program; `.v2 = value * 2`; the statement yields the whole object (`.`) as the output row |
| 4. Deliver | `arrow_to_json` → `stdout` | One object per row, fields in first-seen order |

```text title="stdout — real output"
{"sensor":"temp_1","timestamp":1625000000000,"v2":20,"value":10}
```

Note the field order: the output schema is the **union of the fields emitted
across the batch**, in first-seen order. Here the
result preserves the original fields and adds `v2`.

## Production configuration

VRL in a production stream — parse, enrich, normalize, with the dead-letter
net under it:

```yaml validate=full
streams:
  - id: logs-vrl-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [logs.raw]
      consumer_group: arkflow-logs
      codec:
        type: json
        on_error: dlq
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
        - type: vrl
          timezone: "Asia/Shanghai"
          statement: |
            .level = downcase(string(.level) ?? "unknown")
            .ts, err = from_unix_timestamp(to_int(.timestamp) ?? 0, unit: "milliseconds")
            .ts_iso, err = format_timestamp(.ts, "%+")
            .env = "prod"
            .
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      topic:
        type: value
        value: logs.normalized
    error_output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      topic:
        type: value
        value: logs.dead
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

The circuit breaker (`max_consecutive_errors`) matters for VRL specifically:
a program that fails on every row will otherwise dead-letter the entire
stream silently.

One property worth knowing before writing programs: **VRL programs are
compiled at configuration validation time.** An undefined function or a
fallible argument you forgot to handle fails `--validate` with VRL
diagnostics naming the span — syntax errors never reach a running stream. A
post of the statement above through validation produces:

```text title="stdout — real output"
{"env":"prod","level":"info","timestamp":1757000000000,"ts":"2025-09-04T15:33:20","ts_iso":"2025-09-04T15:33:20+00:00"}
```

## Three VRL incidents (and their fixes)

**1. Batches fail with a field name and two types.**
One row set an integer for `.value`, a later row a string — the merged
output batch can only hold one column type, so the whole batch fails with
both types named. Normalize inside the program:

```diff
         - type: vrl
-          statement: ".value, err = parse_json(.raw_value); ."
+          statement: |
+            .value = to_float(.value) ?? 0.0
+            .
```

**2. `UInt64` columns fail the batch with a range error.**
VRL integers are i64; a `UInt64` column carrying a value above `i64::MAX`
fails loudly rather than wrapping. Drop or cast the column before VRL:

```diff
     processors:
       - type: json_to_arrow
+      - type: sql
+        query: "SELECT sensor, value FROM flow"
       - type: vrl
         statement: "."
```

**3. Row counts surprise you after the program.**
The program runs per row, but one input batch still produces **at most one**
output batch: a result that is an array of objects fans out into consecutive
rows (a 2-row input whose first row yields two objects → one 3-row batch);
every result must be an object or array of objects. A downstream SQL
aggregation therefore still sees the full batch as one aggregate — design
for it instead of assuming row-per-row outputs.
