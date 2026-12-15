---
title: Quickstart
sidebar_position: 2
pagination_next: get-started/install
description: Run a pipeline in the browser, diagnose a rejected JSON reading, then filter the repaired data with SQL.
---

<TrackMark track="quickstart" />

# Quickstart

Use a browser with WebAssembly. No account or local installation needed.

<FirstPipeline guide />

## 1. Check the output {#check-output}

Open **Playground** above with the original inputs, then press **Run**.
On a phone, open **Result** to see the tabs.

- **Output** shows two rows for `readings`: `north` (21.5) and `south` (14.2).
- **DLQ** shows one dead letter: row 2, stage `processor:json_to_arrow`,
  code `transform_error`. The YAML is valid. The second message isn’t JSON.

[Memory](/docs/components/inputs/memory) supplies three strings.
[json_to_arrow](/docs/components/processors/json) turns valid JSON into
Arrow columns. [stdout](/docs/components/outputs/stdout) receives the good
rows. This example uses `error_output: {type: drop}`: Playground can show
the failure, but this sink **does not store it** for later recovery.

## 2. Repair the rejected reading {#repair}

In the editor, replace `'not-a-reading'` with the following string, keeping
the list marker (`-`) and the single quotes:

```text
'{"sensor":"west","value":9.8}'
```

Press **Run** again. Expect **3 output rows** including `west` and **0 DLQ
rows**. To compare the two configurations, come back here, choose **Replace
row 2 with valid JSON**, then expand the YAML.

If you still see a dead letter, confirm the second entry is a quoted string,
not a YAML object. If the editor shows a different stream, reopen the example
from this page and check the stream ID is `readings`.

## 3. Filter the repaired readings with SQL {#local-sql}

Open [Playground](/playground), select **SQL filter**, and press **Run**.
This preset uses the same three valid readings, reads JSON through the input
codec and shows `value` as `reading`. Expect two rows and no dead letters:
`west` (9.8) is valid JSON, but it doesn't match `value >= 10`.

To test your own readings, expand **Input data** and paste one JSON message
per line. This replaces the single input without editing the YAML. Shared
links include the YAML, not this separate input. Remove any secrets first.

:::note[Playground versus the native engine]
Expand **Component support** below the runner. **Browser replay** and
**Batch SQL** execute in the browser; **Structure only** does not run the
pipeline. The example above selects columns and filters the current in-memory
batch. Bounded aggregation and self-join presets also run in the browser,
but this is not the full native SQL runtime. The example does not connect
to external brokers or test native persistence and recovery; use the matching
native engine for those checks.
:::

### Run the same filter from a terminal {#run-the-same-filter-from-a-terminal}

**Optional.** To use the [native build](./1-install.md), save the following
configuration as `readings-sql.yaml` in the repository root. It adds the same
filter after `json_to_arrow` and keeps the original `value` column name.

```yaml validate=full title=readings-sql.yaml
streams:
  - id: readings
    input:
      type: memory
      messages:
        - '{"sensor":"north","value":21.5}'
        - '{"sensor":"west","value":9.8}'
        - '{"sensor":"south","value":14.2}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
```

```bash
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

The second command runs only if validation succeeds. Look for `north` (21.5)
and `south` (14.2) in the JSON output, in either order. Stop with `Ctrl+C` once both appear. `west` (9.8) is
**filtered out**, not rejected. [SQL](/docs/components/processors/sql)
reads the current Arrow batch as `flow`. If `value` is missing, check that
`json_to_arrow` comes before `sql`.

## Before you use real data {#production-configuration}

- Replace the in-memory sample with an [HTTP input](/docs/components/inputs/http)
  or a [Kafka consumer](/docs/components/inputs/kafka).
- Send rejected records to a [dead-letter queue](/docs/build/dead-letter-queues)
  you can inspect. Do not keep `drop` for records you need to recover.
- [Build a durable pipeline](./3-durable-pipeline.md) to test crash recovery.
  Check [delivery semantics](/docs/build/delivery-semantics) before assuming
  a downstream write can’t be repeated.
