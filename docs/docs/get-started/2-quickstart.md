---
title: Quickstart
sidebar_position: 2
pagination_next: get-started/install
description: Filter three sensor readings with SQL, try ten lines of your own JSONL, and tell an empty result from an input error.
---

<TrackMark track="quickstart" />

# Quickstart

Use a browser with WebAssembly. No account or local installation needed.

## 1. Filter three readings in 30 seconds {#check-output}

Which sensors reported a value of at least 10? Open the [SQL filter preset](https://arkflow-rs.com/playground#config=c3RyZWFtczoKICAtIGlkOiBzZWxlY3RlZAogICAgaW5wdXQ6CiAgICAgIHR5cGU6IG1lbW9yeQogICAgICBjb2RlYzoge3R5cGU6IGpzb259CiAgICAgIG1lc3NhZ2VzOgogICAgICAgIC0gJ3sic2Vuc29yIjoibm9ydGgiLCJ2YWx1ZSI6MjEuNX0nCiAgICAgICAgLSAneyJzZW5zb3IiOiJ3ZXN0IiwidmFsdWUiOjkuOH0nCiAgICAgICAgLSAneyJzZW5zb3IiOiJzb3V0aCIsInZhbHVlIjoxNC4yfScKICAgIHBpcGVsaW5lOgogICAgICBwcm9jZXNzb3JzOgogICAgICAgIC0gdHlwZTogc3FsCiAgICAgICAgICBxdWVyeTogU0VMRUNUIHNlbnNvciwgdmFsdWUgQVMgcmVhZGluZyBGUk9NIGZsb3cgV0hFUkUgdmFsdWUgPj0gMTAKICAgIG91dHB1dDoKICAgICAgdHlwZTogc3Rkb3V0CiAgICAgIGNvZGVjOiB7dHlwZToganNvbn0K) in a new tab
so you can keep this guide handy. Press **Run**. On a phone, tap **Result**.

<QuickstartSql />

```sql
SELECT sensor, value AS reading FROM flow WHERE value >= 10
```

**Output** should show two rows: `north` (21.5) and `south` (14.2).
The query labels the input `value` as `reading`. The `west` reading (9.8)
is valid but below the threshold, so the **DLQ** is empty.

## 2. Try ten lines of your own JSONL {#local-sql}

Copy the ten lines below. In Playground, expand **Input data** under the
editor and paste them there, not in the YAML. Leave the SQL unchanged and press
**Run**. Expect **6 rows**: sensors `s05` through `s10`, with readings 10 through 15.

```text title="readings.jsonl"
{"sensor":"s01","value":6}
{"sensor":"s02","value":7}
{"sensor":"s03","value":8}
{"sensor":"s04","value":9}
{"sensor":"s05","value":10}
{"sensor":"s06","value":11}
{"sensor":"s07","value":12}
{"sensor":"s08","value":13}
{"sensor":"s09","value":14}
{"sensor":"s10","value":15}
```

- **No matches:** In the YAML query, change `value >= 10` to `value >= 25`.
  The run succeeds with **0 rows**. None of the ten readings is that high.
- **Bad input:** Replace line 7 with `not-json` and run again. This time the
  input decoder stops the run and reports **line 7**. Blank lines count toward
  line numbers, not records. Restore `{"sensor":"s07","value":12}` and
  `value >= 10` to get six rows again.

Now replace the sample with ten anonymized records, one JSON object per line,
not an array. If your fields differ, update the SQL after `query:` in the YAML.
For `{"order_id":"A1","amount":26}`, try
`SELECT order_id, amount FROM flow WHERE amount >= 10`.
Check the IDs and values against your input, not just the row count.

Clear **Input data** to use the YAML sample again. **Reset** also restores the
original query. The share link and exported YAML exclude the separate input.
Keep secrets out of the YAML itself.

## 3. Keep valid rows and inspect a rejected one {#repair}

To continue past a bad reading, try this separate example. It moves JSON
decoding to a processor and configures an error output.

<FirstPipeline guide />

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

:::note[Playground versus the native engine]
Expand **Component support** below the runner. **Browser replay** and
**Batch SQL** execute in the browser; **Structure only** does not run the
pipeline. The SQL in step 1 selects columns and filters the current in-memory
batch. Bounded aggregation and self-join presets also run in the browser,
but this is not the full native SQL runtime. The example does not connect
to external brokers or test native persistence and recovery; use the matching
native engine for those checks.
:::

## Run the same filter from a terminal {#run-the-same-filter-from-a-terminal}

**Optional.** Follow the [install guide](./1-install.md) to put the downloaded or source-built CLI on your PATH. In the same terminal, save the following configuration as `readings-sql.yaml` in your working directory. It adds the same
filter after `json_to_arrow` and names the result `reading`, just like step 1.

```yaml validate=full title="readings-sql.yaml"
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
          query: "SELECT sensor, value AS reading FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
```

```bash
arkflow --config readings-sql.yaml --validate &&
  arkflow --config readings-sql.yaml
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
