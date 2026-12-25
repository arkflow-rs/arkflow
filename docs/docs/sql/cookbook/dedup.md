---
sidebar_position: 1
description: Deduplicate events by key with row_number() — the SQL cookbook.
---

# Deduplication

**Pattern.** Keep the first (or best) row per key inside the batch. The SQL
processor operates per batch, so deduplication is exact within a batch; across
batches, pair it with an idempotent sink or a keyed job operator.

## The query

```sql
SELECT event_id, user, amount
FROM (
  SELECT event_id, user, amount,
         row_number() OVER (PARTITION BY event_id ORDER BY amount DESC NULLS LAST) AS rn
  FROM flow
) ranked
WHERE rn = 1
ORDER BY event_id
```

`PARTITION BY event_id` is the dedup key; `ORDER BY` picks which duplicate
survives (`amount DESC NULLS LAST` keeps the largest non-null amount; use the
event's own ordering column for "first wins"). If every amount is null, one
row still survives; add a tie-breaker for a deterministic choice.

## Input and output

Input (four rows, `e-1` repeated with numeric and null amounts):

| event_id | user | amount |
| --- | --- | --- |
| e-1 | a | 10 |
| e-2 | a | 12 |
| e-1 | b | 15 |
| e-1 | c | NULL |

Output (two rows):

| event_id | user | amount |
| --- | --- | --- |
| e-1 | b | 15 |
| e-2 | a | 12 |

## Runnable example

[`examples/sql_dedup.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_dedup.yaml)
(manifest name `sql-dedup`) wires `memory → json_to_arrow → sql → arrow_to_json
→ stdout`. Run it with `arkflow --config examples/sql_dedup.yaml`.

## Boundaries

- **Per-batch scope.** The `sql` processor sees one `MessageBatch` at a time.
  Duplicates spread across batches are not removed here — for cross-batch
  exactly-once dedup use an idempotent sink (UPSERT, point id) or a stateful
  Job operator.
- **Tied values.** If rows can share the largest amount, add a stable
  tie-breaker to the window's `ORDER BY` to pick a repeatable winner.

## Related pages

- [SELECT syntax](/docs/sql/select)
- [Window functions](/docs/sql/window_functions)
- [Top-N per key](/docs/sql/cookbook/top-n-per-key)
