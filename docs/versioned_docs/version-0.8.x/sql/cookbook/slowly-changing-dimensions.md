---
sidebar_position: 4
description: Build SCD-2 rows (valid-from / valid-to) from change events with lead().
---

# Slowly changing dimensions

**Pattern.** Turn a stream of attribute changes into SCD-2 rows: one row per
version with `effective_ts` and `next_effective_ts`, ready for time-travel
joins.

## The query

```sql
SELECT user, tier, effective_ts,
       lead(effective_ts) OVER (PARTITION BY user ORDER BY effective_ts) AS next_effective_ts
FROM flow
ORDER BY user, effective_ts
```

`lead()` returns the next version's timestamp **in this batch**. `NULL`
means there is no later version of this key in the batch, not necessarily
in the complete history.

## Input and output

Input (two change events for user `a`):

| user | tier | effective_ts |
| --- | --- | --- |
| a | silver | 1000 |
| a | gold | 2000 |

Output (SCD-2 rows):

| user | tier | effective_ts | next_effective_ts |
| --- | --- | --- | --- |
| a | silver | 1000 | 2000 |
| a | gold | 2000 | NULL |

The JSON output omits the null field on the final row.

## Point-in-time lookup

With the dimension materialized, resolve "what tier was user `a` on at time
`t`" with a range predicate (see
[temporal join](/docs/sql/cookbook/temporal-join)):

```sql
SELECT o.*, d.tier
FROM orders o JOIN tiers d
  ON o.user = d.user
 AND o.ts >= d.effective_ts
 AND (d.next_effective_ts IS NULL OR o.ts < d.next_effective_ts)
```

## Runnable example

[`examples/sql_scd.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_scd.yaml)
(manifest name `sql-scd`).

## Boundaries

- **Across batches:** an UPSERT keyed on `(user, effective_ts)` makes
  replaying the same result idempotent; it does not close the previous
  version's range. If `silver` and `gold` arrive in separate batches, both
  rows have a `NULL` end. Keep per-key history and recompute the affected
  ranges (including the predecessor) before upserting them.

## Related pages

- [Window functions](/docs/sql/window_functions)
- [Temporal join](/docs/sql/cookbook/temporal-join)
- [SQL output (UPSERT)](/docs/components/outputs/sql)
