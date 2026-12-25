---
sidebar_position: 2
description: Keep the top N rows per key with row_number() over a partition.
---

# Top-N per key

**Pattern.** Keep the N largest (or smallest) rows per key inside the batch —
"a user's two biggest orders", "the three slowest endpoints per region".

## The query

```sql
SELECT user, amount
FROM (
  SELECT user, amount,
         row_number() OVER (PARTITION BY user ORDER BY amount DESC) AS rn
  FROM flow
) ranked
WHERE rn <= 2
ORDER BY user, amount DESC
```

Swap `DESC` for `ASC` for bottom-N, or replace `row_number()` with `rank()` /
`dense_rank()` when ties should share a rank (N then applies to rank values,
possibly returning more than N rows per key).

## Input and output

Input (five rows):

| user | amount |
| --- | --- |
| a | 10 |
| a | 25 |
| a | 7 |
| b | 30 |
| b | 3 |

Output (top 2 per user):

| user | amount |
| --- | --- |
| a | 25 |
| a | 10 |
| b | 30 |
| b | 3 |

## Runnable example

[`examples/sql_top_n_per_key.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_top_n_per_key.yaml)
(manifest name `sql-top-n-per-key`).

## Boundaries

- **Per-batch scope**, like all `sql` processor queries. For a continuous
  top-N across batches, aggregate into windows with a Job (see
  [windowed aggregation recipe](/docs/build/recipes/windowed-aggregation)) and
  apply this pattern on the window output.
- The `ORDER BY` inside `OVER` ranks each user’s rows; add a unique
  tiebreaker there to select consistently among equal amounts. The outer
  `ORDER BY` sorts the displayed result.

## Related pages

- [Window functions](/docs/sql/window_functions)
- [Deduplication](/docs/sql/cookbook/dedup)
