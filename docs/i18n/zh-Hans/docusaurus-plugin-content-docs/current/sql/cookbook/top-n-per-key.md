---
sidebar_position: 2
description: 用分区 row_number() 保留每组前 N 行。
---

# 每组 Top-N

**模式。** 在批次内保留每个 key 的最大（或最小）N 行——「某个用户金额最高的
两笔订单」「每个区域最慢的三个端点」。

## 查询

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

把 `DESC` 换成 `ASC` 得到 bottom-N；当并列值应共享名次时，把 `row_number()`
换成 `rank()` / `dense_rank()`（N 作用于名次值，每组可能返回多于 N 行）。

## 输入与输出

输入（五行）:

| user | amount |
| --- | --- |
| a | 10 |
| a | 25 |
| a | 7 |
| b | 30 |
| b | 3 |

输出（每组前 2）:

| user | amount |
| --- | --- |
| a | 25 |
| a | 10 |
| b | 30 |
| b | 3 |

## 可运行示例

[`examples/sql_top_n_per_key.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_top_n_per_key.yaml)
(manifest 名称 `sql-top-n-per-key`)。

## 边界

- **批次内有效**——与所有 `sql` processor 查询一样。要跨批次持续 top-N，请用
  Job 先做窗口聚合（参见
  [窗口聚合配方](/zh-Hans/docs/build/recipes/windowed-aggregation))，再在
  窗口输出上应用本模式。
- `OVER` 内的 `ORDER BY` 决定每个用户的行如何排名；若金额相同，可增加唯一排序列，
  使选中的行保持一致。外层 `ORDER BY` 决定最终展示顺序。

## 相关页面

- [窗口函数](/zh-Hans/docs/sql/window_functions)
- [去重](/zh-Hans/docs/sql/cookbook/dedup)
