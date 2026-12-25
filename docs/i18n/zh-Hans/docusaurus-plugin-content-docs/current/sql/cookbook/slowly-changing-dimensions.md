---
sidebar_position: 4
description: 用 lead() 把变更事件变成 SCD-2 行（valid-from / valid-to）。
---

# 缓慢变化维度

**模式。** 把属性变更流变成 SCD-2 行：每个版本一行，带 `effective_ts` 与
`next_effective_ts`，可直接用于时间点查询。

## 查询

```sql
SELECT user, tier, effective_ts,
       lead(effective_ts) OVER (PARTITION BY user ORDER BY effective_ts) AS next_effective_ts
FROM flow
ORDER BY user, effective_ts
```

`lead()` 返回**本批次内**该键下个版本的时间戳。`NULL` 只表示本批次内没有
更新的版本，不代表完整历史里也没有。

## 输入与输出

输入（用户 `a` 的两条变更）:

| user | tier | effective_ts |
| --- | --- | --- |
| a | silver | 1000 |
| a | gold | 2000 |

输出（SCD-2 行）:

| user | tier | effective_ts | next_effective_ts |
| --- | --- | --- | --- |
| a | silver | 1000 | 2000 |
| a | gold | 2000 | NULL |

示例的 JSON 输出会省略最后一行中值为 NULL 的字段。

## 时间点查询

维度物化后，用范围谓词回答「用户 `a` 在时刻 `t` 是什么 tier」（参见
[时间连接](/zh-Hans/docs/sql/cookbook/temporal-join)):

```sql
SELECT o.*, d.tier
FROM orders o JOIN tiers d
  ON o.user = d.user
 AND o.ts >= d.effective_ts
 AND (d.next_effective_ts IS NULL OR o.ts < d.next_effective_ts)
```

## 可运行示例

[`examples/sql_scd.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_scd.yaml)
(manifest 名称 `sql-scd`)。

## 边界

- **跨批次：** 按 `(user, effective_ts)` 做 UPSERT 可以避免重复写入相同结果，
  但不会更新上一版本的结束时间。如果 `silver` 和 `gold` 分属两个批次，
  两行的结束时间都是 `NULL`。需保留各键历史，在 UPSERT 前重算受影响的区间，
  包括上一版本的结束时间。

## 相关页面

- [窗口函数](/zh-Hans/docs/sql/window_functions)
- [时间连接](/zh-Hans/docs/sql/cookbook/temporal-join)
- [SQL 输出（UPSERT）](/zh-Hans/docs/components/outputs/sql)
