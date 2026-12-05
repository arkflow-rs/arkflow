---
sidebar_position: 6
description: 处理迟到与乱序事件——策略、旁路输出与窗口修正。
---

# 迟到数据

**模式。** 在水位线越过窗口后才到达的事件。ArkFlow 在 source 边界以声明的
策略处理,而不是在 SQL 内。

## 迟到在哪里决定

迟到处理是 **source(Job 的 `time`)声明**:

| 策略 | 行为 |
| --- | --- |
| `drop` | 丢弃迟到行并确认。 |
| `route` | 迟到行发到迟到事件旁路输出。 |
| `update` | 仍处于允许迟到期的窗口被修正,并以 `__arkflow_window_update` 标记列重新发出。 |

批次内水位线**先推进再分类**,因此 `[2100, 100]` 会立即把 `100` 视为迟到。
空时间戳与迟到行走相同路径(`route`),否则被丢弃。

## 旁路输出上的 SQL 模式

把迟到事件路由到旁路输出,作为独立流处理。旁路输出的典型 SQL:

```sql
-- 审计:每个 source 小时迟到多少
SELECT date_trunc('hour', __meta_timestamp) AS hour, count(*) AS late_rows
FROM flow
GROUP BY date_trunc('hour', __meta_timestamp)
```

```sql
-- 重建修正视图:每个窗口/key 保留最新 update
SELECT window_start, key, value, __arkflow_window_update
FROM (
  SELECT window_start, key, value, __arkflow_window_update,
         row_number() OVER (PARTITION BY window_start, key ORDER BY __meta_timestamp DESC) AS rn
  FROM flow
) ranked
WHERE rn = 1
```

「每个 key 保留最新」与[去重](/zh-Hans/docs/sql/cookbook/dedup)是同一模式。

## 预期结果

- 使用 `update` 时,修正后的窗口会重新发出**完整的**修正聚合,并带
  `__arkflow_window_update`;下游必须把它当作替换,而不是追加。
- 使用 `route` 时,主输出保持干净;旁路输出携带原始迟到行,供审计或修复。
- 允许迟到期过期后,窗口缓冲被清理;之后的 update 按 `drop`/`route` 处理。

## 边界

- SQL processor 看不到某行是否迟到——迟到在处理之前由 source 决定。请把迟到
  处理放在批次 SQL 之外。
- `update` 要求窗口仍在缓冲;超过保留期的修正属于迟到事件,不是 update。

## 相关页面

- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)
- [窗口聚合配方](/zh-Hans/docs/build/recipes/windowed-aggregation)
- [死信队列](/zh-Hans/docs/build/dead-letter-queues)
- [去重](/zh-Hans/docs/sql/cookbook/dedup)
