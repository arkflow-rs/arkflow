---
sidebar_position: 3
description: 用 lag() 与滑动 gap 求和把事件划分为会话。
---

# 会话化

**模式。** 把事件划入会话：与上一事件的间隔超过阈值时开启新会话。纯 SQL,
按批次执行，使用窗口函数。

## 查询

间隔阈值：3,000 毫秒。

```sql
SELECT user, session, min(ts) AS session_start, max(ts) AS session_end, count(*) AS events
FROM (
  SELECT user, ts,
         sum(CASE WHEN gap IS NULL OR gap > 3000 THEN 1 ELSE 0 END)
           OVER (PARTITION BY user ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session
  FROM (
    SELECT user, ts, ts - lag(ts) OVER (PARTITION BY user ORDER BY ts) AS gap
    FROM flow
  ) gapped
) sessionized
GROUP BY user, session
ORDER BY user, session
```

工作原理：

1. `lag(ts)` 计算每个用户与上一事件的间隔。
2. 「超过间隔」标记的滑动 `sum` 为每个事件赋予单调递增的会话编号。
3. `GROUP BY user, session` 把每个会话折叠为一行。

## 输入与输出

输入（会话间隔 3000 毫秒）:

| user | action | ts |
| --- | --- | --- |
| a | view | 1000 |
| a | click | 1100 |
| a | buy | 5100 |

输出：

| user | session | session_start | session_end | events |
| --- | --- | --- | --- | --- |
| a | 1 | 1000 | 1100 | 2 |
| a | 2 | 5100 | 5100 | 1 |

## 可运行示例

[`examples/sql_sessionization.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_sessionization.yaml)
(manifest 名称 `sql-sessionization`)。三条 JSONL 记录位于同一条 memory 输入消息中，
因此查询会在同一批次处理它们。

## 边界

- **批次内有效。** 跨两个批次的会话会变成两个会话。带状态的流式会话请使用
  声明事件时间的 Job，或 [session window 缓冲](/zh-Hans/docs/components/buffers/session_window)
  （处理时间）。
- 这里的时间戳是普通 Int64 毫秒；要改用事件时间窗口，请在 Job source 上声明
  （参见[事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)）。

## 相关页面

- [窗口函数](/zh-Hans/docs/sql/window_functions)
- [Session window 缓冲](/zh-Hans/docs/components/buffers/session_window)
- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)
