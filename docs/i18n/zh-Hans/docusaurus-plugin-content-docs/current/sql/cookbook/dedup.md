---
sidebar_position: 1
description: 用 row_number() 按键去重——SQL cookbook。
---

# 去重

**模式。** 保留批次内每个 key 的第一行(或最优行)。SQL processor 按批次运行,
因此批次内去重是精确的;跨批次时,请配合幂等 sink 或有状态 Job 算子。

## 查询

```sql
SELECT event_id, first_value(user) AS user, first_value(amount) AS amount
FROM (
  SELECT event_id, user, amount,
         row_number() OVER (PARTITION BY event_id ORDER BY amount DESC) AS rn
  FROM flow
) ranked
WHERE rn = 1
```

`PARTITION BY event_id` 是去重键;`ORDER BY` 决定哪个重复行存活
(`amount DESC` 保留最大值——「先到先留」请用事件自己的顺序列)。

## 输入与输出

输入(三行,`e-1` 重复):

| event_id | user | amount |
| --- | --- | --- |
| e-1 | a | 10 |
| e-2 | a | 12 |
| e-1 | a | 10 |

输出(两行):

| event_id | user | amount |
| --- | --- | --- |
| e-2 | a | 12 |
| e-1 | a | 10 |

## 可运行示例

[`examples/sql_dedup.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_dedup.yaml)
(manifest 名称 `sql-dedup`)把 `memory → json_to_arrow → sql → arrow_to_json
→ stdout` 串起来。用 `arkflow --config examples/sql_dedup.yaml` 运行。

## 边界

- **批次内有效。** `sql` processor 一次只看到一个 `MessageBatch`。跨批次的
  重复不在这里消除——跨批次精确去重请使用幂等 sink(UPSERT、point id)或
  有状态 Job 算子。
- **列携带。** 对每个携带列使用 `first_value(col)` 可保证与胜出行一致;直接
  选择原始列仅在它们对 key 函数依赖时有效。

## 相关页面

- [SELECT 语法](/zh-Hans/docs/sql/select)
- [窗口函数](/zh-Hans/docs/sql/window_functions)
- [每组 Top-N](/zh-Hans/docs/sql/cookbook/top-n-per-key)
