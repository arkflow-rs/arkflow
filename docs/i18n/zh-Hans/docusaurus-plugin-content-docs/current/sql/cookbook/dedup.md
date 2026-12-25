---
sidebar_position: 1
description: 用 row_number() 按键去重——SQL cookbook。
---

# 去重

**模式。** 保留批次内每个 key 的第一行（或最优行）。SQL processor 按批次运行，
因此批次内去重是精确的；跨批次时，请配合幂等 sink 或有状态 Job 算子。

## 查询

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

`PARTITION BY event_id` 是去重键；`ORDER BY` 决定哪个重复行存活
（`amount DESC NULLS LAST` 优先保留最大非空金额——「先到先留」请用事件自己的顺序列）。
如果金额全部为 `NULL`，仍会保留一行；请用次排序列确定保留哪行。

## 输入与输出

输入（四行，`e-1` 重复，金额包含数值和空值）:

| event_id | user | amount |
| --- | --- | --- |
| e-1 | a | 10 |
| e-2 | a | 12 |
| e-1 | b | 15 |
| e-1 | c | NULL |

输出（两行）:

| event_id | user | amount |
| --- | --- | --- |
| e-1 | b | 15 |
| e-2 | a | 12 |

## 可运行示例

[`examples/sql_dedup.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_dedup.yaml)
（manifest 名称 `sql-dedup`）把 `memory → json_to_arrow → sql → arrow_to_json
→ stdout` 串起来。用 `arkflow --config examples/sql_dedup.yaml` 运行。

## 边界

- **批次内有效。** `sql` processor 一次只看到一个 `MessageBatch`。跨批次的
  重复不在这里消除——跨批次精确去重请使用幂等 sink（UPSERT、point id）或
  有状态 Job 算子。
- **最大值相同。** 如果同一个键下的多行金额并列最大，请在窗口的
  `ORDER BY` 中加入稳定的次排序列，确保每次都选中同一行。

## 相关页面

- [SELECT 语法](/zh-Hans/docs/sql/select)
- [窗口函数](/zh-Hans/docs/sql/window_functions)
- [每组 Top-N](/zh-Hans/docs/sql/cookbook/top-n-per-key)
