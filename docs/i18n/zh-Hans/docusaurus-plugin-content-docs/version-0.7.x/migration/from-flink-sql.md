---
sidebar_position: 3
description: 把 Flink SQL 流水线迁移到 ArkFlow——方言差异、窗口、状态与水位线。
---

# 从 Flink SQL 迁移

Flink SQL 是对无界表执行持续查询的流式 SQL 方言。ArkFlow 的 SQL 是
**DataFusion**:processor 对每个 Arrow 批次运行一次查询。这一个差异决定了
大部分迁移工作。

## 核心差异:按批次 vs 持续

| | Flink SQL | ArkFlow `sql` processor |
| --- | --- | --- |
| 查询模式 | 持续:对无界输入维护有状态算子 | 按批次:对一个 `MessageBatch` 的无状态查询 |
| 聚合 | 增量维护,发出更新 | 批次内计算;持续聚合请用窗口/Job |
| 连接 | 带状态保留的流-流连接 | 批次内连接,或 Job DAG 的[键控区间连接](/zh-Hans/docs/concepts/stream-joins) |
| 水位线 | 在表上声明,驱动窗口 | 在 Job source 上声明(参见[事件时间](/zh-Hans/docs/concepts/event-time-and-watermarks)) |
| 无窗口的 `GROUP BY` | 持续有状态聚合 | 只聚合本批次 |

Flink 的 `SELECT user, COUNT(*) FROM orders GROUP BY user` 是**持续**聚合。
ArkFlow 的等价物是带事件时间窗口的 Job(或 session window 缓冲),窗口输出
再交给 SQL 整形——参见
[窗口聚合配方](/zh-Hans/docs/build/recipes/windowed-aggregation)。

## 可以直接迁移的部分

- `SELECT`/`WHERE`/`ORDER BY`/`LIMIT` 投影与过滤。
- 表达式、`CAST`、字符串/日期函数(DataFusion 函数集;函数名请查
  [函数参考](/zh-Hans/docs/sql/scalar_functions))。
- 批次与 `temporary` 维度表的 `JOIN`(参见
  [时间连接 cookbook](/zh-Hans/docs/sql/cookbook/temporal-join))。
- 批次上的窗口函数(`row_number`、`lag`、`lead`——见
  [cookbook 模式](/zh-Hans/docs/sql/cookbook/dedup))。

## 需要重新设计的部分

| Flink SQL 特性 | ArkFlow 等价物 |
| --- | --- |
| 持续 `GROUP BY` 聚合 | Job 事件时间窗口 + 聚合 |
| 流-流区间连接 | Job DAG 键控区间连接 |
| `MATCH_RECOGNIZE` / CEP | 不支持;用链式 processor 或自定义插件表达 |
| Flink UDF(Java/Scala) | Python 或 VRL processor |
| 精确一次 checkpoint(2PC sink) | 事务型 Kafka 输出 / 幂等 sink(参见[精确一次](/zh-Hans/docs/build/exactly-once)) |

## 水位线与允许迟到

Flink 按表声明水位线(`WATERMARK FOR ts AS ts - INTERVAL '5' SECOND`)。
ArkFlow 按 Job source 声明:

```yaml validate=foreign reason="Job source time declaration shown as a fragment of a jobs spec; full jobs config documented in build/jobs"
sources:
  - operator_id: orders
    input_type: kafka
    config:
      type: kafka
      brokers: ["localhost:9092"]
      topics: ["orders"]
      consumer_group: orders-fleet
      start_from_latest: false
    codec:
      type: json
    time:
      mode: event_time
      timestamp_field: ts
      watermark:
        strategy: bounded_out_of_orderness
        out_of_orderness_ms: 5000
        idle_timeout_ms: 60000
```

迟到策略(`drop` / `route` / `update`)与允许迟到声明在水位线旁边——参见
[事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)。

## 验收

1. 让 Flink job 与 ArkFlow job 跑同一重放窗口;对比窗口输出(每个窗口边界的
   计数与求和)。
2. 测试一条迟到事件:确认声明的策略按预期触发。
3. 对批次路径做负载测试;按批次 SQL 是无状态的,吞吐随 `thread_num` 扩展,
   而 Flink 随并行度扩展。

## 相关页面

- [对比](/zh-Hans/docs/about/comparison)
- [流式 Job](/zh-Hans/docs/build/jobs)
- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)
- [SQL 语言参考](/zh-Hans/docs/sql)
