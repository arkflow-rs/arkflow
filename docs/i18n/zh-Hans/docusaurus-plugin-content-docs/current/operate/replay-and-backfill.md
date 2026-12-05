---
sidebar_position: 10
description: 按 offset 或时间范围重放与回填历史数据——以及它与自动 WAL 重放的区别。
---

# 重放与回填

**重放(replay)** 重新处理已消费的输入;**回填(backfill)** 把历史区间装载到
新的或重建的流水线。两者都是人工操作,通过移动 source 的起始位置驱动;它们与
崩溃后引擎自动执行的 **WAL 自动重放**不同,后者由引擎基于持久日志自行完成。

## 前置条件

- **可重放的 source**:Kafka(组 offset)、MQTT QoS ≥ 1、NATS JetStream、
  Pulsar——或 WAL 仍在[重放窗口](/zh-Hans/docs/build/wal)内保留消息的不可
  重放 source。
- **容忍重复的下游**,或幂等 sink。重放按定义是至少一次的;请先设计幂等
  (UPSERT 键、point id、写入去重),而不是事后补救。
- 明确区间:Kafka 类 source 的 offset/时间范围,或 WAL 重放的保留边界。

## 按 Kafka offset 重放

Kafka 输入的起始位置来自消费者组已提交的 offset;只有在范围内没有可用
offset 时才会发生 reset。重放一个区间:

1. **停止**拥有该消费者组的流。
2. **用 Kafka 工具把组的 offset 重置**到重放起点(offset 或时间戳)——
   ArkFlow 不管理组 offset:

   ```bash validate=foreign reason="External kafka tooling, not an ArkFlow config"
   kafka-consumer-groups --bootstrap-server localhost:9092 \
     --group my-group --reset-offsets --to-datetime 2026-12-01T00:00:00.000 \
     --topic orders --execute
   ```

3. **重启流**(同一消费者组)。它会从重置位置继续。
4. **验证下游**:按 key 的行数、连接边界无缺口,以及 error_output 速率没有
   增长。

对**重放保留历史的新部署**,设置 `start_from_latest: false` 并使用全新消费者
组(从最早可用 offset 开始)或重置过的组——参见
[Kafka 输入](/zh-Hans/docs/components/inputs/kafka)的 reset 语义:单消费者
订阅下,范围内已提交的组 offset 优先,因此全新组是从头开始的确定方式。

## 从 WAL 重放(不可重放 source)

WAL 在保留期内保存消息;重放会回退到存储的位置:

1. 停止流。
2. 回退 WAL 游标(或恢复目标位置的 WAL 目录快照)——游标即重放起点。
3. 重启;流从游标重放到当前。

确切的回退步骤,以及限制可回退距离的保留上限(`max_segments` / `max_age` /
`max_bytes`)见 [WAL 持久化](/zh-Hans/docs/build/wal)。

## 基于 savepoint 的重跑(Job)

对有状态 Job,**savepoint** 在没有 checkpoint 保留压力的情况下捕获状态与
位置。要带着正确状态重跑一段历史:

1. 创建 savepoint(`POST /api/v1/jobs/{id}/savepoints` 或控制台)。
2. 停止 Job,修复或重置所需内容。
3. 把 Job 固定到该 savepoint 启动;它从产物恢复状态与位置。跨重跑改变并行度
   需要 `rescale: true`(参见
   [恢复时的重新缩放](/zh-Hans/docs/build/distributed-jobs#rescaling-on-recovery))。

pause/resume 使用相同的产物路径——参见
[暂停的 Job](/zh-Hans/docs/build/distributed-jobs#paused-jobs-desired-state-convergence-and-replay)。

## 下游幂等

| Sink | 幂等机制 |
| --- | --- |
| SQL(UPSERT 模式) | `upsert_keys` 冲突子句 |
| Qdrant / Milvus / pgvector | point/行 id 覆盖(参见[批次原子性](/zh-Hans/docs/components/outputs/qdrant#batch-atomicity-and-idempotency)) |
| Kafka | 下游按 key 去重;或为 Kafka→Kafka 启用 L3 配对 |
| HTTP | 接收端幂等键 |
| InfluxDB | 时间戳 + tag 的天然幂等 |

都不满足时,在消费端加一个去重阶段(例如对重放窗口使用
[去重 SQL 模式](/zh-Hans/docs/sql/cookbook/dedup)),或接受重复并记录在案。

## 成本与验证

- **成本。** 重放会为整个区间重新支付处理与 sink 写入成本;对象存储 WAL 重放
  还有 GET 流量。请在低峰回填,并在 sink 共享时对 source 限速。
- **验证。** 对比重放区间的前后行数,抽查若干 key 的端到端结果,并关注
  `arkflow_job_chain_dlq_routed_total` 与 `error_output` 是否异常。
- **控制爆炸半径:** 一次只重放一条流/一个组;完整重处理时优先使用独立
  消费者组 + 预发 sink。

## 回滚

范围过大的重放没有撤销:重复已在下游。缓解方式是重放到幂等 sink(覆盖会
收敛),或先重放到预发 sink、验证后再切换。

## 相关页面

- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
- [WAL 持久化](/zh-Hans/docs/build/wal)
- [Kafka 输入](/zh-Hans/docs/components/inputs/kafka)
- [恢复 runbook](/zh-Hans/docs/operate/recovery)
