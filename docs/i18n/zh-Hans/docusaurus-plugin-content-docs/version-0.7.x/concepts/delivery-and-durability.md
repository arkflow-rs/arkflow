---
sidebar_position: 3
description: 至少一次、精确一次、WAL、确认与 checkpoint 如何协同。
---

# 投递与持久化

ArkFlow 的投递契约默认是**至少一次(at-least-once)**,并对事务型 Kafka
sink 提供可选的精确一次效果。承载该契约的四个机制回答不同的问题:

| 机制 | 回答的问题 |
| --- | --- |
| Source 确认 | 输出是否已确认该输入?offset 只在输出写入后提交。 |
| WAL | 如果进程在确认前崩溃,输入能否重放? |
| Checkpoint / savepoint | 状态与 source 位置从哪里重启? |
| 精确一次输出 | sink 能否原子提交整个批次并隔离僵尸生产者? |

它们相互组合,任何一个都不能替代另一个。

```mermaid
flowchart LR
    SRC["source 读取"] --> PROC["处理"]
    PROC --> SINK["sink write_batch"]
    SINK -->|已确认| ACK["确认 source<br/>(offset 前进)"]
    ACK --> STATE["状态日志提交"]
    STATE --> CKPT["checkpoint:<br/>位置 + 水位线 + 状态引用"]
    SRC -. 确认前崩溃 .-> WAL["WAL 重放输入<br/>(不可重放 source)"]
    WAL --> PROC
    CKPT -. 重启 .-> SRC
```

## 至少一次

只有在**下游输出确认写入之后**,source 才会被确认。读取与写入之间崩溃时,
只要 source 能重新投递,消息就不会被静默丢弃。恢复时,在途消息可能被投递
多次,因此输出必须容忍重复。

- **可重放 source**(Kafka、MQTT QoS ≥ 1、NATS JetStream、Pulsar)会自行
  重投未确认消息。崩溃安全不依赖本地 WAL。
- **不可重放 source**(Redis list/pub-sub、HTTP webhook/poll、file、generate、
  Modbus、memory、WebSocket)一旦读取就丢弃消息。请在输入边界启用 WAL,
  否则接受崩溃丢失。

每种输入的分类见[输入投递语义](/zh-Hans/docs/build/delivery-semantics)。

## WAL

预写日志持久化输入消息(对象存储后端还会持久化段与 manifest),使不可重放
source 能在崩溃后重放。WAL 确认只沿最高的连续已确认序列推进;出现空洞时
游标停住。启用 WAL 的输入在 `read()` 返回前完成持久化刷写;确认时先推进
WAL 游标,再提交原生 source offset。

本地(`redb`)后端只防进程崩溃,会随节点丢失而丢失。对象存储后端(`s3://`)
可跨节点存活。参见 [WAL 持久化与性能](/zh-Hans/docs/build/wal)。

恢复是 fail-fast 的:WAL 不可读或重放失败时,流会拒绝启动,而不是带着可能
丢失的数据继续运行。

## Checkpoint 与状态

有状态算子先把变更暂存到执行本地日志;只有输出被确认后,变更才提交到状态
后端。checkpoint 封装一个**已确认切面(acknowledged cut)**:排空的确认、
source 位置、每分区水位线、算子状态与 barrier 都来自同一边界。恢复时先恢复
状态与位置再读取输入,因此重放输出不会被重复应用。

分布式 Job 要求计划中的每个任务都在切面内;部分 checkpoint 永远不会发布。
参见[已确认切面](/zh-Hans/docs/build/distributed-jobs#acknowledged-cut)与
[checkpoint 恢复](/zh-Hans/docs/build/distributed-jobs#embedded-state-and-checkpoints)。

## 精确一次效果

设置 `exactly_once: true` 的 Kafka 输出把每个已确认批次作为一个 Kafka 事务
提交;`read_committed` 消费者要么看到全部消息,要么一条都看不到。稳定的
`transactional_id` 在重启后隔离僵尸生产者。

诚实边界:如果崩溃发生在**生产者已提交之后、source offset 提交之前**,该
区间仍会重放。要关闭该窗口,需要 L3 配对——输入侧
`transactional_offsets: true`,输出侧 `offset_commit_group`——把 source offset
提交放进生产者事务。即便如此,业务要求无重复时仍应让 sink 幂等。在承诺端到端
精确一次之前,请阅读[精确一次投递](/zh-Hans/docs/build/exactly-once)。

## 选择配置

| 需求 | 配置 |
| --- | --- |
| 容忍重复;运维最简单 | 可重放 source;无 WAL;至少一次 sink。 |
| 不可重放 source 需扛进程崩溃 | 启用流级 `durability`(本地 WAL)。 |
| 需扛节点丢失 | 对象存储 WAL,并尽可能使用可重放 source。 |
| 事务型 Kafka 下游不能有重复行 | `exactly_once: true` + 稳定 `transactional_id`。 |
| Kafka→Kafka 关闭提交/offset 间隙 | 增加 L3 输入/输出配对。 |
| 有状态 Job 必须从停止处恢复 | 使用完整任务集 checkpoint。 |

## 相关页面

- [输入投递语义](/zh-Hans/docs/build/delivery-semantics)
- [WAL 持久化与性能](/zh-Hans/docs/build/wal)
- [精确一次投递](/zh-Hans/docs/build/exactly-once)
- [分布式执行中的 WAL 与 checkpoint 概念](/zh-Hans/docs/concepts/distributed-execution)
- [恢复 runbook](/zh-Hans/docs/operate/recovery)
