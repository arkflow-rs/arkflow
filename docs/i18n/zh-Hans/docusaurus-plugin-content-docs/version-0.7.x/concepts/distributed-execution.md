---
sidebar_position: 5
description: 分布式 Job 的 split 放置、网络 shuffle、故障与恢复。
---

# 分布式执行

**Job** 是由算子组成的 DAG。Hub 把 Job 分派给多个 Agent 时,同一 DAG 会以
一组物理任务运行;**放置(placement)** 决定每个任务在哪里运行,**shuffle**
在边被拆分时跨节点搬运记录。本页解释
[分布式 Job](/zh-Hans/docs/build/distributed-jobs)背后的执行模型。

## 放置模式

| 模式 | 放置方式 | 适用场景 |
| --- | --- | --- |
| `colocated`(默认) | 相邻算子保持同节点,边永不跨节点。扩展来自 source 分区拆分与独立子任务。 | 大多数 Job;无需 shuffle 监听器或数据面能力。 |
| `split` | Hub 按计划顺序把物理任务轮询分到目标节点;端点落在不同节点的边成为远程网络边。 | 全流 shuffle,以及状态必须跨单节点扩展的 Job。 |

`split` 只会分派给声明 `network_shuffle` 且具备可路由数据地址
(`health_check.data_port` 与 `health_check.data_host`)的节点。目标集合不合格
时 fail-closed,不会部分分派。旁路边(error sink 与迟到事件路由)及亲和组
(例如 Kafka L3 精确一次配对)必须同节点;拆分它们的计划会在分派前被拒绝。

## Shuffle 与网络边

分区边按 **key-group 范围**把记录路由到所属下游子任务,而不是对 source 分区
取模。因此同一个 key 从不同 source 分区到达时仍落在同一个下游属主。每个
(子任务对,算子对)边有一条有界 TCP 通道,具备与本地有界通道相同的 FIFO、
barrier、水位线与确认语义。

```mermaid
flowchart LR
    subgraph N1["节点 A"]
        S1["source 子任务 0"] --> O1["算子子任务 0"]
    end
    subgraph N2["节点 B"]
        O2["算子子任务 1"]
        SINK["sink 子任务 1"]
    end
    O1 -->|"远程边<br/>key-group 范围"| O2
    S1 -.->|"本地边"| O1
    O2 --> SINK
    O1 -.->|"所有下游副本确认后<br/>source 才确认"| S1
```

确认会跨远程边镜像:只有**每个**下游副本都确认后,source 确认才完成。下游
处理失败会发送 `Failed` 回执,立即中止上游扇出分支。

## 故障与恢复

网络边是 **fail-closed** 的:连接丢失、协议或认证失败、资源上限溢出都会让
受影响的 Job 尝试失败并清理两端。随后在 generation fencing 下重新放置——
绝不会留下半开连接继续产生或丢弃数据。

先吸收瞬时故障。上游在有界预算内重拨(默认 5 次,带退避)并重放未确认帧;
接收方按投递序号去重。重放缓存按条目数与约 256 MiB 预算设界,停滞的对端
无法让它无限增长。30 秒没有入站帧的空闲连接判为死亡;有批次等待回执的连接
有 10 分钟预算,因此背压下的慢下游不会被误判为死节点。

部分节点故障是**增量重放置**:存活节点保持原任务集,替换节点只继承故障槽位
的任务。没有可用替换节点时,由存活节点集中承载故障槽位,而不是重排全部任务。
恢复从最新 checkpoint 进行;如果记录的任务集与编译后的计划不再匹配,Job 会
fail-closed,除非用 `rescale: true` 选择 key-group 重分配。

## 状态与 checkpoint

热路径状态位于每个计算节点本地的嵌入式 KV 存储,按 job、operator、key 命名
空间隔离。checkpoint 把状态快照、source 位置与水位线写入共享对象存储中的
带校验 manifest;恢复时先恢复它们再读取输入。只有**每个**计划任务都在切面内,
Hub 才会封装 manifest。参见
[嵌入式状态与 checkpoint](/zh-Hans/docs/build/distributed-jobs#embedded-state-and-checkpoints)
与[已确认切面](/zh-Hans/docs/build/distributed-jobs#acknowledged-cut)。

## 运行限制

- 单个 Hub 最多支持 **256 个 Agent**;超限注册会被拒绝。
- `split` 要求每个目标节点都有数据面。
- 连接算子及其上游边保持同节点;不支持跨节点 shuffle 连接。

测量规模结果见[运行限制](/zh-Hans/docs/build/distributed-jobs#operational-limits)。

## 相关页面

- [分布式 Job](/zh-Hans/docs/build/distributed-jobs)
- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
- [控制面概览](/zh-Hans/docs/operate/control-plane/overview)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
