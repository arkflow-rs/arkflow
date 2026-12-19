---
sidebar_position: 1
pagination_next: about/comparison
description: ArkFlow 是什么、为什么存在，以及适用场景。
---

# 产品概览

ArkFlow 是一个**单二进制流处理引擎**：从 source 读取数据，用 SQL、Python 或
VRL 变换，再写入 sink，全部由一份分层 YAML 文件声明。它运行在 Tokio +
Apache Arrow/DataFusion 内核上，可选预写日志持久化、checkpoint 状态，以及
用于把多节点当舰队运营的控制面。

它面向希望「不搭集群也能做流处理」的团队：一个进程、一份配置，从笔记本到
Kubernetes 都是同一个引擎。

## 为什么选择 ArkFlow

- **单二进制，无需集群。** 用二进制加一份 YAML 起步；需要运营舰队时再加控制面。
- **列式优先。** `MessageBatch` 封装 Arrow `RecordBatch`,SQL 直接在数据上运行，
  无需重新序列化行。
- **持久化是显式的。** 至少一次投递、面向不可重放 source 的 WAL、有状态
  checkpoint，以及可选的 Kafka 事务输出以获得精确一次效果。
- **处理方式灵活。** SQL 做分析、Python 写自定义逻辑、VRL 塑形字段，
  向量/AI processor 支持 embedding 与 LLM 流水线。
- **可嵌入。** 实验性 Python SDK 在进程内运行同一引擎，导出的 YAML 可把流水线
  升级到 `arkflow-server`。

## 它长什么样

```mermaid
flowchart LR
    subgraph 数据源
        K["Kafka"]
        M["MQTT"]
        H["HTTP"]
        D["SQL / 文件 / generate"]
    end
    K --> STREAM["stream 或 job<br/>Arrow MessageBatch"]
    M --> STREAM
    H --> STREAM
    D --> STREAM
    STREAM --> PROC["SQL · Python · VRL<br/>向量 / AI processor"]
    PROC --> DUR["WAL · checkpoint"]
    PROC --> SINK["Kafka · SQL · 对象存储<br/>Qdrant · stdout"]
    HUB["控制面(Hub)"] -. 期望状态 .-> STREAM
    CONSOLE["Web 控制台"] --> HUB
```

## 一个引擎，四档部署

同一份二进制在每个规模上都能跑——按你真正想运维的形态选档，工作负载需要时再向上迁移：

<DeploymentTiers />

| 档位 | 你运维的东西 | 持久化故事 |
| --- | --- | --- |
| 单机二进制 | 一个进程 + 一份 YAML | 本地 WAL/状态/检查点路径 |
| 容器 | 一个容器 + 一个卷 | 同样的路径，落在挂载卷上 |
| Kubernetes | 一个 Deployment（+ ConfigMap/Service） | PVC 或 S3 支撑的 WAL/状态/检查点 |
| Hub–Agent 机群 | 一个 Hub、N 个 Agent、经 API 提交作业 | 检查点 + savepoint，代际围栏恢复 |

各档细节：[Docker](/zh-Hans/docs/operate/docker)、[Kubernetes](/zh-Hans/docs/operate/kubernetes)、[控制面](/zh-Hans/docs/operate/control-plane/overview)。

## 适用场景

| 场景 | 起步页面 |
| --- | --- |
| 摄取与变换事件 | [快速开始](/zh-Hans/docs/get-started/quickstart)与[流](/zh-Hans/docs/build/streams) |
| 有状态窗口、连接与事件时间 | [流式 Job](/zh-Hans/docs/build/jobs)与[分布式 Job](/zh-Hans/docs/build/distributed-jobs) |
| 持久投递与恢复 | [投递与持久化](/zh-Hans/docs/build/delivery-semantics) |
| CDC 与数仓装载 | [Debezium recipe](/zh-Hans/docs/build/recipes/cdc-debezium) |
| 向量检索与 RAG | [向量 RAG 流水线](/zh-Hans/docs/build/recipes/vector-rag-pipeline) |
| 多节点舰队 | [控制面](/zh-Hans/docs/operate/control-plane/overview) |
| 在 Python 中嵌入 | [Python SDK](/zh-Hans/docs/sdk/python/overview) |

## 与其他工具的关系

- **Apache Flink**——分布式有状态引擎，需要集群运行时；ArkFlow 是单二进制，
  需要时用 Hub–Agent 控制面扩展。ArkFlow 的 SQL 是 DataFusion 方言，不是
  Flink SQL。
- **Kafka Streams**——嵌入 JVM 应用的库；ArkFlow 是独立进程，使用 YAML 配置，
  且有 Kafka 之外的连接器。
- **Kafka Connect**——以连接器为中心的流水线；ArkFlow 增加 processor、有状态
  Job、SQL，以及面向非 Kafka source 的同一套组件体系。
- **Vector**——可观测性数据流水线；ArkFlow 面向带状态、SQL 与持久化的通用
  流处理。

这些是事实边界，不是打分。完整对比见[对比](/zh-Hans/docs/about/comparison)；
从这些工具迁移时见[迁移指南](/zh-Hans/docs/migration/routes)。

## 下一步

- [安装](/zh-Hans/docs/get-started/install)并运行快速开始。
- 阅读[架构](/zh-Hans/docs/build/architecture)了解执行模型。
- 浏览[组件目录](/zh-Hans/docs/components)或[示例目录](/zh-Hans/docs/reference/examples)。
