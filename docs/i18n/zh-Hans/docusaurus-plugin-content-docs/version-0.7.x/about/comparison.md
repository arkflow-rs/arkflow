---
sidebar_position: 2
description: ArkFlow 与 Flink、Kafka Streams、Kafka Connect、Vector 的事实边界。
---

# 对比

本页陈述事实边界——每个系统的起点与终点——帮助你决定迁移什么、保留什么。
它不是打分表。

## vs Apache Flink

| 方面 | ArkFlow | Flink |
| --- | --- | --- |
| 部署 | 单二进制;可选 Hub–Agent 控制面 | 集群运行时(JobManager/TaskManager) |
| SQL 方言 | DataFusion SQL,默认按批次 | Flink SQL,带流式专属语义 |
| 事件时间 | 在 Job source 上声明;水位线、允许迟到 | 丰富的事件时间层 |
| 状态 | 嵌入式 KV 存储,checkpoint 到对象存储 | RocksDB/堆状态后端 |
| 语言面 | YAML + SQL + Python/VRL UDF | Java/Scala/Python API |
| 运维模型 | 流(线性)与 Job DAG | DataFlow 程序 |

单进程 + YAML 配置 + 嵌入式状态能满足时选 ArkFlow;需要 Flink 的规模、生态或
Flink SQL 语义时选 Flink。

## vs Kafka Streams

| 方面 | ArkFlow | Kafka Streams |
| --- | --- | --- |
| 形态 | 独立进程,任意连接器 | 嵌入 JVM 应用的库 |
| Source/sink | Kafka + 多种其他系统 | 仅 Kafka(以 Kafka 为中心) |
| 配置 | 声明式 YAML | 代码 |
| 处理 | SQL / Python / VRL / Job DAG | Kafka Streams DSL |

流水线跨非 Kafka 系统或想要无 JVM 应用的声明式配置时选 ArkFlow;整条流水线
已在 Kafka 内且接受 JVM 内处理时,Kafka Streams 最强。

## vs Kafka Connect

| 方面 | ArkFlow | Kafka Connect |
| --- | --- | --- |
| 目的 | 处理:变换、有状态 Job、SQL | 在系统之间搬数据 |
| 状态 | 有 checkpoint 的状态、窗口、连接 | 无状态的单记录转换(SMT) |
| 投递 | 引擎级至少一次,带 WAL/精确一次选项 | 各连接器自己的 offset |
| 扩展 | 组件注册表 + UDF | 连接器插件 |

Connect 搬数据;ArkFlow 变换数据。常见路径:当逐记录转换长成有状态逻辑时,
替换基于 Connect 的流水线——参见
[从 Kafka Connect 迁移](/zh-Hans/docs/migration/from-kafka-connect)。

## vs Vector

| 方面 | ArkFlow | Vector |
| --- | --- | --- |
| 侧重 | 通用流处理(状态、SQL、Job) | 可观测数据(logs/metrics/traces) |
| 处理 | SQL、Python、VRL、窗口状态 | VRL remap、transform |
| 持久化 | WAL、checkpoint、精确一次选项 | buffer、磁盘 buffer |
| 拓扑 | 流 + 分布式 Job DAG | 每个 agent 一套拓扑 |

Vector 在带 VRL 的遥测流水线上很强;ArkFlow 在 VRL 与拓扑上重叠,但增加了
SQL、有状态窗口、连接与控制面。VRL 经验可以直接迁移——
[VRL processor](/zh-Hans/docs/components/processors/vrl) 使用同一语言。

## 四者的共同点

流、背压与至少一次默认。决定迁移的差异通常是:部署形态、状态语义与配置面
——因此迁移指南聚焦于配置映射与投递验证。

## 相关页面

- [产品概览](/zh-Hans/docs/about/product-overview)
- [从 Kafka Connect 迁移](/zh-Hans/docs/migration/from-kafka-connect)
- [从 Flink SQL 迁移](/zh-Hans/docs/migration/from-flink-sql)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
