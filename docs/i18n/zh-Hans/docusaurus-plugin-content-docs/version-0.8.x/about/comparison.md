---
sidebar_position: 2
description: 与 Redpanda Connect、Arroyo、RisingWave 的七维事实对照——外加与 Flink、Kafka Streams、Kafka Connect、Vector 的事实边界。
---

# 竞品对照

本页有两件工具。**矩阵**回答"流处理引擎之间差在哪"——七个封闭维度，每条事实都取自公开文档并标注访问日期，无法核实的格子如实标注"未验证"而不猜测。**边界**一节回答"ArkFlow 从哪开始、到哪结束"——对照相邻系统，帮你决定迁移什么、保留什么。

两者都是差异陈述，不是计分板：这些产品为不同目标而生，正确的选择取决于你的工作负载。

## 七维矩阵

Redpanda Connect、Arroyo、RisingWave——对比时点 **2026-12-13**。点击任意格子查看事实与来源。

<ComparisonMatrix />

### 维度是怎么选的

七个维度，封闭集合（不加临时行）：部署形态、首个真实管道的上手时间、沙盒/嵌入面、连接器广度、背压与容错语义、许可证、benchmark 可复验性。矩阵遵守的规则：

- **只用公开来源。** 每条事实链接到它被读到的那一页，附访问日期——事实会漂移，日期让声明可审计。
- **未验证优于猜测。** 无法从公开材料核实的格子就如实说。二手评测和营销数字不是来源。
- **标注版本。** 产品迭代快；矩阵说明每列描述的是哪个时点。
- **中性措辞。** 陈述差异；不排名、不贬损——迁移决策需要事实，不需要喝彩。
- **不自造数字。** ArkFlow 自己的格子引用仓库与文档；benchmark 声明遵循披露协议，[v0.7.0 基线](/zh-Hans/docs/develop/benchmark)只描述实测的 Apple M1 Pro / macOS 机器，不用于和其他产品比较。

## 事实边界

### 对 Apache Flink

| 维度 | ArkFlow | Flink |
| --- | --- | --- |
| 部署 | 单二进制；可选 Hub–Agent 控制面 | 集群运行时（JobManager/TaskManager） |
| SQL 方言 | DataFusion SQL，默认按批执行 | Flink SQL，带流式专有语义 |
| 事件时间 | 在作业源上声明；水位线、允许迟到 | 丰富的事件时间层 |
| 状态 | 内嵌 KV 存储，检查点写对象存储 | RocksDB/堆状态后端 |
| 语言面 | YAML + SQL + Python/VRL UDF | Java/Scala/Python API |
| 运维模型 | 流（线性）与作业 DAG | DataFlow 程序 |

单进程 + YAML 配置 + 内嵌状态够用就选 ArkFlow；需要它的规模、生态或 Flink SQL 语义就选 Flink。

### 对 Kafka Streams

| 维度 | ArkFlow | Kafka Streams |
| --- | --- | --- |
| 形态 | 独立进程，任意连接器 | 嵌入 JVM 应用的库 |
| 源/汇 | Kafka + 众多其他 | 仅 Kafka（Kafka 中心） |
| 配置 | 声明式 YAML | 代码 |
| 处理 | SQL / Python / VRL / 作业 DAG | Kafka Streams DSL |

管道跨非 Kafka 系统、或想要无 JVM 应用的声明式配置时选 ArkFlow；整条管道已经在 Kafka 里且可接受 JVM 内处理时，Kafka Streams 最强。

### 对 Kafka Connect

| 维度 | ArkFlow | Kafka Connect |
| --- | --- | --- |
| 定位 | 处理：变换、有状态作业、SQL | 在系统间搬数据 |
| 状态 | 检查点状态、窗口、join | 逐记录无状态转换（SMT） |
| 投递 | 引擎级至少一次，带 WAL/精确一次选项 | 连接器各自管位点 |
| 扩展 | 组件注册中心 + UDF | 连接器插件 |

Connect 搬数据；ArkFlow 变换数据。常见模式：逐记录转换长成有状态逻辑时，替换基于 Connect 的管道——见[从 Kafka Connect 迁移](/zh-Hans/docs/migration/from-kafka-connect)。

### 对 Vector

| 维度 | ArkFlow | Vector |
| --- | --- | --- |
| 焦点 | 通用流处理（状态、SQL、作业） | 可观测性数据（日志/指标/追踪） |
| 处理 | SQL、Python、VRL、窗口状态 | VRL remap、变换 |
| 持久化 | WAL、检查点、精确一次选项 | 缓冲、磁盘缓冲 |
| 拓扑 | 流 + 分布式作业 DAG | 单 agent 单拓扑 |

Vector 做遥测管道配 VRL 很出色；ArkFlow 在 VRL 与拓扑上重叠，但增加了 SQL、有状态窗口、join 与控制面。VRL 经验直接迁移——[VRL 处理器](/zh-Hans/docs/components/processors/vrl)用的是同一门语言。

## 它们共同拥有的

流、背压、至少一次默认。真正决定迁移的通常是：部署形态、状态语义、配置面——迁移指南因此聚焦配置映射与投递验证。

## 相关页面

- [产品总览](/zh-Hans/docs/about/product-overview)
- [从 Kafka Connect 迁移](/zh-Hans/docs/migration/from-kafka-connect)
- [从 Flink SQL 迁移](/zh-Hans/docs/migration/from-flink-sql)
- [输入投递语义](/zh-Hans/docs/build/delivery-semantics)
- [基准测试](/zh-Hans/docs/develop/benchmark)——矩阵诚实规则背后的可复现性协议。
