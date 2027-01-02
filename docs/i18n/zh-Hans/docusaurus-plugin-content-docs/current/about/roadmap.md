---
sidebar_position: 3
title: 路线图
description: ArkFlow 的走向——近期已发布、进行中、评估中的方向，附诚实出处。
---

# 路线图

本页以与文档其余部分相同的诚实规则陈述 ArkFlow 的走向：**已发布**意味着你装到的版本里就有；**进行中**意味着存在公开、可核验的信号（issue、分支）；**评估中**意味着方向在评估、没有承诺。不承诺日期——没有计划兜底的日期是虚构。发布以 [changelog](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md) 与[发布说明](/zh-Hans/docs/releases/0.7.0)为准。

## 近期已发布——0.7.0

[0.7.0 发布](/zh-Hans/docs/releases/0.7.0)收束了生产就绪这一波。要点：

- **机群运维**：逐节点凭据与 mTLS、带恢复产物捕获的作业暂停/恢复、按标签定向的发布、带审计的配置审批、速率限制。
- **结构化 DLQ**：算子级 `on_error` 策略、固定死信信封、行级隔离、熔断器、DLQ 指标。
- **持久化阶梯**：对象存储 WAL 保留与崩溃安全回收；Iceberg 输出（以 Kafka 源位点实现精确一次）；事务型 Kafka（L2/L3）。
- **合身的构建**：连接器家族特性门禁，`engine-minimal` 面向边缘与自定义镜像。
- **基准测试**：套件在 CI 运行（[#87](https://github.com/arkflow-rs/arkflow/issues/87)）。[v0.7.0 实测基线](/zh-Hans/docs/develop/benchmark)来自一台运行 macOS 的 Apple M1 Pro 笔记本，不代表其他平台的吞吐。

## 进行中

今天就能核验的信号——每条附 issue：

- **WASM 编译管道**——浏览器沙盒（[Playground](/zh-Hans/playground)）可检查流水线结构，并回放本地输入源、JSON/CDC 转换、批内 SQL 过滤、聚合与自连接、批处理和临时流窗口。完整 SQL 查询和外部服务仍需原生 ArkFlow（[#88](https://github.com/arkflow-rs/arkflow/issues/88)）。
- **社区连接器提案**——开放的 enhancement issue（如新增输出端目标 [#274](https://github.com/arkflow-rs/arkflow/issues/274)）走正常的 issue 分诊流程。

## 评估中

正在评估的方向，只作为方向陈述——不是承诺：

- **中心化密钥存储。** Hub 侧密钥材料 + 节点本地解析（今天 `${secret:}`/`${env:}` 在派发时于各节点解析）；见[已知限制](/zh-Hans/docs/reference/known-limitations)。
- **WAL 高可用。** 跨节点的复制/共识 WAL；今天的替代是对象存储 WAL，或前置一个持久可重放源。
- **更深的 CDC 信封。** 当前 JSON codec 之外的 Avro/Protobuf Debezium 信封。
- **处理器工具箱扩充。** 当 SQL/VRL/Python 对某个高频模式明显过重时，增设一等处理器。

其中每一项同时也是一条带替代方案的[已知限制](/zh-Hans/docs/reference/known-limitations)——那页是"ArkFlow 今天不做什么"的权威清单，与本页联动更新。

## 如何影响它

- 开一个或投票给一个 [issue](https://github.com/arkflow-rs/arkflow/issues)——场景优先的描述胜过功能清单。
- 贡献：[贡献指南](/zh-Hans/docs/contribute)覆盖组件模式、文档门禁与评审流程。
- 也可以盯住 release 看实际落地——[changelog](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md) 是地面真相；本页是地图，不是疆域。
