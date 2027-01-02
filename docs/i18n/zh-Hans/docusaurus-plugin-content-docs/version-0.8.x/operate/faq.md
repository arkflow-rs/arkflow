---
sidebar_position: 8
description: 安装、版本、性能与控制面的常见问题。
---

# FAQ

最常见的问题集中在四组。需要带日志特征与命令的症状式诊断，请使用
[故障排查](/zh-Hans/docs/operate/troubleshooting)。

## 安装

### 我需要哪个二进制？

`arkflow` 是引擎；`arkflow-server` 是控制面 Hub。单机流水线只需要 `arkflow`。
舰队需要两者，以及每个计算节点上一个以 Agent 模式运行的 `arkflow` 进程
(`health_check.hub_urls`)。参见[安装](/zh-Hans/docs/get-started/install)。

### ArkFlow 需要 JVM、Python 或集群吗？

不需要。引擎是 Rust 二进制，可单机运行。Python 可选：`python` processor 需要
带 `connectors-python` 的构建，嵌入式 Python SDK 是独立 wheel
（[源码构建与 wheel 安装](/zh-Hans/docs/sdk/python/install-and-wheels)）。集群可选，只在控制面场景需要。

### 为什么文档里的配置报「requires the … feature」?

你运行的是特性门控构建。带该连接器家族重建，或使用默认二进制。错误会指明
缺失的 feature。参见[特性门控构建](/zh-Hans/docs/build/feature-gating)。

### 能在 Docker 或 Kubernetes 中运行吗？

可以。镜像与 Helm chart 见 [Docker](/zh-Hans/docs/operate/docker) 与
[Helm](/zh-Hans/docs/operate/helm)。chart 支持 standalone、Agent 与
control-plane 模式。

## 版本

### 应该运行哪个版本？

运行最新稳定版。未版本化文档描述开发线；已发布快照请用版本下拉框。
[兼容矩阵](/zh-Hans/docs/reference/compatibility)列出引入与弃用的接口面。

### 如何升级舰队？

跨 0.6/0.7 时，先停分布式作业，再停止全部旧 Agent 并阻止重连。摘除旧 Hub 写入，保留能用 0.6 恢复的数据库原生备份。启动新版 Hub 后只启动已升级的 Agent，验证测试作业再恢复生产。见[0.7.0 发布说明](/zh-Hans/docs/releases/0.7.0)。

### Python SDK 稳定吗？

不稳定。它是**实验性的**:API 可能在任何版本变更或破坏。请固定版本并在升级前
阅读 changelog。参见
[Python SDK 限制](/zh-Hans/docs/sdk/python/limitations)。

### 旧版本文档有中文吗？

0.7.x、0.8.x 与 current 树随附 zh-Hans。更早快照（0.6.x 及以前）英文优先；版本页会
说明。参见[发布说明](/zh-Hans/docs/releases/)。

## 性能

### ArkFlow 每秒能处理多少消息？

没有单一数字：吞吐取决于载荷大小、schema、processor 数量、sink 延迟与持久化
设置。请用自己的数据和[基准测试指南](/zh-Hans/docs/develop/benchmark)测量。
从默认构建开始，再调 `thread_num`、窗口大小与 WAL 设置。

### 为什么 CPU 空闲但吞吐不变？

背压。input worker 阻塞在满的有界通道（1024 批次）上，因为 processor 或 sink
跟不上。检查 `thread_num`、sink 延迟与窗口 flush 大小。参见
[背压与缓冲](/zh-Hans/docs/build/backpressure)。

### 开启 WAL 会降低吞吐吗？

WAL 在确认前增加一次持久写入；代价取决于 `sync` 模式、段大小与存储。
`group_commit` 会摊薄 fsync，对象存储 WAL 增加网络往返。请用实际负载测量并
阅读 [WAL 持久化与性能](/zh-Hans/docs/build/wal)。

### 能实现端到端精确一次吗？

只有 Kafka→Kafka 流水线，配合事务输出与 L3 输入/输出配对才可能；即便如此，
生产者提交后、offset 提交前崩溃仍可能重放，除非配置了 L3。非事务 sink 是
至少一次；请让其幂等。参见[精确一次投递](/zh-Hans/docs/build/exactly-once)。

## 控制面

### 我需要控制面吗？

只有在把多节点当舰队运营（放置、rollout、审计、控制台）时需要。单进程的流或
本地 Job 不需要。

### Hub 与 Agent 是什么？

**Hub** 是带持久存储的权威注册表与命令代理。**Agent** 是每节点进程，负责注册、
上报运行状态并执行命令。两者与健康检查共用同一 HTTP 服务器。参见
[控制面概览](/zh-Hans/docs/operate/control-plane/overview)。

### 为什么 Hub 返回 503?

standby Hub 对 operator/agent 路由返回 `503 hub_standby`；只提供健康/就绪/存活
与指标。`503 stale_leader` 表示写入与领导权接管竞争——对选出的 leader 重试。
参见 [HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)。

### 如何备份控制面？

`arkflow-server backup --from <store> --to <snapshot-file>` 生成一致的
SQLite 格式快照；`restore` 将其导入空存储。两者都是离线命令。参见
[备份与恢复](/zh-Hans/docs/operate/control-plane/backup-restore-dr)。

### 一个主体可以审批自己的配置 rollout 吗？

不可以。审批门禁要求不同主体（`approver_id != requester_id`），且只有 `admin`
持有 `ApproveRollouts`。单一静态凭据身份无法审批自己的提交——启用
`approval_required` 前请配置第二个身份。参见
[密钥与审批](/zh-Hans/docs/operate/control-plane/secrets-and-approvals)。

### API 文档在哪里？

控制面 HTTP API 参考由 OpenAPI 生成：
[HTTP API 参考](/zh-Hans/docs/reference/api)。认证、角色与凭据生命周期请从
[用户与凭据](/zh-Hans/docs/operate/control-plane/users-and-credentials)开始。

## 相关页面

- [故障排查](/zh-Hans/docs/operate/troubleshooting)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
- [术语表](/zh-Hans/docs/reference/glossary)
- [错误码](/zh-Hans/docs/reference/error-codes)
