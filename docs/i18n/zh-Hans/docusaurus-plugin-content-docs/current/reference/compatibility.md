---
sidebar_position: 8
description: 版本支持矩阵、引入与弃用的接口面，以及 0.2 → 0.8 升级路径。
---

# 兼容与升级矩阵

未版本化文档描述当前开发线。版本化文档是发布快照，可能不含后来引入的组件。
本页是这套策略背后的矩阵：每个受支持版本包含什么、哪些接口面被引入或弃用，
以及受支持的升级路径。

## 版本支持矩阵

| 版本 | 状态 | 重点 | 升级路径 |
| --- | --- | --- | --- |
| **0.8.x** | 已发布（当前稳定版） | `arkflow-agent` MCP 独立发行包与 Agentic Ops、可搬迁内置 CPython/PyArrow 运行时、Linux DWARF 瘦身、输入结束水位线推进、`memory` 输入支持省略配置 | 自 0.7.x——见 [0.8.0 发布说明](/zh-Hans/docs/releases/0.8.0) |
| **0.7.x** | 已发布 | 舰队加固（每节点凭据、mTLS、标签、审批、限流、HA）、特性门控构建、持久 DLQ、Iceberg 输出、pause/resume、split 放置、Python SDK、OpenAPI 生成的 API 参考 | 自 0.6.x——见 [0.7.0 发布说明](/zh-Hans/docs/releases/0.7.0) |
| **0.6.x** | 已发布 | 统一执行内核（流编译为 JobSpec）、Job DAG、事件时间窗口、嵌入式 KV 状态、checkpoint/savepoint、本地 + S3 WAL、精确一次 Kafka(L3)、控制面（Hub/Agent/控制台） | 自 0.5.x——文档路由见[路由迁移表](/zh-Hans/docs/migration/routes) |
| **0.5.x** | 已发布 | WAL 持久化、投递语义加固、背压模型 | 自 0.3.x |
| **0.3.x** | 已发布（较旧） | 组件目录扩展、元数据列 | 自 0.2.x |
| **0.2.x** | 已发布（较旧） | 首个稳定的 YAML 配置面 | — |

早于 0.7.x 的快照英文优先；current 树、0.8.x 与 0.7.x 随附 zh-Hans。

## 引入与弃用的接口面

权威变更列表是仓库的
[CHANGELOG](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md)；本表
映射最可能影响升级的接口面。

| 接口面 | 引入 | 弃用/变更 | 说明 |
| --- | --- | --- | --- |
| `health_check.hub_url`（单个） | 0.6.x | 改名为 `hub_urls`（列表）——旧键校验失败并给出迁移提示 | Agent 多 Hub 故障切换 |
| 旧式 `join` / `sliding_window` 缓冲 | 0.6 前 | 流编译期拒绝并给出迁移提示 | 改用 Job DAG join 算子 |
| 旧执行器（`SingleComputeJobRunner`、线性流执行器） | — | 0.6.x 移除（统一内核） | 无配置面 |
| 连接器 cargo feature | 0.7.0 | — | 默认特性集合与 0.6 一致 |
| `arkflow-server` CLI 用法错误 | 0.7.0 | 未知参数/坏配置现在退出 `2`，不再静默启动 | 破坏性；见发布说明 |
| 审计访问控制 | 0.7.0 | `GET /audit` 强制 `ReadAudit` + `audit` scope | operator 角色得到 `403` |
| 向量输出批次语义 | 0.7.0 | 文档化的行级 upsert/幂等契约 | 见 [qdrant 原子性](/zh-Hans/docs/components/outputs/qdrant#batch-atomicity-and-idempotency) |
| Python SDK | 0.7.0 | 实验性——任何版本都可能破坏 | 固定版本 |
| `arkflow-agent` MCP 服务与独立包 | 0.8.0 | 四平台独立归档、`install.sh`、Homebrew tap、`list_approvals`、`--version` | 版本与 ArkFlow 发行版一致；见 [Agentic Ops](/zh-Hans/docs/operate/control-plane/agentic-ops) |
| 原生发行归档 | 0.8.0 | 内置可搬迁 CPython 3.13 与 PyArrow 运行时；Linux 剥离 DWARF 调试信息 | 保持 `python/` 与 `arkflow`/`arkflow-server` 同目录 |
| 输入结束水位线推进 | 0.8.0 | 输入结束时合格水位线继续推进，打开的窗口得以关闭并冲刷 | 修复有界输入下窗口停滞问题 |
| `memory` 输入配置 | 0.8.0 | 支持省略配置块 | 向后兼容 |

## 升级路径

### 0.7.x → 0.8.x

从 0.7.x 升级无破坏性配置或 API 变更。备份状态目录与 Hub 存储，使用
`arkflow --config <file> --validate` 和 `arkflow-server check-config` 校验配置，
并参考 [0.8.0 发布说明](/zh-Hans/docs/releases/0.8.0)。使用原生归档时请将随附的
`python/` 目录保留在 `arkflow` 与 `arkflow-server` 同级目录；将 `arkflow-agent`
升级到匹配的 `0.8.0`，并将容器镜像更新到 `v0.8.0`、Helm Chart 更新到 `0.3.0`。

### 0.6.x → 0.7.x

按[0.7.0 发布说明](/zh-Hans/docs/releases/0.7.0)安排停机窗口。停分布式作业，停止并隔离所有 0.6 Agent，摘除旧 Hub 写入，保留用 0.6 可恢复的数据库原生备份。启动 0.7 Hub 后只启动 0.7 Agent，核对所有预期节点及测试作业的输出，再恢复生产。

### 0.5.x → 0.6.x

0.6 在统一内核上重建了引擎。流保持 YAML 形态；YAML 中声明的 job 现在经
JobSpec 流水线编译。检查：

- 旧式 `join`/`sliding_window` 缓冲（编译期拒绝并提示）——迁移到 Job DAG
  算子；
- `health_check.hub_url` → `hub_urls`;
- 文档路由已变（见[路由迁移表](/zh-Hans/docs/migration/routes)）。

### 0.3.x / 0.2.x → current

一次升级一个小版本线，每步都跑 `--validate`；自 0.2 起配置 schema 已大幅
扩展。迁移前请阅读各中间版本的 changelog 破坏性变更段。

## 阅读版本敏感页面

当组件、配置键、API 端点或投递保证是版本敏感的，请用版本下拉框并确认该版本
的发布说明。只出现在 current 树的特性不能假定存在于更旧快照中。

## 维护兼容性说明

行为变更、配置键改名或端点弃用时，请添加兼容性说明。在路由迁移正式宣布前
保留旧路由或迁移桩；路径变更记录在
[路由迁移表](../migration/routes.md)。

## 相关页面

- [发布说明](/zh-Hans/docs/releases/)
- [版本策略](/zh-Hans/docs/reference/versioning)
- [路由迁移表](/zh-Hans/docs/migration/routes)
- [已知限制](/zh-Hans/docs/reference/known-limitations)
