# 变更提案：polish-release-hotpath（发版流水线真资产闭环 + 引擎热路径韧性打磨）

## Why

两路只读快检（item 175 merman / item 176 hogfish）挖出发版链路的 P0 硬伤：**历史 10 个 Release 全部 0 资产**（`release.yml` 引用已退役的 `macos-13`/`macos-14` runner + `:191` 条件逻辑，今天打 `v0.7.0` 仍会复刻 0 资产）；官方安装命令 7 处指向**不存在的 GHCR tag**，Helm chart 默认 tag 裸装即 `ImagePullBackOff`；文档挂着 `pip install arkflow` 空头支票（PyPI 无此包）、crates.io 停在 `0.1.0` 九个月——**诚实红线不允许**。引擎热路径三项实锤：SQL 处理器 `SessionContextPool::new(4)` 硬编码 + 无界内存（大 batch + CROSS JOIN 可 OOM）；DLQ 重试耗尽触发 fatal 熔断时 `NoopAck` 源（如 `file`）该批真实丢失但无处声明、无指标；`file` 输入一次性批读取语义与 Vector file source（tail+checkpoint）不同族却无定性说明。本提案逐项收口。

## What Changes

- **release-engineering（2 ADDED）**：
  - 「容器镜像与 Helm 默认 Tag 对齐」——7 处官方安装命令指向的 GHCR tag SHALL 对齐真实存在的 `v*` tag（或镜像发布同步双 tag）；`deploy/charts/arkflow` 默认 tag 裸装 SHALL 可拉取（补 `helm template` / 拉取一致性校验）
  - 「Release 真资产闭环与诚实发布门禁」——`release.yml` 修复：退役 runner 替换（矩阵与替代决策见 design D1）、`:191` 条件逻辑修复（打 tag 即产真资产）、`cargo publish --dry-run` per-PR CI 门禁（防 workspace 继承字段类回归静默潜伏）、`workflow_dispatch` 发版干跑演练；**PyPI/crates.io 诚实门禁（D2 决策）**：打通真实发布（PyPI OIDC / crates.io 同步）**或**未上架前 README/文档严禁 `pip install arkflow` 类空头命令（改为源码/Release wheel 实证命令）并加校验门禁；注明 `linux/arm64` 多架构镜像已随 PR #1457 合入（polish-facade-distribution D4 提及项对齐，不重写该提案）
- **component-config-honesty（2 ADDED）**：
  - 「SQL 处理器资源边界可配」——解除 `SessionContextPool::new(4)` 硬编码：`pool_size`（缺省 4 向后兼容）、`memory_limit_bytes`（防大 batch + CROSS JOIN OOM）、可选 `query_timeout` + 池占用 gauge 指标
  - 「file 输入一次性语义定性」——**不改造现有 file 组件**：spec 与文档明确其定性为「一次性批读取器（NoopAck、无 offset 持久化、无轮转、重连全量重读致下游重复）」；支持持久化 offset + 日志轮转的流式采集 SHALL 规划为独立新组件 `file_tail`（留后续小版本，不阻塞本轮）
- **input-durability（1 ADDED）**：「DLQ 重试耗尽的数据丢失定性」——重试耗尽触发 fatal 熔断整个 Job 时：at-least-once 源 SHALL NOT 丢数据（重放语义不变），**`NoopAck` 源（如 `file`）该批 SHALL 如实声明为真实丢失**；暴露 `dlq_retry_exhausted` 指标（与提案 1 structured-dlq 的重试预算可配衔接不重复定义——本提案只定性丢失边界与指标，预算可配已在提案 1）
- **specs**：release-engineering（2 ADDED）/ component-config-honesty（2 ADDED）/ input-durability（1 ADDED）三域 delta

## Impact

- **改动面**：`docs/` 7 处安装命令、`deploy/charts/arkflow`、`.github/workflows/release.yml` + 新 publish dry-run workflow、`crates/arkflow-plugin/src/processor/sql.rs`（池配置）、`crates/arkflow-core/src/executor/dlq.rs`（耗尽指标）、`crates/arkflow-plugin/src/input/file.rs`（文档定性）、file 组件 spec/文档页
- **与提案 1/3 边界（零重工）**：DLQ 重试预算可配 = 提案 1 structured-dlq；arm64 镜像 = PR #1457 已合（提案 3 D4 对齐注明）；本提案聚焦发版 P0 与热路径实锤
- **红线**：主人保留清单零触碰、零 x-link、零虚构数字（安装命令指向的 tag/资产必须真实存在——这正是本提案修的东西）
- **明确不做**：file 组件混合语义改造（定性收口 + file_tail 规划替代）；SQL 处理器换分布式执行引擎；PyPI 私有 index；Helm chart 大版本重构（仅默认 tag 修正 + 校验）
