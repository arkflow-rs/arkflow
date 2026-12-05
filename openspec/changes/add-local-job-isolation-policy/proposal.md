## Why

单进程 standalone 模式下，YAML 顶层声明的多个本地 `jobs` 彼此缺乏故障隔离（`PRODUCT-ITERATION-2026-11-22.md` 登记项 `PA-P1-09`）：

1. **启动期一败拖垮全进程**：`crates/arkflow-core/src/engine/mod.rs:243-263` 中，本地 Job 串行等待 `startup_rx`；任一 Job 在连接外部上游或打开资源阶段失败，引擎会立刻调用 `local_jobs_token.cancel()`、停止全部已启动的 Streams 与兄弟 Jobs，并退出进程。
2. **运行期一败拖垮全进程**：`crates/arkflow-core/src/engine/mod.rs:272-283` 中，只要 `local_job_failure_rx` 收到任意一个本地 Job 的运行错误，引擎立刻取消 `local_jobs_token`、关闭全部 Streams 与兄弟 Jobs，并将健康态置为未就绪后以 `Err` 退出。
3. **与同进程 Stream 语义不对称**：同一配置文件里的 `streams` 已由 `RuntimeManager` 独立监管（单 Stream 失败仅将自身置为 `failed`，不影响其他 Stream，见 `openspec/specs/stream-runtime-control/spec.md:22-28`）；而单进程多 Job 部署时，一个远端上游抖动或坏作业就会打挂同进程里的全部健康作业，运维方只能退回到"一作业一容器"或忍受频繁整进程重启。
4. **缺少策略配置与隔离态可观测性**：`EngineConfig`（`crates/arkflow-core/src/config.rs:408-422`）及生成的配置 Schema（`crates/arkflow-core/src/component/mod.rs:373-460`、`docs/static/config-schema.json`）没有本地 Job 失败策略字段；被隔离或重启中的本地 Job 也缺少对应的状态与重启/失败计数导出。

## What Changes

- **新增顶层配置 `job_failure_policy`（默认 `fail_fast` 保持 100% 向后兼容）**：
  - 支持三种策略模式，既支持简洁字符串写法（`fail_fast` / `isolate` / `restart`），也支持面向 `restart` 的对象调参写法（`{ mode: restart, max_restarts, initial_backoff_ms, max_backoff_ms }`）：
    - `fail_fast`（默认）：与现行语义逐位一致——任一本地 Job 启动或运行失败立即中止引擎并返回错误；保留作为 v1.0 默认策略（契合 Kubernetes/systemd 由外部编排器整进程拉起的语义）。
    - `isolate`：任一本地 Job 在启动（资源连接）或运行期失败时，仅将该 Job 标记为终态 `Failed` 并记录错误日志与状态，不取消 `local_jobs_token`，同进程其余本地 Jobs 与 Streams 继续正常运行。
    - `restart`：任一本地 Job 在启动或运行期失败时，由该 Job 独立的监管循环按有界指数退避自动重启（默认 `initial_backoff_ms: 1000`、`max_backoff_ms: 30000`、`max_restarts: 5`）；若重启后持续健康运行达到 `max_backoff_ms` 则重置退避步长与连续失败计数；达到 `max_restarts` 上限后转为终态 `Failed` 并隔离（不拖垮健康兄弟作业）。退避等待监听引擎取消令牌，收到关停信号立即退出。
  - **配置校验保持前置 fail-fast**：`EngineConfig::job_specs()` 与 `validate_config()` 的静态/结构校验（语法错误、重复 Job ID、非法算子/未注册组件、无效 `job_failure_policy` 参数如 `max_restarts == 0` 或 `max_backoff_ms < initial_backoff_ms`）在任何策略下均于启动前拒绝。
- **独立 per-Job 监管与 `eos_termination` 兼容**：
  - 将 `crates/arkflow-core/src/engine/mod.rs:196-302` 的本地 Job 执行封装为 per-Job 监管任务，按策略分发启动失败与运行失败。
  - 保留 `with_eos_termination(true)`（嵌入式 Python SDK）行为：在 `fail_fast` 下与现状完全一致；在 `isolate` / `restart` 下等待所有兄弟 Job 与 Stream 自然收敛后再结束，不因单个失败 Job 提前掐断兄弟 Job。
- **本地 Job 生命周期状态与低基数指标导出**：
  - 在 `RuntimeManager` 上维护本地 Job 的轻量化生命周期快照（`job_id`、`state: Starting|Running|Restarting|Succeeded|Failed`、`restarts`、`last_error`），并在 Prometheus `/metrics` 导出两条低基数计数器：`arkflow_job_restarts_total{job="<id>"}` 与 `arkflow_job_failures_total{job="<id>"}`（复用既有 `arkflow_job_*` 词表与封闭标签集）。
  - 明确 `/ready` 就绪态：启动阶段结束后，若存在至少一个处于运行/启动中或已正常完成的工作负载（或配置本身无本地 Job）则就绪；若配置了本地 Job、无 Stream 且所有本地 Job 在启动阶段全部立即进入终态 `Failed`（仅可能在 `isolate` 下发生），`/ready` 保持未就绪并给出稳定原因。
- **配置 Schema 与中英文文档同步**：
  - 更新 `build_config_schema()`（`crates/arkflow-core/src/component/mod.rs`）并重新生成 `docs/static/config-schema.json`；
  - 更新中英文顶层配置参考文档，写清 `fail_fast` / `restart` / `isolate` 三种策略的适用场景、参数默认值、与 `v1.0` 默认值（`fail_fast`）说明。

## Capabilities

### New Capabilities

（无新增 capability；全部增量合入既有运行时与可观测规格。）

### Modified Capabilities

- `stream-runtime-control`: 新增本地 Job 失败隔离策略（`job_failure_policy`: `fail_fast` / `restart` / `isolate`）的校验规则、启动/运行期监管语义、有界指数退避重启与取消感知要求，以及与 `eos_termination` 和 `/ready` 的交互边界。
- `data-plane-observability`: 扩展本地内核 Job 指标词表，新增低基数计数器 `arkflow_job_restarts_total` 与 `arkflow_job_failures_total`（仅带 `job` 标签）。

## Impact

- **受影响代码**：
  - `crates/arkflow-core/src/config.rs`（新增 `JobFailurePolicy` / `LocalJobRestartConfig` 及 `EngineConfig.job_failure_policy` 字段与校验）
  - `crates/arkflow-core/src/configuration.rs`（`validate_config` 校验 `job_failure_policy` 约束）
  - `crates/arkflow-core/src/engine/mod.rs`（per-Job 监管循环、策略分发、就绪态与 `eos_termination` 协调）
  - `crates/arkflow-core/src/runtime.rs`（`LocalJobStatus` / `LocalJobState` 轻量化状态注册表，供测试与可观测层读取）
  - `crates/arkflow-core/src/component/mod.rs`（`build_config_schema()` 新增顶层 `job_failure_policy` schema）
  - `crates/arkflow-server/src/metrics.rs`（渲染 `arkflow_job_restarts_total` 与 `arkflow_job_failures_total`）
- **不变量保持**：默认策略 `fail_fast` 保证未配置该字段的所有现有配置、示例、测试与嵌入式 Python SDK 行为逐字节/逐语义不变；不改动 Hub–Agent 协议或分布式 Job 调度逻辑。
- **受影响文档与门禁**：
  - `docs/docs/reference/configuration.md` 与 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/reference/configuration.md`
  - `docs/docs/operate/observability.md` 与中文对应页（补充两条新指标说明）
  - `docs/static/config-schema.json`（经 `ARKFLOW_REGENERATE_DOCS=1` 再生）

## Non-goals

- **不改变 Hub–Agent 分布式 Job 的恢复与再调度语义**：分布式 Job 已有 Hub 侧 reconciliation / placement / pause-resume / rebalance 生命周期管理，`job_failure_policy` 仅作用于单进程 standalone 配置中顶层 `jobs:` 声明的本地 Job。
- **不做单 Job 粒度的差异化策略覆写（不修改 `JobSpec`）**：本轮只在 `EngineConfig` 顶层提供一个统一的 `job_failure_policy`，避免把 standalone 进程级运维策略污染到 Hub 共享的 `JobSpec` 契约中。
- **不为本地 Job 新增 HTTP 启停管理 API 或 Console 页面**：standalone 本地 Job 的交互式生命周期管理不在本变更范围内；本变更仅提供进程级故障隔离/自动重启与状态/指标可观测性。
- **不做无限重启（`max_restarts: unlimited`）或自定义抖动分布**：`restart` 始终受有界重试上限与退避封顶保护；若需永不退出的进程重启循环，应使用 `fail_fast` 交由外部编排器（systemd/Kubernetes）接管。
