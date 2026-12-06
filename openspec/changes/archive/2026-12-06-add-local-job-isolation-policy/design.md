## Context

当前 `Engine::run_with_cancellation`（`crates/arkflow-core/src/engine/mod.rs:196-302`）把 YAML 顶层 `jobs:` 当作强耦合整体运行：
- 启动循环逐个 `tokio::spawn` 并阻塞等待 `startup_rx`，任意一个 Job 启动失败即取消 `local_jobs_token` 并退出进程（`engine/mod.rs:243-263`）；
- 运行态 `tokio::select!` 监听单一 `local_job_failure_rx`，任意一个 Job 运行失败即撕毁全部 Streams 与兄弟 Jobs 并退出进程（`engine/mod.rs:272-283`）。

与此同时，同进程中的 `streams:` 已经在 `RuntimeManager` 下享有单流故障隔离；嵌入式 Python SDK 又引入了 `eos_termination`（`engine/mod.rs:63, 289-301`），依赖 `JobSettleGuard` 统计所有本地 Job 任务收敛。因此，本次设计必须在**零破坏既有默认行为、零破坏 `eos_termination` 语义、零侵入 Hub `JobSpec`** 的前提下，把本地 Job 失败策略干净地引入 `Engine`。

## Goals / Non-Goals

### Goals
1. 在 `EngineConfig` 顶层新增 `job_failure_policy`（默认 `fail_fast`），支持 `fail_fast`、`isolate`、`restart` 三种策略及 `restart` 的有界退避/次数调参。
2. `fail_fast` 保持与现有代码完全一致的启动失败与运行失败语义，并明确作为 v1.0 默认值。
3. `isolate` 与 `restart` 均确保单个坏 Job（无论是启动连接失败还是运行期错误）不会拖垮同进程的健康兄弟 Job 与 Streams。
4. `restart` 具备确定性的有界指数退避、健康运行窗口重置、取消令牌即时中断、以及耗尽后干净转为隔离终态 `Failed` 的闭环。
5. 提供轻量化本地 Job 状态追踪与两条低基数 Prometheus 计数器（`arkflow_job_restarts_total`、`arkflow_job_failures_total`）。

### Non-Goals
- 不把 `job_failure_policy` 加进 `JobSpec`（避免与 Hub 分布式 Job 模型混淆）。
- 不为本地 Job 暴露新的控制面写接口（如 `/api/v1/local-jobs/{id}/restart`）。
- 不绕过前置静态配置校验（非法配置/重复 ID/未知组件仍在启动前 fail-fast）。
- 不改变 `streams:` 的监管行为。

## Decisions

### Decision 1: `job_failure_policy` 的配置形态与校验规则

- **Rust 类型**（定义于 `crates/arkflow-core/src/config.rs`）：
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  #[serde(untagged)]
  pub enum JobFailurePolicy {
      Mode(JobFailurePolicyMode),
      Detailed(JobFailurePolicyDetailed),
  }
  ```
  或通过自定义 `Serialize`/`Deserialize` 封装为规范的语义枚举：
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub enum JobFailurePolicy {
      FailFast,
      Isolate,
      Restart(LocalJobRestartConfig),
  }

  #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
  pub struct LocalJobRestartConfig {
      #[serde(default = "default_local_job_max_restarts")]
      pub max_restarts: u32,           // default: 5
      #[serde(default = "default_local_job_initial_backoff_ms")]
      pub initial_backoff_ms: u64,     // default: 1_000
      #[serde(default = "default_local_job_max_backoff_ms")]
      pub max_backoff_ms: u64,         // default: 30_000
  }
  ```
- **支持的 YAML/JSON/TOML 写法**：
  - 简写（最常用）：
    - `job_failure_policy: fail_fast`（默认）
    - `job_failure_policy: isolate`
    - `job_failure_policy: restart`（等价于 `max_restarts: 5, initial_backoff_ms: 1000, max_backoff_ms: 30000`）
  - 展开对象写法（仅用于调优 `restart`，或显式 `{ mode: fail_fast }` / `{ mode: isolate }`）：
    ```yaml
    job_failure_policy:
      mode: restart
      max_restarts: 5
      initial_backoff_ms: 1000
      max_backoff_ms: 30000
    ```
  - **强约束校验**：
    - 当 `mode` 为 `fail_fast` 或 `isolate` 时，对象中出现 `max_restarts` / `initial_backoff_ms` / `max_backoff_ms` 或任何未知字段必须拒绝（`deny_unknown_fields` / 显式模式校验）；
    - `max_restarts == 0` 拒绝（报错提示：若不希望重启请改用 `isolate` 或 `fail_fast`）；
    - `initial_backoff_ms == 0` 或 `max_backoff_ms == 0` 拒绝；
    - `max_backoff_ms < initial_backoff_ms` 拒绝。
- **替代方案**：把 `job_failure_policy` 与 `job_restart_max_restarts` / `job_restart_backoff_ms` 拆成多个扁平顶层字段。
  - **否决理由**：扁平字段在 `fail_fast`/`isolate` 下变成无效幽灵键，增加顶层 Schema 噪音且容易误导用户以为生效。单字段字符串/对象双形态既满足 `job_failure_policy: isolate` 的极简体验，又让参数边界严格受限。

### Decision 2: Per-Job 监管循环、启动屏障与退避重置

每个本地 Job 由一个独立的 `tokio::spawn` 监管任务承载（仍持有 1 个 `JobSettleGuard`，在监管任务彻底退出时触发，确保 `eos_termination` 计数精确等于 `self.config.jobs.len()`）：

1. **首次启动通知（`startup_tx`）**：
   - `Engine::run_with_cancellation` 仍对每个 Job 传入一个一次性的 `startup_tx`（只用于首次尝试），保证常规启动顺序可观测：
     - **`fail_fast`**：收到 `Ok(Err(msg))` 或 `Err(_)` 立刻取消 `local_jobs_token`、停全部 Streams、回收句柄并返回 `Err`（与现状逐位一致）。
     - **`isolate`**：收到首次启动失败后，监管任务已将状态标为 `Failed` 并计数 `failures += 1`，`Engine` 记录错误日志但不取消 `local_jobs_token`，继续启动后续本地 Job。
     - **`restart`**：首次尝试失败后，监管任务发送 `Ok(Err(msg))` 通知主启动循环（避免主循环被坏 Job 阻塞在首次重试退避中导致健康兄弟 Job 迟迟无法启动！），监管任务自身立即在后台进入指数退避重启循环，主循环继续启动后续本地 Job。
2. **重启退避与重置算法（`restart` 模式）**：
   - 维护 `consecutive_restarts: u32 = 0`（单次连续故障周期内计数）与当前退避 `delay = min(initial_backoff_ms * 2^(k-1), max_backoff_ms)`（第 1 次重启等待 `initial_backoff_ms`，第 2 次 `2x`，封顶 `max_backoff_ms`，使用 `saturating_mul` 防溢出）。
   - 每次单次运行尝试记录 `started_at = tokio::time::Instant::now()`（注意使用 `tokio::time::Instant` 以兼容 `#[tokio::test(start_paused = true)]` 确定性时间推进测试！）：
     - 若某次尝试正常结束（`Ok(())`，例如有限源到达 EOS）或 `job_token.is_cancelled()`：状态转为 `Succeeded`（取消则为正常退出），监管任务立即结束，**绝不重启已正常完成或被主动取消的 Job**。
     - 若某次尝试失败（`Err(error)`）：
       - 递增总失败计数 `failures += 1`、更新 `last_error`；
       - 若该次尝试已成功通过启动阶段且持续运行 `>= Duration::from_millis(max_backoff_ms)`，视为上次故障已恢复，重置 `consecutive_restarts = 0`；
       - 检查 `if consecutive_restarts >= cfg.max_restarts`：记录耗尽错误日志，将状态置为终态 `Failed`，退出监管任务（不触发 `local_job_failure_rx` 进程退出，隔离该 Job，其余兄弟 Job 继续运行）；
       - 否则 `consecutive_restarts += 1`，计算 `delay`，更新状态为 `Restarting`、递增 `restarts += 1`，并在 `tokio::select! { _ = job_token.cancelled() => return Ok(()), _ = tokio::time::sleep(delay) => {} }` 等待；随后构造全新的 `StreamJobAdapter` 与 `Resource` 进入下一次尝试（确保旧资源在重启前已干净释放，避免 WAL/state 锁冲突）。
3. **运行期 `tokio::select!` 语义**：
   - 仅 `fail_fast` 下，本地 Job 失败才通过 `local_job_failure_tx` 触发整进程退出；
   - `isolate` 与 `restart` 下，监管任务不向 `local_job_failure_tx` 发送整进程终止信号，健康兄弟 Job 与 Streams 持续运行直至外部取消（或在 `eos_termination == true` 时等待全部监管任务自然收敛退出）。
4. **就绪探针（`/ready`）语义**：
   - 启动循环结束后，若 `self.config.streams.is_empty() && !self.config.jobs.is_empty()` 且在 `isolate` 下所有本地 Job 均已在启动期进入终态 `Failed`，则 `health().set_ready(false)`（`set_running(true)` 保持进程存活供排障，但 `/ready` 不误报就绪）；否则（存在至少一个 Stream、或至少一个本地 Job 启动成功/进入后台重启循环、或空配置）按现状调用 `set_ready(true)` + `set_running(true)`。

### Decision 3: 轻量化状态注册表与 Prometheus 指标

- 在 `crates/arkflow-core/src/runtime.rs` 新增：
  - `LocalJobState`（`Starting`、`Running`、`Restarting`、`Succeeded`、`Failed`）
  - `LocalJobStatus`（`job_id: String`, `state: LocalJobState`, `restarts: u64`, `failures: u64`, `last_error: Option<String>`）
  - `LocalJobStatusRegistry`（`Arc<RwLock<BTreeMap<String, LocalJobStatus>>>`），挂在 `RuntimeManager` 上并暴露 `local_job_statuses(&self) -> LocalJobStatusRegistry`（风格与既有 `job_metrics(&self) -> JobMetricsRegistry` 完全对称）。
- 在 `crates/arkflow-server/src/metrics.rs` 渲染数据面指标时读取 `runtime_manager.local_job_statuses().snapshot()`，对每个已注册的本地 Job 导出两条低基数 counter：
  - `arkflow_job_restarts_total{job="<id>"}`（`# TYPE ... counter`）
  - `arkflow_job_failures_total{job="<id>"}`（`# TYPE ... counter`）
  - 标签严格封闭为 `job`（不放错误文本，完全符合 `data-plane-observability` 的 `Bounded label vocabulary` 要求）。

### Decision 4: `eos_termination` 交互一致性

- 当 `self.eos_termination == true`：
  - `fail_fast`：维持 `add-python-embedded-sdk` 既有行为（任一失败立即中止并返回 `Err`）。
  - `isolate` / `restart`：每个本地 Job 监管任务在自然 EOS 或终态 `Failed` 时释放 `JobSettleGuard`，引擎等待所有兄弟 Jobs 与 Streams 收敛完成后退出，不提前取消健康兄弟 Job；若存在已隔离的失败 Job，引擎是否返回 `Ok(())`？返回 `Ok(())` 并通过 `runtime_manager().local_job_statuses()` 暴露各 Job 终态与错误（符合 `isolate` 语义："仅标记该 Job 失败，其它继续"；需要进程以非零退出码失败的场景使用默认 `fail_fast`）。

## Risks / Trade-offs

- **Risk 1: `restart` 重试间隔内若旧 WAL/state backend 未彻底释放会导致连续锁冲突**
  - Mitigation: 监管任务内部每次 `run_job_with_checkpoints_started` 返回后，该作用域内的 `StreamJobAdapter` 与 `Resource` 在进入 `sleep(delay)` 前即被 drop 清理；实施阶段用文件/状态后端本地 Job 做重启回归测试确认第二次尝试能正常重开资源。
- **Risk 2: `EngineConfig` 新增公有字段可能触发 workspace 内直接 struct literal 构造编译错误**
  - Mitigation: `tasks.md` 显式列出全 workspace `EngineConfig {` 构造点排查，补齐 `job_failure_policy: Default::default()`，并确保 `cargo test --workspace --all-targets` 全绿。
- **Risk 3: 修改顶层 `build_config_schema()` 会影响 `docs/static/config-schema.json` 快照测试**
  - Mitigation: 更新 `component/mod.rs` schema 与对应单测，并执行 `ARKFLOW_REGENERATE_DOCS=1` 重新生成 `docs/static/config-schema.json`。
- **Risk 4: 时间驱动测试可能引入慢测或偶发抖动**
  - Mitigation: 退避与健康重置窗口一律使用 `tokio::time::sleep` 与 `tokio::time::Instant`，在单测中通过 `#[tokio::test(start_paused = true)]` 实现毫秒级确定性验证，不依赖真实墙钟等待。

## Migration Plan

- 100% 向后兼容：省略 `job_failure_policy` 等价于 `fail_fast`，所有既有配置文件和运行行为完全不变。
- `v1.0` 默认值仍锁定为 `fail_fast`（适合单容器单作业由编排器接管重启的场景），在文档中清晰推荐多 Job 共进程场景显式选用 `restart` 或 `isolate`。
