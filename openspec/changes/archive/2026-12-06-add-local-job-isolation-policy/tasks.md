## Phase 1: 配置模型、校验与 Schema 导出

- [x] 1.1 在 `crates/arkflow-core/src/config.rs` 新增 `JobFailurePolicy`（`FailFast` / `Isolate` / `Restart(LocalJobRestartConfig)`，默认 `FailFast`）与 `LocalJobRestartConfig`（`max_restarts: 5`、`initial_backoff_ms: 1000`、`max_backoff_ms: 30000`），支持字符串简写与对象形式反序列化（YAML/JSON/TOML 均兼容），并在 `EngineConfig` 中添加 `#[serde(default)] pub job_failure_policy: JobFailurePolicy`；同步补齐 workspace 内所有 `EngineConfig` 结构体字面量构造点。
- [x] 1.2 在 `crates/arkflow-core/src/configuration.rs` 的 `validate_config`（及 `EngineConfig` 校验路径）加入 `job_failure_policy` 约束校验：拒绝 `max_restarts == 0`、`initial_backoff_ms == 0`、`max_backoff_ms == 0`、`max_backoff_ms < initial_backoff_ms` 以及非 `restart` 模式携带重启参数，并补充正反例单测（含 YAML/JSON/TOML 往返测试）。
- [x] 1.3 更新 `crates/arkflow-core/src/component/mod.rs` 的 `build_config_schema()`，在顶层 `properties` 中声明 `job_failure_policy` 的 JSON Schema（字符串枚举 + `restart` 对象 `oneOf`）并更新 `engine_schema_describes_local_jobs` 单测。

## Phase 2: 本地 Job 状态注册表与引擎监管实现

- [x] 2.1 在 `crates/arkflow-core/src/runtime.rs` 新增 `LocalJobState`、`LocalJobStatus` 与 `LocalJobStatusRegistry`（提供 `register`/`set_running`/`record_failure`/`set_restarting`/`set_succeeded`/`set_failed`/`snapshot` 方法），挂载到 `RuntimeManager` 并暴露 `local_job_statuses()` 访问器。
- [x] 2.2 重构 `crates/arkflow-core/src/engine/mod.rs` 的本地 Job 启动与运行循环：按 `self.config.job_failure_policy` 运行 per-Job 监管任务：
  - `fail_fast` 保持启动/运行失败立即中止引擎的既有行为；
  - `isolate` 下单个本地 Job 启动或运行失败仅标记自身 `Failed`，不取消 `local_jobs_token`，兄弟 Job 与 Streams 持续运行；
  - `restart` 下单个本地 Job 启动或运行失败不阻塞兄弟 Job 启动，在自身监管循环内按有界指数退避（使用 `tokio::time::Instant`/`sleep`，监听 `job_token.cancelled()`，健康运行满 `max_backoff_ms` 重置退避与连续次数）自动重启，达到 `max_restarts` 上限后转为终态 `Failed` 并隔离；
  - 维护 `/ready` 就绪边界（全本地 Job 启动即终态失败且无 Stream 时不误报就绪）及 `eos_termination` 收敛语义。

## Phase 3: 可观测指标与行为测试覆盖

- [x] 3.1 在 `crates/arkflow-server/src/metrics.rs` 中读取 `RuntimeManager::local_job_statuses().snapshot()`，导出两条低基数 counter：`arkflow_job_restarts_total{job="<id>"}` 与 `arkflow_job_failures_total{job="<id>"}`（含 `HELP`/`TYPE` 元数据，仅 `job` 标签），补充 metrics 渲染单测。
- [x] 3.2 在 `crates/arkflow-core/src/engine/mod.rs`（或专属集成测试）补充核心策略验证用例（使用 `#[tokio::test(start_paused = true)]` 保持快速确定性）：
  - **两个 local Job，一个启动即失败**：`fail_fast` 下进程按现状返回 `Err` 且兄弟 Job 被停止；`isolate` 下坏 Job 标记为 `Failed`、健康兄弟 Job 持续运行并正常处理数据直至取消；
  - **运行期失败隔离**：两个 local Job 启动成功后其中一个运行期失败，`isolate` 下另一个继续运行；
  - **`restart` 指数退避与上限耗尽**：验证退避间隔按 `initial → 2x → ... → cap(max_backoff_ms)` 增长、达到 `max_restarts` 后转为终态 `Failed` 且兄弟 Job 不受影响、`restarts`/`failures` 计数准确；
  - **退避期间取消即时退出**：处于长退避窗口时触发 `CancellationToken`，引擎立即优雅退出不等待退避结束；
  - **健康窗口重置与正常 EOS 不重启**：运行满 `max_backoff_ms` 后偶发失败重置退避；有限源正常 EOS 结束时状态为 `Succeeded` 且不触发重启。

## Phase 4: 双语文档、Schema 快照与全量门禁

- [x] 4.1 更新英文文档 `docs/docs/reference/configuration.md` 与 `docs/docs/operate/observability.md`：记录顶层 `job_failure_policy` 字段、三种策略（`fail_fast` / `restart` / `isolate`）的适用场景、参数默认值、v1.0 默认策略（`fail_fast`），以及新增的两条本地 Job Prometheus 计数器。
- [x] 4.2 同步更新中文文档 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/reference/configuration.md` 与 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/operate/observability.md`，与英文版语义逐项对齐。
- [x] 4.3 运行 `ARKFLOW_REGENERATE_DOCS=1` 更新 `docs/static/config-schema.json` 与相关快照，并跑通全部门禁：`cargo test -p arkflow-core`、`cargo test -p arkflow-server --lib metrics`、`cargo test -p arkflow-plugin --test docs_inventory_snapshot`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo fmt --check`、以及 `pnpm docs:check`。
