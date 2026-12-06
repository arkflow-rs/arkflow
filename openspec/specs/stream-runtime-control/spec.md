# stream-runtime-control Specification

## Purpose
TBD - created by archiving change add-control-plane. Update Purpose after archive.
## Requirements
### Requirement: Stable Stream identity
Each configured Stream SHALL have a stable unique ID for runtime commands, API resources, metrics, and events. Legacy configurations without IDs SHALL receive deterministic `stream-<index>` IDs and a migration warning. The runtime registry SHALL assign stream indices from a monotonically increasing counter (never reusing an index after de-registration), so that two concurrently active Streams can never share a derived job ID, state namespace prefix, or checkpoint directory — even after `replace_config` removes and re-registers entries.

#### Scenario: Duplicate IDs are rejected
- **WHEN** a candidate configuration contains two Streams with the same ID
- **THEN** validation fails before any runtime Stream is stopped or replaced

#### Scenario: Legacy configuration is loaded
- **WHEN** a configuration contains Streams without IDs
- **THEN** the Engine assigns deterministic IDs and emits a migration warning

#### Scenario: De-registration and re-registration never reuse an index

- **WHEN** a Stream is de-registered (via `replace_config`) and a new or surviving Stream is subsequently registered
- **THEN** the new registration receives a strictly greater index than every previously assigned index, and its derived job ID / state namespace prefix cannot collide with any concurrently active Stream

### Requirement: Per-Stream lifecycle supervision
The runtime manager SHALL track each Stream independently with state, a per-Stream cancellation mechanism, and a supervised task handle. Startup failures SHALL be reported before readiness, and shutdown timeouts SHALL leave the Stream in a recoverable terminal or failed state rather than permanently stopping lifecycle commands in `Stopping` or `Restarting`.

#### Scenario: One Stream fails
- **WHEN** one Stream task exits with an error
- **THEN** that Stream becomes `failed`, its latest error is retained, and unrelated Streams continue running

#### Scenario: Engine shuts down
- **WHEN** the Engine receives its shutdown signal
- **THEN** the runtime manager requests shutdown for every Stream and waits for their tasks to finish or reports a bounded shutdown failure while updating each Stream state

#### Scenario: Startup fails
- **WHEN** graph construction or resource connection fails before a local Job starts
- **THEN** readiness is not reported and the temporary adapter/resources are closed

#### Scenario: Shutdown times out
- **WHEN** a Stream task does not exit within the shutdown timeout
- **THEN** the manager aborts it, records the timeout, and transitions the entry to a recoverable `failed` or `stopped` state

### Requirement: Stream start, stop, and restart
The runtime manager SHALL support starting, stopping, and restarting individual Streams with correct lifecycle semantics: start launches a fresh supervised task; stop requests shutdown and awaits the task; restart stops then starts with one cancellation cycle. A `stop` request issued while a `restart` is in progress SHALL NOT produce an inconsistent state where `stop` reports success while the Stream is left Running.

#### Scenario: Concurrent stop during restart does not leave a Running stream

- **WHEN** a `restart` is initiated and a concurrent `stop` arrives during the restart's stop phase
- **THEN** the `stop` completes without error (the restart's internal stop fulfils the stop intent), and the final state reflects the last-initiated intent — the `stop` never silently resurrects a stopped Stream into Running

#### Scenario: Stop and restart are individually correct

- **WHEN** `stop` is called on a Running Stream (no concurrent restart)
- **THEN** the Stream transitions to Stopped and its task has exited

- **WHEN** `restart` is called on a Running Stream (no concurrent stop)
- **THEN** the Stream's previous task exits, a fresh task launches, and restart metrics increment

### Requirement: Runtime metrics and recent errors
The runtime manager SHALL expose non-blocking counters and gauges for Stream state, input/output activity, processing errors, connector errors, restarts, and recent error events.

#### Scenario: Metrics are updated during processing
- **WHEN** a Stream receives, processes, or writes a batch
- **THEN** the corresponding counters change without awaiting the control API or metrics endpoint

#### Scenario: Prometheus scrape
- **WHEN** a Prometheus client requests `/metrics`
- **THEN** the response contains low-cardinality metrics labeled by stable Stream and stage identifiers

### Requirement: Runtime startup failure SHALL be terminally observable
If dry-run, graph construction, resource connection, or local Job startup fails after the runtime enters `Starting`, the runtime SHALL transition to `Failed` before returning the error. A later start MAY retry only through an explicit new lifecycle operation.

#### Scenario: Dry-run fails while starting
- **WHEN** the runtime's temporary adapter or WAL dry-run returns an error
- **THEN** the runtime state becomes `Failed`, the error is retained, and a subsequent start is not rejected merely because the old state remains `Starting`

### Requirement: Stream and Job resources SHALL close in dependency order
The runtime SHALL close processors/sinks, source connectors, temporary resources, state backends, and WAL flushers according to their ownership dependencies. Close operations SHALL be idempotent and close/flush errors SHALL remain observable to the owning lifecycle operation.

#### Scenario: WAL-backed Stream is replaced
- **WHEN** a running WAL-backed Stream is stopped before a replacement starts
- **THEN** the source closes, pending WAL entries flush, the flusher and WAL handle release, and the replacement can reopen the same path

### Requirement: Source reconnect observes cancellation

Source reconnect attempts and their backoff SHALL select on the owning cancellation token. A source that cannot reconnect SHALL stop promptly when its stream is stopped, restarted, or cancelled, and SHALL release its WAL and connector resources.

#### Scenario: Stop during repeated reconnect failures

- **WHEN** every reconnect attempt fails and the stream cancellation token is triggered during backoff
- **THEN** the source loop exits without waiting for the full retry delay and the normal close path runs

### Requirement: Processor pools join before chain shutdown

When processor parallelism is greater than one, cancellation and normal chain completion SHALL close submissions, propagate cancellation to workers and the collector, and await pool termination before processors, outputs, or state backends are closed.

#### Scenario: Cancel while a worker is processing

- **WHEN** a stream is cancelled while a processor worker and collector still have in-flight deliveries
- **THEN** the pool is joined before `finish_chain` closes the processors, with no worker publishing after resource shutdown

### Requirement: Worker failures survive drain and EOS

The processor pool SHALL propagate worker and collector failures through `drain()` and the chain's EOS path. A chain SHALL NOT report successful completion when a worker failed or an output/acknowledgement error was dropped during drain.

#### Scenario: Worker fails as input closes

- **WHEN** an input closes while a worker has just returned a fatal processing error
- **THEN** EOS drain returns that failure and the chain reports failure instead of silently succeeding

### Requirement: Startup failures close real resources

If real stream graph or resource startup fails before the graph takes ownership of the source and sink, the runtime SHALL explicitly close the real adapter and all resources it opened before returning the error.

#### Scenario: Restart after startup failure

- **WHEN** a durability-enabled stream fails during real graph construction or resource connection
- **THEN** the WAL flusher and adapter lock are closed before `start()` returns, and a subsequent start can reopen the same WAL path

### Requirement: Local Job failure isolation policy (`job_failure_policy`)

`EngineConfig` SHALL 支持可选顶层字段 `job_failure_policy`，控制单进程 standalone 模式下顶层 `jobs:` 本地 Job 发生启动（资源连接）或运行失败时的隔离与恢复行为；省略时 SHALL 默认为 `fail_fast`（亦作为 v1.0 默认值），保证既有配置与行为完全兼容。

`job_failure_policy` SHALL 支持以下三种模式：
- `fail_fast`（默认）：任一本地 Job 启动或运行失败 SHALL 立即取消同进程其余本地 Jobs 与 Streams，并以错误终止引擎运行。
- `isolate`：任一本地 Job 启动或运行失败 SHALL 仅将该 Job 标记为终态 `Failed` 并记录错误与状态，MUST NOT 取消或中止同进程其余本地 Jobs 或 Streams；引擎 SHALL 保持运行直至外部取消（或在 `eos_termination` 模式下等待其余工作负载自然收敛）。
- `restart`：任一本地 Job 启动或运行失败 SHALL 由该 Job 独立的监管任务按有界指数退避自动重启，MUST NOT 阻塞同进程其余本地 Jobs 的启动或拖垮已运行的兄弟工作负载。支持字符串简写 `restart` 与对象形式 `{ mode: "restart", max_restarts, initial_backoff_ms, max_backoff_ms }`（默认值：`max_restarts = 5`、`initial_backoff_ms = 1000`、`max_backoff_ms = 30000`）。退避时长 SHALL 按 `min(initial_backoff_ms * 2^(attempt-1), max_backoff_ms)` 增长；若重启后的尝试在通过启动阶段后持续运行不少于 `max_backoff_ms`，连续失败次数与退避步长 SHALL 重置；当连续重启次数达到 `max_restarts` 且再次失败时，该 Job SHALL 转入终态 `Failed` 并被隔离，不再继续重启，且 MUST NOT 终止兄弟工作负载。

静态配置校验（语法、重复 Job ID、未知组件、非法策略参数）在所有模式下均 SHALL 在启动前 fail-fast 拒绝。配置校验 SHALL 拒绝 `max_restarts == 0`、`initial_backoff_ms == 0`、`max_backoff_ms == 0`、`max_backoff_ms < initial_backoff_ms`，以及在 `fail_fast`/`isolate` 模式下携带重启参数。

正常完成（例如有限源到达 EOS）或因引擎取消令牌停止的本地 Job MUST NOT 触发重启。`restart` 的退避等待 SHALL 监听引擎取消令牌，在收到取消信号时立即退出监管循环而不等待退避计时结束。当配置包含本地 Job、无 Stream，且在 `isolate` 下全部本地 Job 均于启动阶段进入终态 `Failed` 时，进程就绪态 SHALL 保持未就绪。

#### Scenario: 默认 fail_fast 保持现行退出语义

- **WHEN** 配置包含 2 个本地 Job 且未设置 `job_failure_policy`（或显式设为 `fail_fast`），其中一个 Job 启动即失败
- **THEN** 引擎立即取消另一个本地 Job 与所有 Streams，并以该失败错误退出

#### Scenario: isolate 模式下启动失败不拖垮兄弟 Job

- **WHEN** 配置 `job_failure_policy: isolate` 且包含 2 个本地 Job，Job A 启动即失败、Job B 配置合法
- **THEN** Job A 被标记为 `Failed` 并保留错误信息，Job B 正常启动并持续运行直至引擎被取消

#### Scenario: isolate 模式下运行期失败不拖垮兄弟 Job

- **WHEN** 配置 `job_failure_policy: isolate` 且 2 个本地 Job 均已运行，随后 Job A 在运行期发生致命错误
- **THEN** Job A 转入 `Failed`，Job B 与同进程 Streams 不受影响继续处理数据

#### Scenario: restart 模式有界指数退避并在耗尽后隔离

- **WHEN** 配置 `job_failure_policy: { mode: restart, max_restarts: 3, initial_backoff_ms: 100, max_backoff_ms: 250 }` 且 Job A 每次启动/运行均失败、Job B 正常
- **THEN** Job A 按 `100ms → 200ms → 250ms` 退避共重启 3 次（不阻塞 Job B 启动与运行），第 3 次重启仍失败后 Job A 转入终态 `Failed` 停止重试，Job B 继续正常运行

#### Scenario: restart 模式退避期间响应取消立即退出

- **WHEN** Job A 在 `restart` 模式下进入 `30s` 退避等待期间，引擎收到取消信号
- **THEN** 监管任务立即结束并完成资源清理，无需等待 `30s` 退避超时

#### Scenario: 正常完成到达 EOS 不触发重启

- **WHEN** 配置 `job_failure_policy: restart` 且有限源本地 Job 正常处理完毕到达 EOS
- **THEN** 该 Job 标记为 `Succeeded` 且重启次数保持为 0

#### Scenario: 非法 restart 参数在校验阶段被拒绝

- **WHEN** 配置 `max_restarts: 0` 或 `max_backoff_ms < initial_backoff_ms` 或在 `isolate` 模式下附加 `max_restarts`
- **THEN** 配置校验在启动任何组件之前以明确的 `Error::Config` 拒绝

### Requirement: The Engine SHALL support an opt-in EOS-bounded termination mode
The `Engine` SHALL accept a non-serialized builder option that enables an EOS-bounded termination mode, under which `Engine::run_with_cancellation` returns once **every** registered stream task and local Job task has settled — settled meaning the task ended, whether successfully or with an error. Settlement SHALL be observed through a notification from the stream supervisor, and the engine SHALL NOT repurpose the bounded shutdown join as the completion wait. In this mode the engine SHALL still stop all resources in dependency order and SHALL return the first task failure if any occurred. With the default mode, behavior SHALL be unchanged: the engine keeps its daemon semantics (returns only on cancellation or local-Job failure). The option SHALL NOT be part of the serialized configuration: no new YAML-visible key SHALL be introduced and the generated configuration schema SHALL be unchanged.

#### Scenario: Finite pipeline terminates the engine
- **WHEN** a stream whose source reaches EOS runs on an engine configured with the EOS-bounded termination mode
- **THEN** `run_with_cancellation` returns after the stream's graph drains (in-flight batches delivered, state committed), without any cancellation being requested

#### Scenario: Task failure surfaces in bounded mode
- **WHEN** one stream task ends with an error while the EOS-bounded mode is enabled
- **THEN** the engine stops remaining resources and returns that error rather than hanging

#### Scenario: Default mode unchanged
- **WHEN** the standalone binary runs with default configuration
- **THEN** the engine behaves exactly as today: it does not exit because streams completed, and shutdown remains cancellation-driven

#### Scenario: A long healthy pipeline is not killed by the bounded mode
- **WHEN** a finite stream runs longer than the runtime manager's shutdown-join timeout under the EOS-bounded mode
- **THEN** the engine keeps waiting for its natural completion instead of aborting it at that timeout

#### Scenario: Configuration surface unchanged
- **WHEN** the configuration schema is regenerated after this change
- **THEN** it is byte-identical to the artifact before the change (the option is builder-level only)

### Requirement: The Engine's signal watchers SHALL be suppressible
The `Engine` SHALL accept a non-serialized builder option controlling whether `run_with_cancellation` installs the process-global SIGINT/SIGTERM watchers (`spawn_signal_watchers`); the option SHALL NOT be a YAML-visible key. With the default, behavior SHALL be unchanged. With watchers suppressed, the engine SHALL NOT install any signal handler and shutdown SHALL be driven exclusively by the provided cancellation token — the embedding host owns signal semantics.

#### Scenario: Default watchers unchanged
- **WHEN** the standalone binary runs with default configuration and receives SIGINT
- **THEN** the engine cancels and drains exactly as today

#### Scenario: Suppressed watchers leave signals to the host
- **WHEN** an embedded host runs the engine with watchers suppressed and the host process receives SIGINT
- **THEN** the engine has installed no signal handler, the host's own handling (e.g. CPython KeyboardInterrupt) proceeds, and the engine shuts down only via its cancellation token

