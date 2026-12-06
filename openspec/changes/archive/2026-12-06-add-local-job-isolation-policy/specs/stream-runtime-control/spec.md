## ADDED Requirements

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
