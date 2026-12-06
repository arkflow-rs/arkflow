## Phase 1: `OperationStore` 状态 + 时间驱逐修复

- [x] 1.1 在 `crates/arkflow-core/src/runtime.rs` 抽取 `evict_terminal_to_capacity`，修改 `OperationStore::find_or_create`、`OperationStore::create` 以及终态转换路径（`complete`/`fail`/`cancel`）：仅驱逐终态操作（`Succeeded | Failed | Cancelled | TimedOut`），按 `(finished_at_ms.unwrap_or(created_at_ms), created_at_ms, id)` 升序驱逐最旧记录；`Queued` 与 `Running` 永不被驱逐。
- [x] 1.2 在 `crates/arkflow-core/src/runtime.rs` 补充单测：表满（256 条）且存在 `Queued`/`Running` 操作时继续创建新操作，`Queued`/`Running` 均保留不被驱逐；存在跨位数 ID（如 `op-2` 与 `op-10`）的终态记录时按完成时间而非字典序驱逐最旧终态；`TimedOut` 是最旧终态时同样被优先驱逐且活跃操作不受影响；临时溢出后随操作进入终态自动回收至 `MAX_OPERATIONS`。

## Phase 2: Hub Rollout / Approval 目标上限与 Job 总数上限

- [x] 2.1 在 `crates/arkflow-server/src/hub.rs` 定义 `pub const MAX_ROLLOUT_TARGETS: usize = MAX_NODES` 与 `pub const MAX_HUB_JOBS: usize = 1024`。
- [x] 2.2 在 `crates/arkflow-server/src/hub/rollout.rs`（`create_rollout`）与 `crates/arkflow-server/src/hub/approval.rs`（`submit_config_approval`，顺手移除 lines 63-73 重复检查）加入 `node_ids.len() > MAX_ROLLOUT_TARGETS` 校验，超限时返回 `HubError::Invalid`；在 `crates/arkflow-server/src/hub/jobs.rs`（`upsert_job_as`）对新建 Job 加入 `MAX_HUB_JOBS` 上限校验（已有 Job 更新不受限）。
- [x] 2.3 为 Hub 与 HTTP API 补充测试：Rollout 传入 257 个不重复节点返回 HTTP 400 `code: "invalid_rollout"`；Approval 传入 257 个不重复节点返回 HTTP 400 `code: "invalid_approval_request"`；256 个节点正常通过；超过 `MAX_HUB_JOBS` 时新建 Job 被拒而更新既有 Job 仍成功。

## Phase 3: `Hub::mark_stale` 持久化 `NodeUnavailable`

- [x] 3.1 修改 `crates/arkflow-server/src/hub/nodes.rs` 中的 `Hub::mark_stale`：释放内存锁后，将全部转为 `NodeUnavailable` 的操作经 `persist_operation` 写回存储后端（SQLite / PostgreSQL），失败记 warn 不 panic。
- [x] 3.2 补充带持久化存储（SQLite）的重启回归测试：节点上存在 `Dispatched`/`Running` 操作 → 节点租约过期触发 `mark_stale` → 重建 Hub 从同一 SQLite 加载 → 断言加载出的操作状态仍为 `NodeUnavailable` 且带 `finished_at_ms` 与 `"Node lease expired"` 错误信息，无内存/存储分叉。

## Phase 4: 文档与全量门禁

- [x] 4.1 更新中英文文档 `docs/docs/operate/rollout.md`、`docs/docs/operate/control-plane/reconciliation.md` 及 `zh-Hans` 对应页，写明 Rollout/Approval 目标上限（256）、Hub Job 容量上限（1024）与操作表有界驱逐语义。
- [x] 4.2 运行全量门禁：`cargo test -p arkflow-core --lib runtime`、`cargo test -p arkflow-server`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo fmt --check`、`pnpm docs:check`。（PR #1431 CI 全绿：Build and Test / Clippy / Rustfmt / Feature Matrix / docs-check / CodeRabbit 通过）
