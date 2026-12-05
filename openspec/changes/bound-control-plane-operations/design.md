## Context

控制面当前在单机内存层（`arkflow-core/src/runtime.rs`）与 Hub 持久化层（`arkflow-server/src/hub/`）存在三处无界或分叉点：
1. `OperationStore` 使用 `BTreeMap<String, OperationRecord>` 并在超过 `MAX_OPERATIONS = 256` 时删 `keys().next()`（`runtime.rs:82-86, 115-119`），按字符串字典序删除且无视 `Queued`/`Running` 状态；
2. `create_rollout`（`hub/rollout.rs:19-26`）与 `submit_config_approval`（`hub/approval.rs:40-49`）未限制 `node_ids.len()`，而舰队硬上限是 `MAX_NODES = 256`；`upsert_job_as`（`hub/jobs.rs:26-105`）未限制总 Job 数；
3. `Hub::mark_stale`（`hub/nodes.rs:1781-1816`）把过期节点的活跃操作改成 `NodeUnavailable` 后只改了内存，未调用 `persist_operation`（`hub.rs:314`），导致 Hub 重启后与 DB 分叉。

## Goals / Non-Goals

### Goals
1. `OperationStore` 任何时候都绝不驱逐 `Queued` 或 `Running` 操作；驱逐仅针对终态操作，严格按完成时间（最旧优先）回收。
2. Rollout 与 Approval 目标数均以 `MAX_ROLLOUT_TARGETS = MAX_NODES`（256）封顶，超限在写存储前以明确的 `400` 错误拒绝；Hub 新增 Job 总数以 `MAX_HUB_JOBS = 1024` 封顶（已存在 Job 更新不受影响）。
3. `Hub::mark_stale` 将所有转为 `NodeUnavailable` 的操作同步持久化至 `StorageBackend`，保证重启或 HA 切换后状态一致。

### Non-Goals
- 不改写 `StorageBackend` trait 或新增 SQL 迁移。
- 不改变既有 HTTP API 路径或错误码字段结构（`invalid_rollout` / `invalid_approval_request` 保持不变）。
- 不改变 `cp_operations` 已有的 24h/4096 周期性历史清扫策略。

## Decisions

### Decision 1: `OperationStore` 终态时间驱逐策略

- 抽取私有辅助 `fn evict_terminal_to_capacity(operations: &mut BTreeMap<String, OperationRecord>, target_len: usize)`：
  - 当 `operations.len() >= MAX_OPERATIONS` 时，在插入新操作前把表内终态操作裁剪到 `MAX_OPERATIONS - 1`（若存在足够终态记录）；
  - 候选集仅包含 `matches!(record.state, OperationState::Succeeded | OperationState::Failed | OperationState::Cancelled)`；
  - 排序键：`(record.finished_at_ms.unwrap_or(record.created_at_ms), record.created_at_ms, record.id.as_str())` 升序，确保时间最旧的终态操作最先被驱逐（而非 `"op-10" < "op-2"` 的字典序）；
  - 若所有现有条目均为 `Queued` 或 `Running`（无任何终态可驱逐），允许集合暂时超出 `MAX_OPERATIONS` 而不删除活跃操作；待后续有操作结束且有新插入（或达到上限）时，`while operations.len() >= MAX_OPERATIONS` 循环一次性把多余终态清回到 `MAX_OPERATIONS - 1`，实现自收敛有界。
- 同时核查 `OperationStore::complete` / `fail` / `cancel` 路径：若当前 `operations.len() > MAX_OPERATIONS`（之前因全活跃短暂溢出），在操作转为终态时顺手调用一次 `evict_terminal_to_capacity(operations, MAX_OPERATIONS)`，避免溢出在无新创建时长期滞留内存。

### Decision 2: Hub 目标数与 Job 总数上限

- 在 `crates/arkflow-server/src/hub.rs`（紧邻 `MAX_NODES = 256`）定义：
  - `pub const MAX_ROLLOUT_TARGETS: usize = MAX_NODES;`（256）
  - `pub const MAX_HUB_JOBS: usize = 1024;`
- **Rollout 与 Approval 校验**：
  - 在 `Hub::create_rollout`（`hub/rollout.rs`）与 `Hub::submit_config_approval`（`hub/approval.rs`）检查：
    ```rust
    if node_ids.len() > MAX_ROLLOUT_TARGETS {
        return Err(HubError::Invalid(format!(
            "rollout target count {} exceeds maximum {}",
            node_ids.len(),
            MAX_ROLLOUT_TARGETS
        )));
    }
    ```
  - 放在查存储（`get_config_version_content`）之前，保证超大请求零 DB I/O 快败。
  - `api/rollouts.rs:61` 自动映射为 `400 Bad Request` + `code: "invalid_rollout"`；`api/config_approvals.rs:66` 自动映射为 `400 Bad Request` + `code: "invalid_approval_request"`。
  - 顺手删除 `hub/approval.rs:63-73` 与 `41-49` 重复的空/去重检查。
- **Hub Job 总数上限**：
  - 在 `Hub::upsert_job_as`（`hub/jobs.rs`）写存储/写内存前检查：若目标 `job.job_id` 尚不存在（新建路径）且当前已有 Job 数 `>= MAX_HUB_JOBS`，返回 `HubError::Capacity`（或带上限说明的 `HubError::Invalid`？经检查 `HubError::Capacity` 映射到 `503`/`429` 或 `too_many_jobs`，而对既有 `MAX_NODES` 超限 `hub/nodes.rs` 使用 `HubError::Capacity`——保持一致返回 `HubError::Capacity` 并记录告警；更新已有 `job_id` 永远放行，确保已有作业可升级、暂停与停止）。

### Decision 3: `Hub::mark_stale` 持久化 `NodeUnavailable`

- 在 `crates/arkflow-server/src/hub/nodes.rs:1781-1816`：
  - 在 `self.operations.write().await` 临界区内，把每条被置为 `NodeUnavailable` 的操作 `clone()` 收集到 `Vec<HubOperation>` 中；
  - 释放 `operations` 与 `nodes` 锁后（绝不持锁 await DB I/O！），若 `let Some(storage) = self.storage.as_ref()`：
    - 遍历收集到的 `updated_ops`，逐条调用 `persist_operation(storage, &operation).await`；
    - 单条持久化失败时记录 `tracing::warn!`（不中断其余操作的持久化，因为 `mark_stale` 运行在周期性后台 tick 且无返回值）。
  - 同步检查节点 stale 状态本身是否需要持久化：当前节点重启加载走 `list_nodes`，`mark_stale` 已更新内存节点状态，若存储层无单独 `mark_node_stale` 方法则聚焦操作持久化不扩大写放大（节点重连自然重写，而操作一旦不持久化重启后会永久卡在 `Dispatched`/`Running`）。

## Risks / Trade-offs

- **Risk 1: `mark_stale` 在持锁与释放锁后做异步 DB 写，可能与迟到的 Agent `command_result` 竞争**
  - Mitigation: `mark_stale` 仅在节点租约过期后触发；若 Agent 并发重注册，旧 session token 已失效，不会覆盖同一次操作结果；若采用既有 `persist_operation`（`upsert_operation`），与 `invalidate_job_starts_on_boot_change` 路径完全一致。
- **Risk 2: 现有测试若在 `OperationStore` 依赖 `op-0` 被首先驱逐的顺序假设**
  - Mitigation: 实施时核查 `runtime.rs` 单测；正常按时间创建的终态操作 `op-0` 依然最早完成，新测试显式构造 `op-1..op-260` 跨位数 ID 与活跃 `Running` 条目验证时间序与不驱逐活跃项。

## Migration Plan

- 零破坏性变更、零数据库迁移；重启后自动生效。
- 已有超过 256 个目标的 rollout 不会在正常集群中出现（集群上限本身就是 `MAX_NODES = 256`）。
