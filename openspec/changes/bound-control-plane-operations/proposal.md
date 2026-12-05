## Why

控制面在长稳运行与大规模请求下存在三处有界性与持久化一致性漏洞（`PRODUCT-ITERATION-2026-11-22.md` 登记项 `PA-P1-10`）：

1. **`OperationStore` 按键字典序驱逐，会误删运行中（`Queued`/`Running`）操作**：
   - `crates/arkflow-core/src/runtime.rs:82-86`（`find_or_create`）与 `crates/arkflow-core/src/runtime.rs:115-119`（`create`）在表满（`MAX_OPERATIONS = 256`）时直接执行 `operations.keys().next()` 并移除。
   - 存在两个实质缺陷：① `BTreeMap<String, OperationRecord>` 按 ID 字典序排序（`"op-10"` 排在 `"op-2"` 之前），并非时间顺序；② 未过滤操作状态，处于 `Queued` / `Running` 的在途操作会被直接踢出内存，导致后续 `claim_for_dispatch`、状态推进或客户端查询返回 404，造成操作静默丢失。
2. **Rollout / Approval 目标节点列表与 Hub Job 总数无显式上限**：
   - `crates/arkflow-server/src/hub/rollout.rs:19-26`（`create_rollout`）与 `crates/arkflow-server/src/hub/approval.rs:40-49`（`submit_config_approval`）校验了非空与去重，但均未限制 `node_ids.len()` 上限（仅受 HTTP 4 MB body 限制），而 Hub 自身舰队上限为 `MAX_NODES = 256`（`crates/arkflow-server/src/hub/nodes.rs:98`）。恶意或误构造的超大目标列表可一次写入上万条 `cp_rollout_targets` 行拖慢持久化与协调循环。
   - 类似地，`crates/arkflow-server/src/hub/jobs.rs:26-105`（`upsert_job_as`）对新增 Job 总数未设显式上界。
3. **`Hub::mark_stale` 将租约过期节点上的操作置为 `NodeUnavailable` 后未持久化**：
   - `crates/arkflow-server/src/hub/nodes.rs:1781-1816` 中，`mark_stale()` 把所有活跃操作（`Queued | Dispatched | Acknowledged | Running`）在内存 `self.operations` 中更新为 `NodeUnavailable` 并写入 `finished_at_ms` 与 `error`，但完全没有调用 `persist_operation`（定义于 `crates/arkflow-server/src/hub.rs:314`）。
   - 结果：Hub 重启或 HA 主备切换后，持久层仍将这些操作加载为 `Dispatched`/`Running`，导致重启前后内存与存储状态分叉、产生幽灵在途操作。

## What Changes

- **修复 `OperationStore` 驱逐语义（按状态 + 时间，永不驱逐活跃操作）**：
  - 将 `crates/arkflow-core/src/runtime.rs` 中 `find_or_create` 与 `create` 的驱逐逻辑统一抽为 `evict_terminal_if_needed`：仅从终态记录（`Succeeded | Failed | Cancelled | TimedOut`）中选择最旧的一条（按 `(finished_at_ms.unwrap_or(created_at_ms), created_at_ms, id)` 升序）驱逐。
  - `Queued` 与 `Running` 操作**永不被驱逐**；若瞬时活跃操作数超过 `MAX_OPERATIONS`（256），允许短时超额保留而不丢失在途操作，并在后续操作进入终态后逐步回收至 `MAX_OPERATIONS` 以内。
- **为 Rollout / Approval 目标数与 Hub Job 总数设显式上界**：
  - 在 Hub 侧定义 `MAX_ROLLOUT_TARGETS: usize = MAX_NODES`（256，与舰队上限一致）：`Hub::create_rollout`（`hub/rollout.rs`）与 `Hub::submit_config_approval`（`hub/approval.rs`）在 `node_ids.len() > MAX_ROLLOUT_TARGETS` 时于写存储前 fail-closed 返回 `HubError::Invalid`（分别经既有映射返回 HTTP 400 `invalid_rollout` 与 `invalid_approval_request`，错误信息明确给出实际数量与上限 `256`）；同时清理 `hub/approval.rs:63-73` 的重复空/去重校验。
  - 在 `Hub::upsert_job_as`（`hub/jobs.rs`）为新建 Job 设上限 `MAX_HUB_JOBS: usize = 1024`（仅拦截创建新 Job ID，已存在 Job 的版本更新与状态修改不受影响），超限时 fail-closed 返回 `HubError::Capacity`。
- **`Hub::mark_stale` 持久化 `NodeUnavailable` 状态迁移**：
  - `Hub::mark_stale`（`crates/arkflow-server/src/hub/nodes.rs:1781-1816`）在释放内存写锁后，对所有被置为 `NodeUnavailable` 的操作调用 `persist_operation(storage, &operation)` 写回持久层（SQLite / PostgreSQL），存储写入失败时记录错误日志不 panic，确保重启与 HA 切换后操作终态与内存完全一致。
- **中英文运维文档更新**：
  - 在 `docs/docs/operate/rollout.md`、`docs/docs/operate/control-plane/reconciliation.md` 及中文对应页写明 Rollout/Approval 目标上限（256）、Hub Job 容量上限（1024）与 `OperationStore` 终态驱逐规则。

## Capabilities

### New Capabilities

（无新增 capability；全部在既有控制面规格内增量补齐有界性与持久化契约。）

### Modified Capabilities

- `control-plane-reconciliation`: 新增 `OperationStore` 永不驱逐 `Queued`/`Running` 且按终态完成时间驱逐的要求；新增 `Hub::mark_stale` 将 `NodeUnavailable` 终态同步持久化至 `StorageBackend` 及 Hub Job 总数上限的要求。
- `control-plane-rollout`: 新增 Rollout 目标节点数上限（`MAX_ROLLOUT_TARGETS = 256`）与超限返回 `invalid_rollout` 的校验要求。
- `configuration-approval`: 新增配置审批请求目标节点数上限（`MAX_ROLLOUT_TARGETS = 256`）与超限返回 `invalid_approval_request` 的校验要求。

## Impact

- **受影响代码**：
  - `crates/arkflow-core/src/runtime.rs`（`OperationStore::evict_terminal_if_needed`）
  - `crates/arkflow-server/src/hub/rollout.rs`（`MAX_ROLLOUT_TARGETS` 校验）
  - `crates/arkflow-server/src/hub/approval.rs`（`MAX_ROLLOUT_TARGETS` 校验 + 清理重复检查）
  - `crates/arkflow-server/src/hub/jobs.rs`（`MAX_HUB_JOBS` 校验）
  - `crates/arkflow-server/src/hub/nodes.rs`（`mark_stale` 持久化 `NodeUnavailable` 操作）
- **不变量保持**：无数据库 schema 迁移、无 wire 协议变更、无破坏性 HTTP 错误码变更（沿用既有 `invalid_rollout` / `invalid_approval_request` / `capacity` 契约）。
- **受影响文档**：
  - `docs/docs/operate/rollout.md`、`docs/docs/operate/control-plane/reconciliation.md` 及其 `zh-Hans` 对应页。

## Non-goals

- **不引入可配置的多租户配额体系**：`MAX_ROLLOUT_TARGETS = 256` 与 `MAX_HUB_JOBS = 1024` 沿用 `MAX_NODES = 256` 的常量边界设计，不新增动态配额表或 API。
- **不改造 Hub 存储 actor 并发模型**：`PA-P2-05`（PostgreSQL 并发池）属迭代 3 规模化议题，不在本变更内。
- **不将单机 `OperationStore` 改为磁盘持久化**：单机控制面操作表保持有界内存结构，本变更仅修正其驱逐语义确保在途操作不丢失。
