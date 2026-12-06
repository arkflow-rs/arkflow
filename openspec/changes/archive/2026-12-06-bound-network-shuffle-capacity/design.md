## Context

`NetworkManager`（`crates/arkflow-core/src/executor/remote/manager.rs`）对跨节点 shuffle 已实施有界资源保护（默认 `max_connections = 256`、`max_frame_len = 256 MiB`、`max_pending_bytes = 256 MiB`），且内部已维护 `rejected_connections: AtomicU64`（`manager.rs:570, 1231-1250`）。但目前存在两处断层：
1. **事前无准入**：Hub 在 `placement.rs:976-1029` 构造 `split` 放置时没有统计每个目标节点会承受多少条跨节点入站 `(src_task, dst_task)` 连接（quad），也没有对比节点实际配置的 `max_connections`；
2. **事后无指标**：`NetworkManager::rejected_connections()` 只有单测调用，生产环境只能翻日志里的每 100 次采样 `warn!`。

## Goals / Non-Goals

### Goals
1. 准确、确定性地计算任意 `split` 放置下各节点的跨节点入站/出站 quad 数，在 Hub 放置期与 Agent 建图期双侧 fail-closed 拦截超过 `max_connections` 的超限放置。
2. 保持滚动升级兼容：Agent 注册上报 `data_plane_max_connections`（可选字段），旧 Agent 缺失时 Hub 回落默认值 `256`。
3. 把 `NetworkManager::rejected_connections()` 贯通到 Agent `/metrics` 与 Hub `/metrics`（`arkflow_data_plane_rejected_connections_total`）。
4. 在中英文文档提供清晰的「并行度 × 连接数」与内存重放预算 sizing 公式。

### Non-Goals
- 不改写数据面多路复用协议（每跨节点 `(src_task, dst_task)` 仍对应一条独立连接）。
- 不新增独立 dry-run HTTP 路由（复用既有放置校验与错误路径）。
- 不修改默认 `max_connections = 256` 或 `max_pending_bytes = 256 MiB`。

## Decisions

### Decision 1: 跨节点 Quad 计数定义（确定性纯函数）

- 在 `arkflow-core` 或 `arkflow-server/src/hub/placement.rs`（放在 `arkflow-core::job` 或共享辅助处以便 Hub 与 Agent 共用同一实现！）定义：
  ```rust
  #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
  pub struct NodeShuffleDemand {
      pub inbound_quads: usize,
      pub outbound_quads: usize,
  }

  pub fn count_remote_edge_quads(
      plan: &JobPlan,
      task_nodes: &BTreeMap<String, String>,
  ) -> BTreeMap<String, NodeShuffleDemand>
  ```
- 遍历 `plan.spec.edges` 中的每一条逻辑边 `edge`（`from` → `to`）：
  - 找出 `plan.tasks` 中 `operator_id == edge.from` 的全部 `src_task` 与 `operator_id == edge.to` 的全部 `dst_task`；
  - 对每个 `(src_task, dst_task)` 组合，查询 `task_nodes.get(&src_task.id)` 与 `task_nodes.get(&dst_task.id)`；
  - 若 `src_node != dst_node`，则 `demand[src_node].outbound_quads += 1`、`demand[dst_node].inbound_quads += 1`。
- **为何以 `inbound_quads` 对比 `max_connections`**：
  - `NetworkManager` 的 `max_connections` 与 `accepted` 通道容量（`manager.rs:732-733, 1266`）约束的是接收端 `accept_stream` 的并发入站 TCP 连接数；发送端通过 `connect` 发起出站连接不占用本节点的 `active_connections` 接收槽位。因此接收节点 `inbound_quads > node_max_connections` 是精确的硬冲突条件。
  - 同时保留 `outbound_quads` 供日志/诊断与文档内存预算公式（`outbound_quads × max_pending_bytes`）使用。

### Decision 2: Hub 侧单作业与多作业叠加准入 + Agent 侧兜底

- **节点上限来源**：
  - `RegisterRequest` 与 `NodeResource`（`crates/arkflow-server/src/hub/wire.rs`）新增：
    ```rust
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_plane_max_connections: Option<usize>,
    ```
  - `NetworkManager` 新增 `pub fn max_connections(&self) -> usize { self.config.max_connections }`。
  - Agent 开启数据面时在 `RegisterRequest` 填入 `Some(manager.max_connections())`；Hub 在 `NodeResource` 保存该值，放置校验取 `record.resource.data_plane_max_connections.unwrap_or(DEFAULT_DATA_PLANE_MAX_CONNECTIONS)`（`256`）。
- **Hub 放置校验（`crates/arkflow-server/src/hub/placement.rs`）**：
  - 在 `PlacementStrategy::Split` 分支中构建 `task_nodes` 后、生成 `edge_secrets` 与下发 `JobStart` 前：
    1. 计算当前作业 `demand = count_remote_edge_quads(&plan, &task_nodes)`；
    2. 累加同 Hub 上其余 `desired_state == "running"` 且 `placement == Split` 的已放置作业（按其当前 `assignments` 计算，排除本 `job.job_id` 自身）在各节点上已占用的 `existing_inbound`；
    3. 对每个参与节点检查 `existing_inbound.saturating_add(job_inbound) > node_max_connections`：
       - 超限时 fail-closed 返回 `HubError::Invalid`（或 `HubError::Capacity`，与同文件 `placement.rs:981-999` 保持一致使用 `HubError::Invalid` 或 `HubError::Capacity`——注意：`placement.rs:991` 对能力不满足返回 `HubError::Invalid`，但容量不足语义上更清晰的是返回 `HubError::Invalid(format!("split placement exceeds data-plane max_connections on node '{node_id}': requires {needed} inbound connections ({job_inbound} for job '{}' + {existing_inbound} existing), limit is {limit}; reduce parallelism, add nodes, or raise ARKFLOW_DATA_PLANE_MAX_CONNECTIONS", job.job_id))`，既保证 `POST /api/v1/jobs` / 调度的 400 明确携带可操作建议文本，又能直接在客户端与日志中看到具体数值！）。
- **Agent 建图兜底（`crates/arkflow-server/src/agent/kernel.rs`）**：
  - 当 Agent 准备启动一个 `Split` Job 且 `self.data_plane` 存在时，调用同一 `count_remote_edge_quads(&plan, &task_nodes)` 检查本节点的 `inbound_quads <= manager.max_connections()`；超限即返回 `Error::Config(...)` 拒绝启动，防止过期或手工构造的 assignment 在运行期打爆接收端。

### Decision 3: `arkflow_data_plane_rejected_connections_total` 指标布线

- **Agent 侧**：
  - `JobRuntime::metrics(&self)`（`crates/arkflow-server/src/agent/kernel.rs:229-250`）当 `self.data_plane.is_some()` 时写入 `("data_plane_rejected_connections", manager.rejected_connections() as f64)`（并在 `JobRuntime` 暴露只读方法 `data_plane_rejected_connections(&self) -> Option<u64>` 供本地 `/metrics` 渲染）。
  - 本地 Agent `/metrics` 渲染器（`crates/arkflow-server/src/metrics.rs`）在数据面启用时输出：
    ```text
    # HELP arkflow_data_plane_rejected_connections_total Cumulative data-plane shuffle connections rejected by bounded-resource limits.
    # TYPE arkflow_data_plane_rejected_connections_total counter
    arkflow_data_plane_rejected_connections_total <value>
    ```
- **Hub 侧**：
  - Hub `/metrics` 渲染器从活跃（租约未过期）节点的 `node.metrics.get("data_plane_rejected_connections")` 导出：
    ```text
    # HELP arkflow_data_plane_rejected_connections_total Cumulative data-plane shuffle connections rejected by bounded-resource limits.
    # TYPE arkflow_data_plane_rejected_connections_total counter
    arkflow_data_plane_rejected_connections_total{node="<node_id>"} <value>
    ```
  - 当节点租约过期或注销时随其他 per-node 指标一并停止导出（符合 `data-plane-observability` 既有契约）。

## Risks / Trade-offs

- **Risk 1: `count_remote_edge_quads` 对多边拓扑的保守度**
  - 说明：按当前 `remote/manager.rs` 实现，每个 `(job_id, generation, src_task, dst_task)` 四元组确实各自建一条连接，因此按逻辑边累加跨节点 `(src_task, dst_task)` 对数是精确值而非估算。
- **Risk 2: 混布集群（新 Hub + 旧 Agent）**
  - Mitigation: `data_plane_max_connections` 使用 `#[serde(default)]`，旧 Agent 注册反序列化为 `None`，Hub 回落到默认值 `256`（即旧 Agent 未改环境变量时的真实上限）；不破坏升级兼容性。
- **Risk 3: `HubError::Invalid` 与 `reconcile_jobs` 重试交互**
  - Mitigation: `placement.rs:638` 已将 `HubError::Invalid(_)` 与 `HubError::Capacity` 列为确定性放置失败路径，不会触发无限忙循环。

## Migration Plan

- 100% 向后兼容；无需数据库迁移。
- 若现有集群中已有超大 `split` 作业曾靠调高 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` 运行，升级后 Agent 会自动上报其真实调高后的上限，不会被默认 256 误杀。
