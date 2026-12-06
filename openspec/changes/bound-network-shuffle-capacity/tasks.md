## Phase 1: 跨节点 Quad 计数与节点容量上报

- [ ] 1.1 在 `crates/arkflow-core/src/executor/remote/manager.rs` 为 `NetworkManager` 增加只读访问器 `pub fn max_connections(&self) -> usize`，并在 `crates/arkflow-core/src/job.rs`（或 `executor/remote`）实现共享纯函数 `count_remote_edge_quads(plan: &JobPlan, task_nodes: &BTreeMap<String, String>) -> BTreeMap<String, NodeShuffleDemand>`，补充拓扑计数单测（共位为 0、2 节点 16×16 交换、多边叠加、多对一汇聚）。
- [ ] 1.2 在 `crates/arkflow-server/src/hub/wire.rs` 的 `RegisterRequest` 与 `NodeResource` 添加 `#[serde(default, skip_serializing_if = "Option::is_none")] pub data_plane_max_connections: Option<usize>`；更新 `crates/arkflow-server/src/agent/session.rs` 注册时上报 `manager.max_connections()` 及 `crates/arkflow-server/src/hub/nodes.rs` 保存该字段（未上报的旧 Agent 保持 `None`）。

## Phase 2: Hub 放置期与 Agent 建图期双侧容量校验

- [ ] 2.1 在 `crates/arkflow-server/src/hub/placement.rs` 的 `PlacementStrategy::Split` 分支加入入站 quad 容量校验：结合本作业入站 quad 与同节点已部署活跃 split 作业的入站 quad，对比节点有效上限（`data_plane_max_connections.unwrap_or(256)`），超限时 fail-closed 返回明确错误（指名 `node_id`、需求连接数、节点上限与调优指引）。
- [ ] 2.2 在 `crates/arkflow-server/src/agent/kernel.rs` 的 split Job 启动前加入本节点入站 quad `<= manager.max_connections()` 兜底校验，超限时返回 `Error::Config` 不启动任务。
- [ ] 2.3 补充 Hub 与 Agent 单元测试：提交超限 split 放置（如节点 `max_connections = 4` 但跨节点入站 quad = 6，或两个 split 作业叠加超限）时被明确拒绝且错误含节点名/数量/上限；调大节点 `data_plane_max_connections` 后同一作业放行；未上报上限的旧 Agent 按默认 256 生效。

## Phase 3: `arkflow_data_plane_rejected_connections_total` 指标布线

- [ ] 3.1 在 `crates/arkflow-server/src/agent/kernel.rs` 暴露 `JobRuntime::data_plane_rejected_connections()` 并将 `"data_plane_rejected_connections"` 写入 `JobRuntime::metrics()`；在 `crates/arkflow-server/src/metrics.rs` 渲染单节点 `arkflow_data_plane_rejected_connections_total` counter 与 Hub per-node `arkflow_data_plane_rejected_connections_total{node="<id>"}` counter（租约过期停止导出）。
- [ ] 3.2 补充指标测试：触发 `NetworkManager` 连接拒绝后，断言 Agent `/metrics` 与 Hub `/metrics` 均导出 `# TYPE arkflow_data_plane_rejected_connections_total counter` 且计数值与 `rejected_connections()` 一致；节点过期后 Hub 停止导出该节点序列。

## Phase 4: Sizing 文档与全量门禁

- [ ] 4.1 更新英文文档 `docs/docs/build/distributed-jobs.md` 与 `docs/docs/operate/observability.md`：补充 `split` 放置的「并行度 × 跨节点连接数」公式、重放内存预算公式（`outbound_quads × max_pending_bytes`）、`ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` 调优说明以及 `arkflow_data_plane_rejected_connections_total` 指标文档。
- [ ] 4.2 同步更新中文文档 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/build/distributed-jobs.md` 与 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/operate/observability.md`，与英文版语义逐项对齐。
- [ ] 4.3 运行全量门禁：`cargo test -p arkflow-core`、`cargo test -p arkflow-server`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo fmt --check`、`pnpm docs:check`。
