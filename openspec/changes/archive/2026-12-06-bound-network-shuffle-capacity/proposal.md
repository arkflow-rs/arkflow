## Why

跨节点 `split` placement 数据面在规模上限校验与拒绝可观测性上存在两处盲区（`PRODUCT-ITERATION-2026-11-22.md` 登记项 `PA-P1-11`）：

1. **计划/放置期不校验跨节点 quad 连接数与 `max_connections` 的容量边界**：
   - `crates/arkflow-core/src/executor/remote/manager.rs:76, 80, 83` 为每个节点设定默认 `max_connections = 256`、单帧上限 `256 MiB`、每条发送 quad 重放缓冲上限 `256 MiB`。
   - 在 `placement: split` 下，每条跨节点 `(src_task, dst_task)` 数据边都会在接收端占用 1 个入站连接槽位。高并行度全互联 exchange（如多条跨节点边叠加或 `16 × 16` 汇聚到单接收节点）会直接打满甚至突破 `max_connections = 256`。
   - 当前 Hub 放置校验（`crates/arkflow-server/src/hub/placement.rs:976-1029`）仅检查目标节点具备 `"network_shuffle"` 能力与 `data_address`，既不知道各节点实际生效的 `max_connections`（`ARKFLOW_DATA_PLANE_MAX_CONNECTIONS`），也没有计算跨节点 quad 数并做容量准入——作业会被静默下发到节点，直到运行期握手被拒、靠日志才发现撞墙。
2. **连接拒绝计数器没有生产指标出口**：
   - `crates/arkflow-core/src/executor/remote/manager.rs:1230-1250` 已实现 `NetworkManager::rejected_connections()` 计数器，但其注释明写着 `/// Cumulative bounded-resource rejection count (tests and future metrics wiring)`：连接超限时每 100 次仅打印一条 `tracing::warn!`，从未接入 Agent `/metrics` 或 Hub 聚合 `/metrics`，运维与告警系统无法观测到数据面连接拒绝。
3. **缺少「并行度 × 跨节点连接数 / 内存预算」的公开容量估算公式**：
   - 用户在配置 `placement: split` 与 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` 时缺少可计算的 sizing 指引。

## What Changes

- **节点上报数据面连接容量上限（向后兼容）**：
  - 在 `RegisterRequest` / `NodeResource`（`crates/arkflow-server/src/hub/wire.rs`）新增可选字段 `#[serde(default)] pub data_plane_max_connections: Option<usize>`，开启数据面的 Agent 在注册时上报生效的 `NetworkManagerConfig::max_connections`；未上报该字段的旧版本 Agent 在 Hub 侧回落到默认值 `256`（`NetworkManagerConfig::default().max_connections`），保证混布升级零破坏。
- **Hub 放置期与 Agent 建图期双侧 quad 连接容量校验（fail-closed）**：
  - 新增纯计算函数 `count_remote_edge_quads(plan, task_nodes)`：按 `plan.spec.edges` 统计每个目标节点承担的跨节点入站 quad 数（`src_node != dst_node` 的 `(src_task, dst_task)` 对数）与出站 quad 数。
  - **Hub 放置准入**（`crates/arkflow-server/src/hub/placement.rs`）：在 `PlacementStrategy::Split` 下发 `JobStart` 前，对每个参与节点校验「本作业入站 quad 数 + 该节点上其余活跃 split 作业已占入站 quad 数」不超过节点有效 `max_connections`；超限时 fail-closed 返回明确错误（指名节点 ID、所需入站连接数、节点上限与调大 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` / 降低并行度 / 扩容节点建议）。
  - **Agent 建图兜底**（`crates/arkflow-server/src/agent/kernel.rs`）：收到 split 任务映射启动前同样校验本节点承担的入站 quad 数不超过本地 `NetworkManager` 的 `max_connections`，防止绕过或过期映射把节点打进运行期连接风暴。
- **接入 Prometheus 指标 `arkflow_data_plane_rejected_connections_total`**：
  - 在 Agent 的 `JobRuntime`（`crates/arkflow-server/src/agent/kernel.rs`）暴露 `data_plane_rejected_connections()` 读取 `NetworkManager::rejected_connections()`；
  - 在 Agent/节点 `/metrics` 导出低基数 counter `arkflow_data_plane_rejected_connections_total`（`# TYPE ... counter`）；
  - 通过 `NodeReport.metrics`（`"data_plane_rejected_connections"`）上报至 Hub，由 Hub `/metrics` 以 `arkflow_data_plane_rejected_connections_total{node="<node_id>"}` 导出（沿用租约过期自动清除语义）。
- **中英文分布式作业文档补充 Sizing 公式**：
  - 在 `docs/docs/build/distributed-jobs.md`、`docs/docs/operate/observability.md` 及对应 `zh-Hans` 文档补充「并行度 × 跨节点连接数」与重放内存预算（`max_pending_bytes × outbound_quads`）的 sizing 公式及 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` 调优指引。

## Capabilities

### New Capabilities

（无新增 capability；全部在既有分布式放置、数据面与可观测规格内增量收口。）

### Modified Capabilities

- `split-placement`: 新增节点上报有效 `data_plane_max_connections` 与 Hub 放置期 / Agent 建图期双侧跨节点 quad 连接上限 fail-closed 校验要求。
- `network-shuffle-data-plane`: 将 `NetworkManager::rejected_connections()` 的生产可观测契约纳入规格，并明确单作业与多作业并发下跨节点 quad 连接计数公式。
- `data-plane-observability`: 新增数据面连接拒绝计数器 `arkflow_data_plane_rejected_connections_total`（单节点无额外高基数标签；Hub 侧带 `node` 标签）。

## Impact

- **受影响代码**：
  - `crates/arkflow-core/src/executor/remote/manager.rs`（暴露只读 `max_connections(&self) -> usize` 访问器，复用已有 `rejected_connections(&self) -> u64`）
  - `crates/arkflow-server/src/hub/wire.rs`（`RegisterRequest` / `NodeResource` 可选 `data_plane_max_connections` 字段，`#[serde(default)]`）
  - `crates/arkflow-server/src/hub/nodes.rs`（注册时保存节点 `data_plane_max_connections`）
  - `crates/arkflow-server/src/hub/placement.rs`（`count_remote_edge_quads` + Hub 侧单作业及活跃叠加连接上限准入校验）
  - `crates/arkflow-server/src/agent/{session.rs,kernel.rs}`（注册携带上限、启动前本节点入站 quad 校验、指标上报 `data_plane_rejected_connections`）
  - `crates/arkflow-server/src/metrics.rs`（渲染 `arkflow_data_plane_rejected_connections_total` 与 Hub per-node 版本）
- **不变量保持**：`colocated` 默认放置零变化；旧版未上报 `data_plane_max_connections` 的 Agent 经默认值 `256` 平滑兼容；不改动数据面线协议帧格式与 `MAX_FRAME_LEN`。
- **受影响文档**：
  - `docs/docs/build/distributed-jobs.md`、`docs/docs/operate/observability.md` 及其 `zh-Hans` 对应页。

## Non-goals

- **不动态调高 `max_connections` 或做自动连接多路复用重构**：本变更解决的是"显式容量校验 + 拒绝可观测 + Sizing 公式"，不重写一 quad 一 TCP 连接的现有数据面传输模型。
- **不在本变更中自动调低作业并行度**：超限时 fail-closed 给出明确错误和调优指引，由操作者或编排侧决定降并行度、加节点还是调大 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS`。
- **不做本机大规模 32×32 实测压测基准**：sizing 公式基于确定性的图拓扑 quad 计数与配置字节预算推导，不依赖压测阈值门禁。
