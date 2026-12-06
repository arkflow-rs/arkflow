## ADDED Requirements

### Requirement: Data-plane rejected connection counter export

当节点启用跨节点 shuffle 数据面时，进程 `/metrics` 端点 SHALL 导出低基数计数器 `arkflow_data_plane_rejected_connections_total`（声明 `# TYPE arkflow_data_plane_rejected_connections_total counter` 与 `# HELP` 元数据，反映 `NetworkManager::rejected_connections()` 累计值）。Agent SHALL 通过节点报告将该累计值上报至 Hub，Hub `/metrics` 端点 SHALL 为每个租约有效且启用数据面的节点导出 `arkflow_data_plane_rejected_connections_total{node="<node_id>"}`，并在节点租约过期或注销后停止导出。该指标 MUST NOT 携带源地址、对端 ID 或错误消息等高基数标签。

#### Scenario: Agent 与 Hub 同步导出连接拒绝计数

- **WHEN** 节点 `node-1` 的数据面因连接上限拒绝了 2 次连接，采集器分别抓取该节点 `/metrics` 与 Hub `/metrics`
- **THEN** 节点导出 `arkflow_data_plane_rejected_connections_total 2`，Hub 导出 `arkflow_data_plane_rejected_connections_total{node="node-1"} 2`，且均声明为 `counter`

#### Scenario: 节点租约过期后 Hub 停止导出该序列

- **WHEN** `node-1` 租约过期且不再上报
- **THEN** Hub `/metrics` 不再包含 `arkflow_data_plane_rejected_connections_total{node="node-1"}`
