## ADDED Requirements

### Requirement: 数据面连接上限拒绝 SHALL 具生产可观测性与文档化容量公式

`NetworkManager` SHALL 持续暴露只读配置上限 `max_connections()` 与累计连接拒绝计数器 `rejected_connections()`，并由运行期可观测层接入生产 Prometheus 导出（见 `data-plane-observability`），不再仅依赖采样日志与单测消费。中英文分布式作业文档 SHALL 提供跨节点 quad 连接数与重放内存预算的 sizing 公式，指导用户配置并行度与 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS`。

#### Scenario: 超限拒绝同时递增生产可见计数器

- **WHEN** 数据面接收端活跃连接已达 `max_connections` 且新连接到达被拒绝
- **THEN** `NetworkManager::rejected_connections()` 单调递增，且该计数直接反映在 `/metrics` 的 `arkflow_data_plane_rejected_connections_total` 中
