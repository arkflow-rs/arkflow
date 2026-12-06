## ADDED Requirements

### Requirement: split 放置 SHALL 在计划与建图期校验跨节点连接容量上限

开启数据面的 Agent 在向 Hub 注册时 SHALL 通过可选字段 `data_plane_max_connections` 上报其生效的 `NetworkManagerConfig::max_connections`；未上报该字段的旧版本 Agent SHALL 在 Hub 侧回落为默认值 `256`。

在 `placement: split` 下发前，Hub SHALL 基于 `JobPlan` 与目标任务映射精确计算每个参与节点承担的跨节点入站 quad 连接数（所有逻辑边中 `src_node != dst_node` 的 `(src_task, dst_task)` 对数），并加上该节点上其余活跃 `split` 作业已占用的入站 quad 连接数；若任一节点总需求超过其有效 `max_connections`，Hub SHALL fail-closed 拒绝该放置并返回明确错误，指明超限节点 ID、所需连接数、节点上限及调优建议，MUST NOT 下发启动命令。

Agent 在启动 `split` 作业前 SHALL 独立复核本节点承担的入站 quad 连接数不超过本地 `NetworkManager::max_connections()`，超限时 SHALL 以配置错误拒绝启动。

#### Scenario: 单作业跨节点入站连接数超过节点上限时在放置期被拒绝

- **WHEN** 两节点集群中节点 `node-b` 上报 `data_plane_max_connections = 4`，而提交的 `split` 作业使 `node-b` 需承接 6 条跨节点入站 quad 连接
- **THEN** Hub 在下发前拒绝该放置，错误信息包含 `node-b`、需求数 `6` 与上限 `4`，且不向任何节点派发 `job_start`

#### Scenario: 多作业叠加超出节点连接上限被拒绝

- **WHEN** 节点 `node-b`（上限 `8`）已运行一个占用 5 条跨节点入站连接的 `split` 作业，随后提交的第二个 `split` 作业又需向 `node-b` 建立 4 条入站连接
- **THEN** Hub 在放置期拒绝第二个作业，错误同时标明新作业需求与已有活跃作业占用

#### Scenario: 旧版未上报上限的 Agent 按默认 256 校验

- **WHEN** 注册请求未携带 `data_plane_max_connections` 字段
- **THEN** Hub 正常接受注册并按默认上限 `256` 执行 `split` 放置容量校验

#### Scenario: Agent 建图期拒绝超限 assignment

- **WHEN** Agent 收到手工或过期下发的 `split` 任务映射，使本节点入站 quad 数超过本地 `max_connections`
- **THEN** Agent 在建图启动前以明确的 `Error::Config` 拒绝执行，不进入运行期连接风暴
