---
sidebar_position: 4
description: ArkFlow 文档页面。
---

<TrackMark track="unattended-ops" />

# 控制平面运维

Hub 在 `/liveness` 暴露进程存活，在 `/readiness` 暴露存储/恢复就绪状态，在
`/api/v1/operations/status` 提供有界诊断，在 `/api/v1/metrics` 提供 Prometheus 指标。
请将这些运维路由置于所配置的运维令牌边界或经过认证的监控代理之后；
绝不要公开 bearer 令牌、配置载荷、作为指标标签的节点 ID 或作为标签的错误文本。

`/api/v1/metrics` 支持内容协商：默认响应仍为上文的 Prometheus 文本；显式携带 `Accept: application/json`（或 `?format=json`）时返回 Web 控制台渲染的 JSON 聚合 `{"items": [{"node_id", "metrics"}], "aggregate"}`，两个分支都支持 `node_id` 过滤。Hub 还提供 `GET /api/v1/status`——机群聚合的引擎状态（流总量为各注册节点之和，以及 Hub 版本与运行时长）——使控制台客户端在本地与 Hub 模式下看到同一份概览契约。作业详情诊断（`GET /api/v1/jobs/{id}/detail`）只包含已度量的、作业级别的指标（`watermark_lag_ms`、`checkpoint_duration_ms`、`checkpoint_failures`），并将执行节点上报的观测任务状态合并到期望放置之上，显式标记尚未观测的任务，而不是把放置状态当作运行时状态。只读配置报告可通过 Hub 访问：`POST /api/v1/nodes/{node_id}/configuration/validate` 与 `GET /api/v1/nodes/{node_id}/configuration/diff?from&to`——两者都只派发只读节点命令（不产生版本或 rollout 副作用），报告随跟踪操作的 `result` 字段返回。

命令分发指标覆盖从入队到确认的延迟（`arkflow_command_duration_bucket`/`_count`/`_sum`）以及按结果分类的计数器
(`arkflow_command_total`)，标签使用固定的 `command` 与 `outcome` 词表。这些计数器在 Hub
重启时归零，符合 Prometheus 计数器语义。作业生命周期变更(`job_start`、`job_stop`、
`job_checkpoint`、`job_savepoint`)还会以执行者、关联、结果与失败码元数据进行审计。操作员直接触发的派发携带真实 principal id；延迟到节点重连的派发仍保留请求发起人，只有无发起请求的操作使用 `system`；操作身份随持久化记录恢复和重试保留。
审计历史在有界窗口内保留（30 天、10 万条），可在 `/api/v1/audit` 查询。读取要求 `ReadAudit`（admin、viewer 角色具备，operator 返回 `403`）和适用的 `audit` 资源 scope。限定为 `audit=orders` 的凭证可查询 `?resource_id=orders`，不能读取整个集合或其他资源。可选的 `actor`、`action`、`outcome` 精确匹配和包含端点的 Unix 毫秒时间范围 `from_ms` / `to_ms` 与 `resource_id` 在存储层组合，先过滤再取最多 1024 条结果并分页，总数表示该窗口内的匹配记录数；起始时间晚于结束时间返回 `400 invalid_audit_query`。

连续的同类失败写入会被采样聚合为一行：相同 `action` 与 `failure_code` 的连续失败会更新该行的 `sample_count` 与消息标注（「同类 N 条」），而不是逐条追加，持久失败的重派循环因此不会刷爆审计表。`GET /api/v1/audit/summary` 返回同一时间窗内按 `action`、`outcome`、`failure_code` 分组的真实事件计数（采样聚合行按其 `sample_count` 全额计入）。

持久化调和历史同样有界：
终态操作记录、已处理的 outbox 行与终态 Attempt 记录在 24 小时后或超过 4096 行上限后被回收；
pending/failed 检查点记录在 24 小时后被回收；事件只保留最新的 2048 行。
未处理的 outbox 行与活跃的 Attempt 永远不会被回收；一个专用的 60 秒维护任务执行这些保留清理，
因此不会与每秒一次的调和节拍竞争。

作业暂停与恢复属于同一套审计与指标面。两种变更都以 `job.pause` / `job.resume` 审计，记录执行者、目标作业、结果（`accepted`、`rejected` 或 `failed`）以及拒绝时的稳定问题码；把暂停作业落回停止的 `stop` 以 `job.stop` 审计。每次尝试都会计入 `arkflow_job_pause_total{outcome}`，其标签词表是封闭的：`requested`（暂停被接受）、`paused`（静默收敛）、`resumed`（恢复被接受）、`failed`（落工件失败或超过落工件超时）与 `rejected`（变更被拒绝）。相位转移会作为 `job.pause_requested`、`job.pause_retrying`、`job.paused`、`job.resume_requested`、`job.resumed` 与 `job.pause_failed` 广播到事件流（`GET /api/v1/events/stream`）；暂停相位、工件引用、时间与发起人可在作业记录与详情中看到。由于暂停相位及其保留期 pin 属于持久化状态，两种变更在 volatile Hub 上不可用，会返回 `503 pause_requires_durable_storage`。

身份管理也在同一审计面上。`user.create`、`user.update`、`user.delete`、`user.revoke_tokens`、`credential.create`、`credential.rotate` 与 `credential.revoke` 会记录执行者、目标用户/凭证与结果（`accepted`/`rejected`），只含标量元数据——token 材料与 secret 哈希永远不会进入审计记录。60 秒维护任务还会清扫过期与已吊销的 `cp_sessions` 行，使浏览器会话表保持有界。

就绪判定有意比存活判定更严格。启动恢复期间或存储故障时，存活进程可能从 `/liveness` 返回
`200`，而 `/readiness` 返回 `503`。应基于就绪状态、调和失败、过期节点与不断增长的 outbox
年龄告警，而不是仅因一次瞬时抓取失败就重启。

滚动部署时，经授权的运维人员应先 POST `/api/v1/nodes/{node_id}/drain`，等待活跃的 Attempt
落定，部署 Agent，再通过 DELETE `/api/v1/nodes/{node_id}/maintenance` 恢复。
若计划停机时间较长，可对维护路由使用 POST。这些状态转换会保留期望状态，并产生包含执行者与关联元数据的
`node_maintenance_changed` 审计事件。排空或维护期间，调和会抑制新的分发，但不会取消在途工作。

回滚是在代理或部署层禁用相应的运维变更或就绪策略。它不会删除期望状态、事件历史或审计记录，
Hub 也不会执行任何自动的破坏性修复。

## 在控制台追踪一次操作

在「事件」按节点筛选，沿着注册、发布、节点上报的时间线定位问题。

<ControlPlaneScreenshot step="events-filter" alt="事件日志按 node-a 筛选，并展示当前筛选条件" />

在「审计」按资源 ID 筛选，查看操作者、动作和结果。「已接受」不等于执行成功，还要与发布的目标行对照。

<ControlPlaneScreenshot step="audit-filter" alt="审计历史按 node-a 资源筛选，列出操作者、动作和结果" />
