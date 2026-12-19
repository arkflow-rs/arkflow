---
sidebar_position: 5
title: 调和灰度发布与恢复
---

# 调和灰度发布与恢复

调和（Reconciliation）应分阶段启用。持久化的 Hub 状态是运维人员的事实来源；
节点上报只是观测，绝不能改写期望目标。

## 灰度发布阶段

1. **仅观测**：持久化上报并比较期望与观测，但不分发新的 Attempt。检查代际（generation）不匹配、过期节点与配置版本漂移。
2. **单节点**：为某个节点启用生命周期调和，使用幂等的启动/停止命令。确认离线期间写入的期望状态保持持久，且重连后会向当前代际收敛。
3. **配置**：在理解生命周期收敛之后，启用配置应用/回滚。只有当节点上报了目标版本，且每条受影响的 Stream 都满足其期望代际与状态后，配置 Intent 才算到达终态。
4. **机群**：逐步扩展，同时关注被阻塞的 Intent、重试次数、租约过期与调和延迟。

在「发布」中打开对应发布记录，把顶部的配置版本和目标行上报的版本逐字核对；不一致就不能算成功。

<ControlPlaneScreenshot step="rollout-ack" alt="发布详情显示已收敛，node-a 成功且列出观测到的配置版本" />

## 故障与重启行为

临时性传输/节点故障会保留期望状态并安排退避重试。永久性执行失败会变为 `blocked`,
需要新的代际，例如修正后的配置或回滚。放置拒绝同样按“失败即关闭（fail closed）”处理：
目标节点未全部宣告 `network_shuffle` 能力与数据地址的 `split` 放置会在分发前被拒绝，
不会发出部分 `job_start`。结果丢失的已分发 Attempt 会变为 `ambiguous`;Hub 不会盲目重放它。
出现分歧的 Intent 需要更新的完整上报后才会获得新的 Attempt。

Hub 重启时，持久化的 Intent 与 outbox 行会被恢复。排队的工作可以继续。
已过期分发的 Attempt 保持模糊状态，直到新的 Agent 上报确认目标是否已经生效。
这样可以避免重复执行重启或其他一次性动作。

新启动且受 Hub 管理的 Agent 会先等待 Hub，再根据持久化的启停目标和已确认应用的配置启动 Stream。
不会提前应用仍在排队或已经取消的发布，也不会重放一次性操作。请先升级 Hub，再重启采用此协议的 Agent。
已运行的 Agent 不会仅因 Hub 连接中断就自行停止 Stream。

故障接管后，现役节点可能已确认停止，但旧节点仍无法回执。作业会保持在“停止中”。
概览分别列出已确认停止、等待回执和当前无法接收命令的节点。租约过期不是进程退出的证据。
请恢复原节点与 Hub 的连接。仍在线的维护节点能接收已有作业的停止指令，但不会承接新的调度。
Hub 会继续发送同一次停止命令，无需重复提交。等待期间，控制台禁用启动按钮；
直接调用启动或重启接口也会收到 HTTP 409（`job_stop_unconfirmed`），作业代次不变。等待期间重复 Stop 会复用原代次和回执。
替换作业配置或恢复旧版本也要等停止确认，不能用配置操作覆盖还在等待的停止。
从未运行的新建作业、已经确认停止的作业可以正常启动；已有的暂停与恢复流程不受影响。

滚动发布按批次推进，但只有所有目标节点都在当前会话上报预期版本，才会标记为收敛。
重新注册的节点尚未上报时，发布会等待；上报版本不一致时，发布暂停，继续时从受影响批次重试。
已经完成的发布只记录历史结果，不代表实时健康状态。

当节点租约过期时，Hub 会把该节点所有在途操作（`queued`/`dispatched`/`acknowledged`/`running`）
迁移到终态 `NodeUnavailable` 并附带 `"Node lease expired"` 错误，且在释放内存锁之后
把每一次迁移都写回持久化存储。因此重启后的 Hub（或 HA 备节点）加载出的这些操作
保持 `NodeUnavailable`，不会复活成在途幽灵记录。

## 控制面有界状态

控制面的多个表面都带有显式上限，确保异常客户端或长期运行的机群不会无界增长
Hub 的内存或存储：

- **Rollout 与审批目标数**（`MAX_ROLLOUT_TARGETS = 256`，与 `MAX_NODES` 一致）:
  超限目标列表在任何持久化写入之前即以 `invalid_rollout` /
  `invalid_approval_request` 拒绝。
- **Hub 作业总数**(`MAX_HUB_JOBS = 1024`)：达到上限后新建作业按“失败即关闭”
  以容量错误拒绝；对既有作业的更新、升级、暂停与停止永远允许。
- **操作记录**：每个计算节点为生命周期操作维护有界的内存操作表
  (`MAX_OPERATIONS = 256`)。驱逐只考虑终态操作，按完成时间最旧优先
  （绝不按 id 字典序），且绝不驱逐在途（`queued`/`running`）操作；若全部条目
  都在途，表允许暂时超出上限，并随操作进入终态逐步回收到上限以内。

:::note

**从没有目标上限的版本升级。**在本上限存在之前，目标列表从不做数量校验
（也从不要求目标节点已注册），因此可能已存在超过 256 个目标的 pending
审批请求与已存储 rollout。升级后，批准这类请求会反复失败——请求回到
pending 并记录失败原因，直到被拒绝或过期；回滚超限 rollout 同样失败。
请在升级前或升级期间找出并处置它们（拒绝、等过期，或改用 ≤256 个目标
重新提交）:

```sql
-- SQLite:超限的 pending 审批请求
SELECT request_id, json_array_length(targets_json) AS targets
FROM cp_config_approval_requests
WHERE status = 'pending' AND json_array_length(targets_json) > 256;

-- SQLite:超限的已存储 rollout
SELECT rollout_id, COUNT(*) AS targets
FROM cp_rollout_targets
GROUP BY rollout_id HAVING COUNT(*) > 256;
```

PostgreSQL 后端请把 `json_array_length(targets_json)` 换成
`jsonb_array_length(targets_json)`，其余相同。

:::

## 节点标签与选择器目标

节点可携带一组由操作者管理的标签映射（`PUT /api/v1/nodes/{id}/labels`，整体替换，每节点最多 16 条、每段 1-63 字符）。标签是 Hub 的持久状态：Agent 重注册与 Hub 重启都不会改变标签，每次替换都落审计。控制台在集群总览提供标签编辑，并支持按标签创建 rollout。

创建 rollout（或经审批提交）时，目标选择可以是显式节点列表，**或者**标签选择器，例如 `{"env": "prod", "tier": "edge"}`。由解析语义引出两条运维规则：

- 选择器在**创建或提交时一次性**解析。之后获得该标签的节点不会被自动纳入；要包含它们，创建新的 rollout。审批策略开启时，待审批请求钉住解析后的节点集，晚些批准也无法偷换目标。
- 匹配读取持久化节点记录而非实时注册表：携带该标签的排空中或失联节点仍然被选中，Hub 重启后尚未重注册的节点同样如此——与显式列出其 id 的效果完全一致。批次是否收敛、何时收敛由 rollout 健康门控决定。

解析结果为空集（`no_matching_nodes`）时直接拒绝请求。

## 计划内节点排空

排空（drain）节点改变的是可用性，而不是运维意图。Hub 应停止向排空中的节点分发新工作，
同时保留期望的 Stream 状态。节点重新上线后，注册/上报事件会恢复当前代际的调和。
希望 Stream 保持停止状态的运维人员必须显式写入停止的期望状态。

## 配置审批闸门

设置 `control_api.approval_required: true`（配合 `approval_ttl_ms`，默认
24 小时）后，任何配置 rollout 创建之前都需要第二个身份的审批。全部创建
路径都被门控——批量创建、节点级 apply 与回滚——直接创建会被显式的
`approval_required` 错误拒绝并指向审批流：

1. 运维人员提交 `POST /config-approvals`，钉住配置版本、目标节点与批
   大小。提交会校验版本与节点，但不创建任何东西。
2. 另一个身份（admin 角色——`ApproveRollouts` 动作不授予 operator 角色）
   批准或拒绝该请求。
3. 批准后以审批人为 actor 创建 rollout。批准过程中崩溃(rollout 已建但
   请求未标记）通过认领恢复：每个请求至多产生一个 rollout。

回滚仅在目标版本曾应用到受影响节点时豁免：回滚到一个从未应用过的版本
属于新内容借道回滚路径，会被拒绝。

**职责分离威胁模型**：该闸门实施双主体四眼复核(`approver_id != requester_id`，
且 `ApproveRollouts` 仅授予 `admin` 角色），用于防止误操作自批与 operator 角色越权
自批。由于 `admin` 角色同时持有 `ManageUsers` 与 `ApproveRollouts`（且静态
`ARKFLOW_OPERATOR_TOKEN` 为应急超级凭据），Hub **不在软件层面阻止任何来源的恶意
admin（包括静态凭据、托管目录或 OIDC 认证的 admin）自建本地用户与凭证以自批**。对
恶意 admin 合谋的发现依赖于对带真实 actor 审计轨迹(`user.create`、
`credential.create`、`config_approval.submit`、`config_approval.approve`)的外
部审阅与告警；若需限制本地用户/凭证签发，须由运维方通过外部制度与控制落实，而不
是 Hub 提供的软件保证。

由此带来两条运维要求。单条静态 operator 凭据只解析出一个身份，因此
**无法批准自己的提交**——在单身份部署上开启该策略会冻结发布(Hub 启动
时检测到会输出告警）。开启闸门前请准备至少两个 operator 身份（结构化
凭据或 OIDC)。被拒绝与过期的请求是终态；重新发布需提交新请求，控制台
可从被拒请求预填。它不会删除失败的版本，也不会改写之前的观测上报。
原操作连同其失败类别与关联 ID 保持可见，新版本则被独立跟踪，直到观测到收敛。

## 在控制台回滚

在「配置」的 Hub 发布历史中按 ID 选择确认正常的版本，不要仅凭时间猜测。

<ControlPlaneScreenshot step="config-history" alt="配置页的 Hub 发布历史列出可回滚的版本 ID" />

核对版本与节点后再确认，随后打开新生成的发布记录。回滚不会删除旧记录；用同一份输入再跑一次，才能确认旧行为已恢复。

<ControlPlaneScreenshot step="rollback-confirm" alt="回滚确认框同时标明要恢复的版本和目标节点" />
