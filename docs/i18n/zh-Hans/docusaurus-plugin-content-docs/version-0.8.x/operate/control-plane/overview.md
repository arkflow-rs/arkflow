---
sidebar_position: 1
---

# 控制平面概览

ArkFlow 提供一个可选的控制平面，用于把多个计算节点当作机群（fleet）来运维：
**Hub**（权威的注册表与命令中转）、各节点上的 **Agent**（上报运行时状态并执行命令）,
以及 Web **控制台**。Agent 在注册时声明自己的能力——例如，配置了 shuffle 数据平面的节点会宣告
`network_shuffle` 能力以及一个可路由的数据地址，放置（placement）逻辑据此决定它可以接受哪些作业。

```mermaid
flowchart LR
    OP["运维者 / 控制台"] -->|期望状态| HUB["Hub<br/>(持久存储、租约、审计)"]
    HUB -->|"job_start / 配置应用<br/>(outbox → 命令)"| A1["Agent node-a"]
    HUB --> A2["Agent node-b"]
    A1 -->|"心跳 · 上报 · 观察"| HUB
    A2 --> HUB
    A1 <-->|"有界网络边<br/>(仅 split 放置)"| A2
    HUB -. leader 租约 .-> HUBB["Hub standby"]
```

控制平面与健康检查共用同一个 HTTP 服务。通过 `health_check.address` 与
`health_check.api_prefix` 配置绑定地址和带版本前缀的路径；可选的 `health_check.api_token`
为整个带版本前缀的控制 API 启用 Bearer 认证（读写端点一致，见下文）。请将该监听保持在本地，
或置于经过认证的反向代理之后。
当 `health_check.hub_urls` 为空（或缺省）时，ArkFlow 以独立（standalone）模式运行，只提供兼容性健康路由；列表非空即启用 Agent 模式并支持多 Hub 故障转移（参见[部署](/zh-Hans/docs/operate/control-plane/deploy#agent-multi-hub-failover)）。

## 独立引擎安全

独立引擎与 Hub 一样默认关闭（fail-closed）：当 `health_check.address` 为非回环地址且未设置
`health_check.api_token` 时，启动直接失败。把控制 API 暴露到本机之外之前请先设置 token;
也可以用 `health_check.insecure_local: true` 显式确认暴露——进程会启动并输出 error 级警告。
回环绑定且不设 token 时保持本地开发的零摩擦默认。

配置了 `api_token` 后，认证为默认拒绝（default-deny）:`/api/v1` 下的**所有**端点——
包括 `/streams`、`/events`、`/components`、`/schema`、`/api/v1/metrics` 等读端点，
以及生命周期命令和配置写入——都要求有效的 `Authorization: Bearer <token>` 请求头，
缺失时返回 `401`。抓取 `/api/v1/metrics` 的监控脚本必须携带 token（或改抓同一监听上的
顶层 `/metrics`，它对抓取器保持免 token)。健康探针 `/health`、`/readiness`、`/liveness`
同样保持免认证，以便编排系统探测。

## 认证与身份

在 Bearer 边界之后，Hub 按以下顺序通过分层身份来源解析请求所出示的凭证：

1. **静态 operator 凭证**(`ARKFLOW_OPERATOR_TOKEN`)——兼容与应急（break-glass）访问；
2. 从 Hub 用户目录签发的**托管 per-user 凭证**(token 形如
   `ark_<credential_id>_<secret>`,Hub 只保存哈希）;
3. 由 OIDC 登录流创建的**浏览器会话**;
4. 针对所配置身份提供方校验的 **OIDC Bearer JWT**。

各层可以叠加：没有目录、也没有 OIDC 时，静态凭证就是全部；配置 OIDC 后，人工访问
可迁移到身份提供方，静态凭证继续用于自动化与恢复。每一层都默认拒绝（fail-closed）;
看起来像托管凭证的 token 绝不会再当作 JWT 重试——已吊销、已过期或未知的托管 token
一律硬性 `401`，解析期间存储故障同样如此。

授权基于角色：`admin`、`operator`、`viewer`，并可由资源 scope 进一步收窄。
`GET /api/v1/system` 回显的动作(`read`、`operate`、`configure`、`manage_nodes`、
`manage_rollouts`、`manage_webhooks`、`approve_rollouts`、`read_audit`、
`manage_users`)与 Hub 执行变更时使用的判据是同一套。`manage_users` 动作仅由
`admin` 持有，用于门控托管身份 API：用户 CRUD、凭证签发/轮换/吊销与令牌吊销。

托管身份需要持久化存储——易失（volatile）Hub 在这些路由上返回
`503 identity_store_unavailable`，托管凭证也无法完成认证。改变身份的运维动作
（创建/更新/删除用户，签发/轮换/吊销凭证，吊销令牌）只以标量元数据进入审计，
绝不包含 secret 材料。完整生命周期——引导与应急访问、一次性明文 token、OIDC
subject 绑定、JWT 吊销与会话持久化——见
[用户与凭证](./users-and-credentials.md)。

## API 端点

资源端点包括 `/api/v1/system`、`/nodes`、分页的 `/streams`、`/operations`、`/events`、
`/components`、`/schema` 以及节点级的 `/nodes/{node_id}/configuration`（机群级 `/configuration`
端点只存在于独立节点平面）。`/api/v1/metrics` 暴露 Prometheus 文本格式指标。
作业端点包括作业 CRUD、检查点与保存点、版本历史与升级——升级端点的原子模式把
"保存点 → 版本提交 → 恢复启动"编排为一次调用（见
[原子作业升级](./job-upgrades.md)）。

生命周期命令返回 `202 Accepted` 和一个操作 ID；轮询 `/api/v1/operations/{id}`
直到它到达终态。在等价操作活跃期间，同一资源/动作的命令是幂等的。生命周期命令的目标是
`/api/v1/nodes/{node_id}/streams/{stream_id}/{action}`。

兼容性健康路由 `/health`、`/readiness`、`/liveness`、`/metrics`,
以及旧版 `/api/v1/config*` 别名仍然可用。

## 配置调和

配置变更在调和之前会先被解析和校验：

- **未变更**的流保留其正在运行的任务；
- **变更或移除**的流会被停止；新建/变更的流会先构建再启动；
- 版本以原子方式写入 `.arkflow/config-history`（可用环境变量 `ARKFLOW_CONFIG_HISTORY_DIR` 覆盖，例如把版本历史放到持久卷），回滚会创建一个新的子版本，而不是改写历史。运行期应用失败的版本会被回收删除，版本历史中只保留真正生效过的版本。

流 ID 只能包含 ASCII 字母、数字、`-` 或 `_`；旧配置会得到确定性的 `stream-0`、`stream-1`、…… ID。

节点配置从 `/api/v1/nodes/{node_id}/configuration` 读取；应用与回滚通过所选节点的
Agent 会话下发。配置快照在 Hub 保留之前会先做脱敏处理。

## 节点会话与租约

在节点租约之上，Hub 还为每个 Agent 会话设置了硬性过期时间（`session_ttl_ms`，默认一小时）。
过期会话不再通过认证，Agent 会像对待任何会话丢失一样处理拒绝：使用稳定的启动标识重新注册，
并保留排队的命令与已上报的资源。过期（stale）节点仍然可见，
但无法接收新命令；被标记为 stale 的节点会显示最后可见时间，需要 Agent
下发的变更类操作会被禁用或给出说明，而不是被静默排队。

如果计算节点无法连接 Hub，它会保持本地数据平面策略，以有界退避重试注册与心跳，并在本地呈现断连状态；
其正在运行的流继续对着已配置的输入与输出工作。WAL 仍保持至少一次（at-least-once）——重启流时会按照其配置的
WAL 游标语义重放未确认的条目（参见[投递语义](/zh-Hans/docs/build/delivery-semantics)）。

## 调和模型

Hub 在两个层次上调和**期望与观测**状态：

- **节点**——已注册的能力与租约状态，对比最近一次上报的运行时快照；
- 每条**流**——已配置的规格，对比正在运行的任务。

调和由持久化的期望状态驱动，因此断连后重连的节点会继续朝同一份期望配置收敛，而不是停留在过期状态。
控制台首先呈现机群健康与各节点摘要；选中一个节点即可将运行时、配置、事件与操作视图限定到该节点。

切到同一节点的「运行时」确认流存在。列表能反映运行状态，但不能替代对输出数据的核对。

<ControlPlaneScreenshot step="runtime-streams" alt="node-a 的运行时视图列出 sensor-readings 流" />

## 后续步骤

- [部署](./deploy.md) —— 运行 Hub、计算节点与控制台。
- [用户与凭证](./users-and-credentials.md) —— 托管身份目录。
- [运维](./operations.md) —— 上线后的运维手册。
- [HTTP API v1](/zh-Hans/docs/reference/api) —— 端点参考。
- [调和灰度发布与恢复](./reconciliation.md)。
