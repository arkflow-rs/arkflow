---
sidebar_position: 15
description: Secret 引用、配置审批门禁，以及最小权限审计。
---

# 密钥与审批

两个控制共同保护配置变更：**secret 引用**让凭据不进入 YAML,**审批门禁**防止
单个主体独自发布舰队级变更。本 runbook 覆盖两者，以及把它们串起来的审计链。

## Secret 引用

任何字符串值都可以嵌入引用，在配置物化时(`--config`、`--validate` 或控制面
apply)解析一次。存储/应用的配置保留引用文本；只有运行进程在内存中持有解析值。

| 语法 | 含义 |
| --- | --- |
| `${env:VAR}` | 环境变量 `VAR`；未设置时报错。 |
| `${env:VAR:-default}` | `VAR`，未设置**或为空**时用 `default`（`${env:VAR:-}` 允许显式空值）。 |
| `${file:/path}` | 文件内容，去掉尾部换行（挂载的 Kubernetes secret）。 |
| `${secret:NAME}` | 环境变量 `ARKFLOW_SECRET_<NAME>`——专用凭据命名空间；支持 `:-` 默认值。Hub 分派的部署中，Hub 在 rollout 分派时预解析，因此 Agent 不需要 secret 环境。 |
| `$${` | 转义为字面量 `${`。 |

规则：

- 引用可出现在字符串任意位置，包括嵌套 map 与数组。
- 解析值**不会再次扫描**；包含 `${...}` 的 secret 保持字面量。
- 错误会指名配置路径与引用，绝不包含值。
- 未知 scheme 原样保留（向前兼容）。
- 解析是严格的：缺少变量会让校验/启动失败，而不是静默变空。

示例（fragment）:

```yaml validate=fragment wrap=output
output:
  type: kafka
  brokers: ["broker:9092"]
  topic: {type: value, value: orders}
  security:
    protocol: sasl_ssl
    sasl:
      mechanism: scram-sha-512
      username: "${secret:KAFKA_USER:-arkflow}"
      password: "${secret:KAFKA_PASSWORD:-change-me}"
    tls:
      ca: /etc/arkflow/certs/ca.crt
```

在 Hub–Agent 部署中，请在引用能解析的位置校验/应用配置。引用节点本地 secret 的
配置必须在拥有该 secret 的节点上应用；`${secret:}` 命名空间可避免把它暴露给
所有 Agent。

## 审批门禁

设置 `control_api.approval_required: true`（配合 `approval_ttl_ms`，默认 24h）
后，任何配置 rollout 创建前都需要第二个主体批准。所有创建路径都受门禁：批量
创建路由、节点级 apply 与 rollback。

1. operator 提交 `POST /api/v1/config-approvals`，固定配置版本、目标节点与批次
   大小。提交会校验，但不创建任何东西。
2. **不同主体**作出决定。`ApproveRollouts` 只属于 `admin`;operator 角色可以
   提交但不能批准。
3. 批准会创建 rollout，审批者记为 actor。创建与标记之间崩溃会通过 adoption
   恢复——每个请求最多存在一个 rollout。

运维要求：

- **两个身份。** 单一静态 operator 凭据只解析为一个主体，无法批准自己的提交；
  在单身份部署上启用门禁会冻结发布（Hub 会记录警告）。
- **预先应用的回滚。** 只有当目标版本此前已应用到受影响节点时，rollback 才
  豁免。回滚到从未应用的版本属于新内容，会被拒绝。
- **终态决定。** 拒绝与过期请求是终态；重新发布请提交新请求。

在「审批」核对版本、申请人与固定的目标节点，然后由另一位有权限的人决策。待审批不代表已经发布。

<ControlPlaneScreenshot step="approvals-pending" alt="待审批请求列出申请人、配置版本和已固定的目标节点" />

## 最小权限与审计

- `admin` 用于审批与身份管理；日常运维用 `operator`（无 `ApproveRollouts`、
  无 `ManageUsers`)；只读用户用 `viewer`(read + `ReadAudit`)。
- 授予**资源 scope**，让凭据只作用于其节点/Job/审计记录。
- 轮换托管凭据，离岗时吊销令牌。节点凭据（`arkn_…`）按节点签发且可吊销；
  有疑点时轮换。
- 审计事件带 actor 归属，只含标量元数据，绝不含 secret 材料。
  `GET /api/v1/audit` 强制 `ReadAudit` 与 `audit` scope。
- Hub **不**防御恶意 admin 创建第二个本地身份来自批；请通过外部复核与
  `user.create`、`credential.create`、`config_approval.submit`、
  `config_approval.approve` 告警来发现。

## 验证

1. 用故意缺失的 secret 校验配置，确认错误指名路径/引用而不是值。
2. 开启 `approval_required` 后提交 rollout，确认直接创建被
   `approval_required` 拒绝。
3. 以第二个主体批准；确认 rollout 的 actor 是审批者。
4. 确认审计链把提交与批准记录为两条独立记录。
5. 确认被吊销的托管令牌得到 `401`，且不会按 JWT 重试。

## 回滚

- 审批：拒绝或让请求过期；不会创建任何东西。已批准的 rollout 走常规配置
  回滚路径（只能回到此前应用过的版本）。
- Secret 轮换：更新被引用的 secret 并重新 apply；在 rollout 收敛前保留旧值。
  解析失败会阻止 apply，但不影响正在运行的配置。

## 相关页面

- [Secret 引用](/zh-Hans/docs/reference/configuration)
- [配置审批门禁](/zh-Hans/docs/operate/control-plane/reconciliation)
- [用户与凭据](/zh-Hans/docs/operate/control-plane/users-and-credentials)
- [节点标签与 selector 定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)
