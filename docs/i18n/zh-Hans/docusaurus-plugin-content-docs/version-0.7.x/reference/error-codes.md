---
sidebar_position: 9
description: 引擎错误、API problem 类型、控制面错误码与 SDK 错误族。
---

# 错误码

ArkFlow 的每一层都以结构化方式报告错误。本页映射每个错误族:含义、常见原因、
处理方式,以及延伸阅读。

## 引擎错误

引擎通过 thiserror 类型携带上下文消息暴露错误。它们出现在启动失败
(`--validate`、进程退出)、流失败状态与日志中。可操作分组:

| 分组 | 典型消息 | 含义/处理 |
| --- | --- | --- |
| 配置解析 | `YAML parsing error`、`Configuration parsing error: …` | 配置文件不可解析。修正语法;用 `--validate` 校验。 |
| 未知键/组件 | `Unknown configuration keys: adress`、`Unknown input type: kafka (requires the 'connectors-kafka' feature)` | 拼写错误,或精简构建缺少特性。修正键名或带特性重建。 |
| Secret 解析 | `Failed to resolve secret reference at <path>: …` | 引用的变量/文件缺失。设置它或提供文件;错误绝不包含值。 |
| 组件构建/连接 | `… connection refused`、`authentication failed`、维度不匹配 4xx | 连接器无法构建或连接。检查端点、凭据、TLS。见[故障排查](/zh-Hans/docs/operate/troubleshooting#connector-authentication-and-tls)。 |
| WAL 打开/重放 | `WAL meta read failed`、`opening a corrupted WAL must surface an error` | fail-fast 恢复拒绝。恢复 WAL 或接受丢失边界。见 [WAL 排查](/zh-Hans/docs/operate/troubleshooting#wal-failures)。 |
| 状态/checkpoint | `checkpoint '<id>' task set does not match the planned assignment` | 恢复产物与编译计划不一致。恢复并行度或 `rescale: true`。 |
| Job 编译 | `invalid job plan …`、join 侧多子任务 | DAG 非法(未知算子、join 侧多子任务)。修正 spec。 |
| 处理 | 路由到 `error_output` 的批次、DLQ 信封 | 行级失败被隔离到死信路径。检查 `__dlq_*` 列。 |

退出码:`0` 成功;`2` 为用法/配置错误(两个二进制一致)。

## HTTP API problem 类型

控制面 API 用 HTTP 状态加 problem body 中的 `code` 报告错误。状态语义:
`400` 请求畸形、`401` 凭据缺失/无效、`403` 已认证但无权限、`404` 资源不存在、
`409` 冲突、`429` 限流(带 `Retry-After`)、`503` 暂时不可用。

| 状态 | Code | 时机/处理 |
| --- | --- | --- |
| `400` | `invalid_job_plan` / `invalid_job_spec` | Job spec 校验失败。读 detail;修正 DAG。 |
| `400` | `invalid_user` / `invalid_credential` | 身份请求畸形(未知角色、字段超限、轮换已吊销凭据)。 |
| `400` | `invalid_audit_query` | `from_ms`/`to_ms` 区间倒置。 |
| `401` | `unauthorized` | 无/无效凭据。托管令牌绝不按 JWT 重试;请签发新的。 |
| `403` | `forbidden` | 角色缺少该操作(如 `/audit` 的 `ReadAudit` 属 admin/viewer)。 |
| `404` | `user_not_found` / `credential_not_found` / 未知路由或资源 | 核对 id。 |
| `409` | `user_already_exists` | insert-only 用户创建冲突。 |
| `409` | `last_admin_required` | 最后一个启用的 admin 将被移除/降级且无静态凭据。 |
| `409` | `user_limit` / `credential_limit` | 达到 1024 用户 / 16 活动凭据上限。 |
| `409` | `oidc_subject_conflict` | OIDC subject 已绑定到其他用户。 |
| `409` | `approval_required` | rollout 创建受门禁;请提交审批请求。 |
| `409` | `pause_requires_recovery_policy` | Job 声明 `recovery: fail`;pause 需要可选产物。 |
| `409` | `generation_conflict` | 受 fence 的写入与更新 generation 竞争;重读后重试。 |
| `429` | (限流) | 每 principal 令牌桶耗尽。按 `Retry-After` 退避;见[限流](/zh-Hans/docs/operate/control-plane/rate-limits-and-quotas)。 |
| `503` | `hub_standby` | 本 Hub 是 standby;路由到 leader(带 `leader_url` 提示)。 |
| `503` | `stale_leader` | 写入与接管竞争;对选出的 leader 重试。 |
| `503` | `identity_store_unavailable` / `repository_unavailable` / `storage_unavailable` | Hub 无持久存储或存储不可达。 |
| `503` | `node_unavailable` | 目标节点最近未上报;等其重连后重试。 |
| `503` | `orchestration_in_progress` | 等价操作在途;待其稳定后幂等重试。 |
| `503` | `ai_provider_error` | Copilot 的上游 provider 失败;控制面不受影响。 |

## Job 与节点运行时代码

操作与上报载荷为调和/命令携带终止码:

| Code | 含义 |
| --- | --- |
| `job_not_found` | 引用的 job id 在本 Hub 不存在。 |
| `node_unavailable` | 命令无法分派(节点离线);intent 保持持久。 |
| `recovery_required` | 启动需要缺失/不兼容的恢复产物。 |
| `network_shuffle` | `split` 放置目标节点没有数据面能力——放置 fail-closed。 |

## Python SDK 错误族

全部派生自 `arkflow.ArkFlowError`(见
[SDK 错误](/zh-Hans/docs/sdk/python/errors)):

| 异常 | 触发 | 恢复 |
| --- | --- | --- |
| `ConfigError` | 配置非法、缺特性、`state_path` 不可用、缺 source/sink、内存 pipeline 调 `to_yaml`、dict 摄入推断失败 | 修正配置;按指名重建特性 |
| `ExecutionError` | 运行失败、捕获的 Rust panic、UDF traceback | 阅读内嵌 traceback;解释器存活 |
| `ConnectorError` | 连接/认证失败 | 退避重试或修复端点/凭据 |

## 相关页面

- [故障排查](/zh-Hans/docs/operate/troubleshooting)
- [用户与凭据:错误码](/zh-Hans/docs/operate/control-plane/users-and-credentials#error-codes)
- [HTTP API 参考](/zh-Hans/docs/reference/api)
- [SDK 错误](/zh-Hans/docs/sdk/python/errors)
