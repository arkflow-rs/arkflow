---
sidebar_position: 13
description: 控制面限流、配额行为与容量余量。
---

# 限流与配额

两个控制面都会对版本化 API 按凭据限流。该机制保护 Hub 免受凭据洪泛与过载,
不是业务配额系统。本 runbook 说明旋钮、如何识别拒绝,以及 Job 资源请求如何
影响放置容量。

**适用场景:** 流量增长、某凭据被限流,或需要为舰队规划 Hub 容量。

## 限流如何工作

- 健康探针、`/metrics` 与 OIDC 登录流程不受限。
- 令牌桶按**哈希后的凭据**分桶:每个 operator 凭据或浏览器会话一个桶,每个
  Agent 节点一个桶。
- 桶表有容量上限;不同凭据数超过上限的流量共享一个慢速兜底桶,因此伪造凭据
  洪泛无法无限增长内存。
- 超限请求返回 `429` 与 `Retry-After` 头,并递增
  `arkflow_control_plane_rate_limit_rejections_total`。

## 配置

Hub 环境变量:

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ARKFLOW_RATE_LIMIT_ENABLED` | `true` | 总开关;`false` 恢复无限处理。 |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_RPS` | `100` | 每个 operator 凭据或浏览器会话每秒补充量。 |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_BURST` | `200` | principal 桶的突发容量。 |
| `ARKFLOW_RATE_LIMIT_NODE_RPS` | `500` | 每个 Agent 节点每秒补充量;必须覆盖 register/heartbeat/report/commands/observations。 |
| `ARKFLOW_RATE_LIMIT_NODE_BURST` | `1000` | 节点桶的突发容量。 |

单机(local-plane)节点在 `health_check.rate_limit` 下配置相同值。该段被
flatten 进 `health_check`,因此键与 `enabled` 并列:

| 字段 | 默认 |
| --- | --- |
| `enabled` | `true` |
| `principal_rps` | `100` |
| `principal_burst` | `200` |
| `node_rps` | `500` |
| `node_burst` | `1000` |

默认值比合法流量(含默认 1 秒 Agent 轮询节奏)高两个数量级。非正或非有限值
会回退到默认并给出启动警告。

## 诊断限流

**症状。** `429 Too Many Requests`、`Retry-After` 头、仪表盘中
`arkflow_control_plane_rate_limit_rejections_total` 上升,或控制台操作只在
高负载时失败。

**诊断。**

1. 识别凭据(`Authorization` principal 或 `node_id`)。单个 operator 令牌跑
   脚本是最常见原因。
2. 区分 principal 与 node:agent 路由按路径前缀使用每节点桶。
3. 对比请求节奏与配置的 RPS/burst。启动瞬间清空桶是正常的;持续拒绝不是。

**修复。** 给自动化单独的凭据、用抖动平滑轮询,或在实测后只为该 principal/
节点提高上限。不解决热点循环而只提高 node RPS,只会推迟下一次拒绝。

## Job 资源与放置容量

限流是请求级的。另有一个独立机制:Job 可声明每任务 `resources` 请求
(`cpu_millicores`、`memory_bytes`),参与放置核算。Hub 按余量给候选节点排序
(最新 gauge、最多可用内存、再按 CPU、再按节点 id),并减去已放置请求。这是
**放置容量**,不是硬 cgroup 配额:它决定任务可以落在哪里,未上报 gauge 的节点
排在最后。

请让舰队规模足以容纳已放置请求之和,并为节点故障后的重放置留出余量。用
`node_ids` 固定的 Job 绕过排序;`rebalance: auto` 可以迁移它,但不能与固定
集合组合。

## 验证

- 用测试凭据发一次已知突发,确认前 N 个请求成功,随后返回 `429` 与
  `Retry-After`。
- 提高上限后,确认 Agent 心跳/注册不再被拒绝。
- 确认 `/metrics` 与健康探针仍不受限。
- 确认 `resources` 适配目标节点的 Job 放置成功。

## 回滚

设置 `ARKFLOW_RATE_LIMIT_ENABLED=false`(或
`health_check.rate_limit.enabled: false`)并重启进程,立即恢复无限处理。对
限流事故这是安全回滚,但会移除洪泛保护;修好热点客户端后尽快恢复实测过的
上限。

## 相关页面

- [控制面部署:限流](/zh-Hans/docs/operate/control-plane/deploy#rate-limiting)
- [分布式 Job:资源感知放置](/zh-Hans/docs/build/distributed-jobs#resource-aware-placement-and-rebalancing)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
- [故障排查](/zh-Hans/docs/operate/troubleshooting)
