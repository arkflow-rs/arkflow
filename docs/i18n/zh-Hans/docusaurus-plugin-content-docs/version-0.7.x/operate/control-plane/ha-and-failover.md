---
sidebar_position: 11
description: 以 HA 对运行 Hub——选举、故障切换、验证与回滚。
---

# Hub HA 与故障切换

多个 Hub 进程可以共享一个 PostgreSQL 数据库,并通过租约行选出唯一 leader。
本 runbook 带你从单 Hub 迁移到 HA 对,验证一次故障切换,并安全回滚。

**适用场景:** 控制面是舰队运营的单点故障,且可接受故障切换期间几秒钟的
`503`。数据面(Agent 上已运行的流与 Job)全程不受影响。

**影响面。** 接管期间 operator 与 agent 路由最多返回 `503`,时长为租约 TTL
加一次探测(默认约 15 秒 + 5 秒)。Agent 会自动重连;数据面不会重启。

## 前置条件

- 每个 Hub 都能访问的 PostgreSQL(`postgres://` URL)。
- 每个 Hub 与数据库主机时钟经 NTP 对齐——租约 TTL 必须远大于时钟偏差。
- 每个实例上的 `ARKFLOW_OPERATOR_TOKEN` 与 `ARKFLOW_NODE_TOKEN` 语义一致
  (生产环境用 secret 引用)。
- Hub 前方的负载均衡或 VIP,用于 operator 与控制台流量(Agent 可选,它们会
  自行跟随 leader)。

## 步骤

1. **改拓扑前先备份当前存储**:
   `arkflow-server backup --from <store> --to <snapshot-file>`。
2. **让每个 Hub 指向同一 PostgreSQL URL**(`ARKFLOW_HUB_STORAGE`)。
3. **在每个实例上启用选举**:

   | 变量 | 值 |
   | --- | --- |
   | `ARKFLOW_HUB_HA_ENABLED` | `true` |
   | `ARKFLOW_HUB_HA_ADVERTISE_URL` | 本实例的绝对 `http(s)://host:port` |
   | `ARKFLOW_HUB_HA_LEASE_TTL_MS` | 除非有实测需要,保持默认 `15000` |
   | `ARKFLOW_HUB_HA_HOLDER_ID` | 保持未设置;默认 `host:pid:boot-ms` 已唯一 |

4. **启动实例。** 一个实例赢得租约;其余进程只提供 `/health`、`/readiness`、
   `/liveness` 与指标导出。
5. **验证 leader**:

   ```bash
   curl -s http://hub-a:8080/api/v1/system | jq '.ha'
   curl -s http://hub-b:8080/readiness | jq
   ```

   leader 报告 `role: leader` 与 fencing epoch;standby 在 `/api/v1/system`
   返回 `503 hub_standby`,若配置了广告地址则带 `leader_url` 提示。

6. **主动演练切换**:优雅停止 leader(SIGTERM)。租约会立即释放,而不是等
   TTL 到期。确认 standby 的 epoch 增加、Agent 重新注册,且一次无害写入成功。

## 验证

- `/api/v1/system` 恰好显示一个 `leader`,且 `ha.epoch` 递增。
- Agent 报告新的 Hub(`connected_hub`),日志/指标中的 failover 计数增加。
- standby 提升后,排队的写入成功;与接管竞争的写入可能返回
  `503 stale_leader`,需要重试。
- 事件流包含 `hub.leadership` 转换。

## 回滚

1. 停止所有 Hub。
2. 移除 `ARKFLOW_HUB_HA_ENABLED`(或设为 `false`),对同一 PostgreSQL 启动
   一个 Hub。它以单实例、无 fencing 方式运行。
3. 其余实例保持停止;第二个无 fencing 的 Hub 会提供陈旧的内存视图。
4. 如果事故由拓扑变更本身引起,把变更前备份 restore 到空存储,并让单 Hub
   指向它。

## 降级与失败模式

| 情况 | 行为 | 处理 |
| --- | --- | --- |
| leader 失去租约或存储 | 立即下台,停止分派。 | 恢复存储/网络;选举会提升 standby。 |
| 怀疑脑裂 | fencing epoch 以 `503 stale_leader` 拒绝陈旧 leader 的写入。 | 不要关闭 fencing;修复网络或存储分区。 |
| 启用 HA 却配置 SQLite | 记录警告;HA 需要 PostgreSQL。 | 先用 `arkflow-server migrate` 迁移再启用 HA。 |
| 两个 Hub 共用 holder id | 互相续租,双方都当 leader。 | 保持 `ARKFLOW_HUB_HA_HOLDER_ID` 未设置。 |

## 可观测性

- `GET /api/v1/system` — `ha.role`、`ha.epoch`。
- 事件流 — `hub.leadership`。
- Hub 日志 — 租约续期失败、下台、接管重载。
- `/metrics` — standby 指标仍可抓取。

## 相关页面

- [控制面部署](/zh-Hans/docs/operate/control-plane/deploy#hub-high-availability-lease-election)
- [备份与恢复](/zh-Hans/docs/operate/control-plane/backup-restore-dr)
- [限流与配额](/zh-Hans/docs/operate/control-plane/rate-limits-and-quotas)
- [故障排查:控制面](/zh-Hans/docs/operate/troubleshooting)
