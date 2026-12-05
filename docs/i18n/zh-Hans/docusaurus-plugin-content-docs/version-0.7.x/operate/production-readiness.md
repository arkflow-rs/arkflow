---
sidebar_position: 9
description: ArkFlow 部署与运维的生产就绪检查清单。
---

# 生产就绪检查清单

在首次生产发布前使用,并在每次大版本升级前复查。每一项都链接到说明如何满足
的页面,并写明需要记录的证据。没有证据的勾选不算就绪。

## 部署

- [ ] **拓扑已选定并记录。** 单机引擎、Agent 模式,或带持久存储的 Hub + Agents。
  证据:部署图与各角色的配置文件。参见
  [控制面概览](/zh-Hans/docs/operate/control-plane/overview)。
- [ ] **配置已校验。** 每个部署配置都通过
  `arkflow --config <file> --validate`;`arkflow-server` 用真实文件启动退出码
  为 `0`。证据:CI 或发布日志。参见 [CLI 参考](/zh-Hans/docs/reference/cli)。
- [ ] **Kubernetes 探针与资源已设置。** 存活/就绪探针指向配置路径;容器端口
  一致;资源 requests/limits 已定。参见 [Kubernetes](/zh-Hans/docs/operate/kubernetes)
  与 [Helm](/zh-Hans/docs/operate/helm)。
- [ ] **混合版本顺序已知。** 先 Hub 后 Agent;受支持窗口有文档。参见
  [升级混合舰队](/zh-Hans/docs/operate/control-plane/deploy#upgrading-a-mixed-fleet)。

## 安全

- [ ] **fail-closed 边界已验证。** 非回环 Hub 具备持久存储与 operator/node
  凭据;非回环单机 API 有令牌或显式 `insecure_local` 确认。参见
  [启动安全](/zh-Hans/docs/reference/configuration#standalone-hub-startup-safety)。
- [ ] **TLS/mTLS 已按需配置。** Hub 监听器、Agent CA、节点 SAN 绑定,以及使用
  `split` 时的数据面 mTLS。参见
  [控制面 TLS](/zh-Hans/docs/operate/control-plane/deploy#tls)。
- [ ] **Secret 使用引用而非明文。** 每个凭据都用 `${secret:}`、`${env:}` 或
  `${file:}`;Git 中无 secret。参见
  [密钥与审批](/zh-Hans/docs/operate/control-plane/secrets-and-approvals)。
- [ ] **最小权限与轮换。** 已分配角色/scope;托管凭据已轮换;节点凭据可吊销;
  离岗吊销令牌。参见
  [用户与凭据](/zh-Hans/docs/operate/control-plane/users-and-credentials)。
- [ ] **审批门禁决定已记录。** `approval_required` 开或关及原因;开启时至少有
  两个 operator 身份。参见
  [配置审批](/zh-Hans/docs/operate/control-plane/reconciliation#configuration-approval-gate)。

## 可观测性

- [ ] **健康、就绪、存活、指标均已抓取。** 监控 `/health`、`/readiness`、
  `/liveness`、`/metrics`;对 hub standby、限流拒绝、审计写失败与 checkpoint
  失败告警。参见[可观测性](/zh-Hans/docs/operate/observability)。
- [ ] **日志级别与保留已设置。** `logging.level`、格式与输出已配置;日志不含
  secret。参见[配置:logging](/zh-Hans/docs/reference/configuration#logging)。
- [ ] **事件流已消费。** 舰队事件(leadership、rollout、operations)进入告警。
  参见[控制面操作](/zh-Hans/docs/operate/control-plane/operations)。
- [ ] **Tracing 决定已记录。** 启用 OTLP 或明确不启用;endpoint 与 service
  name 已设置。参见
  [配置:observability](/zh-Hans/docs/reference/configuration#health_checkobservability)。

## 备份与恢复

- [ ] **备份已排期并验证。** `arkflow-server backup` 定期运行;
  `PRAGMA integrity_check` 通过;至少有一份快照早于当前升级。参见
  [备份与恢复](/zh-Hans/docs/operate/control-plane/backup-restore-dr)。
- [ ] **恢复演练已完成。** 快照已恢复到临时存储,Hub 成功启动并通过校验。
- [ ] **每个 Job 的恢复策略已选定。** `latest_checkpoint`、
  `latest_savepoint` 或 `fail`;pause/resume 影响已理解。参见
  [分布式 Job](/zh-Hans/docs/build/distributed-jobs#paused-jobs-desired-state-convergence-and-replay)。
- [ ] **每条流的 WAL 决定已记录。** 可重放 source(无 WAL)或不可重放 source
  配本地/对象存储 WAL。参见
  [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)。

## 容量

- [ ] **舰队规模在限制内。** 每个 Hub ≤ 256 个 Agent;低于上限时实测扩展仍有
  余量。参见[运行限制](/zh-Hans/docs/build/distributed-jobs#operational-limits)。
- [ ] **Job 资源与余量已核算。** 每任务 `resources` 请求适配节点;余量覆盖单
  节点故障与重放置。参见
  [限流与配额](/zh-Hans/docs/operate/control-plane/rate-limits-and-quotas)。
- [ ] **限流已定尺。** principal/node RPS 覆盖合法突发;429 有负责人与 runbook。
  参见[限流](/zh-Hans/docs/operate/control-plane/rate-limits-and-quotas)。
- [ ] **存储增长已理解。** WAL 保留(数量/年龄/字节)、状态后端大小、
  checkpoint 保留均有界。参见 [WAL](/zh-Hans/docs/build/wal)。

## 升级

- [ ] **发布说明已读。** 目标版本的破坏性变更与弃用已复核。参见
  [发布说明](/zh-Hans/docs/releases/)。
- [ ] **兼容矩阵已核对。** 部署使用的组件、配置键、API 与 CLI 接口在目标版本
  受支持。参见[兼容性](/zh-Hans/docs/reference/compatibility)。
- [ ] **快照已取得。** 升级前备份存在且已验证。
- [ ] **回滚已演练。** 旧二进制加快照恢复路径已记录,包括 Agent。参见
  [0.7.0 升级步骤](/zh-Hans/docs/releases/0.7.0)。
- [ ] **升级后验证。** 发布后检查健康、`/api/v1/system`、一个测试 Job 与审计流。

## 签核

在变更单中记录清单与证据链接、每组验证的运维人员与日期。任何拓扑变更(HA、
存储后端、TLS、审批策略)后都要重跑——不只在版本升级时。

## 相关页面

- [故障排查](/zh-Hans/docs/operate/troubleshooting)
- [FAQ](/zh-Hans/docs/operate/faq)
- [恢复 runbook](/zh-Hans/docs/operate/recovery)
- [已知限制](/zh-Hans/docs/reference/known-limitations)
