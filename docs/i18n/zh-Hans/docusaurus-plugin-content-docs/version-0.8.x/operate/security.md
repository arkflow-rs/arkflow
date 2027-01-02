---
sidebar_position: 13
title: 安全与采购评估
description: 为生产评估 ArkFlow 时需要核验的内容——传输安全、凭据、授权、审计、供应链，以及如实陈述的边界。
---

# 安全与采购评估

写给评估者：安全评审或采购流程对流处理引擎会问的问题，ArkFlow 逐项作答并指向治理页面——今天不支持的地方，如实陈述边界而不是含糊带过。

## 传输安全

每条网络链路都有 TLS 面；完整的逐组件矩阵见 [TLS 支持矩阵](/zh-Hans/docs/operate/tls-matrix)。摘要：

- **数据面到 broker/数据库**：Kafka（`security.protocol` + SASL/TLS、SCRAM）、MQTT（`tls` 块、mTLS）、NATS/AMQP/Pulsar/Redis（TLS URL scheme）、SQL 输出（`sslmode`）、HTTP(S) 端点。
- **控制面**：Hub 与 Agent 走 TLS（`ARKFLOW_HUB_TLS_*`），Hub 与 Agent 之间可开双向 TLS；Agent↔Agent 的 shuffle 数据面有独立 TLS 加逐边 HMAC 密钥。

## 凭据与密钥

- **设计上不在 YAML 里放明文密钥**：配置接受[密钥引用](/zh-Hans/docs/reference/configuration#secret-references)——`${env:VAR}` 与 `${file:...}`——加载时解析。0.7.0 控制面的密钥引用（`${secret:NAME}`）在物化时从 Hub/节点环境解析。
- **逐节点控制面凭据**：Agent 注册一次性节点凭据（`arkn_…`），可轮换、可吊销；共享 `node_token` 只用于未注册节点的首次启动，之后的共享 token 注册一律失败关闭（除非显式 break-glass）。
- **Kafka**：SCRAM 凭据、mTLS 客户端证书、`transactional_offsets` 配对在启动时校验。

## 授权与多租户

控制面自带带作用域 token 的角色访问：operator / admin / viewer 角色、逐凭据速率限制、双主体配置审批门（`approval_required`）、作业操作绑定到已认证主体。数据面本身是每进程单租户——一个节点运行它所注册的 Hub 指派的作业，单个 Agent **内部**没有按流的多租户隔离。在意这一点时，跑独立节点（或独立机群）。

## 审计与取证

- **审计日志**：身份、作业操作、配置变更——审计 API 强制 `ReadAudit`、支持 actor/action/time 过滤，结构化事件日志（`GET /events`、SSE 流）记录每次被接受或拒绝的变更与节点状态转换。
- **指标**：Prometheus 暴露、标签基数有界（绝不含消息内容）——见[可观测性](/zh-Hans/docs/operate/observability)。

## 供应链

- **源码优先**：引擎由固定的 `Cargo.lock` 构建；连接器家族走[特性门禁](/zh-Hans/docs/build/feature-gating)，最小构建只编译你真正用到的依赖面。
- **已发布镜像**：amd64/arm64 的 release tag 容器镜像，由 CI 从仓库 Dockerfile 构建；请固定 tag 或 digest。
- **引擎默认无遥测**：数据面除你配置的源和汇之外，不发起任何出站调用。

## 诚实边界（评审时值得记录的）

- **客户端证书轮换、OCSP stapling、在线吊销检查**是当前 TLS 面的显式非目标——见 [TLS 矩阵非目标](/zh-Hans/docs/operate/tls-matrix#非目标)。
- **中心化密钥存储**在评估中、未发布——今天 `${secret:}` 引用从各节点环境解析（[路线图](/zh-Hans/docs/about/roadmap)）。
- **恶意管理员自我审批**：当一个 admin 同时握有 `ManageUsers` 时按设计不阻止；用审计轨迹上的外部评审/告警来缓解（[已知限制](/zh-Hans/docs/reference/known-limitations)）。
- **跨节点 WAL 高可用**（复制/共识 WAL）不支持；用对象存储 WAL 或前置持久可重放源。
- **NATS mTLS** 仅服务端 TLS。

带版本边界与替代方案的合并清单见[已知限制](/zh-Hans/docs/reference/known-limitations)——那页与本页联动更新。

## 评估清单

- [ ] 拓扑里每条链路的 broker/数据库 TLS 已配置（TLS 矩阵）。
- [ ] 密钥经 `${env:}`/`${file:}` 引用投递；配置文件有访问控制。
- [ ] 控制面 TLS + Hub/Agent 双向 TLS；逐节点凭据已注册。
- [ ] 角色与审批门已配置（需要处启用双主体发布）。
- [ ] 审计保留与告警接到 `/events` 与审计 API。
- [ ] 复核特性门禁构建——依赖面与你的拓扑匹配。
- [ ] 对照你的合规要求复核已知限制。
