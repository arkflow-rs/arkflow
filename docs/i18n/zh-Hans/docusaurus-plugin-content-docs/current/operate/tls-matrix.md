---
sidebar_position: 12
title: TLS 支持矩阵
description: 每个 ArkFlow 网络组件的加密传输启用方式。
---

# TLS 支持矩阵

每个会建立网络连接的 ArkFlow 组件,以及如何为其启用加密传输。不具备网络能力的组件(memory、generate、drop、stdout 以及纯计算处理器)没有 TLS 面。

## 如何使用本页

从信任边界向外逐跳推进:先 broker 连接(Kafka `security` 块、MQTT `tls` 块、NATS/AMQP/Pulsar/Redis 的 URL scheme 升级),再数据库 URL(`sslmode`、`tls=true`),最后控制面(Hub/Agent 环境变量、数据面 TLS)。每一跳保持明文,就是网络路径上的攻击者可以读改的一跳——矩阵是清单,下面的三个事故是实践中它出错的典型方式。

| Component | TLS 机制 |
|-----------|--------------|
| 控制面 Hub (`arkflow-server`) | `ARKFLOW_HUB_TLS_CERT` + `ARKFLOW_HUB_TLS_KEY`;附加 `ARKFLOW_HUB_TLS_CA` + `ARKFLOW_HUB_TLS_CLIENT_AUTH`(`agent_required` \| `required` \| `none`)启用 mTLS 及可选的 `urn:arkflow:node:<id>` SAN 绑定 |
| 控制面 Agent (`arkflow`) | `health_check.hub_urls` 使用 `https://`,`ARKFLOW_AGENT_TLS_CA`(`tls_ca`),并成对设置 `ARKFLOW_AGENT_TLS_CERT` / `ARKFLOW_AGENT_TLS_KEY`(`tls_cert` / `tls_key`) |
| 数据面 shuffle(Agent ↔ Agent) | `ARKFLOW_DATA_PLANE_TLS_CA` + `ARKFLOW_DATA_PLANE_TLS_CERT` + `ARKFLOW_DATA_PLANE_TLS_KEY`(`DNS:arkflow-data-plane` + 可选 `URI:urn:arkflow:node:<id>`);自动进入 `hub_provisioned` 逐边 HMAC 密钥模式,无需 `ARKFLOW_DATA_PLANE_SECRET` |
| kafka (input/output) | rdkafka `security.protocol` + broker/CA 配置 |
| mqtt (input/output) | `tls` 块(`enabled`、`ca`、`client_cert`、`client_key`) |
| nats (input/output) | `tls://` URL 方案(由 async-nats 原生协商) |
| amqp09 (input/output) | `amqps://` URL 方案(由 lapin 通过 rustls 与系统根证书原生协商) |
| pulsar (input/output) | `pulsar+ssl://` URL 方案(原生) |
| redis (input/output/temporary) | `rediss://` URL 方案 |
| sql (output) | sqlx TLS(Postgres `sslmode`、MySQL `ssl-mode`) |
| mongodb (output) | `mongodb+srv` / `tls=true` 连接字符串 |
| http (input/output) | `https://` URL(TLS 由 reqwest/hyper 终结) |
| websocket (input) | `wss://` URL |
| embedding / llm / vector_search / milvus_search (processors) | 经 reqwest 的 `https://` 端点 |
| pgvector_search (processor) / pgvector (output) | 经 sqlx 的 PostgreSQL 连接串(`sslmode`,见 `sql` 行) |
| qdrant / milvus (outputs) | 经 reqwest 的 `https://` 端点 |
| secret 引用 | `${secret:NAME}` 在配置物化时从 Hub/节点环境解析 |

## 环回代理绕过

所有基于 HTTP 的组件(embedding、llm、vector_search、milvus_search、qdrant、milvus)在连接环回端点时会绕过系统代理。基于 sqlx 的组件(sql、pgvector)不是 HTTP 客户端,不受代理环境变量影响。连接本地 broker 或数据库时,走系统代理从来都不是用户本意。

## 三个 TLS 事故与修复

**一、"开发环境明明是好的"——然后安全团队来扫机房。**
`tls.insecure_skip_verify: true`(Kafka)留在了开发配置里,跟着一路进了生产。这个标志只属于一次性环境;生产带真 CA:

```diff
     security:
       protocol: ssl
       tls:
-        insecure_skip_verify: true
+        ca: /etc/arkflow/certs/ca.crt
```

**二、mTLS 配了一半——连接失败,报证书错误。**
`client_cert` 缺 `client_key`(或反之)在 MQTT 是校验期错误,但 Kafka 的 `tls.cert`/`tls.key` 不配对要到连接时才暴露。要么成对配置,要么都不配;配了 mTLS 时 `ca` 才是可选的(broker 证书受平台信任时)。

**三、协议声明与配置块互相矛盾——校验拒绝配置。**
`security.protocol` 由现有子块推断,显式声明优先。声明 `plaintext` 却带 `sasl` 块是配置错误——这是刻意设计;各 Kafka 页顶部的推断表是参照,删掉过期的 `protocol:` 行,让推断(或显式且一致的声明)说话。

## 非目标

- 客户端证书轮换、OCSP stapling 或在线吊销检查。
- NATS 的 mTLS(仅服务端 TLS;连接配置不支持客户端证书认证)。
