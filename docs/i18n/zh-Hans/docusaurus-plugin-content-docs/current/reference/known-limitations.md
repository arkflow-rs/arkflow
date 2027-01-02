---
sidebar_position: 11
description: 汇总的已知限制，含版本边界与替代方案。
---

# 已知限制

从组件与概念页汇总：ArkFlow 当前明确不支持什么、版本边界，以及实用的替代
方案。限制解除时，本页与所属组件页同步更新。

## 引擎与处理

| 限制 | 边界 | 替代方案 |
| --- | --- | --- |
| 按批次 SQL:`sql` processor 没有持续聚合状态 | current | 持续聚合用 Job 事件时间窗口 / 窗口缓冲 |
| SQL 的 `MATCH_RECOGNIZE` / CEP 模式 | current | 链式 processor、Python UDF 或自定义插件 |
| Job DAG 连接中的时间（lookup）连接、非等值连接、跨节点 shuffle 连接 | current | 补全用 `lookup` processor；连接保持同节点；经 topic 重分区 |
| WAL 的跨节点 HA（复制 WAL / 共识） | current | 对象存储 WAL，或前置可重放的持久 source(Kafka) |
| 多输入 `sliding_window` / `join` 旧式缓冲 | 0.6 起编译期拒绝 | Job DAG window/join 算子 |
| AI `rate_limit` 与 `circuit_breaker` 作用域（`llm` / `embedding`） | current（单处理器实例级，不跨流/跨节点共享） | 在模型网关层实施全局硬配额；参见[实战配方：带 Token 预算与熔断降级的在线 RAG 问答](/zh-Hans/docs/build/recipes/governed-rag-qa) |
| AI Token 预算记账口径（`tokens_per_minute`） | current（客户端近似：优先响应 `usage`，缺失按 `ceil(chars / 4)` 估算；多工作线程并发在途允许最多 `thread_num × concurrency × 单次最大用量` 的瞬时超支） | 在供应商/网关侧配置严格 Token 配额 |
| `text_chunk` 分块粒度 | current（Unicode 字符窗口 + 分隔符递归，不含分词器或跨批语义会话切分） | 配置 `separators`，或用 Python UDF 处理器接入精确分词器 |
| 向量检索处理器（`vector_search` / `milvus_search` / `pgvector_search`）AI 治理层 | current（本批未迁移至 `rate_limit` / `circuit_breaker`；`vector_search` 与 `milvus_search` 保留 `concurrency` 与 `retry_count`，`pgvector_search` 保留 `concurrency`、`max_connections` 与 `timeout_ms` 且不含 `retry_count`） | 调整 `concurrency`/`retry_count`（`pgvector_search` 调整 `max_connections`/`timeout_ms`），或在向量库前放置限流代理 |

## 连接器

| 限制 | 边界 | 替代方案 |
| --- | --- | --- |
| 非事务 sink 的 Kafka Streams 式精确一次 | current | 事务型 Kafka 输出（可选 L3）、幂等 sink |
| Debezium Avro/Protobuf 信封 | current（仅 JSON） | 普通 topic 用 schema-registry Avro codec，或 JSON 信封 |
| schema-registry codec 的 Protobuf schema 引用（imports） | current | 打包单文件 schema |
| Pulsar 基础用户名/密码认证 | current | `token` 或 `o_auth2`(client credentials) |
| NATS 逗号分隔的集群 URL 列表 | current | 负载均衡/连接池后的单 URL |
| MongoDB 输出：嵌套 Arrow 值与 codec | current（首版） | 写入前拍平 |
| Milvus auto-id 集合（无 `id_field`） | current | 显式携带 id 列 |

## 控制面

| 限制 | 边界 | 替代方案 |
| --- | --- | --- |
| SQLite 存储上的 Hub HA | current | 多实例租约选举需 PostgreSQL |
| 防御恶意 admin 自批（admin 持有 `ManageUsers`） | current（设计如此） | 对审计链做外部复核/告警 |
| 单 Hub 最多 256 个 Agent | current | 多 Hub + Agent 多 Hub 发现 |
| 中心化 secret 存储 | 计划中（引用在分派时按节点解析 `${secret:}`） | 分派时解析的 `${secret:}`/`${env:}` 引用 |
| Agentic Ops 仅支持 stdio，不能直接部署、回滚或决定审批 | 节点诊断会排队；显式开启后可创建审批请求，两者都不应用配置 | 见[外部 Agent 操作指南](../operate/control-plane/agentic-ops.md)，由独立授权主体决定 |

## Python SDK

| 限制 | 边界 | 替代方案 |
| --- | --- | --- |
| API 稳定性 | 实验性——任何版本都可能破坏 | 固定精确版本 |
| Builder 仅覆盖 `from_iter`/`from_kafka`/`from_http` 与 `to_kafka`/`to_qdrant`/`to_stdout` | current | 完整 YAML 走 `run_yaml` |
| `from_iter` pipeline 不能导出或恢复 | current | 需要恢复/导出时用连接器 source |
| 多流配置与 Job DAG 特性未进 builder | current | YAML + `run_yaml`，或 `to_yaml` 升级 |

完整 SDK 边界列表：[SDK 限制](/zh-Hans/docs/sdk/python/limitations)。

## 文档侧边界

- 早于 0.7.x 的版本快照英文优先（zh-Hans 覆盖 current、0.8.x 与 0.7.x）。
- 示例画廊是生成的；画廊标记之间的手工修改会被生成器覆盖。

## 相关页面

- [兼容与升级矩阵](/zh-Hans/docs/reference/compatibility)
- [SDK 限制](/zh-Hans/docs/sdk/python/limitations)
- [故障排查](/zh-Hans/docs/operate/troubleshooting)
