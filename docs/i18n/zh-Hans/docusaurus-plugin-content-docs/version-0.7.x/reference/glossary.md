---
sidebar_position: 10
description: ArkFlow 术语表。
---

# 术语表

| 术语 | 定义 |
| --- | --- |
| **Ack(确认)** | 下游确认完成的输入消息。source offset 与 WAL 游标只在 ack 后推进——至少一次投递背后的规则。 |
| **Agent** | 每节点的控制面进程:向 Hub 注册、上报运行状态、执行命令。 |
| **ArkFlowError** | Python SDK 基础异常;`ConfigError`、`ConnectorError`、`ExecutionError` 派生自它。 |
| **Barrier(屏障)** | 注入数据流用于界定 checkpoint 切面的标记;多输入任务需要对齐所有输入的 barrier。 |
| **Buffer(缓冲)** | input 与 processor 之间的可选组件(memory、tumbling/session window),按需保留批次(例如到窗口关闭)。 |
| **Checkpoint** | 持久化到对象存储的状态、source 位置与水位线的一致切面;有状态 Job 的恢复点。 |
| **Codec** | 把原始字节解码进 Arrow 批次(或反向编码)的组件(json、protobuf、debezium_json、schema-registry)。 |
| **Colocated placement** | 默认 Job 放置:相邻算子同节点;边永不跨节点。 |
| **Console(控制台)** | 控制面的 Web 前端,与 Hub 分开部署。 |
| **DLQ(死信队列)** | 带 `__dlq_*` 七列信封的 `error_output` 路径,接收隔离后仍失败的记录。 |
| **Desired state(期望状态)** | Hub 持久化的流/Job 意图(`running`、`stopped`、`paused`);观察不会改写它。 |
| **Event time(事件时间)** | 事件在源头发生的时刻,携带在数据中;水位线与窗口的基础。 |
| **Generation(代)** | 每个 Job 配置的单调 fence 令牌;陈旧报告与写入会被它拒绝。 |
| **Hub** | 控制面服务:权威注册表、命令代理、持久存储、审计与控制台 API。 |
| **Idempotent sink(幂等 sink)** | 重新应用会收敛的 sink(UPSERT、point id 覆盖)——至少一次重放的对应物。 |
| **Idle partition(空闲分区)** | `idle_timeout_ms` 内没有事件的 source 分区;不再拖住整链水位线。 |
| **Job** | 带事件时间、状态、checkpoint 与放置的算子 DAG(source、processor、sink、join);编译为 JobSpec。 |
| **JobSpec / JobPlan** | 声明式 Job 定义与其编译后的物理任务计划。 |
| **Key group** | 哈希 key 空间的分区范围,决定分区边上哪个子任务拥有某个 key。 |
| **Late event(迟到事件)** | 时间戳低于当前水位线的行;由 source 的 `drop`/`route`/`update` 策略处理。 |
| **L3 精确一次** | Kafka 输入/输出配对(`transactional_offsets` + `offset_commit_group`),把 source offset 提交放进生产者事务。 |
| **MessageBatch** | 引擎的数据单元:Arrow `RecordBatch` 封装,带 `__meta_*` 元数据列。 |
| **OpenAPI 参考** | 由提交的 OpenAPI 文档生成并在 CI 校验的控制面 HTTP API 参考。 |
| **Placement(放置)** | Job 物理任务到节点的映射(`colocated` 或 `split`)。 |
| **Processor(处理器)** | 变换每个批次的组件(sql、python、vrl、embedding……)。 |
| **Proposal(AI Copilot)** | Copilot 产出的已校验配置/Job 卡片;只能通过人工确认的动作应用。 |
| **Replayable source(可重放 source)** | 崩溃后能重投未确认消息的 source(Kafka、MQTT QoS ≥ 1、NATS JetStream、Pulsar)。 |
| **Rollout(滚动发布)** | Hub 管理的配置版本分批应用到节点,可被审批门禁且可用 selector 定向。 |
| **Savepoint** | 按需创建、独立于 checkpoint 保留的类 checkpoint 产物;用于 pause 与人工重跑。 |
| **Secret reference(密钥引用)** | `${env:VAR}`、`${file:PATH}`、`${secret:NAME}` 占位符,在配置物化时解析一次。 |
| **Selector rollout** | 目标集为标签 selector 的 rollout,在创建/审批时一次性解析。 |
| **Split placement** | 把任务轮询分布到多节点的 Job 放置;拆分的边成为有界网络 shuffle 通道。 |
| **Standby** | 只提供健康探针与指标、等待租约的 Hub 实例。 |
| **Stream(流)** | 每个 YAML 配置定义的线性流水线单元(input → buffer → processors → output);与 Job 并存的旧形态。 |
| **WAL** | 持久化输入消息的预写日志,使不可重放 source 能扛崩溃;本地(redb)或对象存储(S3)。 |
| **Watermark(水位线)** | 引擎的进度声明(「预计不再有更旧事件」),由 source 数据推导;驱动窗口关闭与外连接发出。 |

## 相关页面

- [产品概览](/zh-Hans/docs/about/product-overview)
- [概念](/zh-Hans/docs/concepts/event-time-and-watermarks)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
- [已知限制](/zh-Hans/docs/reference/known-limitations)
