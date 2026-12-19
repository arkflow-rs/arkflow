---
title: 死信队列
description: 结构化 DLQ——算子级 on_error 策略、死信信封、载荷截断与连续错误熔断器。
---

<TrackMark track="cdc-warehouse" />

# 死信队列（DLQ）

毒消息不应该拖垮健康的流水线，也不应该无声消失。ArkFlow 的结构化 DLQ 为每个算子提供显式的错误策略，把失败记录以**统一的信封 schema** 路由到流的 `error_output`，限制单条失败能写入的内容，并在坏流把自己悄悄灌进 DLQ 之前触发熔断器。

## 什么时候需要它（以及什么时候不需要）

输入不是 schema 有保证的管道都需要本页：webhook（谁都能 POST 任何东西）、别的团队给的 JSON、compacted topic 的墓碑。DLQ 就是"一条畸形记录"与"值班被叫醒"之间的那道墙。

只有输入不可能让你失败时才跳过——generate 进 stdout 的演示——或者**致命失败正是你想要的行为**（合规管道遇到任何异常必须停止而不是改道）。要点名的反模式是把 `on_error: drop` 当安静的默认值：被丢弃的记录按设计不可见，生产端的回归可以连续几天吃掉数据而没人发现缺口：

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
      on_error: drop   # works, but nobody sees the loss — prefer dlq with
                       # an alert on arkflow_job_chain_dlq_routed_total
```

```yaml validate=fragment wrap=stream
error_output:
  type: kafka
  brokers: [localhost:9092]
  topic:
    type: value
    value: dead-letters
dlq:
  max_payload_bytes: 65536
  max_consecutive_errors: 100
  sink_retry_max_attempts: 30
  sink_retry_max_backoff_ms: 5000
```

## `on_error` 策略

每个处理器、输入 codec 与输出都接受 `on_error` 键：

| 取值 | 含义 |
|------|------|
| *（省略）* | **保持既有行为。** 配置了 `error_output` 时，处理器把失败批改道过去（否则失败）；codec 与输出失败。 |
| `fail` | 算子失败。即使配置了 `error_output` 也不改道。 |
| `dlq` | 失败记录以死信信封行路由到 `error_output`。 |
| `drop` | 丢弃失败记录（warn 日志）并继续。无 `error_output` 时合法。 |
| `error_column` | **仅处理器。** 失败行带 `__error` 列继续下游。要求处理器实现行错误协议。 |

输入 codec 还接受 `skip` 作为 `drop` 的别名（旧插件级写法）。codec 策略是引擎级的：适用于**所有** codec，而不只是自行实现隔离的那两个。

```yaml validate=full
streams:
  - id: on-error-example
    input:
      type: kafka
      brokers: [localhost:9092]
      topics: [orders]
      consumer_group: arkflow-on-error
    pipeline:
      processors:
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE amount > 5"
          on_error: dlq
    output:
      type: stdout
    error_output:
      type: stdout
```

最小的契约就是两个键：某处一个 `on_error: dlq`，加一个接信封的 `error_output`。校验会拦下有前者无后者的配置（`on_error: dlq` 没配 `error_output` 是配置错误），所以 DLQ 永远不会被配成一个黑洞。

## 同一条记录的四个阶段

一条畸形记录走 DLQ 路径的全过程：

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、失败 | 处理器 | 批次失败（如 SQL 缺列）；正常的行不丢——内核对批次二分、对半重试，直到失败行被隔离 |
| 二、封装 | DLQ 阶段 | 每条失败行被封装：载荷 + `__dlq_operator`（`processor:sql`）、`__dlq_error_kind`（`transform_error`）、错误消息、时间戳 |
| 三、路由 | 错误边 | 信封行与正常行的主投递并行流向 `error_output` |
| 四、落定 | 扇出确认 | **主输出与 DLQ 输出都确认之后**，源游标与 WAL 位点才前进——一条记录永远不会"两处都没到" |

阶段一和阶段四是大多数系统缺的两半：二分意味着一万行的批次里一条毒行不伤其余九千九百九十九行，扇出确认意味着 DLQ 本身永远不会变成丢失点。

## 哪些失败会被改道

- **codec 失败。** `on_error: dlq` 下，解码失败的消息以标记行随批携带，路由到 `error_output` 时携带**原始字节**；解码成功的消息继续流转。一条坏消息不会连带丢弃同批的好消息。
- **处理器失败。** 未实现行级支持的处理器，内核会在失败批的二分子批上重试定位坏行（成功的一半不会逐行复测）；实现了行错误协议的处理器——V1 中 `llm` 已接入——直接标记失败行，完全无需重试。
- **输出失败。** 写失败按错误变体分类：停机类错误（断连、认证、sink 写超时）在**任何策略下都保持致命**——停机绝不能被转成死信，处置是重启重放；确定性错误与限流在连接器自身重试耗尽后进入死信（或丢弃）。

## 死信信封

流内**任一**算子声明 `on_error: dlq` 即进入结构化模式：此后所有改道——包括 legacy 改道——都按每条失败记录一行、固定 7 列的信封封装：

| 列 | 类型 | 内容 |
|----|------|------|
| `__dlq_job_id` | Utf8 | 流/作业标识。 |
| `__dlq_operator` | Utf8 | `<kind>:<name 或 type>`——`codec:json`、`processor:llm-1`、`output:clickhouse`。 |
| `__dlq_error_kind` | Utf8 | `parse_error`、`transform_error`、`sink_error` 或 `timeout`。 |
| `__dlq_error_msg` | Utf8 | 错误文本（可截断）。 |
| `__dlq_timestamp_ms` | Int64 | 改道时的墙钟时间。 |
| `__dlq_payload` | Binary | codec 阶段为原始字节；其余阶段为该行 JSON 对象（含 `__meta_*`）。 |
| `__dlq_truncated` | Boolean | payload 或消息被截断时置位。 |

## 截断

`dlq.max_payload_bytes`（默认 `65536`）同时约束 `__dlq_payload` 与 `__dlq_error_msg`，超大的毒丸无法打挂 DLQ sink 本身。原始载荷按字节边界截断；JSON 载荷按 UTF-8 边界截断。

## 投递保证

一次投递拆成主路与 DLQ 两路时，两路共享扇出确认：**只有主 sink 与 DLQ sink 都确认写入后，源位点与 WAL 游标才前进。** 慢的 DLQ sink 通过有界错误边对流水线背压；失败的 DLQ sink 以有界退避重试后才让作业失败——从未抵达 DLQ 的投递永远不会被确认。重试预算可配置：`dlq.sink_retry_max_attempts`（默认 30）限制尝试次数，`dlq.sink_retry_max_backoff_ms`（默认 5000）封顶指数退避（100 ms 翻倍）；每次实际重试都会累加 `arkflow_job_chain_dlq_sink_retries_total`。

**DLQ 重试耗尽时作业失败（致命熔断），丢失边界取决于源的确认语义**——DLQ 是投递辅助，不是零丢失保证：

- **Kafka 等基于确认的源：** 失败的投递不会被确认；能否重放还取决于记录是否保留、重启位置是否在该记录或之前。Kafka 显式分配分区时不使用消费组位点；恢复检查点中包含的分区会从其记录的位置继续。设置 `start_from_latest: true` 时，缺少恢复位点的分区从当前末尾开始，可能跳过失败的记录和停机期间到达的记录。见[投递语义](/zh-Hans/docs/build/delivery-semantics)。
- **`NoopAck` 源（如一次性 `file` 输入）：** 源不保存可恢复的位点。持久 WAL 中仍保留的未确认批次可以重放。即使没有 WAL，未变化的文件也可以从头读取，但可能出现重复；原始输入和 WAL 副本都不可用时，数据可能丢失。

错误输出链的写入重试耗尽时，`arkflow_job_chain_dlq_retry_exhausted_total` 递增。它标记投递失败，不代表已证实数据丢失。

## 熔断器

`dlq.max_consecutive_errors`（缺省不设置——熔断关闭）限制静默分流。连续计数按投递内行序折叠：任何成功处理的记录清零计数，每条被处置的记录——改道、丢弃或结构化模式下的 legacy 改道——加一，交错失败永远不会积累连续计数。当一次投递将越过阈值时，**该投递的任何内容都不改道、不丢弃**：算子按 `fail` 行为失败，error 级日志给出算子与阈值，`circuit_breaker_trips` 计数加一。

## 指标

每条链导出 `arkflow_job_chain_dlq_routed_total`、`arkflow_job_chain_dlq_dropped_total`、`arkflow_job_chain_dlq_sink_retries_total`（实际执行的重试次数，受配置预算约束）、`arkflow_job_chain_dlq_retry_exhausted_total`（重试耗尽，作业失败；能否重放取决于源或 WAL）与 `arkflow_job_chain_circuit_breaker_trips_total`，仅以 Job 与 chain 为标签。见[可观测性](/zh-Hans/docs/operate/observability)。

## 三个 DLQ 事故与修复

**一、DLQ 输出端挂了，整条流跟着停摆。**
DLQ 按设计就在确认路径上——写不出去的死信记录不算处置完毕。失败的 DLQ 输出端会以封顶退避重试（默认 30 次，`dlq.sink_retry_max_attempts`），之后作业失败。这是正确的行为（另一种选择是静默丢失）；修好输出端，或者把信封路由到一个不会挂的地方。

**二、`circuit_breaker_trips` 触发了，流失败，却找不到明显的毒消息。**
熔断器数的是**连续**被处置的记录（改道或丢弃都算）；任何一条成功记录都会清零，交错出现的失败永远攒不成连击。触发意味着出现了不间断的 `max_consecutive_errors` 条坏记录——典型成因是生产端回归，不是一次性事故。错误日志会指名算子；DLQ 里已有的信封行会告诉你什么变了。

**三、信封载荷被截断，团队以为是数据损坏。**
`dlq.max_payload_bytes`（默认 65536）同时限制 `__dlq_payload` 与 `__dlq_error_msg`，被切过会标记 `__dlq_truncated: true`——这个上限的存在是为了让超大毒丸不能弄坏 DLQ 输出端本身。完整载荷重要就调大它，对 `__dlq_truncated` 告警，而不是把截断当损坏。

## 校验

`--validate` 拒绝：无 `error_output` 时声明 `on_error: dlq`、无 `error_output` 时声明 `dlq` 块、`error_output` 自身或输出侧 codec 声明非 `fail` 策略、`max_payload_bytes: 0`、`max_consecutive_errors: 0`、`sink_retry_max_attempts: 0`、`sink_retry_max_backoff_ms: 0`，以及未实现行错误协议的处理器声明 `error_column`。

## 回滚

旧版本二进制把新键当作未知键忽略。回滚前，请从配置中移除 `on_error` 与 `dlq`。
