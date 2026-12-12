---
title: 死信队列
description: 结构化 DLQ——算子级 on_error 策略、死信信封、载荷截断与连续错误熔断器。
---

<TrackMark track="cdc-warehouse" />

# 死信队列（DLQ）

毒消息不应该拖垮健康的流水线，也不应该无声消失。ArkFlow 的结构化 DLQ 为每个算子提供显式的错误策略，把失败记录以**统一的信封 schema** 路由到流的 `error_output`，限制单条失败能写入的内容，并在坏流把自己悄悄灌进 DLQ 之前触发熔断器。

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

一次投递拆成主路与 DLQ 两路时，两路共享扇出确认：**只有主 sink 与 DLQ sink 都确认写入后，源位点与 WAL 游标才前进。** 慢的 DLQ sink 通过有界错误边对流水线背压；失败的 DLQ sink 以有界退避重试（30 次）后才让作业失败——从未抵达 DLQ 的投递永远不会被确认。

## 熔断器

`dlq.max_consecutive_errors`（缺省不设置——熔断关闭）限制静默分流。连续计数按投递内行序折叠：任何成功处理的记录清零计数，每条被处置的记录——改道、丢弃或结构化模式下的 legacy 改道——加一，交错失败永远不会积累连续计数。当一次投递将越过阈值时，**该投递的任何内容都不改道、不丢弃**：算子按 `fail` 行为失败，error 级日志给出算子与阈值，`circuit_breaker_trips` 计数加一。

## 指标

每条链导出 `arkflow_job_chain_dlq_routed_total`、`arkflow_job_chain_dlq_dropped_total` 与 `arkflow_job_chain_circuit_breaker_trips_total`，仅以 Job 与 chain 为标签。见[投递语义](/zh-Hans/docs/build/delivery-semantics)。

## 校验

`--validate` 拒绝：无 `error_output` 时声明 `on_error: dlq`、无 `error_output` 时声明 `dlq` 块、`error_output` 自身或输出侧 codec 声明非 `fail` 策略、`max_payload_bytes: 0`、`max_consecutive_errors: 0`，以及未实现行错误协议的处理器声明 `error_column`。

## 回滚

旧版本二进制把新键当作未知键忽略。回滚前，请从配置中移除 `on_error` 与 `dlq`。
