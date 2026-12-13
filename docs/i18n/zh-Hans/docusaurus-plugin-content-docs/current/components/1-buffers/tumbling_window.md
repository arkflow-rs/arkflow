---
components: [tumbling_window]
description: ArkFlow documentation page.
---

<TrackMark track="iot-windowing" />

# 滚动窗口（Tumbling Window）

滚动窗口缓冲把消息分进固定大小、互不重叠的时间窗口。每隔 `interval`，当前窗口内积攒的消息一起作为一个批次发出——每条消息恰好属于一个窗口。

## 什么时候用（以及什么时候别用）

管道需要周期性汇总——每分钟一批、每批一个聚合——且语义是**处理时间**时用它：窗口按你服务器的时钟关闭，不是按事件的时间戳。传感器采样、每分钟计数器、把话痨源攒批喂给批量输出端。

正确性依赖事件时间时别用它。处理时间窗口不认水位线、不管乱序到达、重启后触发也不确定。要点名的反模式：窗口缓冲上的旧式 `join`——流编译器直接拒绝：

```yaml validate=foreign reason="anti-pattern illustration — legacy join on a window buffer; the stream compiler rejects it"
buffer:
  type: tumbling_window
  interval: 5s
  join:
    query: "SELECT a.id, a.name, b.value FROM input1 a JOIN input2 b ON a.id = b.id"
    codec:
      type: json
```

编译失败报 `legacy window buffers with 'join' cannot compile`；改用带 DAG `join` 算子的作业（见[流与流的 join](/zh-Hans/docs/build/distributed-jobs#双流-join)），或用 SQL 处理器对临时表的逐批 join。窗口必须按事件时间关闭时，用作业 DAG 的 `window` 算子（水位线触发）。

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | `tumbling_window` |
| interval | duration | 是 | — | 每个窗口的固定时长。到点后积攒的消息全部发出。例：`1ms`、`1s`、`1m`、`1h` |
| join | object | 否 | — | 旧式 SQL join 配置；被流编译器拒绝（见下方警告） |

:::warning 旧式 `join`——被流编译器拒绝

在 `tumbling_window` 缓冲上声明 `join` 会让编译失败：`legacy window buffers with 'join' cannot compile`。流配置不支持流与流的 join；改用带 DAG `join` 算子的作业（见[流与流的 join](/zh-Hans/docs/build/distributed-jobs#双流-join)），或用 SQL 处理器对临时表的逐批 join。

:::

## 最小可跑

```yaml validate=fragment wrap=buffer
buffer:
  type: "tumbling_window"
  interval: "1s"
```

窗口缓冲是有状态的——编译器要求显式的状态声明。重启丢失窗口内容可接受的开发运行：

```yaml validate=fragment wrap=stream
state:
  backend: embedded_kv
  durability: ephemeral
buffer:
  type: tumbling_window
  interval: 2s
```

漏掉 `state` 块会在校验时报 `stateful or Window Jobs require an explicit state specification`——引擎拒绝替你猜测窗口是否可弃。

## 同一份数据的四个阶段

四条传感器读数穿过一个 2 秒滚动窗口（file 源，数据集固定、运行可复现）：

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、接入 | `file` 输入 | 四行作为一个批次到达：temp_1 = {21.5, 19.8}，temp_2 = {23.1, 24.6} |
| 二、积攒 | 窗口缓冲 | 批次停进未关的窗口；什么也不发 |
| 三、触发 | 窗口到 `interval` 关闭 | 窗口把积攒的整批发给下游 |
| 四、聚合 | `sql GROUP BY sensor` | 对触发批次算出每传感器聚合，然后投递 |

```text title="stdout — real output"
{"sensor":"temp_1","samples":2,"min_v":19.8,"max_v":21.5}
{"sensor":"temp_2","samples":2,"min_v":23.1,"max_v":24.6}
```

一个窗口、一个批次、每 key 一个聚合——窗口化管道的所有下游消费者都能指望的形状。窗口化链条按设计是单线程的：编译器在这里拒绝大于一的 `thread_num`，因为 keyed 窗口状态和有序触发没法那样并行。

## 生产配置

Ephemeral 状态是给笔记本用的。生产的窗口要跨重启恢复——这意味着用带检查点的**作业**（流把窗口缓冲编译为不可恢复的算子；持久形态是 DAG `window` 算子）：

```yaml validate=full
streams: []
jobs:
  - id: sensor-window-prod
    version: 1
    parallelism: 1
    max_parallelism: 128
    operators:
      - id: source
        kind: source
      - id: window
        kind: window
        config:
          kind: tumbling
          size_ms: 60000
          timestamp_field: ts
          key_field: sensor
          value_fields: [value]
          trigger: watermark
          watermark_field: ts
      - id: sink
        kind: sink
    edges:
      - {id: e1, from: source, to: window, partitioned: true}
      - {id: e2, from: window, to: sink}
    sources:
      - operator_id: source
        input_type: kafka
        config:
          type: kafka
          brokers: [broker1.example.com:9094]
          topics: [sensors]
          consumer_group: arkflow-windows
          security:
            protocol: sasl_ssl
            sasl:
              mechanism: scram-sha-256
              username: "${env:KAFKA_USER}"
              password: "${env:KAFKA_PASSWORD}"
            tls:
              ca: /etc/arkflow/certs/ca.crt
        time:
          mode: event_time
          timestamp_field: ts
          watermark:
            strategy: bounded_out_of_orderness
            out_of_orderness_ms: 2000
            idle_timeout_ms: 60000
          allowed_lateness_ms: 5000
          late_event_policy: update
    sinks:
      - operator_id: sink
        output_type: stdout
    state:
      backend: embedded_kv
      durability: durable
      root: /var/lib/arkflow/state
      ttl_ms: 3600000
      format_version: 1
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "file:///var/lib/arkflow/checkpoints"
    recovery: latest_checkpoint
```

这是完整的生产阶梯：broker 走 TLS+SASL、事件时间窗口按水位线触发、持久 keyed 状态、检查点恢复、迟到策略用 update 而不是丢弃。流缓冲形态仍是开发场景和"丢一个窗口无所谓"的负载的正确选择。

## 三个窗口事故与修复

**一、校验时报 `stateful or Window Jobs require an explicit state specification`。**
窗口有状态；编译器要你亲口说出重启丢掉它是否可接受。开发：`state.durability: ephemeral`。生产：把窗口挪进 `durability: durable` 加检查点的作业（见上）。

**二、窗口发"迟到"的数据——聚合对不上墙上时钟。**
处理时间窗口按主机时钟触发；消费暂停、GC 停顿、积压重放都会挪动事件归属的窗口。这对 `tumbling_window` 缓冲是预期行为——窗口必须按事件时间关闭时，换作业 DAG 的 `window` 算子配 `trigger: watermark`。

**三、下游输出端每个 `interval` 都看到巨大尖峰。**
窗口一次性放行所有数据；扛得住平稳流的输出端会被尖峰噎住并拖停输入（有界通道灌满）。按输出端吞吐量定窗口大小——权衡在[背压](/zh-Hans/docs/build/backpressure)里讲透了——或在下游把尖峰摊平：

```diff
     pipeline:
       processors:
         - type: sql
           query: "SELECT sensor, avg(value) FROM flow GROUP BY sensor"
+        - type: batch
+          count: 100        # release in 100-row chunks instead of one burst
+          timeout_ms: 1000
```

## 相关页面

- [会话窗口](/zh-Hans/docs/components/buffers/session_window)——按间隔分组的形态。
- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)——作业侧的语义。
- [窗口聚合配方](/zh-Hans/docs/build/recipes/windowed-aggregation)——端到端案例。
