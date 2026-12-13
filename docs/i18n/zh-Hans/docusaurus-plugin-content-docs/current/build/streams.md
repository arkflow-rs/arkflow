---
sidebar_position: 2
title: 流（Streams）
description: ArkFlow 流的解剖——输入、处理器、输出与错误输出。
---

<TrackMark track="quickstart" />

# 流（Streams）

一条流就是一条用 YAML 声明的数据通路：**输入**消费记录，可选的**流水线**做变换，**输出**投递结果。一切都运行在统一执行内核上——同一份 YAML 会编译为 `JobSpec`，因此本文的规则同样适用于[作业](./jobs.md)。

## 什么时候用流（以及什么时候别用）

数据单向流动——消费、变换、投递，不分叉——流就是对的形状。订单处理、日志富化、Webhook 分发、数据库 CDC 入仓：全是线性路径，全是流。

需要下面任何一种能力时，请改用[作业](./jobs.md)：两个源的 join、基于事件时间的窗口与水位线、带检查点的 keyed 状态、多步骤 DAG。一个常见的反模式是硬把 join 塞进流里，靠 SQL 处理器的临时表逐批查询——小维度表这么干没问题，但两个**流式**源按事件时间 join 就该用作业：

```yaml validate=foreign reason="anti-pattern illustration — a legacy sliding_window buffer that the stream compiler rejects; use a Job DAG instead"
streams:
  - input:
      type: kafka
      brokers: [localhost:9092]
      topics: [orders]
      consumer_group: arkflow
    pipeline:
      processors: []
    buffer:
      type: sliding_window
      interval: 1m
    output:
      type: stdout
```

编译它会直接失败：`legacy window buffers with 'join'/'sliding_window' cannot compile`——编译器拒绝猜测，迁移路径是改用带 DAG `window`/`join` 算子的作业。

## 最小可跑

输入 → 处理器 → 输出，外加一路 `error_output`：

```yaml validate=full
streams:
  - id: orders-to-mysql        # unique stream id
    input:
      type: kafka              # registered input type
      brokers: [localhost:9092]
      topics: [shop.orders]
      consumer_group: arkflow-orders
      start_from_latest: false
    pipeline:
      thread_num: 4            # parallel processing chains
      processors:
        - type: json_to_arrow  # decode into columnar batches
        - type: sql            # DataFusion SQL over the batch
          query: "SELECT * FROM flow WHERE status = 'PAID'"
    output:
      type: sql
      output_type:
        type: mysql
        uri: mysql://root@localhost:3306/arkflow
      table_name: orders
    error_output:              # side sink for poisoned records
      type: stdout
```

这份配置今天就能跑：仓库里的 `examples/case_order_stream_sql.yaml` 正是这条流水线，且由 CI 校验。

```bash
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

`--validate` 校验配置的结构层——流 id、作业图、引擎设置——成功时静默。组件级错误（未知的 `type`、缺失的必填字段）在启动时暴露：注册中心实例化组件的那一刻即失败并指名组件。

## 同一份数据的四个阶段

一批订单事件，看它流过流的四个位置：

**阶段一——输入读取。** Kafka 投递记录；输入把它们聚合成一个批次，并附上元数据列（`__meta_source`、`__meta_partition`、`__meta_offset`、`__meta_key`……）：

```text title="after input.read() — one MessageBatch"
payload (json bytes)                __meta_partition  __meta_offset
{"order_id":"a1","status":"PAID"}                  0             0
{"order_id":"a2","status":"NEW"}                   0             1
{"order_id":"a3","status":"PAID"}                  0             2
```

**阶段二——`json_to_arrow` 解码。** 载荷字节变成 Arrow 列；元数据列随行保留：

```text
order_id (Utf8)  status (Utf8)   __meta_offset
a1               PAID                        0
a2               NEW                         1
a3               PAID                        2
```

**阶段三——SQL 过滤。** 批次注册为表 `flow`；查询按批做投影与过滤：

```text
order_id (Utf8)  status (Utf8)
a1               PAID
a3               PAID
```

**阶段四——输出写入。** MySQL 输出把幸存的行插入表；插入确认之后，输入侧的已提交位点才前进。如果阶段三失败，该批次会改道 `error_output`——流继续运行。

每个组件自己的四阶段演示就在它的组件页上，数据集是同一份真实数据：见[组件目录](/zh-Hans/docs/components)。

## 生产配置

最小示例站得住，但生产还要加三样：不可重放源的持久化、显式的错误策略、网络链路上的 TLS。一份完整配置，什么都不省略：

```yaml validate=full
streams:
  - id: orders-prod
    input:
      type: kafka
      brokers:
        - broker1.example.com:9094
      topics: [shop.orders]
      consumer_group: arkflow-orders
      security:                  # TLS + SASL to the broker
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "${env:KAFKA_USER}"
          password: "${env:KAFKA_PASSWORD}"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
          on_error: dlq          # poison records → dead-letter rows
    output:
      type: sql
      output_type:
        type: mysql
        uri: mysql://orders@db.example:3306/arkflow?ssl-mode=VERIFY_IDENTITY
      table_name: orders
    error_output:
      type: kafka
      brokers: [dlq-broker.example.com:9094]
      topic:
        type: value
        value: stream-dead-letters
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:                  # WAL: source acks only after sink confirms
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

每一项买到什么：`security` 加密并认证 broker 链路；`${env:...}` 密钥引用让凭据离开配置文件；`on_error: dlq` 把毒记录路由进固定格式的死信信封而不是失败整批；`durability` 让 WAL 成为数据源的提交点，崩溃即重放而不是丢失。Kafka 可重放，所以这里的 WAL 兜的是输出侧的崩溃窗口（已读、已写、未确认）；对 webhook 或 Modbus 这类源端无法重投的接入，同一个配置块就是你和不丢数据之间的距离。完整的持久化阶梯——WAL、Kafka 精确一次、带检查点的作业——见[投递语义](./delivery-semantics.md)。

## 线上三个高频坑与修复

**一、加了 SQL 处理器之后立刻报"column not found"。**
查询里写了 `status`，错误却说没有这个列。根因：SQL 处理器拿到的是原始 JSON 字节——JSON 要先过 `json_to_arrow` 才有可查询的列。日志特征：`SQL ... Invalid column reference`。

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT * FROM flow WHERE status = 'PAID'"
```

**二、升级后报 `legacy window buffers with 'join' cannot compile`。**
一份在旧二进制上能跑的配置，升级后拒绝启动。根因：统一内核编译流时拒绝它无法兑现语义的旧缓冲。修复是一次真迁移，不是换个开关——把窗口或 join 挪进作业 DAG：

```diff
-streams:
-  - input: {type: kafka, brokers: [localhost:9092], topics: [orders], consumer_group: g}
-    pipeline: {processors: []}
-    buffer:
-      type: sliding_window
-      interval: 1m
-    output: {type: stdout}
+jobs:
+  - id: orders-windowed
+    operators:
+      - id: source
+        kind: source
+      - id: window
+        kind: window
+        config:
+          kind: tumbling
+          size_ms: 60000
+          timestamp_field: ts
+          key_field: customer_id
+          value_fields: [amount]
+          trigger: watermark
+          watermark_field: ts
+      - id: sink
+        kind: sink
+    edges:
+      - {id: e1, from: source, to: window, partitioned: true}
+      - {id: e2, from: window, to: sink}
+    sources:
+      - operator_id: source
+        input_type: kafka
+        config: {brokers: [localhost:9092], topics: [orders], consumer_group: g}
+    sinks:
+      - operator_id: sink
+        output_type: stdout
```

**三、一条畸形消息把整条流带崩。**
日志先出现处理器错误，随后流退出。根因：没有配置 `error_output` 时，失败的处理无处可去——直接失败，流停止（legacy 行为）。一个混在干净 topic 里的毒消息就够了。声明 `error_output` 和显式策略：

```diff
     output:
       type: sql
       output_type: {type: mysql, uri: mysql://root@localhost:3306/arkflow}
       table_name: orders
+    error_output:
+      type: stdout
     pipeline:
       processors:
         - type: json_to_arrow
         - type: sql
           query: "SELECT * FROM flow WHERE status = 'PAID'"
+          on_error: dlq
```

`on_error: dlq` 把每条失败记录封装进死信信封，周围的正常行继续流动——见 [DLQ](./dead-letter-queues.md)。顺序说明：调高 `pipeline.thread_num` 不会打乱输出——输出工作节点按序号严格按输入顺序写批次——但慢批次会拖住后面的批次（队头阻塞），这是延迟代价，不是正确性问题（见[背压](./backpressure.md)）。

## 下一步

- [流式作业](./jobs.md)——带事件时间与状态的多步骤 DAG。
- [组件](/zh-Hans/docs/components)——浏览全部 53 个已注册组件。
- [顶层配置](/zh-Hans/docs/reference/configuration)——每一个引擎选项。
