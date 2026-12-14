---
title: 持久化管道
sidebar_position: 3
description: 体验 WAL 支撑的持久化接入——在崩溃中不丢失任何消息。
---

<TrackMark track="quickstart" />

# 教程：构建一条持久化流水线

在[快速入门](./2-quickstart.md)里你已经跑起了一条流水线。真实世界的流水线面临更严苛的要求：*读取*消息与*写出*消息之间发生崩溃时，消息不能丢。本教程为流水线加上 WAL 持久化，并证明它能扛住一次硬杀。

**耗时：** 约 15 分钟。
**前置条件：** 已完成[快速入门](./2-quickstart.md)；无需其他服务（数据源是模拟的，输出是 stdout）。

<ScrollTutorial
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'synthetic readings'},
    {type: 'WAL', name: 'durability', desc: 'persist first', accent: true},
    {type: 'PIPELINE', name: 'processors', desc: 'json_to_arrow → arrow_to_json'},
    {type: 'SINK', name: 'stdout', desc: 'ack only after write'},
  ]}
>

```yaml validate=fragment wrap=engine title=durable.yaml
logging:
  level: info

streams:
  - input:
      type: generate
      context: '{ "value": 10, "sensor": "temp_1" }'
      interval: 1ns
      batch_size: 1
      count: 1000

    durability:
      enabled: true
      path: "./data/wal"
      sync: "group_commit"

    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: arrow_to_json

    output:
      type: stdout
```

<TutorialStep title="你将构建什么" focusLines={[12, 13, 14, 15, 16]} litNodes={[0, 1, 2, 3]}>

每条消息在进入流水线**之前**先持久化到本地 WAL。输出确认之后，数据源才把消息标记为完成。若进程在两者之间崩溃，未被确认的消息会在重启时从 WAL 重放——这就是 *at-least-once* 交付。

</TutorialStep>

<TutorialStep title="编写配置" focusLines={[8, 9, 10, 17, 18, 19, 20]} litNodes={[0, 1]}>

创建 `durable.yaml`，内容见面板。`durability` 块是相对快速入门的唯一新增部分：`path` 是 WAL 的存放位置，`sync: group_commit` 把磁盘同步攒批以换取吞吐（若每条消息都必须立即落盘，用 `per_entry`）。

</TutorialStep>

<TutorialStep title="校验,然后运行" focusLines={[22, 23, 24, 25, 26, 27, 28]} litNodes={[2]}>

```bash title="terminal"
./target/release/arkflow --config durable.yaml --validate
./target/release/arkflow --config durable.yaml
```

stdout 上应看到稳定的 JSON 消息流，并出现 `./data/wal` 目录。该配置的变体收录于 [`examples/durability_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example.yaml)(CI 使用更小的 `count: 10`)，由 CI 校验。

</TutorialStep>

<TutorialStep title="狠狠地杀掉它,观察重放" focusLines={[17, 18, 19, 20]} litNodes={[1, 3]}>

另开一个终端：

```bash title="terminal"
pkill -9 arkflow
./target/release/arkflow --config durable.yaml
```

启动时，ArkFlow 检测到未确认的 WAL 条目并重放它们。`count: 1000` 条消息最终全部到达输出——可能有少量重复（崩溃瞬间在途的消息会被再次投递，这正是 at-least-once 的含义）。

要点回顾：

- **持久化配置在哪？** 在流上，`durability:` 块。
- **输入何时被确认？** 只有在输出确认写入之后。
- **崩溃瞬间的在途消息会怎样？** 从 WAL 重放，因此下游可能看到重复。

</TutorialStep>

</ScrollTutorial>

## 接下来去哪里

- [投递语义](/zh-Hans/docs/build/delivery-semantics) —— 至少一次与面向事务输出的可选精确一次。
- [WAL 优化](/zh-Hans/docs/build/wal) —— `sync` 模式如何在延迟与吞吐之间取舍。
- [案例：持久化 webhook 采集](/zh-Hans/docs/build/recipes/case-webhook-durable) —— 同样的模式，搭配真实的 HTTP 源与 Kafka 输出。
