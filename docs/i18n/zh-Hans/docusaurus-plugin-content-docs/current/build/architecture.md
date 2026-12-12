---
sidebar_position: 1
---

# 架构

ArkFlow 是一个流处理引擎:它从数据源读取数据,经过一串处理器变换,再写入下游——全部由单一的 YAML 配置文件定义。本页介绍运行时核心概念,文档的其余部分都建立在这些概念之上。


<ScrollTutorial
  nodes={[
    {type: 'SOURCE', name: 'input', desc: 'kafka · mqtt · http · …'},
    {type: 'WAL', name: 'durability', desc: 'persist before process'},
    {type: 'BUFFER', name: 'window', desc: 'tumbling · session'},
    {type: 'PIPELINE', name: 'processors', desc: 'json_to_arrow · sql · …'},
    {type: 'SINK', name: 'output', desc: 'ordered · bounded', accent: true},
  ]}
>

```yaml validate=full title=stream-anatomy.yaml
streams:
  - id: anatomy
    input:
      type: generate
      context: '{ "value": 10, "sensor": "temp_1" }'
      interval: 1s
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
    output:
      type: stdout
```

<TutorialStep title="引擎" focusLines={[1, 2]} litNodes={[0, 4]}>

**引擎**是顶层进程:它加载一份配置,并发地运行一条或多条**流**,外加一个 HTTP 健康检查 / 控制平面服务。每条流相互独立;流之间只共享进程本身及其组件注册表(输入、输出、处理器、缓冲、编解码器)。

</TutorialStep>

<TutorialStep title="流的解剖" focusLines={[3, 4, 5, 6, 7, 8]} litNodes={[0, 1, 2, 3, 4]}>

一条**流**把 输入 → 持久化 → 缓冲 → 流水线 → 输出 连接起来。可选的 WAL 在输入边界持久化;缓冲按策略持有批次(窗口);流水线依次应用处理器;输出以有序交付写出,失败批次交给可选的 `error_output`。

</TutorialStep>

<TutorialStep title="消息模型" focusLines={[9, 10, 11, 12]} litNodes={[2, 3]}>

数据以 `MessageBatch` 流动——它是 Apache Arrow `RecordBatch` 的轻量封装。列式 Arrow 带来高吞吐,并让 SQL 处理器无需重新序列化即可直接在数据上执行。

</TutorialStep>

<TutorialStep title="并发模型" focusLines={[13, 14]} litNodes={[3, 4]}>

每条流由 Tokio 多线程运行时上的一组协作异步任务驱动:一个输入 worker、若干处理器 worker(`pipeline.thread_num`)、一个有序交付的输出 worker——通过有界通道(容量 1024)汇合,并共享停机令牌一起退出。

</TutorialStep>

</ScrollTutorial>

## 引擎(Engine)

**引擎**是顶层进程。它加载一份配置,并发地运行一条或多条**流**,外加一个 HTTP 健康检查 / 控制平面服务。每条流相互独立;它们只共享进程本身及其组件注册表(输入、输出、处理器、缓冲、编解码器)。

## 流(Stream)

**流**是数据处理的单元。它把以下部件连接在一起:

```mermaid
flowchart LR
    I["输入<br/>(Kafka、MQTT、HTTP 等)"] --> W["WAL<br/>(可选持久化)"]
    W --> B["缓冲 / 窗口"]
    B --> P1["处理器"] --> P2["处理器"] --> Pn["…"]
    Pn --> O["输出<br/>(有序、有界通道)"]
    P1 -. 失败 .-> E["error_output / DLQ"]
    O -->|确认| A["ack:WAL 游标 + source offset"]
    A -. 推进 .-> W
```

- **输入(Input)** —— 从数据源读取原始消息(Kafka、MQTT、HTTP、文件等)。
- **缓冲(Buffer)** —— 输入与处理器之间的可选窗口。编译后的 Stream 中,普通 `memory` 缓冲退化为直通(有界通道本身已提供缓冲),`tumbling_window`/`session_window` 编译为处理时间窗口算子,而旧式 `sliding_window` 与 `join` 缓冲会被流编译器以迁移错误拒绝。
- **流水线(Pipeline)** —— 应用于每个批次的**处理器**有序列表,由 `thread_num` 个工作任务并行执行。
- **输出(Output)** —— 将每个处理完的批次写到下游。可选的 `error_output` 接收处理器处理失败的批次(原始批次,或在 [`on_error` 策略](/zh-Hans/docs/build/dead-letter-queues)下封装为死信信封)。
- **持久化(Durability)** —— 可选的流级预写日志(WAL),在输入边界持久化消息,使其在崩溃后幸存(参见[投递语义](/zh-Hans/docs/build/delivery-semantics))。

## 消息模型

数据以 `MessageBatch` 的形式流经一条流——它是对 [Apache Arrow](https://arrow.apache.org/) `RecordBatch` 的薄封装。列式 Arrow 让引擎获得高吞吐,并让 SQL 处理器直接在数据上执行而无需重新序列化。输入还可以附加标准化的**元数据列**(参见[元数据](/zh-Hans/docs/build/metadata))。

## 并发模型

每条流作为一组协作式异步任务运行在 Tokio 多线程运行时上:

- 一个**输入工作者**从数据源读取,
- 若干**处理器工作者**(通过 `pipeline.thread_num` 配置),
- 一个**输出工作者**按有序投递写到下游。

它们通过有界 `flume` 通道(容量 1024)通信,并通过 `CancellationToken` 一同关闭。编译后的流运行在统一执行内核上,关闭时由内核 join 处理者与收集者工作者(`TaskTracker` 额外跟踪 `multiple_inputs` 的扇入读取任务)。

继续阅读[背压与有序投递](/zh-Hans/docs/build/backpressure)。
