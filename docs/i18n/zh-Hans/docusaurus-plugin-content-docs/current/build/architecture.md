---
sidebar_position: 1
---

# 架构

ArkFlow 是一个流处理引擎：从数据源读取、穿过处理器链条变换、写入输出端——全部由一份 YAML 配置文件定义。本页讲清楚文档其余部分所依赖的运行时概念：引擎是什么、流是什么、一条记录如何旅行、哪些并发规则在管着它。

在生产接线之前通读一遍——绝大多数线上事故都能追溯到这四个概念中的某一个被"想当然"了。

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

<TutorialStep title="Engine" focusLines={[1, 2]} litNodes={[0, 4]}>

**引擎**是最顶层进程：加载一份配置，并发运行一条或多条**流**，外加一个 HTTP 健康检查/控制面服务。流彼此独立；流之间只共享进程本身和组件注册中心（输入、输出、处理器、缓冲、编解码器）。

</TutorialStep>

<TutorialStep title="Stream anatomy" focusLines={[3, 4, 5, 6, 7, 8]} litNodes={[0, 1, 2, 3, 4]}>

一条**流**把 输入 → 持久化 → 缓冲 → 流水线 → 输出 接成一条线。可选的 WAL 在输入边界持久化；缓冲按目的持有批次（窗口）；流水线施加处理器；输出按序投递地写入，外加一路可选的 `error_output` 接失败。

</TutorialStep>

<TutorialStep title="Message model" focusLines={[9, 10, 11, 12]} litNodes={[2, 3]}>

数据以 `MessageBatch` 流动——Apache Arrow `RecordBatch` 的薄封装。列式 Arrow 给了引擎高吞吐，也让 SQL 处理器直接在数据上运行、无需重新序列化。

</TutorialStep>

<TutorialStep title="Concurrency model" focusLines={[13, 14]} litNodes={[3, 4]}>

每条流在 Tokio 多线程运行时上跑一组协作式异步任务：一个输入工作节点、多个处理器工作节点（`pipeline.thread_num`）、一个带序投递的输出工作节点——经由有界通道（容量 1024）和共享的关闭令牌连接在一起。

</TutorialStep>

</ScrollTutorial>

## 这些概念什么时候重要（以及什么时候不重要）

本页的概念回答的是决定事故走向的问题：**引擎**——一份配置文件最终变成了什么；**流**——一次失败被隔离在哪；**消息模型**——为什么缺了一个列或类型不对；**并发**——为什么 CPU 空闲延迟却上来了。如果你在写一条线性管道、还没出过问题，[流的解剖](/zh-Hans/docs/build/streams)就够了；等行为让你意外时、或在给生产部署估算容量之前，再回来读这里。

有一个习惯要避免：把 ArkFlow 想成一堆松散共享进程的独立插件。流是独立的，但它们共享进程的内存、Tokio 运行时和有界通道预算——一条失控的流会饿死它的邻居。

## 最小可跑：亲眼看一个批次穿过引擎

上面的解剖配置可以直接跑。跑起来，在每个位置加一个探针——所有事故都住在这四个位置里：

```bash
./target/release/arkflow --config stream-anatomy.yaml
# input → WAL(off) → buffer(none) → pipeline(json_to_arrow) → output(stdout)
```

一行生成的数据在路上变成了什么：

| 位置 | 组件 | 数据的状态 |
| --- | --- | --- |
| 读取 | `generate` | 一段二进制载荷：`{"value": 10, "sensor": "temp_1"}` |
| 持久化 | *无 WAL* | 磁盘上什么都没有；崩溃即无重放——对合成数据可接受，对 webhook 不行 |
| 缓冲 | *无* | 有界通道（1024）是唯一的队列 |
| 变换 | `json_to_arrow` | 一个 Arrow `RecordBatch`：`value`（Int64）、`sensor`（Utf8） |
| 写出 | `stdout` | 该批次按编解码器重新编码（默认 JSON），一行一条 |

## 记录的旅程，逐阶段展开

**阶段一——接入。** 输入工作节点把源记录聚合为一个 `MessageBatch`。分区式数据源附上**元数据列**，以 `__meta_` 为前缀、可像普通列一样查询：

| 列 | 由谁填充 |
| --- | --- |
| `__meta_source` | 所有输入（哪条输入产生了这条消息） |
| `__meta_partition` / `__meta_offset` | 分区式源（Kafka） |
| `__meta_key` / `__meta_timestamp` | 携带 key/时间戳的源 |
| `__meta_ingest_time` | 引擎摄入时间 |
| `__meta_ext` | 扩展键值 map（如 Kafka header → `header_<key>`） |

**阶段二——持久化（可选）。** 开启 `durability.enabled` 后，批次在流水线看到它**之前**先追加进 WAL；输出确认之后，源的已提交位点才前进。不开，数据源自身的可重放性就是唯一的安全网。

**阶段三——缓冲（可选）。** 编译后的流里 `memory` 缓冲是直通——有界通道本身就在缓冲。`tumbling_window` 与 `session_window` 编译为窗口算子；旧式 `sliding_window` 和 `join` 缓冲被编译器拒绝并给出迁移提示。

**阶段四——流水线与写出。** 处理器链变换批次（SQL/VRL/Python 直接跑在 Arrow 上）。输出工作节点用序号**严格按输入顺序**写批次，然后源确认前进。失败的批次改道 `error_output`——这就是"有韧性的流水线"与"凌晨三点的故障"之间的差别。

## 生产的运行时配置

生产里要紧的引擎级设置就放在流旁边：

```yaml validate=fragment wrap=engine title=engine-level.yaml
logging:
  level: info
  format: json
health_check:
  observability:
    enabled: true          # /metrics /ready /live, default 127.0.0.1:8081
    metrics_path: /metrics
```

- **日志**（`tracing`，给采集器用 JSON）和**健康服务**是引擎设置，不是 CLI 标志——见[可观测性](/zh-Hans/docs/operate/observability)。
- **密钥引用**（`${env:VAR}`、`${file:...}`）让凭据离开 YAML——见[密钥引用](/zh-Hans/docs/reference/configuration#secret-references)。
- **背压**不可配置；它就是那个 1024 批次的有界通道，永远开着。你配置的是 `thread_num`（并行链条数）和窗口大小——见[背压](/zh-Hans/docs/build/backpressure)。

## 三个运行时误解与修复

**一、"元数据列很特殊，输出前得先剥掉。"**
它们就是普通的 Arrow 列；输出端按编解码器重新编码、按需选列。真正的坑在反方向：SQL `SELECT *` 会把 `__meta_*` 带进你的输出端，下游消费者会被意外列噎住。

```diff
-        - type: sql
-          query: "SELECT * FROM flow"
+        - type: sql
+          query: "SELECT sensor, value FROM flow"
```

**二、"同一份配置里的两条流是隔离的。"**
它们共享进程：运行时线程、内存，以及——如果路径相同——WAL/状态目录。两条流都写 `./data/wal` 是一个等着重启时爆发的配置错误。给每条流自己的路径（或按流 id 命名空间隔离）。

**三、"窗口缓冲只是攒批，`thread_num: 8` 能让它并行。"**
窗口缓冲编译为单并行度的 keyed 算子——对窗口缓冲的流显式配置大于一的 `thread_num`，编译器直接拒绝而不是悄悄钳到一。要并行，把工作拆进带 `partitioned: true` 边的作业 DAG，而不是给窗口链加线程。

## 下一步

- [流](/zh-Hans/docs/build/streams)——以上一切的 YAML 表面。
- [背压与有序投递](/zh-Hans/docs/build/backpressure)——通道规则的深入版。
- [投递语义](/zh-Hans/docs/build/delivery-semantics)——"已确认"到底意味着什么。
