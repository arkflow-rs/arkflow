---
components: [generate]
sidebar_label: Generate
layout: workbench
hide_table_of_contents: true
---

# Generate

Generate 输入按固定间隔产出合成的文本消息——引擎的内建试验台。每次读取最多返回 `batch_size` 份相同的 `context` 字符串。若设置了 `count`，最后一批只返回剩余消息；下一次读取立即返回 EOF，无需再等一个间隔。

<Topology
  title="pipeline position"
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'context · interval', accent: true},
    {type: 'PIPELINE', name: 'processors', desc: 'JSON · Arrow · SQL'},
    {type: 'SINK', name: 'output', desc: 'stdout · kafka · …'},
  ]}
  edgeLabels={['synthetic batches']}
/>

<Workbench>
<WorkbenchMain>

## 什么时候用（以及什么时候别用）

Generate 为三件事而生：**测试**（零基础设施就能校验运行的管道）、**演示**（可复现的舞台输出）、**基准**（稳定有界的负载——内置的 `benchmark` 示例套件就用它当源）。`context` 用 JSON 字符串，每条消息都能直接被 `json_to_arrow` 或 SQL 处理器消费。

它不是生产数据源——永远同一串字符不是遥测。本文档里每个基于 generate 的配置，其生产形态都是同一条管道换掉输入（Kafka、MQTT、HTTP）；generate 的职责就是在你接入真实数据之前，先证明管道的其余部分。

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | 固定值 `"generate"` |
| context | string | 是 | — | 每条消息的载荷文本 |
| interval | duration | 是 | — | 两次读取的间隔，如 `1ms`、`1s`、`1m`（首次读取立即执行） |
| count | integer | 否 | — | 消息总数；到达后返回 EOF。不设表示无限 |
| batch_size | integer | 否 | `1` | 每次读取返回的消息数；必须在 `1..=1000000`（越界构建失败） |

## 最小可跑

```yaml validate=fragment wrap=input
input:
  type: "generate"
  context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
  interval: 1ms
  batch_size: 1000
  count: 10000
```

`context` 原样发出——ArkFlow 不检查它能否解析。任何下游 JSON 解码器都会在非 JSON 的 context 上失败——这让 generate 也能当 DLQ 测试的毒消息发生器。

</WorkbenchMain>
<WorkbenchPanel>

### 沙盒

下面的面板在你的浏览器里运行真引擎：校验配置并编译流的 DAG。编辑 YAML 按下 Run——数据不出这一页。

<Playground height={360}>

```yaml validate=full
streams:
  - input:
      type: generate
      context: '{ "sensor": "temp_1", "value": 21.5 }'
      interval: 1s
      count: 100
      batch_size: 10
    pipeline:
      processors: []
    output:
      type: stdout
      append_newline: true
```

</Playground>

</WorkbenchPanel>
</Workbench>

## 同一份数据的四个阶段

Generate 的四阶段演示——`context: '{ "sensor": "temp_1", "value": 10 }'`、`batch_size: 4`、`count: 4`，穿过标准的解码 → 过滤链：

| 阶段 | 组件 | 数据的状态 |
| --- | --- | --- |
| 一、接入 | `generate` | 立即发出一批共 4 份相同的二进制载荷；下一次读取返回 EOF |
| 二、解码 | `json_to_arrow` | 列 `sensor`（Utf8）、`value`（Int64）——由相同行推断 |
| 三、过滤 | `sql WHERE value >= 10` | 四行全部幸存（value = 10） |
| 四、投递 | `stdout`（经 `arrow_to_json`） | 四行相同的 JSON |

```text title="stdout — real output"
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
```

相同行就是 generate 的诚实画像：讲机制（schema、过滤、管道）完美，讲多样性无用——演示需要行与行不同时，用 [HTTP](/zh-Hans/docs/components/inputs/http) 喂真实数据。

## 生产形态

Generate 没有生产配置——生产化就是替换。基于 generate 的测试管道换成真实接入，只动一个块：

```diff
     input:
-      type: generate
-      context: '{ "sensor": "temp_1", "value": 10 }'
-      interval: 1s
-      batch_size: 10
+      type: kafka
+      brokers: [broker1.example.com:9092]
+      topics: [sensors]
+      consumer_group: arkflow-demo
```

下游的一切——解码、查询、输出端——原封不动；这正是先在 generate 上证明管道的意义。

## 三个 generate 事故与修复

**一、管道跑着跑着——安静地停了。**
`count` 被设过（或从抄来的配置继承）；输入用完了消息预算、返回 EOF，流干净地关闭。按环境决定：基准要 `count`（有界运行），演示和测试通常要不设（一直跑直到 Ctrl+C）。

```diff
       context: '{ "sensor": "temp_1", "value": 10 }'
       interval: 1s
       batch_size: 10
-      count: 10000   # input ends with EOF after this many messages
```

**二、报 `generate input 'batch_size' 2000000 is outside the supported range 1..=1000000`。**
`1..=1000000` 之外的值校验失败。这个界是护栏不是调参建议——百万行的批次是内存决策，不是吞吐杠杆；要加大请动 interval 或 count。

**三、下游 `json_to_arrow` 报解析错误，generate 看着无辜。**
`context` 原样发出——打错或截断的 JSON 字符串会欢快地流进拒绝它的解码器。把 `context` 字符串原样贴进 JSON 校验器；如果你**就是**要测畸形数据，那个失败正是 DLQ 路径——给流配上 `error_output` 和 [`on_error` 策略](/zh-Hans/docs/build/dead-letter-queues)。
