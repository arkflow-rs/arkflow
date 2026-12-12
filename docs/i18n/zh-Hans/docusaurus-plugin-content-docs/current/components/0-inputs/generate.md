---
components: [generate]
sidebar_label: Generate
layout: workbench
hide_table_of_contents: true
---

# 生成(Generate)

生成输入(Input)以固定的时间间隔产生合成文本消息(Message),主要用于测试、演示和基准测试。每次读取返回 `batch_size` 份相同的 `context` 字符串。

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

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | 常量值 `"generate"` |
| context | string | yes | — | 每条消息的载荷文本 |
| interval | duration | yes | — | 两次读取之间的间隔,如 `1ms`、`1s`、`1m`(首次读取立即执行) |
| count | integer | no | — | 消息总数;达到后返回 EOF。未设置表示无限制 |
| batch_size | integer | no | `1` | 每次读取返回的消息数;必须在 `1..=1000000` 范围内(超出会在构建期失败) |

## 示例

```yaml validate=fragment wrap=input
input:
  type: "generate"
  context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
  interval: 1ms
  batch_size: 1000
  count: 10000
```

`context` 按原文输出——写成 JSON 字符串,下游的 `json_to_arrow` 或 SQL 处理器即可直接消费。

</WorkbenchMain>
<WorkbenchPanel>

### 沙盒

下面这个面板在浏览器里运行真实引擎:校验配置并编译该流的 DAG。编辑 YAML 后按「运行」——数据不出本页。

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
