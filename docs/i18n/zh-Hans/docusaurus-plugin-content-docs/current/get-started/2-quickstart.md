---
title: 快速上手
sidebar_position: 2
pagination_next: get-started/install
description: 在浏览器中用 SQL 过滤三条传感器读数，再换成自己的十行 JSONL，分清零匹配和解析失败。
---

<TrackMark track="quickstart" />

# 快速上手

只需要支持 WebAssembly 的浏览器，不用注册或安装。

## 1. 30 秒跑通 SQL 过滤 {#check-output}

三条传感器读数里，哪些不低于 10？用新标签页打开 [SQL 过滤预设](https://arkflow-rs.com/zh-Hans/playground#config=c3RyZWFtczoKICAtIGlkOiBzZWxlY3RlZAogICAgaW5wdXQ6CiAgICAgIHR5cGU6IG1lbW9yeQogICAgICBjb2RlYzoge3R5cGU6IGpzb259CiAgICAgIG1lc3NhZ2VzOgogICAgICAgIC0gJ3sic2Vuc29yIjoibm9ydGgiLCJ2YWx1ZSI6MjEuNX0nCiAgICAgICAgLSAneyJzZW5zb3IiOiJ3ZXN0IiwidmFsdWUiOjkuOH0nCiAgICAgICAgLSAneyJzZW5zb3IiOiJzb3V0aCIsInZhbHVlIjoxNC4yfScKICAgIHBpcGVsaW5lOgogICAgICBwcm9jZXNzb3JzOgogICAgICAgIC0gdHlwZTogc3FsCiAgICAgICAgICBxdWVyeTogU0VMRUNUIHNlbnNvciwgdmFsdWUgQVMgcmVhZGluZyBGUk9NIGZsb3cgV0hFUkUgdmFsdWUgPj0gMTAKICAgIG91dHB1dDoKICAgICAgdHlwZTogc3Rkb3V0CiAgICAgIGNvZGVjOiB7dHlwZToganNvbn0K)，方便回来复制样本。点击**运行**，手机上可切到**结果**查看输出。

<QuickstartSql />

```sql
SELECT sensor, value AS reading FROM flow WHERE value >= 10
```

**输出**里应有两行：`north`（21.5）和 `south`（14.2）。`reading` 就是输入的 `value`。
`west` 的读数 9.8 是有效数据，只是低于阈值，所以 **DLQ** 里没有记录。

## 2. 换成自己的十行 JSONL {#local-sql}

复制下面的十行样本。在 Playground 展开编辑器下方的**输入数据**，粘贴到这里，不要粘到 YAML 里。
保持 SQL 不变，点击**运行**。应得到 **6 行**：`s05` 到 `s10`，读数 10 到 15。

```text title="readings.jsonl"
{"sensor":"s01","value":6}
{"sensor":"s02","value":7}
{"sensor":"s03","value":8}
{"sensor":"s04","value":9}
{"sensor":"s05","value":10}
{"sensor":"s06","value":11}
{"sensor":"s07","value":12}
{"sensor":"s08","value":13}
{"sensor":"s09","value":14}
{"sensor":"s10","value":15}
```

- **零匹配**：把 YAML 查询里的 `value >= 10` 改成 `value >= 25`。十条读数都不够高，所以运行成功，输出为 **0 行**。
- **输入错误**：把第 7 行换成 `not-json` 再运行。这次输入端解析失败，运行停止并指出**第 7 行**。空行不参与计算，但计入行号。把这一行恢复为 `{"sensor":"s07","value":12}`，条件改回 `value >= 10`，应重新得到 6 行。

现在换成自己的十行脱敏数据，每行一个 JSON 对象，不要包成数组。如果字段名不同，要一起改 YAML 中 `query:` 后的 SQL。
例如数据是 `{"order_id":"A1","amount":26}`，可用 `SELECT order_id, amount FROM flow WHERE amount >= 10`。
对照输入逐条核对编号和数值，不要只看行数。

清空**输入数据**可恢复 YAML 里的样本；点击**重置**还会还原 SQL。分享链接和导出的 YAML 都不包含单独粘贴的数据。请勿将密钥写进 YAML。

## 3. 保留好数据，单独查看坏行 {#repair}

如果希望坏行不影响其他记录，试试下面这个独立示例。它把解析放在处理器中，并配置了错误输出。

<FirstPipeline guide />

保留上面的原始输入，**打开 Playground**，然后点击**运行**。手机上可切到**结果**查看各个标签页。

- **输出**：`readings` 有两条记录，`north`（21.5）和 `south`（14.2）。
- **DLQ**（死信队列）：第 2 条记录在 `processor:json_to_arrow` 阶段出错，错误码是 `transform_error`。YAML 配置本身没问题，出错的是第二条消息的 JSON 格式。

[内存输入](/docs/components/inputs/memory) 提供三个字符串，[json_to_arrow](/docs/components/processors/json) 把有效的 JSON 转成 Arrow 列，再交给 [stdout](/docs/components/outputs/stdout)。这里配置了 `error_output: {type: drop}`。Playground 能显示错误详情，但 `drop` **不会保存失败记录**，之后无法靠它找回数据。

在编辑器中，把 `'not-a-reading'` 替换成下面的字符串。保留行首的列表符号 `-` 和两端的单引号：

```text
'{"sensor":"west","value":9.8}'
```

再次点击**运行**。现在应有 **3 条输出、0 条死信**，其中新增的就是 `west`。如果想对照两份配置，可以回到本页，点击**用有效 JSON 替换第 2 条**，再展开 YAML。

若仍有死信，确认第二条消息是带单引号的字符串，而不是 YAML 对象。若打开的是其他示例，从本页重新进入 Playground，确认数据流 ID 为 `readings`。

:::note[Playground 与原生引擎的边界]
展开运行面板下的**组件支持**：**可在浏览器回放**与**批内 SQL**可以在浏览器中实际执行；**仅检查结构**不会执行管道。第 1 步的 SQL 只在当前内存批次中选列和过滤。浏览器还提供有限的分组聚合与自连接，不是完整的原生 SQL 运行时。示例不连接外部消息代理，也不验证原生持久化和恢复；这些场景请用相应版本的原生引擎验证。
:::

## 在终端运行相同的过滤条件 {#run-the-same-filter-from-a-terminal}

**这一步可选。** 按[安装指南](./1-install.md)编译原生程序，把下面的配置保存到仓库根目录，文件名为 `readings-sql.yaml`。它在 `json_to_arrow` 之后应用相同的过滤条件，和第 1 步一样将读数列命名为 `reading`。

```yaml validate=full title="readings-sql.yaml"
streams:
  - id: readings
    input:
      type: memory
      messages:
        - '{"sensor":"north","value":21.5}'
        - '{"sensor":"west","value":9.8}'
        - '{"sensor":"south","value":14.2}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT sensor, value AS reading FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
```

```bash
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

第一条命令校验通过后，第二条才会运行。JSON 输出中应有 `north`（21.5）和 `south`（14.2），顺序不固定。看到两条记录后按 `Ctrl+C` 停止。这次 `west`（9.8）是**被条件过滤**，不是解析失败。[SQL 处理器](/docs/components/processors/sql) 把当前这批 Arrow 数据当作 `flow` 表。如果找不到 `value` 列，检查 `json_to_arrow` 是否在 `sql` 之前。

## 接入真实数据之前 {#production-configuration}

- 把内存样本换成 [HTTP 输入](/docs/components/inputs/http) 或 [Kafka 消费者](/docs/components/inputs/kafka)。
- 将失败的记录送到能回查的[死信队列](/docs/build/dead-letter-queues)。需要恢复的数据不能用 `drop` 丢弃。
- 按[持久化管道教程](./3-durable-pipeline.md)验证崩溃恢复，再根据[投递语义](/docs/build/delivery-semantics)判断下游是否要处理重复写入。
