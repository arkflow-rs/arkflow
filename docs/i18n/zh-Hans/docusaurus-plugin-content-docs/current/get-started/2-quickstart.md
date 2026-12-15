---
title: 快速上手
sidebar_position: 2
pagination_next: get-started/install
description: 在浏览器里运行一条数据流，定位并修复一条无效的 JSON 读数，再用 SQL 过滤数据。
---

<TrackMark track="quickstart" />

# 快速上手

只需要支持 WebAssembly 的浏览器，不用注册或安装。

<FirstPipeline guide />

## 1. 核对输出 {#check-output}

保留上面的原始输入，**打开 Playground**，然后点击**运行**。手机上可切到**结果**查看各个标签页。

- **输出**：`readings` 有两条记录，`north`（21.5）和 `south`（14.2）。
- **DLQ**（死信队列）：第 2 条记录在 `processor:json_to_arrow` 阶段出错，错误码是 `transform_error`。YAML 配置本身没问题，出错的是第二条消息的 JSON 格式。

[内存输入](/docs/components/inputs/memory) 提供三个字符串，[json_to_arrow](/docs/components/processors/json) 把有效的 JSON 转成 Arrow 列，再交给 [stdout](/docs/components/outputs/stdout)。这里配置了 `error_output: {type: drop}`。Playground 能显示错误详情，但 `drop` **不会保存失败记录**，之后无法靠它找回数据。

## 2. 修复错误读数 {#repair}

在编辑器中，把 `'not-a-reading'` 替换成下面的字符串。保留行首的列表符号 `-` 和两端的单引号：

```text
'{"sensor":"west","value":9.8}'
```

再次点击**运行**。现在应有 **3 条输出、0 条死信**，其中新增的就是 `west`。如果想对照两份配置，可以回到本页，点击**用有效 JSON 替换第 2 条**，再展开 YAML。

若仍有死信，确认第二条消息是带单引号的字符串，而不是 YAML 对象。若打开的是其他示例，从本页重新进入 Playground，确认数据流 ID 为 `readings`。

## 3. 用 SQL 过滤修好的读数 {#local-sql}

打开 [Playground](/zh-Hans/playground)，选择「SQL 过滤」，点击「运行」。示例使用修好后的三条读数，在输入端解码 JSON，把 `value` 列显示为 `reading`。这次仍然只有两条输出，但没有死信。因为 `west` 的读数 9.8 是有效数据，只是不满足 `value >= 10`。

要换成自己的读数，展开「输入数据」，每行粘贴一条 JSON 消息，就能替换单一输入源的数据，不必修改 YAML。分享链接包含 YAML，不包含单独输入的数据。分享前请先移除密钥。

:::note[Playground 与原生引擎的边界]
展开运行面板下的**组件支持**：**可在浏览器回放**与**批内 SQL**可以在浏览器中实际执行；**仅检查结构**不会执行管道。上例只在当前内存批次中选列和过滤。浏览器还提供有限的分组聚合与自连接，不是完整的原生 SQL 运行时。示例不连接外部消息代理，也不验证原生持久化和恢复；这些场景请用相应版本的原生引擎验证。
:::

### 在终端运行相同的过滤条件 {#run-the-same-filter-from-a-terminal}

**这一步可选。** 按[安装指南](./1-install.md)编译原生程序，把下面的配置保存到仓库根目录，文件名为 `readings-sql.yaml`。它在 `json_to_arrow` 之后应用相同的过滤条件，保留原列名 `value`。

```yaml validate=full title=readings-sql.yaml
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
          query: "SELECT sensor, value FROM flow WHERE value >= 10"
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
