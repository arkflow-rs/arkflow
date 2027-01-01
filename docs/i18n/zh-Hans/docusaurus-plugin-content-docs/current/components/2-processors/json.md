---
components: [arrow_to_json, json_to_arrow]
description: ArkFlow documentation page.
---

# JSON

两个处理器桥接 JSON 字节与 Apache Arrow 列：`json_to_arrow` 把 JSON 载荷解码成列式批次（按批推断 schema），`arrow_to_json` 把批次序列化回 JSON 字节。它们是字节型数据源（HTTP、Kafka、文件）与列型处理（SQL、VRL、带类型的输出）之间的胶水。

## 什么时候用（以及什么时候别用）

任何投递原始 JSON 字节的源后面，第一个处理器就用 `json_to_arrow`——它是通向 SQL 处理器和一切带类型下游的入场券。期望 JSON lines 的输出端前面，最后一个处理器就用 `arrow_to_json`。

源已经交付带类型数据时跳过这对组合：`file` 输入（json/csv/parquet）直接穿过 DataFusion 解码、产出 Arrow 列——再喂给 `json_to_arrow` 会报 `not found column`，因为没有可供解码的二进制载荷列。这个误用很常见，值得点名：

```yaml validate=foreign reason="anti-pattern illustration — the file input already yields Arrow columns; json_to_arrow finds no binary payload column and fails"
streams:
  - input:
      type: file
      input_type:
        type: json
        path: ./data/events.json
    pipeline:
      processors:
        - type: json_to_arrow   # ← fails: input is already columnar
        - type: sql
          query: "SELECT * FROM flow"
    output:
      type: stdout
```

## 配置

两种类型共享同一组配置字段。

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | `json_to_arrow` \| `arrow_to_json` |
| value_field | string | 否 | 引擎默认二进制值字段 | 持有 JSON 数据的二进制列名（`json_to_arrow` 使用） |
| fields_to_include | array&lt;string&gt; | 否 | — | 把输出限制在列出的列名内；省略时包含全部字段 |

```yaml validate=fragment wrap=processors
- type: "json_to_arrow"
  value_field: "data"
  fields_to_include:
    - "field1"
    - "field2"
```

```yaml validate=fragment wrap=processors
- type: "arrow_to_json"
  fields_to_include:
    - "field1"
    - "field2"
```

## 最小可跑

```bash
cat > config.yaml <<'EOF'
streams:
  - input:
      type: generate
      context: '{ "sensor": "temp_1", "value": 10 }'
      interval: 1s
      batch_size: 2
      count: 2
    pipeline:
      processors:
        - type: json_to_arrow
        - type: arrow_to_json
    output:
      type: stdout
      append_newline: true
EOF
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

```text title="stdout — real output"
{"sensor":"temp_1","value":10}
{"sensor":"temp_1","value":10}
```

`arrow_to_json` 会省略值为 null 的字段。例如 `{"id":1,"note":null}` 往返后是 `{"id":1}`；输出 JSON 无法区分显式 null 和原本不存在的字段。

## 同一份数据的四个阶段

四条相同读数组成的一个批次，穿过这对组合——看点在阶段二：JSON 类型变成 Arrow 类型的时刻。

```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"sensor": "temp_1", "count": 10, "score": 21.5, "tags": [1,2], "meta": {"a": 1}}' \
  http://127.0.0.1:8080/data   # with an http source; or generate × 4
```

**阶段一——字节到达。** 每条消息一个 JSON 对象；批次带着四份相同载荷。

**阶段二——`json_to_arrow` 推断 schema。** 类型在整个批次上推断——每条消息的每个列都参与，null 不会钉死类型。用 `arrow_typeof` 在上面那个批次上验证的映射：

```text
{"sensor_t":"Utf8","count_t":"Int64","score_t":"Float64","tags_t":"List(Int64)","meta_t":"Struct(\"a\": Int64)"}
```

| JSON | Arrow | 说明 |
|-----------|------------|--------|
| null | Null | 类型中性：null 不会钉死列类型 |
| boolean | Boolean | |
| number（整数） | Int64 | 超出 `i64::MAX` 的值变成 Float64 |
| number（浮点） | Float64 | |
| string | Utf8 | |
| array | `List(<元素类型>)` | 元素类型取自首个非空元素；int/float 混合元素宽化为 `List(Float64)`；不兼容的混合退化为 Utf8（JSON 文本） |
| object | `Struct(<字段>)` | 字段递归推断 |

同一批次内整数与浮点混排时，列宽化为 Float64，而不是截断小数部分。但 Float64 无法精确表示所有 Int64 值，大整数可能丢失精度。同一批次内，后面消息里才出现的字段仍会成为列（前面的行以 null 填充）。每个批次独立推断，不同批次的列类型可能不同。

**阶段三——SQL 见到一张表。** 批次注册为 `flow`；列可直接查询，嵌套的 `List`/`Struct` 形状也能通过 DataFusion 的数组函数处理。

**阶段四——`arrow_to_json` 写出。** 批次序列化回每行一个 JSON 对象，字段按 schema 顺序，设置了 `fields_to_include` 时按其限定。

## 生产配置

这里 Kafka 输入的 JSON 编解码器已经生成 Arrow 列。直接用 SQL 处理这些列，在写入 Kafka 前用 `arrow_to_json` 转回 JSON：

```yaml validate=full
streams:
  - id: events-json-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [events.raw]
      consumer_group: arkflow-events
      codec:
        type: json
        on_error: dlq        # undecodable bytes → dead-letter rows
      security:
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "<source-user>"
          password: "<source-password>"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      processors:
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value IS NOT NULL"
          on_error: dlq
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      security: &sink_security
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "<sink-user>"
          password: "<sink-password>"
        tls:
          ca: /etc/arkflow/certs/sink-ca.crt
      topic:
        type: value
        value: events.clean
    error_output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      security: *sink_security
      topic:
        type: value
        value: events.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

部署前，用环境变量或挂载文件的引用替换凭据占位符（例如 `${env:KAFKA_SINK_PASSWORD}`），并指定各集群的 CA 证书。正常输出与死信输出连接同一集群，因此复用同一份 `sink_security` 配置。

输入编解码器的 `on_error: dlq` 处理 JSON 解码错误，SQL 处理器的策略处理转换错误。只有输入仍是 JSON 字节时才需要 `json_to_arrow`；不要在 JSON 编解码器后再次解码。

## 线上三个高频坑与修复

**一、"我的整数列回来变成了 Float64。"**
批次里有一条消息的值是 `21.5`，其余都是整数——整批推断将该列宽化为 Float64。若下游需要精确的 Int64 值，应在 schema 推断前由生产者统一数据类型；宽化时丢失的整数精度无法通过后续类型转换恢复。

例如，若业务规则明确允许舍弃小数部分，可以发送 `{"value":21}`，而不是 `{"value":21.5}`；缺测读数继续使用 `{"value":null}`，不要替换成零。这两条规整后的记录在同一个批次中会推断出 Int64 列，第二行为空值。如果一个批次中每条记录都是 `{"value":null}`，该列会被推断为 Null，而不是 Int64。`json_to_arrow` 和 JSON 编解码器都不支持为该列指定固定类型。

不要把无条件的 VRL 整数转换当作通用 schema 修复：它可能将空值转成零，并且 VRL 处理器不支持解码后的 List 或 Struct 列。

**二、file 源的流报 `not found column`。**
`file` 输入已经产出 Arrow 列；`json_to_arrow` 找二进制载荷列，找不到，失败。去掉这个处理器——直通 SQL。（parquet/csv 源同理。）

**三、某些消息里才有的字段，在别的消息上是 NULL——或者查询撞上缺列的批次。**
同一批次中，只要有一行包含 `my_field`，其他行就可以在这一列取 NULL。如果**整批都没有这个字段**，推断出的表里就没有这一列。`WHERE my_field IS NOT NULL` 只能过滤已有列中的空值，不能补出缺列。如果 SQL 依赖这个字段，应在推断前统一输入结构（例如让生产者在每条记录中都提供它）；否则，只查询每批都有的列。

## 相关页面

- [SQL 处理器](/zh-Hans/docs/components/processors/sql)——这些列能干什么。
- [JSON 编解码器](/zh-Hans/docs/components/codecs/json)——输入边界上的同一座桥。
