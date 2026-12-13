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

往返无损（对扁平对象而言）；中间那一步做了什么，是下一节的主题。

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

同一批次内整数与浮点混排，列宽化为 Float64——值永不被截断。后面消息里才出现的字段仍会成为列（前面的行以 null 填充）；每个批次独立推断，所以单行 HTTP 请求推断出的是精确类型。

**阶段三——SQL 见到一张表。** 批次注册为 `flow`；列可直接查询，嵌套的 `List`/`Struct` 形状也能通过 DataFusion 的数组函数处理。

**阶段四——`arrow_to_json` 写出。** 批次序列化回每行一个 JSON 对象，字段按 schema 顺序，设置了 `fields_to_include` 时按其限定。

## 生产配置

生产形态的流里的这对组合——带类型的解码、按来源 key、解码与变换两处都挂死信策略、两跳都走 TLS：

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
          username: "${env:KAFKA_USER}"
          password: "${env:KAFKA_PASSWORD}"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value IS NOT NULL"
          on_error: dlq
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      topic:
        type: value
        value: events.clean
    error_output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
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

注意输入上的编解码器级 `on_error: dlq`：JSON 解析失败的字节根本到不了 `json_to_arrow`——在门口就被路由走，信封里保留原始字节。处理器级策略覆盖解码之后的失败。

## 线上三个高频坑与修复

**一、"我的整数列回来变成了 Float64。"**
批次里有一条消息的值是 `21.5`，其余都是整数——整批推断宽化为 Float64 而不是截断。schema 必须保持 Int64 时，在解码后规整：

```diff
     pipeline:
       processors:
         - type: json_to_arrow
+        - type: vrl
+          statement: ".value = to_int(.value); ."
```

（或者修生产者——一个整数浮点混排的列本来就是上游的 schema 缺陷。）

**二、file 源的流报 `not found column`。**
`file` 输入已经产出 Arrow 列；`json_to_arrow` 找二进制载荷列，找不到，失败。去掉这个处理器——直通 SQL。（parquet/csv 源同理。）

**三、某些消息里才有的字段，在别的消息上是 NULL——或者查询撞上缺列的批次。**
每个批次独立推断，所以后面批次才首次出现的字段仍会成为列（前面的行 null 填充）——但在该字段出现之前写好的查询可能撞上一个没有它的 schema。用 `WHERE my_field IS NOT NULL` 语义设防，或者用显式列名代替 `SELECT *`，让投影说了算。

## 相关页面

- [SQL 处理器](/zh-Hans/docs/components/processors/sql)——这些列能干什么。
- [JSON 编解码器](/zh-Hans/docs/components/codecs/json)——输入边界上的同一座桥。
