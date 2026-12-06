---
components: [milvus]
description: ArkFlow Milvus 输出组件。
---

# Milvus

`milvus` 输出(Output)通过 REST v2 vectordb API(Milvus **2.4+**)将每个批次(Batch)的行 UPSERT 到 [Milvus](https://milvus.io/) 集合(Collection)中。它与 [embedding 处理器](/zh-Hans/docs/components/processors/embedding)配合使用:Float32 列表列成为向量,其余所有列打包进一个 JSON payload 字段,必填的 id 列作为行的键。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `milvus` |
| url | string | yes | — | Milvus 基础 URL(例如 `http://localhost:19530`)。 |
| collection | string | yes | — | 目标集合(schema 必须已存在)。 |
| vector_field | string | no | `embedding` | 存放向量的字段(Float32 组成的 `FixedSizeList`/`List`)。 |
| id_field | string | yes | — | 存放行 id 的字段(整数或字符串)。必填:REST v2 upsert API 要求每行携带主键,auto-id 集合不受支持(缺失时 builder 拒绝)。 |
| payload_field | string | no | `payload` | 接收其余所有列(按行打包为对象)的 JSON 字段。设为 `""` 可禁用。 |
| api_key | string | no | — | 以 `Authorization: Bearer` 形式发送;Milvus 惯例为 `<user>:<password>`。支持 [secret 引用](/zh-Hans/docs/reference/configuration#secret-references)。 |
| timeout_ms | integer | no | `30000` | HTTP 请求超时。 |
| retry_count | integer | no | `0` | 连接错误与 5xx 响应的重试次数(从 100ms 起指数退避)。超过 1000 行的批次无论如何都会拆分为多个请求。 |
| headers | map | no | — | 额外的 HTTP 头。 |

## 集合 schema

运行前请先创建集合;payload 字段必须是 JSON 类型(或启用动态字段,并让 `payload_field` 落在动态键上):

```bash
# via curl, once:
curl -s http://localhost:19530/v2/vectordb/collections/create -d '{
  "collectionName": "documents",
  "dimension": 1536
}'
```

至多 1,000 行的一次刷写产生一个携带全部行的 upsert 请求;更大的刷写按序切分为多个 1,000 行请求:

```json
{"collectionName": "documents", "data": [
  {"doc_id": 1, "embedding": [0.1, "..."], "payload": {"text": "..."}}
]}
```

:::note
Milvus 会以 HTTP 200 加响应体中非零 `code` 的形式报告失败——本输出将其视为错误,并把 `code` 与 `message` 暴露出来。每次 `write_batch` 调用即一次刷写:其全部消息先做本地前置校验,任何一条消息的本地校验错误都会让该次刷写失败,且不发出任何 HTTP 请求;该次刷写内跨消息重复的主键只保留末行(Milvus 拒绝单请求内的重复主键)。服务端 schema 错误(如向量维度不匹配)可能在先前请求已成功后拒绝后续请求。任一分块失败都会立即中止;超过 1,000 行时,错误会标明已提交的前缀(`partial batch written (N of M rows in chunks 1..=k of t already committed; safe to replay idempotently via the id_field primary-key upsert)`)。Milvus 按分片应用 upsert,单次请求在跨分片时仍可能部分生效;传输错误发生在请求已发出之后时结局未知——请把刷写当作 at-least-once 处理并按主键重放。发往环回端点的请求始终绕过系统代理。
:::

### 批次原子性与幂等性 {#batch-atomicity-and-idempotency}

一次 `write_batch` 以**行级 upsert,而非单个原子事务**的方式投递:批次被按序
拆成 1,000 行的请求,中途失败时更早的请求已生效。该批次随后**不会确认**,
因此 source 在恢复后重投整个批次。幂等性以行 id 为单位,而不是以批次为单位:

- 配置 `id_field` 时,重新应用批次会覆盖相同的行——最终结果收敛(对至少一次
  投递友好)。
- auto-id 集合(无 `id_field`)下,每次重投都会插入新行——每次重试都会产生
  重复。流式摄入应始终设置 id 列。

本版本没有跨输出或批次级事务;需要 all-or-nothing 语义的消费者必须在下游按
行 id 去重。

## 示例

```yaml validate=fragment wrap=output
output:
  type: "milvus"
  url: "http://localhost:19530"
  collection: "documents"
  vector_field: "embedding"
  id_field: "doc_id"
  api_key: "${env:MILVUS_CREDENTIALS:-}"
```

### 完整流水线示例

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-to-milvus
    input:
      type: memory
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "text"
    output:
      type: milvus
      url: "http://localhost:19530"
      collection: "documents"
      vector_field: "embedding"
      id_field: "doc_id"
```

## 注意事项

- 429/5xx/传输失败的重试走共享的封顶退避重试实现(`retry_count`,默认 0;任意配置下延迟封顶 5s)。
