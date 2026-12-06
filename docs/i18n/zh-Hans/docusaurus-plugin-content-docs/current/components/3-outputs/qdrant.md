---
components: [qdrant]
description: ArkFlow Qdrant 输出组件。
---

# Qdrant

`qdrant` 输出(Output)通过 REST API 把每个批次(Batch)的行以 [Qdrant](https://qdrant.tech/) 点(Point)的形式 upsert。每行成为一个点:向量来自 `FixedSizeList(Float32)`/`List(Float32)` 列(通常由 [embedding 处理器](/zh-Hans/docs/components/processors/embedding)生成),可选的 id 列作为点的键,其余所有列都进入点的 payload。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `qdrant` |
| url | string | yes | — | Qdrant 基础 URL(例如 `http://localhost:6333`)。 |
| collection | string | yes | — | 目标集合名称。 |
| vector_field | string | no | `embedding` | 持有向量的列。 |
| id_field | string | no | — | 用作点 id 的列(无符号整数或字符串)。省略时,组件会从每行的向量与 payload 内容派生一个确定性 UUID:内容完全相同的行共享同一个 id,重放也不会再制造重复点。 |
| payload_fields | array | no | 其余全部列 | 计入点 payload 的列。 |
| api_key | string | no | — | 以 `Authorization: Bearer` 形式发送。支持 [Secret 引用](/zh-Hans/docs/reference/configuration#secret-references)。 |
| timeout_ms | integer | no | `30000` | HTTP 请求超时。 |
| retry_count | integer | no | `3` | 连接错误与 5xx 响应的重试次数;4xx 响应立即失败。 |
| headers | map | no | — | 额外的 HTTP 头。 |

## 语义

- 每次 `write_batch` 调用即一次刷写:其全部行先做本地前置校验(任何一条消息的本地校验错误都会让该次刷写失败,且**不发出任何 HTTP 请求**;只有 Qdrant 能发现的错误——如向量维度不匹配——需要发出请求并以 4xx 返回),再通过 `PUT /collections/{collection}/points?wait=true` 写入——每至多 1,000 个点为一个有界请求块。不超过 1,000 点的刷写合并为单次请求;Qdrant 按分片应用请求,单次请求在跨分片时仍可能部分生效(如分片间失败不一致)——通过点 id(确定性派生或来自 `id_field`)与幂等 upsert,重放即可收敛。在此确定性 ID 行为**之前**未配置 `id_field` 写入的行保留其随机 id:升级后重放这类行会在内容派生 id 下插入新点,而不是覆盖旧点。
- 任一请求块失败都会立即中止——不再尝试后续请求块。若失败发生在第 1 个请求块之后(仅可能出现在超过 1,000 点时)且错误由本组件返回,错误会标明已提交的前缀(`partial batch written (N of M points in chunks 1..=k of t already committed; safe to replay idempotently)`),并保持原有的错误分类;内核 sink 写超时可能取消刷写并返回不含该计数的通用错误。若传输错误发生在请求已发出之后(如服务端已接收后超时),结局未知——该请求可能已生效,请把刷写当作 at-least-once 处理并重放。
- upsert 按点 id 幂等:配置了 `id_field` 时,重投递会覆盖同一个点(对至少一次投递友好)。未配置时,点 id 是从行内容(向量字节加 payload JSON,`-0.0` 归零,键序无关)派生的确定性 UUID,重试、重启与重放都会复用同一 id,不再插入重复点。向量与 payload **完全相同**的两行会映射到同一个 id——若需要保留这样的独立行,请显式配置 `id_field`。
- 向量维度必须与集合一致;不匹配时 Qdrant 返回 4xx,该批次失败(配置了 `error_output` 时路由到该输出——见[死信队列](/zh-Hans/docs/build/dead-letter-queues))。
- 发往回环(loopback)端点(本地 Qdrant 实例)的请求始终绕过系统代理。

### 批次原子性与幂等性 {#batch-atomicity-and-idempotency}

一次 `write_batch` 以**行级 upsert,而非单个原子事务**的方式投递:批次被切成
≤1,000 点的请求,中途失败时更早的切片已生效。该批次随后**不会确认**,因此
source 在恢复后重投整个批次。幂等性以点 id 为单位,而不是以批次为单位:

- 配置 `id_field` 时,重新应用批次会覆盖相同的点——最终结果收敛到正确状态
  (对至少一次投递友好)。
- 未配置 `id_field` 时,重投会插入新的 UUID 点——每次重试都会产生重复。
  流式摄入应始终设置 id 列。

本版本没有跨输出或批次级事务;需要 all-or-nothing 语义的消费者必须在下游按
点 id 去重。

## 示例

```yaml validate=fragment wrap=output
output:
  type: "qdrant"
  url: "http://localhost:6333"
  collection: "documents"
  vector_field: "embedding"
  id_field: "doc_id"
```

### 完整管道示例

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-upserts
    input:
      type: memory
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: qdrant
      url: "http://localhost:6333"
      collection: "documents"
      vector_field: "embedding"
      id_field: "doc_id"
```

## 注意事项

- 429/5xx/传输失败的重试走共享的封顶退避重试实现(任意 `retry_count` 配置下延迟封顶 5s)。
