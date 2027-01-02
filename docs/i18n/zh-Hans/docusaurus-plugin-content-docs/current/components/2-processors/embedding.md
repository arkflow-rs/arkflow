---
components: [embedding]
description: ArkFlow Embedding 处理器组件。
---

# Embedding

`embedding` 处理器（processor）通过 OpenAI 兼容的 embeddings API，对流入批次（Batch）的一个文本列做批量向量化，并将向量追加为 `FixedSizeList(Float32, dim)` 列。任何支持 OpenAI `/embeddings` 协议的端点均可使用：OpenAI、Azure OpenAI（通过 `headers`）、vLLM、Ollama 或 TEI 兼容网关。

它与 [text_chunk 处理器](/zh-Hans/docs/components/processors/text_chunk)及 [Qdrant 输出](/zh-Hans/docs/components/outputs/qdrant)（以及 [Milvus](/zh-Hans/docs/components/outputs/milvus)、[pgvector](/zh-Hans/docs/components/outputs/pgvector)）搭配，构成流式 RAG / 语义搜索摄取管道。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `embedding` |
| api_base | string | yes | — | API 基础 URL；请求路径为 `{api_base}/embeddings`。 |
| model | string | yes | — | 嵌入模型名称（如 `text-embedding-3-small`）。 |
| api_key | string | no | — | 以 `Authorization: Bearer` 形式发送。支持 [Secret 引用](/zh-Hans/docs/reference/configuration#secret-references)。 |
| field | string | yes | — | 待向量化的输入 UTF-8 列。各行必须非 null。 |
| target_field | string | no | `embedding` | 追加的向量列名称。 |
| batch_size | integer | no | `32` | 每个 HTTP 请求的最大行数。 |
| concurrency | integer | no | `1` | 最大在途批次请求数（`1..=64`）。默认 `1` 保持逐批串行；`> 1` 时按分块并发请求并严格按输入行序回填向量。 |
| dimensions | integer | no | — | 可选正整数，配置后写入 `/embeddings` 请求体 `dimensions` 字段（适用于 Matryoshka 等可截断嵌入模型）；未配置时不出现在请求体中。 |
| timeout_ms | integer | no | `30000` | HTTP 请求超时。 |
| retry_count | integer | no | `3` | 暂态失败（429/5xx/传输错误）的重试次数。`0` 表示不重试。 |
| headers | map | no | — | 额外的 HTTP 头（如 Azure 的 `api-key`）。 |
| rate_limit | object | no | — | 可选的处理器实例级请求速率与客户端近似 Token 预算限流配置（`requests_per_minute`、`tokens_per_minute`、`max_wait_ms`）。 |
| circuit_breaker | object | no | — | 可选的处理器实例级熔断器配置（`failure_threshold`、`cooldown_ms`、`half_open_max_calls`）。 |

### 并发、维度截断、用量提取与调用治理

- **保序并发**：`concurrency: 1`（默认）时单个工作线程内按分块顺序逐批请求（整个管道在途请求数至多 `pipeline.thread_num`）；`concurrency > 1` 时每个工作线程至多 `concurrency` 个分块并发在途（整个管道至多 `thread_num × concurrency` 个在途请求，所有工作线程共享同一个处理器实例的 `rate_limit` 与 `circuit_breaker`），结果严格按分块下标回填，保持输出行序与输入一一对应。
- **可截断维度（`dimensions`）**：配置 `dimensions`（如 `256`、`512`）时，请求体携带 `"dimensions": <N>`；未配置时不出现该键。请确保目标向量库 collection 维度与模型实际输出维度一致。
- **限流、Token 预算与熔断**：`embedding` 与 [`llm`](/zh-Hans/docs/components/processors/llm) 共用同一套实例级 `rate_limit`（`requests_per_minute`、`tokens_per_minute`、`max_wait_ms`）与 `circuit_breaker`（`failure_threshold`、`cooldown_ms`、`half_open_max_calls`）运行时。响应包含 `usage.prompt_tokens`/`usage.total_tokens` 时按实际用量结算；缺失时按客户端近似 `ceil(chars / 4)`（Unicode 标量值）估算。多工作线程与并发嵌入批次请求（每批最多含 `batch_size` 个分块）共享同一个 Token 预算桶，在结算前可能产生最多 `thread_num × concurrency × 单次批请求最大用量` 的瞬时超支，且配额作用域为单个处理器实例（不跨流共享）。
- **可观测指标**：每次分块调用均更新 Prometheus AI 指标——Job 导出全部 11 项 `arkflow_job_chain_ai_*` 计数器（标签 `job`/`chain`，Hub 导出附带 `node`）；Stream 导出 7 项 `arkflow_stream_ai_*` 聚合序列（`requests_total`、`tokens_in_total`、`tokens_out_total`、`errors_total`、`mean_latency_us` gauge、`rate_limit_wait_us_total`、`circuit_rejected_total`；每条链路的 retries、rate_limit_timeouts、circuit_open、validation_failures 等明细计数同时暴露在 Stream 状态 API 的 `metrics.kernel_chains` 中）。详见[可观测性](/zh-Hans/docs/operate/observability)。

:::note
发往回环（loopback）端点的请求（例如本地 vLLM/Ollama 实例）始终绕过系统代理。
:::

## 错误语义

暂态 HTTP 失败（429、5xx、连接错误）会按封顶指数退避重试（`retry_count`，默认 3）；认证与其他 4xx 拒绝立即失败，解析/校验失败从不重试。限流等待超时与熔断打开拒绝会立即失败且不触发 `retry_count` 重试（确定性 4xx 与解析错误不计入熔断计数）。

重试或治理拒绝导致的 API 调用失败，或响应不一致（向量数量或维度不匹配、输入文本为 null）都会以处理错误的形式暴露：省略 `on_error` 时，失败批次流向已配置的 `error_output`；显式配置 `on_error: fail` 时算子直接失败且不路由到 `error_output`；显式配置 `on_error: dlq` 或 `drop` 时，内核通过对半拆分批次（重调处理器）实现行级隔离（见[死信队列](/zh-Hans/docs/build/dead-letter-queues)）。需要单次尝试、不放大 API 开销时，设置 `retry_count: 0` 即可。

## 示例

```yaml validate=fragment wrap=processors
- type: "embedding"
  api_base: "https://api.openai.com/v1"
  model: "text-embedding-3-small"
  api_key: "${env:OPENAI_API_KEY:-}"
  field: "chunk"
  batch_size: 32
  concurrency: 2
  dimensions: 512
  rate_limit:
    requests_per_minute: 300
    tokens_per_minute: 200000
    max_wait_ms: 30000
  circuit_breaker:
    failure_threshold: 5
    cooldown_ms: 30000
    half_open_max_calls: 1
```

### 完整管道示例

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-embedder
    input:
      type: kafka
      brokers:
        - broker1.example.com:9092
      topics:
        - documents
      consumer_group: arkflow-embedder
      start_from_latest: false
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: text_chunk
          field: text
          chunk_size: 800
          chunk_overlap: 80
        - type: embedding
          api_base: "https://api.openai.com/v1"
          model: "text-embedding-3-small"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "chunk"
          batch_size: 32
          concurrency: 2
    output:
      type: stdout
```

## 相关页面

- [Text Chunk 处理器](/zh-Hans/docs/components/processors/text_chunk)
- [LLM 处理器](/zh-Hans/docs/components/processors/llm)
- [实战配方：实时文档增量索引](/zh-Hans/docs/build/recipes/incremental-doc-indexing)
- [实战配方：带 Token 预算与熔断降级的在线 RAG 问答](/zh-Hans/docs/build/recipes/governed-rag-qa)
- [可观测性](/zh-Hans/docs/operate/observability)
