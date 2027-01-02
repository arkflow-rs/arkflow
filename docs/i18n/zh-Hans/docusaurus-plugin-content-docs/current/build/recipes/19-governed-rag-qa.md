---
sidebar_position: 19
description: 构建带 RPM/TPM 限流、熔断降级到 DLQ 与 Prometheus AI 可观测指标的在线 RAG 问答管道。
---

<TrackMark track="ai-rag" />

# 实战配方：带 Token 预算与熔断降级的在线 RAG 问答

**目标。** 在在线问答流（`embedding` → `vector_search` → `sql` → `llm`）上配置请求速率限制、客户端近似 Token 预算与熔断器：当上游模型配额耗尽或持续故障时快速失败并按行降级进死信队列（DLQ），同时通过 Prometheus 指标实时观测 Token 消耗、延迟、限流等待与熔断拒绝。

**前置条件。**

- 已完成向量入库的 Qdrant 集合（参见[实战配方：实时文档增量索引](./17-incremental-doc-indexing.md)或[实战配方：向量 RAG 管道](./13-vector-rag-pipeline.md)）。
- OpenAI 兼容的 embeddings 与 chat completions 端点。
- 可选：抓取 ArkFlow `/metrics` 端点的 Prometheus 采集器（默认可观测监听 `127.0.0.1:8081`）。

## 治理层如何保护在线 RAG 问答流

- **限流与 Token 预算（`rate_limit`）**：`embedding` 与 `llm` 均支持 `requests_per_minute`（每次 HTTP 尝试含重试前获取 1 枚请求令牌）与客户端近似 `tokens_per_minute`（优先按响应 `usage.total_tokens` 扣减，缺失时按 `ceil(chars / 4)` 估算；余额转负后下次调用等待恢复非负）。为交互式 `llm` 阶段设置较短的 `max_wait_ms`（如 `5000`）可封顶排队延迟——配额耗尽超时即立刻失败，且不触发 `retry_count`。
- **熔断降级（`circuit_breaker`）**：连续 `failure_threshold: 5` 个逻辑调用在暂态重试（429/5xx/传输错误/超时）耗尽后仍失败时，熔断器打开 `cooldown_ms: 30000`。打开期间新问题不发 HTTP、不等限流直接快速失败；冷却到期后放行半开探测，成功即复位关闭。确定性 4xx 与解析错误不计入熔断。
- **DLQ 行级降级（`on_error: dlq` + `error_output`）**：在 `llm` 上开启 `on_error: dlq` 后，限流超时、熔断拒绝与 API 错误均按行隔离进入 `error_output`，便于下游返回兜底话术、告警或异步重放。
- **可观测指标**：每次逻辑调用自动写入低基数 Prometheus 系列 `arkflow_job_chain_ai_*`（Job）与 `arkflow_stream_ai_*`（Stream），标签严格限定为 `job`/`chain`/`stream_id`（Hub 导出附带 `node`），不携带高基数模型名或提示词内容。

## 完整配置

完整可离线校验的配置文件位于
[`examples/recipe_19_governed_rag_qa.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_19_governed_rag_qa.yaml)
（清单注册名 `recipe-19-governed-rag-qa`）。生产提供在线问答接口时，将 `input.type: memory` 替换为 `input.type: http`（参见[通过 HTTP 采集数据](./4-http-ingestion.md)）。

```yaml validate=full
logging:
  level: info

streams:
  - id: governed-rag-qa
    input:
      type: memory
      messages:
        - |
          {"question_id": "q-1", "text": "How does ArkFlow handle AI rate limits and circuit breaking?"}
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:EMBEDDING_API_KEY:-}"
          field: text
          batch_size: 16
          concurrency: 2
          rate_limit:
            requests_per_minute: 300
            tokens_per_minute: 200000
            max_wait_ms: 10000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
        - type: vector_search
          url: "http://localhost:6333"
          collection: doc_chunks
          vector_field: embedding
          top_k: 5
          target_field: matches
          concurrency: 4
        - type: sql
          query: "SELECT *, concat('Question: ', text, ' | Passages: ', matches) AS rag_prompt FROM flow"
        - type: llm
          api_base: "http://localhost:9997/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: rag_prompt
          target_field: answer
          system_prompt: "Answer the user's question using only the provided passages."
          concurrency: 4
          rate_limit:
            requests_per_minute: 120
            tokens_per_minute: 100000
            max_wait_ms: 5000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
          on_error: dlq
        - type: arrow_to_json
    output:
      type: stdout
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 50
```

## 观测 AI 成本、延迟与降级

抓取 `GET /metrics` 后可用下列 PromQL 监控（完整指标表见[可观测性](/zh-Hans/docs/operate/observability)）：

```promql
# 每分钟输入 / 输出 Token 吞吐
sum by (job, chain) (rate(arkflow_job_chain_ai_tokens_in_total[5m]))
sum by (job, chain) (rate(arkflow_job_chain_ai_tokens_out_total[5m]))

# Stream 级平均调用延迟（µs）与限流等待速率
arkflow_stream_ai_mean_latency_us
rate(arkflow_stream_ai_rate_limit_wait_us_total[5m])

# 熔断打开、拒绝或限流超时告警
increase(arkflow_job_chain_ai_circuit_open_total[5m]) > 0
increase(arkflow_job_chain_ai_circuit_rejected_total[5m]) > 0
increase(arkflow_job_chain_ai_rate_limit_timeouts_total[5m]) > 0
```

## 运行边界说明

- **客户端近似口径**：`tokens_per_minute` 优先采用供应商返回的 `usage`，缺失时按 `ceil(chars / 4)` 估算；并发在途请求允许产生不超过 `concurrency × 单次最大用量` 的瞬时超支。
- **实例级作用域**：`rate_limit` 与 `circuit_breaker` 作用域为单个处理器实例，不跨流或跨节点共享；全局硬限额应在模型网关层实施。
- **检索处理器边界**：`vector_search`、`milvus_search` 与 `pgvector_search` 保持既有 `concurrency` 与 `retry_count` 配置，本批次不迁移至 AI 治理层。

## 验证步骤

1. 离线校验配置：
   ```bash
   ./target/release/arkflow --config examples/recipe_19_governed_rag_qa.yaml --validate
   ```
2. 发送测试问题并抓取 `/metrics`，确认导出 `arkflow_stream_ai_requests_total`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_tokens_out_total` 与 `arkflow_stream_ai_mean_latency_us`。
3. 模拟上游持续返回 503 或调低 `tokens_per_minute`，验证请求快速降级进入 `error_output` 且 `_ai_circuit_open_total` / `_ai_circuit_rejected_total` / `_ai_rate_limit_timeouts_total` 正确递增。

## 相关页面

- [LLM 处理器](/zh-Hans/docs/components/processors/llm)
- [Embedding 处理器](/zh-Hans/docs/components/processors/embedding)
- [实战配方：实时文档增量索引](./17-incremental-doc-indexing.md)
- [可观测性](/zh-Hans/docs/operate/observability)
- [死信队列](/zh-Hans/docs/build/dead-letter-queues)
