---
sidebar_position: 18
description: 用 llm（output_schema + validation_retries）从 Kafka 事件抽取校验后的 JSON，经 SQL 按字段语义路由到 webhook 告警，失败行隔离进 DLQ。
---

<TrackMark track="ai-rag" />

# 实战配方：实时事件结构化抽取与语义路由

**目标。** 实时消费 Kafka 中的非结构化事件文本，通过 `llm` 的 `response_format` + 本地 `output_schema` 校验 + 有限 `validation_retries` 抽取严格合法的 JSON（`{category, urgency, summary}`），再经 SQL 按抽取字段过滤路由到告警 webhook，并将校验失败或上游故障行按行隔离进死信队列（DLQ），不阻断主流。

**前置条件。**

- 写入 JSON 事件（含 `event_id`、`text`）的 Kafka topic（`support.events`）。
- OpenAI 兼容的 chat completions 端点（`api_base` 与 `${env:OPENAI_API_KEY}`）。
- 接收 JSON `POST` 告警的 webhook 端点。

## 结构化输出闭环如何工作

1. **请求侧透传 + 本地强校验**：`response_format: { type: json_object }` 原样透传给模型端点（`output_schema` 不会自动注入请求体）。
2. **纯 Rust 本地 JSON Schema 校验**：`llm` 在构建期即编译校验 `output_schema`，运行期对响应文本按严格标准 JSON 解析（拒绝 Markdown 代码围栏或前后说明文字）并校验 Schema。
3. **有限纠正重试**：校验失败且仍有剩余重试次数（`validation_retries: 2`）时，处理器追加 `assistant`（上一轮响应原文）与 `user`（最多前 3 条错误的 JSON 路径与摘要，截断至 500 字符，不重复拼接原 schema）发起纠正调用。每次纠正调用均作为新的逻辑调用计入并发、限流、Token 预算、熔断与指标。
4. **行级 DLQ 隔离**：耗尽 `1 + validation_retries` 次仍失败——或遇到限流超时、熔断打开——配置 `on_error: dlq` 后仅将该行封装进死信信封路由到 `error_output`，其余事件照常完成，直至触发配置的 DLQ 连续错误保护上限（示例中 `dlq.max_consecutive_errors: 100`；若连续 100 行进入死信，例如供应商长时间故障且熔断器持续打开，内核 DLQ 熔断器会触发并使算子失败）。（未配置 `on_error` 时整批返回 `Error::Process`。）

## 完整配置

完整可离线校验的配置文件位于
[`examples/recipe_18_event_structured_extraction.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_18_event_structured_extraction.yaml)
（清单注册名 `recipe-18-event-structured-extraction`）。

```yaml validate=full
logging:
  level: info

streams:
  - id: event-structured-triage
    input:
      type: kafka
      brokers:
        - localhost:9092
      topics:
        - support.events
      consumer_group: arkflow-event-triage
      start_from_latest: false
      codec:
        type: json
        on_error: dlq
    pipeline:
      thread_num: 4
      processors:
        - type: llm
          api_base: "http://localhost:9997/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: text
          target_field: extracted
          system_prompt: >-
            Extract category (billing, outage, security, or other), integer urgency
            (1 to 5), and a concise one-sentence summary as a JSON object matching the
            schema. Return raw JSON only.
          response_format:
            type: json_object
          output_schema:
            type: object
            additionalProperties: false
            properties:
              category:
                type: string
                enum: [billing, outage, security, other]
              urgency:
                type: integer
                minimum: 1
                maximum: 5
              summary:
                type: string
            required: [category, urgency, summary]
          validation_retries: 2
          concurrency: 4
          rate_limit:
            requests_per_minute: 300
            tokens_per_minute: 150000
            max_wait_ms: 15000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
          on_error: dlq
        - type: sql
          query: >-
            SELECT event_id,
                   json_get_str(extracted, 'category') AS category,
                   json_get_int(extracted, 'urgency') AS urgency,
                   json_get_str(extracted, 'summary') AS summary
            FROM flow
            WHERE json_get_str(extracted, 'category') IN ('outage', 'security')
               OR json_get_int(extracted, 'urgency') >= 4
        - type: arrow_to_json
    output:
      type: http
      url: "https://alerts.example.com/webhook"
      method: POST
      timeout_ms: 5000
      retry_count: 3
      headers:
        Content-Type: "application/json"
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
```

如果需要同时保留低优先级事件的摘要（如写入 `stdout` 或归档 topic），可在 SQL 中保留全量抽取列，再经 Job DAG 分叉分别过滤投递到告警 webhook 与摘要输出。

## 成本与重试建议

- `validation_retries` 建议保持在 `1`–`2` 次，并与 `response_format` 配合提高首轮通过率，避免无效 Token 消耗。
- 本配方声明的是 Stream：在 `/metrics` 上监控 `arkflow_stream_ai_errors_total`，并通过 Stream 状态 API 查看 `metrics.kernel_chains.<chain>.ai_validation_failures_total`（或以 Job 形态部署以直接抓取 `arkflow_job_chain_ai_validation_failures_total` 与 `arkflow_job_chain_ai_errors_total`；Stream 聚合导出目前不含单独的 `arkflow_stream_ai_validation_failures_total` 序列）。校验失败持续升高通常意味着提示词或 schema 约束需要收紧。

## 验证步骤

1. 离线校验配置：
   ```bash
   ./target/release/arkflow --config examples/recipe_18_event_structured_extraction.yaml --validate
   ```
2. 向 `support.events` 分别写入一条故障告警事件与一条普通账单咨询事件。
3. 验证仅高紧急度 / 故障 / 安全事件投递到 webhook，而无法修复的校验失败行以结构化 DLQ 信封形式落入 `error_output`。

## 相关页面

- [LLM 处理器](/zh-Hans/docs/components/processors/llm)
- [SQL 标量函数（`json_get_str` / `json_get_int`）](/zh-Hans/docs/sql/scalar_functions)
- [死信队列](/zh-Hans/docs/build/dead-letter-queues)
- [可观测性](/zh-Hans/docs/operate/observability)
