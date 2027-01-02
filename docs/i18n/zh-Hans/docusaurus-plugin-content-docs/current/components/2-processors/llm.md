---
components: [llm]
description: ArkFlow LLM 处理器组件。
---

# LLM

`llm` 处理器（processor）将文本列的每一行发送到 OpenAI 兼容的 chat completions API，并把补全结果追加为 Utf8 列。可用它在流内完成摘要、翻译、改写、分类或结构化抽取。任何支持 OpenAI `/chat/completions` 协议的端点均可使用：OpenAI、Azure OpenAI（通过 `headers`）、vLLM 或 Ollama 网关。

它天然适合与 [text_chunk](/zh-Hans/docs/components/processors/text_chunk)、[SQL](/zh-Hans/docs/components/processors/sql)（先构造提示词列）以及 [embedding 处理器](/zh-Hans/docs/components/processors/embedding)（对模型产出做向量化）搭配使用。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `llm` |
| api_base | string | yes | — | API 基础 URL；请求路径为 `{api_base}/chat/completions`。 |
| model | string | yes | — | 聊天模型名称（如 `gpt-4o-mini`）。 |
| field | string | 条件 | — | 待发送的输入 UTF-8 列。各行必须非 null。除非 `prompt_template` 通过 `{{column_name}}` 引用了至少一列，否则必填。 |
| target_field | string | no | `response` | 追加的补全结果列名称。 |
| system_prompt | string | no | — | 前置到每个请求的系统消息。 |
| prompt_template | string | no | — | 用户消息模板，支持 `{{value}}`（解析为 `field`）与 `{{column_name}}` 占位符，可引用批次中的任意列。非字符串列会格式化为文本；NULL 渲染为空字符串。省略时行文本即用户消息。 |
| temperature | number | no | — | 采样温度；未设置时不随请求发送。 |
| max_tokens | integer | no | — | 补全 token 上限；未设置时不随请求发送。 |
| concurrency | integer | no | `4` | 最大并发请求数；结果始终按行序回填。 |
| api_key | string | no | — | 以 `Authorization: Bearer` 形式发送。支持 [Secret 引用](/zh-Hans/docs/reference/configuration#secret-references)。 |
| timeout_ms | integer | no | `30000` | HTTP 请求超时。 |
| retry_count | integer | no | `3` | 暂态失败（429/5xx/传输错误）的重试次数。`0` 表示不重试。 |
| headers | map | no | — | 额外的 HTTP 头（如 Azure 的 `api-key`）。 |
| stream | boolean | no | `false` | 请求 SSE 流式传输，并将增量（delta）组装为该行的最终补全文本。适用于会对长补全的非流式请求超时的提供商或网关。处理器仍为每行输出一段完整文本。 |
| tools | array | no | — | 原样透传的 OpenAI [tools 定义](https://platform.openai.com/docs/guides/function-calling)，用于函数调用。 |
| tool_calls_column | string | no | — | 设置后追加该列，以 JSON 文本填充响应中的工具调用（没有时为空字符串）。流式工具调用增量按索引合并。 |
| response_format | object | no | — | 原样透传的 OpenAI [response_format](https://platform.openai.com/docs/guides/structured-outputs) 规格，用于结构化输出。 |
| output_schema | object | no | — | 构建期编译并在本地校验每行响应文本的 JSON Schema（严格标准 JSON，拒绝 Markdown 代码围栏）。 |
| validation_retries | integer | no | `0` | `output_schema` 校验失败时的每行最大纠正重试次数（`0..=5`）；大于 0 时必须配置 `output_schema`。 |
| rate_limit | object | no | — | 可选的处理器实例级请求速率与 Token 预算限流配置（`requests_per_minute`、`tokens_per_minute`、`max_wait_ms`）。 |
| circuit_breaker | object | no | — | 可选的处理器实例级熔断器配置（`failure_threshold`、`cooldown_ms`、`half_open_max_calls`）。 |

### 调用治理：`rate_limit` 与 `circuit_breaker`

两个配置块均可选，作用域为单个处理器实例（均省略时与历史版本行为完全一致）：

| 配置块 / 字段 | 类型 | 域 / 默认值 | 描述 |
|---------------|------|-------------|------|
| `rate_limit.requests_per_minute` | integer | `>= 1`（缺省不限） | 连续补充令牌桶（容量 = 配额，按 `rpm / 60` 每秒补充）。每次 HTTP 尝试（含 `retry_count` 重试）发送前获取 1 个请求令牌。 |
| `rate_limit.tokens_per_minute` | integer | `>= 1`（缺省不限） | 客户端近似 Token 预算桶（容量 = 配额、初始满，按 `tpm / 60` 每秒补充）。每次成功响应后优先按 `usage.total_tokens` 扣减，缺失 `usage` 时按 `ceil(chars / 4)` 估算输入+输出 Token；余额可为负，下一次调用前若余额 < 0 则等待至恢复非负。 |
| `rate_limit.max_wait_ms` | integer | `0..=300000`，默认 `30000` | 单次 HTTP 尝试在限流或 Token 预算不足时的最长等待时间（`0` 表示不足即失败；每次 `retry_count` 重试均重新获取令牌并计时）。等待超时返回 `Error::Process`，且不触发 `retry_count` 重试。 |
| `circuit_breaker.failure_threshold` | integer | `1..=100`，默认 `5` | 连续多少个逻辑调用在暂态重试（429/5xx/传输错误/超时）耗尽后仍失败则打开熔断器。确定性 4xx 与解析/校验错误不计入熔断。 |
| `circuit_breaker.cooldown_ms` | integer | `1000..=3600000`，默认 `30000` | 熔断打开后快速失败（不发 HTTP、不等限流、不重试）的冷却时长，到期后进入半开探测。 |
| `circuit_breaker.half_open_max_calls` | integer | `1..=10`，默认 `1` | 半开状态允许的探测调用数；全部成功则关闭熔断并清零连续失败计数，任一暂态失败则立即重新打开并重新计时。 |

:::caution 客户端近似 Token 预算说明
Token 预算属于客户端近似控制，不能替代模型网关的硬配额：
- 响应不含 `usage` 时按 `ceil(chars / 4)`（Unicode 标量值）估算输入/输出 Token，不内置分词器词表。
- 并发工作线程（`pipeline.thread_num`）共享同一个处理器实例的限流器与 Token 桶；整个管道最多可有 `thread_num × concurrency` 个请求同时在途，在结算回写前可能带来最多 `thread_num × concurrency × 单次最大用量` 的瞬时超支。此外，若请求在供应商已处理计费后于客户端超时，本地无法结算该笔用量。
- 配额作用域为单个处理器实例（不跨流或跨节点共享）；如需全组织硬限额请在供应商网关侧配置。
:::

### 结构化输出校验与纠正重试

建议将 `response_format`（原样透传给模型端点，`output_schema` 不会自动注入请求体）与 `output_schema`、`validation_retries` 配合使用：

- 配置 `output_schema` 后，构建期即编译校验 JSON Schema（非法 schema 立即返回配置错误）；运行期对每行最终文本（含 `stream: true` 聚合后的完整文本）按严格 JSON 解析（拒绝 Markdown 代码围栏与前后缀说明）并执行 Schema 校验。
- 校验失败且仍有剩余重试次数时，追加 `assistant`（上一轮响应原文）与 `user`（最多前 3 条错误的 JSON 路径与摘要，截断至 500 字符，不重复拼接原 schema）发起纠正请求。
- 每次纠正调用都是一次完整的逻辑调用（占并发、走限流与 Token 结算、走熔断与暂态重试、计入指标）。建议 `validation_retries` 保持 1–2 次并搭配 `response_format` 控制额外 Token 成本。
- 耗尽 `1 + validation_retries` 次仍失败时：配置 `on_error: dlq|drop|error_column` 下仅标记该行进入行级错误隔离（其余行正常产出）；未配置策略或 `fail` 时整批返回 `Error::Process`。

### 可观测指标

每次逻辑调用（含结构化输出纠正调用）均更新低基数 Prometheus 指标（仅带 `job`/`chain` 或 `stream_id`，不带高基数模型名标签）：Job 导出全部 11 项 `arkflow_job_chain_ai_*` 计数器；Stream 导出 7 项 `arkflow_stream_ai_*` 聚合序列（`requests_total`、`tokens_in_total`、`tokens_out_total`、`errors_total`、`mean_latency_us` gauge、`rate_limit_wait_us_total`、`circuit_rejected_total`；每条链路的 retries、rate_limit_timeouts、circuit_open、validation_failures 等明细计数同时暴露在 Stream 状态 API 的 `metrics.kernel_chains` 中）。详见[可观测性](/zh-Hans/docs/operate/observability)。

:::note
每一行对应一个请求（聊天协议没有批量形式）。未配置 `on_error`（或配置 `fail`）时，某行的确定性失败（4xx、解析/校验错误，或重试耗尽）会短路整个批次——飞行中的请求会被丢弃而非等待完成——整个批次（Batch）作为整体流向 `error_output`。配置 [`on_error: dlq`/`drop`/`error_column`](/zh-Hans/docs/build/dead-letter-queues)后，处理器实现行错误协议：每一行都会被尝试，失败行携带原因（`__arkflow_row_error`）而不是让整批失败——内核按策略改道或标注。配置级失败（`field` 列缺失或非 UTF-8）在任何策略下都让整批失败。发往回环（loopback）端点的请求始终绕过系统代理。
:::

## 示例

```yaml validate=fragment wrap=processors
- type: "llm"
  api_base: "https://api.openai.com/v1"
  model: "gpt-4o-mini"
  api_key: "${env:OPENAI_API_KEY:-}"
  field: "text"
  target_field: "extracted"
  system_prompt: "Extract category (billing|outage|other), urgency (1-5), and summary as JSON."
  response_format:
    type: json_object
  output_schema:
    type: object
    additionalProperties: false
    properties:
      category:
        type: string
        enum: [billing, outage, other]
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
```

### 完整管道示例

```yaml validate=full
logging:
  level: info

streams:
  - id: support-tagger
    input:
      type: memory
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: llm
          api_base: "https://api.openai.com/v1"
          model: "gpt-4o-mini"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "text"
          system_prompt: "Classify the support ticket with a single word: billing, bug, or feature."
          target_field: "category"
          temperature: 0
    output:
      type: stdout
```

## 相关页面

- [实战配方：实时事件结构化抽取与语义路由](/zh-Hans/docs/build/recipes/event-structured-extraction)
- [实战配方：带 Token 预算与熔断降级的在线 RAG 问答](/zh-Hans/docs/build/recipes/governed-rag-qa)
- [可观测性](/zh-Hans/docs/operate/observability)
- [死信队列](/zh-Hans/docs/build/dead-letter-queues)
