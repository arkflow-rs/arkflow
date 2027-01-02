# Capability: LLM Processor

## Purpose

Define the configuration, per-row request and bounded-concurrency semantics, message construction, error semantics, and authentication of the `llm` processor: in-stream LLM completions and rewrites through an OpenAI-compatible chat completions API. (Purpose derived from the `add-llm-processor` change; refine as the capability evolves.)
## Requirements
### Requirement: LLM processor 的配置与请求语义

`llm` processor SHALL 接受配置 `api_base`（必填）、`model`（必填）、`field`（必填，输入 Utf8 列名）、`target_field`（可选，默认 `response`）、`system_prompt`（可选）、`prompt_template`（可选，`{{value}}` 占位符）、`temperature`（可选 number）、`max_tokens`（可选 integer）、`concurrency`（可选，默认 4）、`api_key`（可选，支持 secret 引用）、`timeout_ms`（可选，默认 30000）与 `headers`（可选 map）。processor SHALL 对输入 batch 的每一行发起一次 `POST {api_base}/chat/completions`，请求体含 `model` 与 `messages`（`system_prompt` 配置时含 system 消息；用户消息为 `{{value}}` 替换结果或原文），`temperature`/`max_tokens` 仅在配置时出现在请求体中，并 SHALL 把每行响应的 `choices[0].message.content` 按行序回填为 `target_field` Utf8 列。

#### Scenario: 逐行补全按行序回填

- **WHEN** 输入 batch 含 3 行 `text` 列，LLM 对各行返回内容 `r0`/`r1`/`r2`
- **THEN** 输出 batch 在原列之外含 `response` Utf8 列，第 i 行的值为 `r{i}`，且原始 `text` 列保持不变

#### Scenario: system_prompt 三态构造

- **WHEN** 分别配置「仅 system_prompt」「仅原文」「prompt_template: 'Translate: {{value}}'」
- **THEN** 请求 messages 分别为「system+原文」「仅原文 user 消息」「user 消息为替换后的 'Translate: <行值>'」

#### Scenario: 可选参数缺省时不出现在请求体

- **WHEN** 未配置 `temperature` 与 `max_tokens`
- **THEN** 请求体不含 `temperature` 与 `max_tokens` 键；配置时以数值原样出现

#### Scenario: 有界并发且保序

- **WHEN** 输入 6 行、`concurrency` 为 2、各行响应延迟不同
- **THEN** 在途请求数不超过 2，输出仍按行序回填且全部成功

#### Scenario: api_key 鉴权与 secret 引用

- **WHEN** 配置 `api_key: "${env:LLM_KEY}"`（解析后 `sk-x`）
- **THEN** 每个请求携带 `Authorization: Bearer sk-x`；未配置 api_key 时不携带鉴权头

#### Scenario: 空 batch 直通

- **WHEN** 输入 batch 为 0 行
- **THEN** process 返回 `ProcessResult::None`，不发起 HTTP 请求

### Requirement: LLM processor 的错误语义

未配置 `on_error`（或配置为 `fail`）时，以下情形 SHALL 返回指明行号与原因的 `Error::Process`（批次走 error_output 语义）：`field` 列缺失或非 Utf8；null 输入行；API 非 2xx（错误含状态码与截断响应体）；响应 `choices` 为空或 `content` 缺失。`llm` 实现 row-error 协议（`Processor::set_error_policy` + `__arkflow_row_error` 标记列）：配置 `on_error: dlq`/`drop` 时，逐行失败（null 输入行、API 非 2xx、响应 `choices` 为空或 `content` 缺失）SHALL 改为标记对应行（结果列为 null，其余行照常完成，不因首个失败行短路）并返回成功，由内核按标记列拆分路由；`field` 列缺失或非 Utf8 属于整批配置性失败，任何策略下 SHALL 返回 `Error::Process` 且不发起任何请求。构建期 SHALL 拒绝 `api_base`/`model`/`field` 为空与 `concurrency` 为 0 的配置。

#### Scenario: 非 2xx 透传

- **WHEN** LLM API 返回 429 且策略缺省（fail）
- **THEN** process 返回错误，信息包含 429 与响应体片段

#### Scenario: 响应缺 content

- **WHEN** 响应 `choices[0].message.content` 为 null 或 `choices` 为空
- **THEN** process 返回错误，不产出空串结果

#### Scenario: null 输入行

- **WHEN** `field` 列某行为 null
- **THEN** process 返回错误并指明行号

#### Scenario: 构建期校验

- **WHEN** 配置 `concurrency: 0` 或必填字段为空
- **THEN** builder 返回 `Error::Config`，不创建组件

#### Scenario: dlq 下逐行标记而不短路

- **WHEN** processor 配置 `on_error: dlq`，10 行中第 2 行与第 7 行请求失败
- **THEN** process 返回成功，输出 10 行中第 2、7 行的 `__arkflow_row_error` 为各自原因、结果列为 null，其余 8 行结果完整；processor 只被调用一次

#### Scenario: drop 下逐行标记

- **WHEN** processor 配置 `on_error: drop` 且 10 行中 1 行请求失败
- **THEN** 其余 9 行照常产出，失败行被内核丢弃并计入 `dlq_dropped`，`error_output` 不收到任何行

#### Scenario: field 列缺失在任何策略下整批失败

- **WHEN** processor 配置 `on_error: dlq` 且输入批次缺少 `field` 列
- **THEN** process 返回 `Error::Process`，不发起任何请求

### Requirement: 组件注册与文档体系一致性

组件 SHALL 以 `llm` 注册 builder 与 metadata schema（`components list/show/schema` 可见），SHALL 有带 `components:` front matter 的文档页、双 README 组件清单条目、注册进 example-manifest 的示例 YAML；生成的 inventory SHALL 与注册一致。

#### Scenario: registry 一致性

- **WHEN** 运行 workspace 测试（registry_consistency、docs_inventory_snapshot）与 `pnpm docs:check`
- **THEN** 全部通过，生成文件无需手工编辑

### Requirement: llm 结构化输出校验与纠正重试

`llm` processor SHALL 接受两个新增可选配置：`output_schema`（JSON Schema 对象）与 `validation_retries`（整数 0..=5，缺省 0）。配置 `output_schema` 时，每行最终响应文本 SHALL 按标准 JSON 解析（不允许 Markdown 代码围栏或前后缀）并通过该 schema 校验；`stream=true` 时 SHALL 先聚合完整文本再校验。校验通过时 `target_field` 为该原始响应文本。构建期 SHALL 拒绝非法 `output_schema`（无法编译，错误指明字段路径）与 `validation_retries > 0` 但未配置 `output_schema` 的配置。

校验失败且仍有剩余重试次数时，处理器 SHALL 对该行发起纠正请求：消息为原 messages + `assistant`（上一轮响应原文）+ `user`（含最多 3 条校验错误的 JSON 路径/类别摘要，截断至 500 字符，要求仅返回符合 schema 的 JSON）。每次纠正请求 SHALL 作为一次新的逻辑调用计入并发、限流、Token 预算与熔断（其瞬时 HTTP 错误由 `retry_count` 兜底）。耗尽 `1 + validation_retries` 次仍失败时 SHALL 按行级错误处理：`on_error: dlq|drop|error_column` 下标记该行（其余行不受影响，由内核路由/丢弃/标注），未配置策略或 `fail` 时整批返回 `Error::Process`。`response_format` 透传行为 SHALL 保持不变。

#### Scenario: 首次响应通过校验

- **WHEN** `output_schema` 要求 `{category: string}` 且响应为 `{"category":"billing"}`
- **THEN** 该行直接成功，`target_field` 为原始 JSON 文本，不发起纠正请求

#### Scenario: 坏 JSON 触发纠正并第二次通过

- **WHEN** `validation_retries: 1`，首次响应为非 JSON 文本，mock 服务第二次返回合法 JSON
- **THEN** 处理器追加 assistant 原响应与 user 纠正指令后再请求一次，该行最终成功

#### Scenario: 违反 schema 的字段被纠正

- **WHEN** 首次响应是合法 JSON 但缺少必填字段，第二次返回完整对象
- **THEN** 校验错误摘要进入纠正消息（含路径），第二次通过

#### Scenario: 重试耗尽进入 DLQ

- **WHEN** `validation_retries: 1` 且两次响应均不合法，`on_error: dlq`
- **THEN** 该行被标记行级错误并路由到 DLQ，其余行正常完成并输出

#### Scenario: 无 on_error 时整批失败

- **WHEN** 校验重试耗尽且未配置 `on_error`
- **THEN** 返回 `Error::Process`（含尝试次数与最后校验错误），不产出半成品 batch

#### Scenario: 配置校验

- **WHEN** 配置非法 `output_schema`，或 `validation_retries: 1` 而无 `output_schema`
- **THEN** 构建期返回配置错误，指明字段

#### Scenario: 流式响应同样校验

- **WHEN** `stream: true` 且聚合后的完整文本不满足 schema、`validation_retries: 1`
- **THEN** 先聚合再校验，失败后发起纠正请求并按其结果判定

#### Scenario: response_format 透传不变

- **WHEN** 同时配置 `response_format` 与 `output_schema`
- **THEN** 请求体中的 `response_format` 与配置值逐字节一致，`output_schema` 不自动注入请求体

