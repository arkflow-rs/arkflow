## ADDED Requirements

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
