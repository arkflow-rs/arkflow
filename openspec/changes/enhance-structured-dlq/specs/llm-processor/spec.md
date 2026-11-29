## MODIFIED Requirements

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
