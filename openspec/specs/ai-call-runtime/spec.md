# ai-call-runtime Specification

## Purpose
TBD - created by archiving change ai-native-pipeline-primitives. Update Purpose after archive.
## Requirements
### Requirement: AI 调用治理配置与缺省兼容

`llm` 与 `embedding` 处理器 SHALL 接受两个可选配置子对象（缺省不存在时行为与既有版本完全一致）：

- `rate_limit`：`requests_per_minute`（>0 的整数，可选）、`tokens_per_minute`（>0 的整数，可选，仅 `llm`/`embedding` 等模型调用处理器）、`max_wait_ms`（0..=300000，缺省 30000；0 表示不足即失败）。
- `circuit_breaker`：`failure_threshold`（1..=100，缺省 5）、`cooldown_ms`（1000..=3600000，缺省 30000）、`half_open_max_calls`（1..=10，缺省 1）。

构建期 SHALL 拒绝非法域与非正数；未配置两个子对象时 SHALL NOT 创建限流器或熔断器、SHALL NOT 改变请求体、并发、重试与错误语义。

#### Scenario: 缺省配置行为不变

- **WHEN** 未配置 `rate_limit` 与 `circuit_breaker` 运行既有 `llm`/`embedding` 测试
- **THEN** 请求体、并发、重试与错误语义与既有版本逐项一致

#### Scenario: 非法域构建期拒绝

- **WHEN** 配置 `requests_per_minute: 0`、`max_wait_ms: 400000` 或 `failure_threshold: 0`
- **THEN** 构建返回配置错误并指明字段

### Requirement: 请求速率限流与等待上界

每次向供应商发起的 HTTP 尝试（含 `retry_count` 重试）在发送前 SHALL 获取 1 个请求令牌：`requests_per_minute` 令牌桶容量等于该值，以 `requests_per_minute / 60` 每秒连续补充。令牌不足时 SHALL 异步等待，直到获得令牌或达到 `max_wait_ms`；等待可被取消/放弃且不发送请求。等待超过上界 SHALL 以 `Error::Process` 失败（消息注明等待时长与配置），并按既有 `on_error` 语义处理：`llm` 行级错误协议下标记该行（`dlq`/`drop`/`error_column`），无策略时整批失败；`embedding` 批次失败走既有错误输出/DLQ 语义。限流等待超时 SHALL NOT 触发 `retry_count` 重试。

#### Scenario: 速率限制下按配额放行

- **WHEN** 配置 `requests_per_minute: 60` 且连续发起 10 个请求
- **THEN** 令牌桶允许初始突发（容量 60）全部立即发送，不产生等待

#### Scenario: 超额等待并最终获得令牌

- **WHEN** 桶已耗尽且 `max_wait_ms` 足够
- **THEN** 请求等待到令牌补充后发送成功，等待时长计入限流等待指标

#### Scenario: 等待超时失败并隔离

- **WHEN** 桶已耗尽且等待超过 `max_wait_ms`，`llm` 配置 `on_error: dlq`
- **THEN** 该行被标记行级错误并路由到 DLQ，其余行不受影响；不触发 `retry_count` 重试

### Requirement: Token 预算与用量结算

配置 `tokens_per_minute` 时，处理器 SHALL 维护容量等于该值、初始为满、以 `tokens_per_minute / 60` 每秒补充的 Token 桶。每次成功响应后 SHALL 按响应 `usage.total_tokens` 扣减（`llm` 另提取 `prompt_tokens`/`completion_tokens`）；响应缺失 `usage` 时 SHALL 按估算扣减：输入 `ceil(输入字符数/4)` + 输出 `ceil(输出字符数/4)`。余额可为负；下一次请求发送前若余额小于 0，SHALL 等待至余额 ≥ 0 或 `max_wait_ms` 超时（超时按限流失败处理）。并发在途请求允许造成有限超支（≤ `concurrency × 单次最大用量`），此近似语义 SHALL 在文档明示。

#### Scenario: 用量结算后等待

- **WHEN** `tokens_per_minute` 较小且首次响应 `usage.total_tokens` 超过桶余量
- **THEN** 余额转负，下一次请求等待至余额恢复非负后再发送

#### Scenario: 缺失 usage 时估算

- **WHEN** 响应不含 `usage` 字段
- **THEN** 按 `ceil(chars/4)` 估算扣减输入/输出 Token，指标中 `ai_tokens_in_total`/`ai_tokens_out_total` 反映估算值

#### Scenario: `embedding` 的 Token 结算

- **WHEN** `embedding` 配置 `tokens_per_minute` 且响应含 `usage.total_tokens`
- **THEN** 按该值扣减并在 `ai_tokens_in_total` 记录输入 Token

### Requirement: 熔断器与降级语义

配置 `circuit_breaker` 时，处理器实例 SHALL 维护每处理器独立的熔断器（closed → open → half-open）：一个逻辑请求在其 `retry_count` 重试预算耗尽后仍失败且失败类别为瞬态（429/5xx/传输错误/超时）SHALL 计为一次连续失败；4xx 与数据/解析/校验类失败 SHALL NOT 计入。连续失败达到 `failure_threshold` 时 SHALL 进入 open（`cooldown_ms`），open 期间新请求 SHALL 立即失败且不发起 HTTP、不等待限流；`cooldown_ms` 到期后进入 half-open，允许至多 `half_open_max_calls` 个探测请求，全部成功则 closed 并清零计数，任一失败则重新 open 并重新计时。熔断拒绝 SHALL 以 `Error::Process` 失败并按既有 `on_error` 语义降级（`llm` 行级路由到 DLQ/丢弃/错误列；`embedding` 批次错误）。

#### Scenario: 连续失败打开熔断

- **WHEN** `failure_threshold: 2` 且连续 2 个逻辑请求在重试耗尽后返回 503
- **THEN** 熔断器 open，后续请求立即返回熔断错误且不发起 HTTP

#### Scenario: 4xx 不触发熔断

- **WHEN** 连续多个请求返回 400
- **THEN** 熔断器保持 closed

#### Scenario: 半开探测成功恢复

- **WHEN** 冷却到期后探测请求成功
- **THEN** 熔断器 closed，连续失败计数清零

#### Scenario: 半开探测失败重新打开

- **WHEN** 冷却到期后探测请求再次失败
- **THEN** 熔断器立即重新 open 并重新计时

#### Scenario: 熔断降级到 DLQ

- **WHEN** 熔断 open 期间 `llm` 处理一批行且 `on_error: dlq`
- **THEN** 受影响行被标记行级错误并路由到 DLQ，不发起 HTTP，不触发 `retry_count` 重试

