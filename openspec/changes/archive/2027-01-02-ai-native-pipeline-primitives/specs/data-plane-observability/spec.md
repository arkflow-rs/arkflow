## ADDED Requirements

### Requirement: AI 调用 Token 与延迟指标导出

`ChainMetrics`/`ChainMetricsSnapshot` SHALL 新增 AI 调用计数（全部 `serde(default)` 以兼容旧控制面载荷）：`ai_requests_total`（逻辑调用数）、`ai_retries_total`（瞬时错误重试尝试数）、`ai_errors_total`（逻辑调用最终失败数）、`ai_tokens_in_total`/`ai_tokens_out_total`（输入/输出 Token，`usage` 优先、缺失按估算）、`ai_latency_us_total`（逻辑调用端到端耗时总和，μs）、`ai_rate_limit_wait_us_total`（限流等待总时长，μs）、`ai_rate_limit_timeouts_total`（等待超时次数）、`ai_circuit_open_total`（熔断进入 open 次数）、`ai_circuit_rejected_total`（熔断拒绝请求数）、`ai_validation_failures_total`（结构化输出校验失败次数）。`llm` 与 `embedding` 处理器 SHALL 在每次逻辑调用（含 `llm` 结构化输出纠正调用）时更新这些计数。

Prometheus 导出 SHALL 在 `kernel_job_families` 中增加对应 Job 链系列 `arkflow_job_chain_ai_requests_total`、`arkflow_job_chain_ai_retries_total`、`arkflow_job_chain_ai_errors_total`、`arkflow_job_chain_ai_tokens_in_total`、`arkflow_job_chain_ai_tokens_out_total`、`arkflow_job_chain_ai_latency_us_total`、`arkflow_job_chain_ai_rate_limit_wait_us_total`、`arkflow_job_chain_ai_rate_limit_timeouts_total`、`arkflow_job_chain_ai_circuit_open_total`、`arkflow_job_chain_ai_circuit_rejected_total`、`arkflow_job_chain_ai_validation_failures_total`，标签 SHALL 仍仅为 `job` 与 `chain`（不加入模型名/端点等高基数标签）。`StreamMetricsSnapshot` SHALL 增加 Stream 级聚合 AI 计数（对其 `kernel_chains` 求和），`stream_families` SHALL 导出 `arkflow_stream_ai_requests_total`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_tokens_out_total`、`arkflow_stream_ai_errors_total`、`arkflow_stream_ai_mean_latency_us`（`ai_latency_us_total / ai_requests_total`，0 请求时为 0）、`arkflow_stream_ai_rate_limit_wait_us_total` 与 `arkflow_stream_ai_circuit_rejected_total`。未使用 AI 处理器的 Job/Stream SHALL 导出零值或保持既有系列集合结构不变。

#### Scenario: Job 链导出 AI 指标

- **WHEN** 一个 Job 的 `llm` 链完成 3 次逻辑调用（含 1 次重试与 1 次校验失败）后抓取 `/metrics`
- **THEN** 导出 `arkflow_job_chain_ai_requests_total{job=...,chain=...}`、`_ai_retries_total`、`_ai_tokens_in_total`、`_ai_latency_us_total` 等系列且数值与调用计数一致；标签仅含 job 与 chain

#### Scenario: Stream 聚合指标

- **WHEN** 一个 Stream 运行 `embedding` 处理器并完成调用后抓取 `/metrics`
- **THEN** 导出 `arkflow_stream_ai_requests_total{stream_id=...}`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_mean_latency_us` 等系列

#### Scenario: 旧载荷兼容

- **WHEN** 反序列化不含 `ai_*` 字段的旧 `ChainMetricsSnapshot`/`StreamMetricsSnapshot`
- **THEN** 反序列化成功且新字段为零值，旧系列导出不变

#### Scenario: 零请求均值安全

- **WHEN** 已配置 AI 处理器但尚未完成任何调用（`ai_requests_total=0`）
- **THEN** 平均延迟导出为 0，不发生除零或 panic
