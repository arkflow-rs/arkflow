## ADDED Requirements

### Requirement: embedding 并发、dimensions 与用量提取

`embedding` processor SHALL 接受两个新增可选配置：

- `concurrency`（整数，1..=64，缺省 1）：`batch_size` 分块的最大在途请求数。缺省 1 时 SHALL 保持既有逐批串行行为；>1 时 SHALL 并发请求分块并按分块下标回填结果、保持输出行序与行数不变；
- `dimensions`（正整数，可选）：仅当配置时写入 `/embeddings` 请求体 `dimensions` 字段（供可截断嵌入模型使用）；未配置时请求体 SHALL NOT 出现该键。

`embedding` SHALL 在响应含 `usage` 时提取 `usage.prompt_tokens`/`usage.total_tokens` 用于 AI 调用指标与 `tokens_per_minute` 预算结算；缺失时按估算口径处理（见 `ai-call-runtime`）。构建期 SHALL 拒绝 `concurrency: 0`、超出域、`dimensions: 0` 或负数。

#### Scenario: 并发分块保序

- **WHEN** 5 行输入、`batch_size: 2`、`concurrency: 2`，各请求延迟不同
- **THEN** 最大在途请求数 ≤ 2，输出 5 行向量与输入行序一一对应

#### Scenario: 缺省串行不变

- **WHEN** 未配置 `concurrency`
- **THEN** 分块按顺序逐批请求（与既有行为一致），同时在途请求数为 1

#### Scenario: dimensions 仅配置时出现

- **WHEN** 配置 `dimensions: 256`
- **THEN** 请求体含 `"dimensions": 256`；未配置时请求体不含该键

#### Scenario: 用量提取

- **WHEN** 响应含 `usage: {prompt_tokens: 12, total_tokens: 12}`
- **THEN** 指标记录输入 Token 12，预算桶扣减 12

#### Scenario: 非法并发配置拒绝

- **WHEN** 配置 `concurrency: 0` 或 `concurrency: 65` 或 `dimensions: 0`
- **THEN** 构建期返回配置错误
