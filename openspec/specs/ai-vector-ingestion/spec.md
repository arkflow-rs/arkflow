# Capability: AI Vector Ingestion

## Purpose

Define the configuration, batching semantics, Arrow vector column typing, error semantics, and authentication of the AI vector-ingestion components: the `embedding` processor (OpenAI-compatible embeddings API) and the `qdrant` output (REST upsert), which together form the minimal streaming RAG / semantic-search ingestion pipeline. (Purpose derived from the `add-ai-vector-ingestion` change; refine as the capability evolves.)
## Requirements
### Requirement: embedding processor 的配置与请求语义

`embedding` processor SHALL 接受配置 `api_base`（必填）、`model`（必填）、`api_key`（可选，支持 secret 引用）、`field`（必填，输入文本列名）、`target_field`（可选，默认 `embedding`）、`batch_size`（可选，默认 32）、`timeout_ms`（可选，默认 30000）与 `headers`（可选 map）。processor SHALL 把输入 batch 的 `field` 列按 `batch_size` 分块，逐块调用 `POST {api_base}/embeddings`（body `{"model": model, "input": [texts]}`），并对每行把响应中的向量追加为 `target_field` 列，类型 `FixedSizeList(Float32, dim)`。

#### Scenario: 批量向量化追加列

- **WHEN** 输入 batch 含 3 行 `text` 列（`a`、`b`、`c`），embedding API 对 `input: ["a","b","c"]` 返回 3 个 4 维向量
- **THEN** 输出 batch 在原列之外含 `embedding` 列，类型 `FixedSizeList(Float32, 4)`，第 i 行向量与 `data[i].embedding` 相等

#### Scenario: batch_size 分块顺序调用

- **WHEN** 输入 batch 含 5 行且 `batch_size` 为 2
- **THEN** processor 发出 3 次请求（行数 2、2、1），顺序与行序一致，全部成功后输出 5 行

#### Scenario: api_key 走 Bearer 头且支持 secret 引用

- **WHEN** 配置 `api_key: "${env:EMBED_KEY}"` 且环境变量值为 `sk-test`
- **THEN** 每个请求携带 `Authorization: Bearer sk-test`

#### Scenario: 非 Utf8 输入列报错

- **WHEN** `field` 指向的列不是字符串类型
- **THEN** process 返回 `Error::Process`，错误指明列名与实际类型

#### Scenario: API 错误透传

- **WHEN** embedding API 返回非 2xx（如 401）
- **THEN** process 返回错误，错误信息包含状态码与响应体片段，batch 走 error_output 语义

#### Scenario: 维度不一致报错

- **WHEN** 同一响应内向量长度不同
- **THEN** process 返回 `Error::Process`，不产出半成品 batch

#### Scenario: 空 batch 直通

- **WHEN** 输入 batch 为 0 行
- **THEN** process 返回 `ProcessResult::None`，不发起 HTTP 请求

### Requirement: qdrant output 的配置与写入语义

`qdrant` output SHALL 接受配置 `url`（必填）、`collection`（必填）、`vector_field`（可选，默认 `embedding`）、`id_field`（可选）、`payload_fields`（可选列表，缺省为除向量/ID 列外的全部列）、`api_key`（可选）、`timeout_ms`（可选，默认 30000）、`retry_count`（可选，默认 3）与 `headers`。output SHALL 以 `PUT /collections/{collection}/points?wait=true` 批量 upsert：每行一个 point，`vector` 取 `vector_field` 列（`FixedSizeList(Float32)` 或 `List(Float32)`），`id` 取 `id_field` 列（配置了就必须存在且为非负 integer 或 utf8；省略时由 output 按行内容生成确定性 UUID，参见确定性 ID 契约），`payload` 由 payload 列按行构成 JSON 对象。

#### Scenario: 批量 upsert 携带向量与 payload

- **WHEN** 输入 batch 含 2 行（`embedding` 向量列、`text` 字符串列），配置仅 `url`/`collection`
- **THEN** 一次 PUT 请求体含 2 个 points，每个 point 的 `vector` 为对应向量、`payload` 为 `{"text": ...}`，且每个 point 携带按行内容生成的确定性 UUID

#### Scenario: id_field 指定列

- **WHEN** 配置 `id_field: doc_id` 且列存在
- **THEN** 每个 point 的 `id` 取该列对应行值（非负 integer 原样，utf8 作为字符串 id）

#### Scenario: id_field 缺失报错

- **WHEN** 配置 `id_field: doc_id` 但 batch 无该列
- **THEN** write 返回错误，指明缺失列名

#### Scenario: 鉴权头

- **WHEN** 配置 `api_key`（含 secret 引用解析后的值）
- **THEN** 请求携带 `Authorization: Bearer <值>`；未配置则不携带

#### Scenario: 5xx 重试与 4xx 不重试

- **WHEN** Qdrant 先后返回 500 与 400
- **THEN** 500 按 `retry_count` 重试后仍失败才返回错误；400 立即返回错误不重试

### Requirement: 组件注册与文档体系一致性

两个组件 SHALL 以 `embedding` / `qdrant` 注册 builder 与 metadata schema（`components list/show/schema` 可见），SHALL 各有带 `components:` front matter 的文档页、双 README 组件清单条目、注册进 example-manifest 的示例 YAML；生成的 inventory SHALL 与注册一致。

#### Scenario: registry 一致性

- **WHEN** 运行 workspace 测试（registry_consistency、docs_inventory_snapshot）与 `pnpm docs:check`
- **THEN** 全部通过，无需手工编辑生成文件（用 `ARKFLOW_REGENERATE_DOCS=1` 再生成）

### Requirement: llm 流式补全（SSE）

`stream=true` 时 llm processor SHALL 在请求体携带 `"stream": true`，并将响应按 OpenAI 兼容 SSE 帧解析：`data: {json}` 增量的 `choices[0].delta.content` SHALL 按到达顺序拼接为该行最终文本，`data: [DONE]` SHALL 终止；缺失 `[DONE]` 时 SHALL 以响应结束为终止。输出列语义与非流式一致（每行一个完整补全）。非法 SSE 数据 SHALL 以 Error::Process 失败。

#### Scenario: 增量聚合为整行文本

- **WHEN** mock API 以三个 content 增量与 `[DONE]` 回应 stream 请求
- **THEN** 输出行的 response 列为全部增量拼接的完整文本，请求体含 `"stream":true`

### Requirement: llm tool use（function calling）

`tools` 配置 SHALL 原样透传到请求体。配置 `tool_calls_column` 时，processor SHALL 追加该列：非流式响应取 `choices[0].message.tool_calls`，流式响应 SHALL 按 tool call index 合并分片（id/name 取首个非空值，arguments 按序拼接）后序列化为 JSON 数组文本；无 tool_calls 时该列 SHALL 为空字符串。未配置 `tool_calls_column` 时 SHALL 不追加列（向后兼容）。

#### Scenario: 非流式 tool_calls 落列

- **WHEN** 配置 tools 与 tool_calls_column 且响应 message 含 tool_calls
- **THEN** 该列为 tool_calls 的 JSON 文本且请求体透传 tools

#### Scenario: 流式 tool_call 分片按 index 合并

- **WHEN** 流式响应以两个 arguments 分片（同一 index）传递 tool call
- **THEN** tool_calls 列为合并后参数完整 JSON 的数组文本

### Requirement: embedding 输出列构建 SHALL 对向量维度不一致显式失败
`embedding` processor 在把向量集合构建为 `FixedSizeList` 列前 SHALL 校验全部向量维度一致（以首向量为准），不一致时 SHALL 返回指名两个维度值的显式错误，MUST NOT panic、MUST NOT 静默错位写列。该校验 SHALL 覆盖跨 API 响应拼接的向量来源，而不限于单响应内部。

#### Scenario: 跨响应维度不一致报错不 panic
- **WHEN** 向量集合中存在维度与首向量不同的向量（如 128 与 64）
- **THEN** 处理器返回显式错误且错误信息同时包含两个维度值，进程不 panic

#### Scenario: 一致向量集行为不变
- **WHEN** 向量集合全部维度一致
- **THEN** 列构建行为与既有版本一致

### Requirement: AI 处理器的 HTTP 请求 SHALL 经共享骨架并支持有界重试

`embedding`、`llm`、`vector_search`、`milvus_search` 处理器的 HTTP 客户端构建、请求体截断、URL 基址拼接与 bearer 头应用 SHALL 使用共享工具模块（不再持有逐字符本地副本）；对暂态 HTTP 失败（429/5xx/传输错误）SHALL 按 `retry_count`（可选，默认 3，0=关闭）经共享重试实现执行有界指数退避；4xx 与数据类确定性错误（维度不一致、非 Utf8 列）MUST 保持立即失败。

#### Scenario: 处理器不再持有重复工具副本
- **WHEN** 检查四个 AI 处理器源码中的 `truncate_body`/HTTP client 构建/`headers` 应用
- **THEN** 均引用共享工具模块，无逐字符本地副本

#### Scenario: 处理器 429 重试
- **WHEN** 任一 AI 处理器收到 429 响应且默认配置
- **THEN** 按共享退避重试至多 3 次，耗尽后按既有错误透传语义失败

### Requirement: qdrant output 的批量写入与确定性 ID 语义

`qdrant` output SHALL 覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` SHALL 委托至 `write_batch`）。在发起任何 HTTP 请求前，`write_batch` SHALL 对全部非空输入消息完成向量、ID 与 payload 提取校验；任一消息校验失败 SHALL 立即返回 `Error::Process` 且 MUST NOT 发起任何 HTTP 请求。全部输入均为 0 行时 SHALL 直接成功返回且不发起请求。

校验通过后，`write_batch` SHALL 按输入消息与行序将所有点合并，按每请求至多 1,000 点切片顺序发送 `PUT /collections/{collection}/points?wait=true`：总点数不超过 1,000 时 SHALL 合并为单次 HTTP 请求；超过 1,000 且任一切片在重试耗尽后失败时，SHALL 立即中止且 MUST NOT 继续发送后续切片。若失败发生在第 2 个或更晚的切片，返回的错误 SHALL 保持原 `Error` 变体分类（`Error::Connection` 或 `Error::Process`）并在错误信息中明确标明已有前序切片/点数可能对远端可见，重放该批可通过幂等 upsert 收敛。

单次 HTTP 请求在 Qdrant 跨分片时仍可能部分生效（如 `InconsistentShardFailure`）：Qdrant 不提供跨分片回滚，单请求的结果可能只落了一部分分片。批量重放的收敛依赖确定性点 ID（或显式 `id_field`）与幂等 upsert。

当未配置 `id_field` 时，`qdrant` output MUST NOT 使用随机 UUID；SHALL 按固定域前缀（`arkflow:qdrant:point-id:v1\0`）、规范化向量字节（`-0.0` 归零后按小端序编码）与递归键序规范化的 payload JSON 计算 SHA-256，并将前 16 字节按 RFC 4122 v5/variant 置位格式化为稳定 UUID 字符串。相同行内容跨重试、重启与重放 SHALL 产出完全一致的点 ID。文档 SHALL 声明：未配置 `id_field` 时两行完全相同的向量与 payload 会映射到同一 ID，若需保留完全相同内容的独立点必须显式配置 `id_field`。

#### Scenario: 多条小消息合并为单次 PUT 请求

- **WHEN** `write_batch` 收到 3 条各含 100 行的 `MessageBatchRef`（总计 300 点 ≤ 1,000）
- **THEN** output 仅发起 1 次 `PUT /collections/{collection}/points?wait=true` 请求，请求体按原序包含全部 300 个 points（单请求跨分片仍可能部分生效，不构成全有或全无保证）

#### Scenario: 后置消息校验失败零请求快败

- **WHEN** `write_batch` 收到 2 条消息，第 1 条合法、第 2 条含 null 向量
- **THEN** `write_batch` 返回 `Error::Process`，且向 Qdrant 发起的 HTTP 请求数为 0

#### Scenario: 多切片中途失败立即中止并报告部分批边界

- **WHEN** `write_batch` 收到总计 2,500 行（3 个切片：1,000 / 1,000 / 500），第 1 个切片返回 200，第 2 个切片在重试耗尽后失败
- **THEN** output 立即返回错误、不发送第 3 个切片，且错误消息包含前序已提交点数与幂等重放提示

#### Scenario: 省略 id_field 时同批重放生成一致确定性 ID

- **WHEN** 配置省略 `id_field`，对同一批数据（或列顺序不同但键值相同的等价 payload）连续执行两次 `write_batch`
- **THEN** 两次请求中对应每行的 point `id` 完全一致且为合法 RFC 4122 UUID v5 字符串，重放不会在 Qdrant 中制造重复点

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

