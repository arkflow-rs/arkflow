# 设计：ai-native-pipeline-primitives

## Context

现有 AI/向量积木（`openspec/specs/llm-processor`、`ai-vector-ingestion`、`vector-search`、`lookup-processor`）：

- `llm`：OpenAI 兼容 `/chat/completions`，逐行请求、有界有序并发（`concurrency`，默认 4）、共享 `retry_count`（默认 3）、`stream`（SSE 聚合）、`tools`/`tool_calls_column`、`response_format` 透传；行级错误协议（`__arkflow_row_error`）接入结构化 DLQ（`on_error: fail|dlq|drop|error_column`）。
- `embedding`：OpenAI 兼容 `/embeddings`，按 `batch_size`（默认 32）顺序分批请求（`embedding.rs:140-147`），`retry_count`；输出 `FixedSizeList(Float32, dim)` 向量列。
- `vector_search` / `milvus_search` / `pgvector_search`：检索处理器，均有 `concurrency` + `retry_count`；向量输出 `qdrant`/`milvus`/`pgvector` 支持 `write_batch` 批量原子性（0.7）。
- `lookup`：维表 HTTP enrichment（TTL/LRU 缓存、批内去重、有界并发）。
- 共享 HTTP/重试骨架：`crates/arkflow-plugin/src/http_util.rs`、`retry.rs`；`rate_limiter.rs` 的 `SimpleRateLimiter` 无生产调用点。
- 指标：`ChainMetrics`（`crates/arkflow-core/src/executor/metrics.rs:12-41`）→ `ChainMetricsSnapshot` → Job 链 Prometheus 系列 `arkflow_job_chain_*`（`crates/arkflow-server/src/metrics.rs:130-147`）；Stream 通过 `StreamMetricsSnapshot.kernel_chains` 暴露链快照，`stream_families` 导出 Stream 级聚合系列。
- 结构化 DLQ：`on_error` 策略 + 行级错误协议（`Processor::set_error_policy`，由 `stream_adapter.rs` 在构建后注入，见 `crates/arkflow-core/src/executor/stream_adapter.rs:741-751`）。

## Goals / Non-Goals

**Goals:**

- 一条零外依赖的分块原语，让「文档 → 分块 → embedding → 向量库」不必先离线切分或写 Python。
- 一套 `llm`/`embedding` 共用的调用治理层：请求速率、Token 预算、熔断、等待上界、统一用量提取；缺省配置行为不变。
- `llm` 结构化输出的确定性校验 + 有限纠正重试 + 行级 DLQ 隔离闭环。
- Token/延迟/限流/熔断指标可从 Prometheus 与 Stream 快照读取，标签保持低基数。
- 3 条可离线校验的参考配方，文档 EN + zh-Hans 对等。

**Non-Goals:**

- 不内置模型或供应商适配器；不新增顶层 `ai.providers` 配置（D1）。
- 不改造检索处理器（`vector_search`/`milvus_search`/`pgvector_search`）的治理与契约。
- 不做跨流/跨进程共享配额；不做 exact tokenizer；不做跨批会话窗口切分；不做 rerank；不自动注入 `response_format`。

## Decisions

### D1：统一模型调用抽象 = 共享运行时模块 + 统一配置块，不新增顶层 provider 注册段

新增 `crates/arkflow-plugin/src/ai_runtime/`（内部模块，非注册组件）：

- `RateLimiter`：请求速率令牌桶（`requests_per_minute`，容量=每分钟配额，连续补充）与 Token 预算桶（`tokens_per_minute`，容量=每分钟配额）；`acquire()` 在不足时异步等待至 `max_wait_ms` 上界，等待可被取消/放弃（drop 不扣费）。
- `CircuitBreaker`：closed → open → half-open 状态机（`failure_threshold`、`cooldown_ms`、`half_open_max_calls`）。
- `Usage`：从响应 JSON 提取 `usage.prompt_tokens`/`usage.completion_tokens`/`usage.total_tokens`；缺失时按 `ceil(chars/4)` 估算输入/输出 Token。
- `AiCallContext`：每次逻辑调用记录延迟、重试次数、限流等待、熔断事件、校验失败到共享 `Arc<AiMetricsSink>`（实现为对 `ChainMetrics` 的薄包装，字段见 D5）。

`llm` 与 `embedding` 的配置新增同一对可选子对象（`#[serde(default)]`，schema 同步进组件 metadata）：

```yaml
rate_limit:
  requests_per_minute: 600      # 可选；缺省不限
  tokens_per_minute: 200000     # 可选；缺省不限（仅 llm/embedding 支持）
  max_wait_ms: 30000            # 可选，0..=300000，缺省 30000；0=不足即失败
circuit_breaker:
  failure_threshold: 5          # 可选，1..=100，缺省 5
  cooldown_ms: 30000            # 可选，1000..=3600000，缺省 30000
  half_open_max_calls: 1        # 可选，1..=10，缺省 1
```

- *Why 不做顶层 `ai.providers` 注册表*：会把根配置 schema（`EngineConfig` + 生成的 `docs/static/config-schema.json`）变成跨流共享资源的生命周期问题（配置热重载/多流/多 Job 注入路径），且各处理器仍要保留现有平铺字段以兼容；首期用共享运行时 + 统一配置块即可获得一致语义，待供应商多样性与多流共享配额成为真实需求再评估。
- *Alternative rejected*：新建 `model` 注册组件/`ai_providers` 顶层段；在 `Resource` 中注入全局注册表。
- *向后兼容*：两个子对象缺省时，参数校验、请求体、错误语义与现状完全一致（新增代码路径只记录零值指标）。

### D2：`text_chunk` 处理器

组件名 `text_chunk`，归入 `ai-vector` 特性族（默认构建注册；`engine-minimal` 不含），注册 builder + `ComponentMetadata` schema + 文档/示例门禁。

配置（全部 `#[serde(deny_unknown_fields)]` 风格与既有处理器一致）：

| 字段 | 类型 | 必填 | 缺省 | 说明 |
| --- | --- | --- | --- | --- |
| `field` | string | 是 | — | 输入 Utf8 列名 |
| `chunk_field` | string | 否 | `chunk` | 输出分块文本列名 |
| `index_field` | string | 否 | `chunk_index` | 输出块序号（UInt32，0 起） |
| `count_field` | string | 否 | `chunk_count` | 输出该行总块数（UInt32） |
| `chunk_size` | integer | 否 | 1000 | 每块最大字符数（Unicode 标量值），域 1..=100000 |
| `chunk_overlap` | integer | 否 | 100 | 相邻块重叠字符数，域 0..`chunk_size` |
| `strategy` | string | 否 | `recursive` | `fixed` 或 `recursive` |
| `separators` | string[] | 否 | `["\n\n", "\n", "。", ". ", " "]` | `recursive` 的分隔符优先级（仅对 `recursive` 生效） |
| `trim` | boolean | 否 | `true` | 块首尾裁剪空白并丢弃裁剪后为空的块 |
| `max_chunks_per_row` | integer | 否 | 1024 | 单行最多产出块数，域 1..=100000 |

语义：

- **行展开**：每一行输入产出 `chunk_count` 行输出（按输入行序、块序）；所有输入列（含 `__meta_*`）原样复制到每个块行；追加 `chunk`（Utf8）、`chunk_index`、`chunk_count`。块总数为 0 的行（空串/纯空白且 `trim=true`）不产出任何行（等价过滤）。
- **`fixed`**：按字符窗口等长切分，`chunk_overlap` 使下一块起点回退 `chunk_overlap` 字符；保证每步前进至少 1 字符；每块 ≤ `chunk_size`。
- **`recursive`**：按 `separators` 顺序递归切分——在当前层级用该分隔符切为片段（保留分隔符在前片段尾），贪心合并相邻片段直至再加入会超过 `chunk_size`；单个片段仍超 `chunk_size` 时递归下一级分隔符；分隔符耗尽后按字符窗口硬切；最后应用 `chunk_overlap`（从上一块末尾回退至多 `chunk_overlap` 字符作为下一块前缀，保持每块 ≤ `chunk_size` 且严格前进）。
- **行级错误**：输入为 null 的行、或分块数超过 `max_chunks_per_row` 的行，SHALL 走既有行级错误协议（`__arkflow_row_error` 标记 + 错误原因）：
  - `on_error: dlq|drop|error_column`：该行不产出块，按策略路由/丢弃/标注，其余行继续；
  - 未配置政策或 `fail`：返回 `Error::Process`（含行号与原因），整批失败（与 `llm` 的 null 行行为同构）。
  `field` 列缺失或非 Utf8/无法读取属于整批配置性失败，任何策略下返回 `Error::Process` 且不产出。
- **无状态与背压**：纯批内转换，返回 `ProcessResult::Single`（新批），沿用输入的 ack 结算；不缓存跨批状态，不改变 checkpoint/WAL 语义。输出行数上限 = 输入行数 × `max_chunks_per_row`（受单行上界约束）。
- **组件门禁**：`docs/docs/components/2-processors/text_chunk.md`（`components: [text_chunk]` front matter）+ zh-Hans 对应页、双 README 组件清单、example-manifest 示例 YAML、生成物由 `ARKFLOW_REGENERATE_DOCS=1` 再生成（与 `llm` 的「组件注册与文档体系一致性」要求同构）。

### D3：限流、Token 预算与熔断的精确语义

- **作用域**：每个处理器实例（即每条流/Job 的一个链）各自持有 `RateLimiter` 与 `CircuitBreaker`；不同流、不同链不共享配额。这是 v1 的明确边界（见 Non-goals）。
- **请求速率**：每次向供应商发起的 HTTP 尝试（含 `retry_count` 重试）在发送前 SHALL 获取 1 个请求令牌；桶容量 = `requests_per_minute`，以 `requests_per_minute / 60` 每秒连续补充（上限容量）。获取不到时等待到 `max_wait_ms`；等待期间收到取消/任务中止则放弃且不发送请求。
- **Token 预算**（`llm`、`embedding`）：桶容量 = `tokens_per_minute`，初始满，以 `tokens_per_minute / 60` 每秒补充。响应成功后按 `usage.total_tokens`（缺失时按估算：输入 `ceil(prompt_chars/4)` + 输出 `ceil(completion_chars/4)`）从桶中扣减；余额可为负。下一次请求发送前若余额 < 0，SHALL 等待至余额 ≥ 0（或 `max_wait_ms` 超时）。并发在途请求可能造成最多 `concurrency × 单次最大用量` 的瞬时超支——文档明示，不放宽并发上限。
- **等待超时/限流失败**：`Error::Process`（消息注明等待时长与配置）；在 `llm` 的行级错误协议下按行标记（该行进 DLQ/丢弃/错误列），无 `on_error` 时整批失败；`embedding` 走既有批次错误 → `error_output`/DLQ 语义。
- **重试与限流的关系**：`retry_count` 为单次逻辑请求内的瞬时错误重试预算（共享 `retry::RetryConfig`，保持不变）；每次重试同样消耗请求令牌。限流等待超时与熔断拒绝不触发 `retry_count` 重试。
- **熔断器**：计数对象为「逻辑请求在重试预算耗尽后仍失败」；仅瞬态类失败计入（429/5xx/传输错误/超时，与 `retry.rs` 分类一致），4xx 与数据/解析/校验类失败不计入。连续失败达 `failure_threshold` → open，记录 `circuit_open_total`；open 期间（含 `cooldown_ms` 内）所有新请求立即失败（不发起 HTTP、不等待限流），记录 `circuit_rejected_total`；冷却后进入 half-open，允许至多 `half_open_max_calls` 个探测请求，全部成功则 closed 并清零连续失败计数，任一失败则重新 open 并重新计时。熔断拒绝按限流失败同样经 `on_error` 降级。
- **并发**：`llm` 保持 `concurrency`（默认 4）；`embedding` 新增 `concurrency`（默认 1 = 现状逐批串行；>1 时按 `batch_size` 分块并发请求，结果按分块下标回填、保持行序）。在途请求数 ≤ `concurrency`；限流/熔断在请求调度层生效，不改变并发上限。

### D4：`llm` 结构化输出校验与纠正重试

- 新字段：`output_schema`（JSON Schema 对象，可选）、`validation_retries`（整数 0..=5，缺省 0）。`validation_retries > 0` 且未配置 `output_schema` SHALL 为构建期配置错误；`output_schema` 非法（无法编译）SHALL 为构建期配置错误（错误指明字段路径）。
- **校验**：`output_schema` 配置后，每行最终响应文本 SHALL 按标准 JSON 解析（不允许 Markdown 代码围栏或前后缀）并用 schema 校验；通过则该行为最终结果（`target_field` 为原始响应文本）。`stream=true` 时先聚合成完整文本再校验。
- **纠正重试**：校验失败且剩余重试次数 > 0 时，对该行发起纠正请求：消息序列为原 messages + `assistant`（上一轮响应原文）+ `user`（纠正指令，含校验错误摘要——最多前 3 条错误的 JSON 路径与类别，截断至 500 字符；要求仅返回符合 schema 的 JSON）。每次纠正请求是一次新的逻辑调用（占并发、扣限流/Tokens、走熔断；其内部瞬时错误由 `retry_count` 兜底）。不把原 schema 重新拼进纠正消息（已在首轮 prompts 中）。
- **失败隔离**：耗尽 `1 + validation_retries` 次仍失败 → 行级失败（`Error::Process` 语义）：
  - `on_error: dlq|drop|error_column`：按既有行级错误协议标记该行（其他行不受影响），由内核路由/丢弃/标注；
  - 未配置或 `fail`：整批失败（与既有无策略语义一致）。
- `response_format` 保持原样透传、不与 `output_schema` 耦合；文档示例展示两者配对使用（`{"type":"json_object"}` 或 `{"type":"json_schema", ...}`）。
- *Why 用 `jsonschema` crate*：完整 JSON Schema 语义（$ref/oneOf/format 等）自行实现易成半成品；该 crate 纯 Rust、无 CGO、可编入 wasm 编译检查。把它登记进 `[workspace.dependencies]` 并遵守工作区依赖纪律。
- *Alternative rejected*：只做「JSON 可解析 + 必填键/类型」迷你校验——省一个依赖，但无法表达数组项约束、枚举与嵌套结构，用户期望落空。

### D5：Token / 延迟指标

`ChainMetrics` 与 `ChainMetricsSnapshot`（`serde(default)` 新字段）新增：

| 快照字段 | 含义 |
| --- | --- |
| `ai_requests_total` | 逻辑调用数（每次 `llm` 行请求 / `embedding` 批请求 + 校验纠正调用） |
| `ai_retries_total` | 瞬时错误重试尝试数（实际发出的额外 HTTP 尝试） |
| `ai_errors_total` | 逻辑调用最终失败数（重试耗尽、限流超时、熔断拒绝、校验耗尽） |
| `ai_tokens_in_total` / `ai_tokens_out_total` | 输入/输出 Token（`usage` 优先，缺失按估算，文档明示估算口径） |
| `ai_latency_us_total` | 逻辑调用端到端耗时总和（μs；`ai_latency_us_total / ai_requests_total` 为均值） |
| `ai_rate_limit_wait_us_total` | 等待限流令牌的总时长（μs） |
| `ai_rate_limit_timeouts_total` | 等待超时次数 |
| `ai_circuit_open_total` | 熔断器进入 open 的次数 |
| `ai_circuit_rejected_total` | 熔断 open/half-open 拒绝的请求数 |
| `ai_validation_failures_total` | `output_schema` 校验失败次数（含将重试的） |

- Prometheus（Job 链）：`kernel_job_families` 增加对应 `arkflow_job_chain_ai_*` 系列，label 仍为 `job` + `chain`（不加入 model/endpoint 标签，保持既有低基数约定；支持方可在外部按 job/chain 关联模型配置）。
- Stream 聚合：`StreamMetricsSnapshot` 增加同语义的 Stream 级聚合计数（对 `kernel_chains` 求和），`stream_families` 导出 `arkflow_stream_ai_requests_total`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_tokens_out_total`、`arkflow_stream_ai_errors_total`、`arkflow_stream_ai_mean_latency_us`、`arkflow_stream_ai_rate_limit_wait_us_total`、`arkflow_stream_ai_circuit_rejected_total`（Stream 级 `mean_latency_us` 为 `ai_latency_us_total / ai_requests_total`，0 请求时为 0）。
- 注入路径：仿 `Processor::set_error_policy`（`crates/arkflow-core/src/processor/mod.rs:137`、`stream_adapter.rs:741-751`），为 `Processor` trait 增加默认空实现的指标注入钩子（例如 `set_metrics(Arc<ChainMetrics>)`），由执行器在构建/挂载处理器时注入；AI 处理器在钩子未注入（单测/独立调用）时记录到本地空实现，不影响行为。

### D6：参考配方与文档

- **配方 17「实时文档增量索引」**：`kafka`（json codec，文档 `{doc_id, title, text}`）→ `json_to_arrow` → `text_chunk`（`field: text`, `chunk_size: 800`, `chunk_overlap: 80`）→ `sql` 生成 `chunk_id = concat(doc_id, '#', cast(chunk_index as string))` → `embedding` → `qdrant`（`id_field: chunk_id`，payload 带 `doc_id`/`chunk_index`/`title`）；附 Milvus/pgvector 变体说明与幂等重放说明；失败 `on_error: dlq` → `stdout`/死信。
- **配方 18「实时事件结构化抽取与语义路由」**：`kafka` → `json_to_arrow` → `llm`（`system_prompt` 约束抽取；`response_format: {"type":"json_object"}`；`output_schema` 定义 `{category, urgency, summary}`；`validation_retries: 2`；`on_error: dlq`）→ `sql` 按 JSON 字段路由/过滤 → `webhook` 告警 + `stdout` 摘要；`error_output` 为 DLQ。
- **配方 19「带 Token 预算与熔断降级的在线 RAG 问答」**：`http`/`memory` 问题流 → `embedding` → `vector_search` → `sql` 组装提示 → `llm`（`rate_limit.requests_per_minute`/`tokens_per_minute`、`circuit_breaker`，`on_error: dlq`）→ `stdout`；展示配额耗尽/供应商故障时快速失败进 DLQ 的行为与指标。
- 每篇配方：英文页 + zh-Hans 对应页、`examples/` 可离线校验的 YAML、`example-manifest.json` 登记、`docs/sidebars.ts` 配方目录项；`docs-check` 的 YAML 片段门禁通过。

## Risks / Trade-offs

- **限流/预算为客户端近似**：Token 预算按观察用量扣减、允许并发瞬时超支，且无 usage 时为估算；对严格配额执行不替代网关侧限额（文档明示）。
- **每处理器实例配额**：多流不共享配额，用户若需全局配额需在供应商网关侧配置；v1 不做共享注册表。
- **`text_chunk` 展开放大批体积**：大量超长文档会放大行数与 payload；用 `max_chunks_per_row` 上界与行级错误兜底，文档建议按文档规模设置 `chunk_size` 与并发。
- **JSON Schema crate 依赖**：新增一个纯 Rust 依赖；`jsonschema` 编译期成本与 MSRV 需在 CI 验证（feature-matrix/wasm build 不得因新增依赖失败）。
- **纠正重试的成本**：每次校验重试都会再次计费/消耗 Token 预算；默认 `validation_retries=0` 保持零额外成本，文档建议 1–2 次并配合 `response_format`。
- **`text_chunk` 是字符级策略**：不保证按语义/句子边界；`recursive` 默认分隔符面向中英文常见标点，用户可配置；不做分词器。
