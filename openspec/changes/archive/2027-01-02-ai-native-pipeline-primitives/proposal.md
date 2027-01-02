# 变更提案：ai-native-pipeline-primitives（v0.8.0 Wave 1：AI-Native 流处理核心原语）

## Why

ArkFlow 0.6/0.7 已具备最小 RAG 闭环的积木（`embedding` / `llm` / `vector_search` / `milvus_search` / `pgvector_search` 处理器 + `qdrant` / `milvus` / `pgvector` 输出 + `lookup` 维表 + `python` UDF + 结构化 DLQ），但把它们串成「实时 AI / RAG 生产管线」时，核心原语存在系统性缺口：

1. **没有流式文本分块（Chunking）原语**：处理器注册表只有 `llm`、`embedding`、`vector_search`、`lookup`、`python`、`sql`、`vrl` 等（`crates/arkflow-plugin/src/processor/`），不存在任何分块组件。现有 RAG 配方 `docs/docs/build/recipes/13-vector-rag-pipeline.md:25-45` 只能把整行 `text` 列直接 `embedding`——长文档要么被截断、要么一整行只产一个向量，检索粒度不可控；用户只能先离线切好或自写 Python UDF。
2. **AI 调用缺统一的限流/预算/熔断/降级层**：`llm` 只有 `concurrency`（`crates/arkflow-plugin/src/processor/llm.rs:105-106,295`）与瞬时错误重试（`:406-419`），`embedding` 逐批串行（`embedding.rs:140-147`，`batch_size` 分块顺序请求，无并发配置）且同样只有 `retry_count`（`:151-157`）；两者都没有请求速率限制、Token 预算、熔断器或超时等待上界。仓库里唯一的令牌桶 `SimpleRateLimiter`（`crates/arkflow-plugin/src/rate_limiter.rs:22-80`）除自身单测外没有任何调用点。生产里上游 429 配额耗尽时，管线只能靠 `retry_count` 重试到失败整批进 DLQ（`13-vector-rag-pipeline.md:119` 的现行建议是「调大 retry_count 或降 batch_size」）。
3. **结构化输出只有请求侧透传，没有校验、纠正重试与 DLQ 隔离闭环**：`llm` 的 `response_format` 原样透传到请求体（`llm.rs:398-400`），没有本地 JSON Schema 校验、没有校验失败后的纠正重试；模型返回坏 JSON 时只能在 `on_error` 下整行失败或整批失败，无法自动修复，也没有「校验失败 → 行级错误 → DLQ」这一层语义。
4. **AI 调用没有任何 Token / 延迟可观测指标**：内核链指标只有 `batches_in/batches_out/rows/errors/dlq_*/circuit_breaker_trips/in_flight/processing_us_total`（`crates/arkflow-core/src/executor/metrics.rs:12-41`），Prometheus 导出为 `arkflow_job_chain_*`（`crates/arkflow-server/src/metrics.rs:130-147`）；`llm`/`embedding` 既不解析响应中的 `usage`（全仓无 `prompt_tokens`/`completion_tokens` 解析），也不上报请求数、Token 数、调用延迟或限流等待时间——成本与延迟不可观测。
5. **统一模型调用抽象缺位**：`llm`/`embedding`/`vector_search`/`milvus_search`/`pgvector_search` 各自重复拼装 HTTP 客户端、Bearer 头、重试与并发循环（共享工具只在 `http_util`/`retry` 层，见 `ai-vector-ingestion` 的「经共享骨架并支持有界重试」需求），调用治理、用量与指标无法统一接入。

本变更补齐这些原语，并给出 3 条开箱即用的端到端参考配方；不引入内置模型、不改变既有处理器在未配置新字段时的行为。

## What Changes

- **新处理器 `text_chunk`（流式文本分块，新能力 `text-chunking`）**：按行把 Utf8 文本切分为多个块并展开为多行（保留原有列，追加 `chunk`、`chunk_index`、`chunk_count` 列）。支持 `fixed` 与 `recursive`（按分隔符优先级递归，缺省）策略、`chunk_size`（字符数）、`chunk_overlap`、`max_chunks_per_row` 上界；空串行丢弃，null 文本行走既有行级错误协议（`__arkflow_row_error`，受 `on_error` 策略路由），超上界为行级错误。零状态、纯转换，支持背压与 ack 语义；注册进 `ai-vector` 特性族并纳入组件注册表/文档/示例门禁。
- **统一 AI 调用治理层（新能力 `ai-call-runtime`）**：`llm` 与 `embedding` 新增可选配置块：
  - `rate_limit`：`requests_per_minute`（请求速率）与 `tokens_per_minute`（Token 预算，依据响应 `usage` 结算、缺失时按 `ceil(chars/4)` 估算）+ `max_wait_ms`（等待上界，0=不等直接失败）；超时按既有 `on_error` 语义失败/降级。
  - `circuit_breaker`：`failure_threshold`、`cooldown_ms`、`half_open_max_calls`；连续瞬时失败（429/5xx/传输/超时）达阈值后打开，打开期间快速失败不发起 HTTP；冷却后半开探测；成功复位。
  - 统一用量提取（OpenAI 兼容 `usage.prompt_tokens`/`completion_tokens`/`total_tokens`）、统一延迟计时与共享运行时模块；未配置新字段时行为与现状逐字节一致。检索类处理器（`vector_search`/`milvus_search`/`pgvector_search`）本变更不迁移（保留既有 `concurrency`/`retry_count`）。
- **`embedding` 增强（修改 `ai-vector-ingestion`）**：新增可选 `concurrency`（默认 1，保持逐批串行现状；>1 时按块并发、按行序回填）与 `dimensions`（仅配置时写入请求体，供 Matryoshka 等可截断嵌入模型使用）；接入 `ai-call-runtime` 的限流/熔断与用量提取。
- **`llm` 结构化输出校验与纠正重试（修改 `llm-processor`）**：新增可选 `output_schema`（JSON Schema，纯 Rust `jsonschema` 校验）与 `validation_retries`（0–5，默认 0）。配置后每行响应须能解析为 JSON 并通过 schema 校验；失败时以「上一轮响应 + 校验错误摘要」追加对话重试至 `validation_retries` 次；仍失败按行级错误协议（`on_error: dlq|drop|error_column`）路由隔离，未配置策略时整批失败。`response_format` 保持原样透传，两者可配合使用但不自动注入。
- **Token / 延迟可观测指标（修改 `data-plane-observability`）**：`ChainMetrics`/`ChainMetricsSnapshot` 新增 AI 调用计数（`ai_requests_total`、`ai_retries_total`、`ai_errors_total`、`ai_tokens_in_total`、`ai_tokens_out_total`、`ai_latency_us_total`、`ai_rate_limit_wait_us_total`、`ai_rate_limit_timeouts_total`、`ai_circuit_open_total`、`ai_circuit_rejected_total`、`ai_validation_failures_total`，serde default 向后兼容）；Job 链导出 `arkflow_job_chain_ai_*` Prometheus 系列（label 仍为 `job`/`chain`，无高基数模型标签），Stream 快照 `kernel_chains` 携带同名字段并导出 `arkflow_stream_ai_*` 聚合系列（输入/输出 Token、请求数、错误数、平均调用延迟、限流等待、熔断拒绝）。
- **三条端到端参考配方**（docs 配方 + `examples/` 可离线校验 YAML + example-manifest 登记 + zh-Hans 对等页）：
  1. 实时文档增量索引：Kafka JSON 文档 → `text_chunk` → `embedding` → `qdrant`（附 Milvus/pgvector 变体与幂等 ID 说明；分块元数据进 payload）。
  2. 实时事件结构化抽取与语义路由：Kafka 事件 → `llm`（`response_format` + `output_schema` + `validation_retries`）→ SQL 按抽取字段路由 → `webhook`/`stdout` 告警；校验失败与瞬态失败经 `on_error: dlq` 隔离。
  3. 带 Token 预算与熔断降级的在线 RAG 问答：问题流 → `embedding` → `vector_search` → `llm`，配置 `rate_limit`/`circuit_breaker` 并在配额耗尽/熔断时降级到 DLQ。
- **文档**：新增 `text_chunk` 组件页（EN + zh-Hans）、更新 `llm`/`embedding` 组件页配置表与说明、更新 `docs/reference/known-limitations.md`（若解除相关限制）、新增三篇配方页与 zh-Hans 对应页、README 组件清单（双 README 对等门禁）。

## Capabilities

### New Capabilities

- `text-chunking`：`text_chunk` 处理器契约——分块策略、展开语义、空值/超限行级错误、列保留与输出列、无状态与背压、组件注册与文档一致性。
- `ai-call-runtime`：`llm` 与 `embedding` 共用的模型调用治理层——`rate_limit`（请求/Token 桶与等待上界）、`circuit_breaker`（阈值/冷却/半开）、统一用量提取与降级语义（经既有 `on_error`）。

### Modified Capabilities

- `llm-processor`: ADDED「llm 结构化输出校验与纠正重试」——`output_schema`、`validation_retries`、纠正对话构造、校验失败的行级错误/DLQ 隔离；`response_format` 透传保持。
- `ai-vector-ingestion`: ADDED「embedding 并发、dimensions 与用量提取」——`concurrency`（默认 1 保序）、`dimensions` 透传、接入 `ai-call-runtime`。
- `data-plane-observability`: ADDED「AI 调用 Token 与延迟指标导出」——链指标字段、Job 链 `arkflow_job_chain_ai_*` 与 Stream 聚合 `arkflow_stream_ai_*` 系列。

## Impact

- **代码**：`crates/arkflow-plugin/src/processor/text_chunk.rs`（新）；`crates/arkflow-plugin/src/ai_runtime/`（新共享运行时：令牌桶/滑动窗口速率限制、Token 预算、熔断器、usage 提取、指标记录）；`processor/llm.rs`（接入治理层 + `output_schema`/`validation_retries`）；`processor/embedding.rs`（`concurrency`/`dimensions` + 治理层）；`processor/mod.rs`/`format` 注册；`crates/arkflow-core/src/executor/metrics.rs`（`ChainMetrics` 新字段）；`crates/arkflow-core/src/control.rs`/`runtime.rs`（`StreamMetricsSnapshot` 聚合字段）；`crates/arkflow-server/src/metrics.rs`（`kernel_job_families`/`stream_families` 新系列）；`crates/arkflow-core/src/processor/mod.rs`（可选指标注入钩子，仿 `set_error_policy` 先例）。
- **依赖**：新增纯 Rust `jsonschema` crate 作为 workspace 依赖（无 CGO；登记在 `[workspace.dependencies]`）；不新增其他第三方依赖。
- **文档与示例**：`docs/docs/components/2-processors/text_chunk.md`、`llm.md`、`embedding.md`（+ zh-Hans）、三篇配方页（+ zh-Hans）、`docs/sidebars.ts`（配方目录）、双 README 组件清单、`examples/` 新 YAML 与 `docs/reference/example-manifest.json`、生成物（component inventory / config schema）经 `ARKFLOW_REGENERATE_DOCS=1` 再生成。
- **特性门控**：`text_chunk` 归入 `ai-vector` 特性族（默认构建注册；`engine-minimal` 不含）；`build-feature-gating` 既有「组件新增到特性族后默认注册」规则适用，无需新需求。
- **向后兼容**：所有新配置字段可选且缺省保持现状行为；指标快照字段 `serde(default)` 兼容旧控制面载荷；既有 `llm`/`embedding` 请求体形状与错误语义不变。
- **明确不做（Non-goals）**：
  - 不实现内置模型推理、模型路由、多供应商适配器或凭据管理（仍为 OpenAI 兼容 HTTP + 既有 `${secret:}` 引用）。
  - 不新增顶层 `ai.providers` 配置段/命名 provider 注册表（见 design D1；留待后续按需评估）。
  - 不把 `vector_search`/`milvus_search`/`pgvector_search` 迁移到统一治理层（保留既有 `concurrency`/`retry_count`），不改变其请求/响应契约。
  - 不实现跨流/跨进程共享配额（限流与熔断作用域为处理器实例，见 design D3）。
  - 不做精确的分词器相关 token 计数：Token 预算以供应商 `usage` 为准，缺失时按 `ceil(chars/4)` 估算并在文档明示；不内置 tiktoken 数据文件。
  - 不做跨批次的流式语义分块（跨行/跨批的会话窗口切分）、不做 rerank 处理器、不做 `text_chunk` 的句法/分词级切分（仅字符级 + 分隔符递归）。
  - 不修改 `response_format` 透传行为、不自动把 `output_schema` 注入请求体（由用户显式配置 `response_format`）。
