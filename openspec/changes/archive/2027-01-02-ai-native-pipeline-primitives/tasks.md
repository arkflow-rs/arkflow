# Tasks：ai-native-pipeline-primitives

## Phase 0：前置核对

- [x] 0.1 基于最新 main 开工；核对 `llm`/`embedding` 处理器配置与共享 `http_util`/`retry`、`ChainMetrics`/`kernel_job_families`/`stream_families` 行号与现状
- [x] 0.2 依赖与门禁评估：引入纯 Rust `jsonschema` crate 到 `[workspace.dependencies]`，验证默认构建、`engine-minimal`、wasm 编译检查与既有依赖门禁/许可检查全过
- [x] 0.3 确认组件注册表生成与文档门禁路径（`ARKFLOW_REGENERATE_DOCS=1`、双 README 对等、example-manifest、`pnpm docs:check`）

## Phase 1：`text_chunk` 处理器

- [x] 1.1 `crates/arkflow-plugin/src/processor/text_chunk.rs`：配置结构与 metadata schema（`field`/`chunk_field`/`index_field`/`count_field`/`chunk_size`/`chunk_overlap`/`strategy`/`separators`/`trim`/`max_chunks_per_row`）与构建期校验（列名/域/overlap<chunk_size/非空 options）；注册 builder + metadata，归入 `ai-vector` 特性族
- [x] 1.2 分块算法：`fixed`（字符窗口+回退重叠+严格前进）与 `recursive`（分隔符优先级递归、贪心合并、超长片段降级、`chunk_overlap`、每块 ≤ `chunk_size`）；Unicode 字符边界安全（多字节/emoji/CJK 不切断）
- [x] 1.3 行展开与错误语义：复制所有输入列（含 `__meta_*`）、追加 `chunk`/`chunk_index`/`chunk_count`；空串/纯空白行丢弃；null 行与超 `max_chunks_per_row` 行走行级错误协议（`on_error` 策略）或整批 `Error::Process`；`field` 缺失/非 Utf8 整批失败
- [x] 1.4 单测：fixed/recursive 边界（空文本、单字符、恰好 `chunk_size`、重叠推进、CJK/emoji、连续分隔符、无分隔符）；列与行序断言；空值/超限行级错误与 `on_error: dlq|drop|error_column|fail` 四策略；ack 结算与 `ProcessResult::Single` 断言
- [x] 1.5 组件注册一致性：`docs/docs/components/2-processors/text_chunk.md`（`components: [text_chunk]`）+ zh-Hans 对应页、双 README 组件清单条目、example-manifest 示例 YAML、`ARKFLOW_REGENERATE_DOCS=1` 再生成 inventory/config-schema 并过 registry 门禁

## Phase 2：统一 AI 调用治理层（`ai-call-runtime`）

- [x] 2.1 `crates/arkflow-plugin/src/ai_runtime/`：请求速率桶与 Token 桶（可注入时钟/可取消异步等待、`max_wait_ms`）、熔断器（closed/open/half-open、`failure_threshold`/`cooldown_ms`/`half_open_max_calls`）、usage 提取（prompt/completion/total，缺失估算 `ceil(chars/4)`）、共享 `AiCallPolicy` 配置结构与指标记录
- [x] 2.2 `llm.rs` 接入：新增 `rate_limit`/`circuit_breaker` 可选配置与 schema；每次 HTTP 尝试前获取请求令牌；成功响应结算 Token 与 usage；失败分类计熔断；限流等待超时/熔断拒绝走既有行级错误协议或整批失败；缺省配置行为不变（回归测试）
- [x] 2.3 `embedding.rs` 接入：新增 `rate_limit`/`circuit_breaker`/`concurrency`/`dimensions` 可选配置与 schema；`concurrency>1` 时按 `batch_size` 分块并发、结果按块下标回填保序；`dimensions` 仅配置时进请求体；缺省（concurrency=1，无治理配置）请求与行为不变
- [x] 2.4 单测（可注入时钟/mock 服务）：RPM 限流等待与超时、TPM 结算（usage 与估算两种来源）、余额负值等待、熔断连续失败计数/打开/半开探测成功与再打开、4xx 不计入熔断、限流/熔断经 `on_error: dlq` 按行隔离（llm）与批次错误（embedding）、`concurrency` 保序与在途上限、`dimensions` 透传与缺省不出现

## Phase 3：`llm` 结构化输出校验与纠正重试

- [x] 3.1 `llm.rs`：新增 `output_schema`（构建期编译校验，非法报错）与 `validation_retries`（0..=5，缺省 0；>0 且无 schema 报配置错）；响应文本标准 JSON 解析 + schema 校验（含流式聚合后校验）
- [x] 3.2 纠正重试：构造「原 messages + assistant 上一轮响应 + user 纠正指令（前 3 条校验错误摘要，≤500 字符）」；每次纠正走并发/限流/熔断/瞬时重试；耗尽后按行级错误协议路由（dlq/drop/error_column）或整批失败；`response_format` 透传不变
- [x] 3.3 单测：合法 JSON 通过、坏 JSON/违反 schema 触发纠正并在第 2 次通过、耗尽后行级 DLQ 路由与其他行不受影响、无 `on_error` 整批失败、`validation_retries=0` 立即失败、schema 非法/无 schema 配 retries 构建期拒绝、流式响应校验、`response_format` 不受影响

## Phase 4：Token / 延迟可观测指标

- [x] 4.1 `crates/arkflow-core/src/executor/metrics.rs`：`ChainMetrics` 与 `ChainMetricsSnapshot` 新增 `ai_*` 字段（serde default）；`crates/arkflow-core/src/processor/mod.rs` 增加默认空实现的指标注入钩子并由 `stream_adapter.rs` 接入；`RuntimeMetrics::snapshot` 聚合到 `StreamMetricsSnapshot` 新字段
- [x] 4.2 `crates/arkflow-server/src/metrics.rs`：`kernel_job_families` 新增 `arkflow_job_chain_ai_*` 系列（label 仅 job/chain）；`stream_families` 新增 `arkflow_stream_ai_*` 聚合系列；断言旧快照反序列化兼容（serde default）与零请求均值安全
- [x] 4.3 指标单测：llm/embedding 调用后 requests/retries/errors/tokens/latency/rate_limit_wait/circuit 计数正确；Prometheus 文本包含新系列且标签保持低基数；`/metrics` 与 Hub 上报形态不回归

## Phase 5：参考配方与文档（EN + zh-Hans）

- [x] 5.1 更新 `docs/docs/components/2-processors/llm.md` 与 `embedding.md`（+ zh-Hans）：新增配置字段表（`rate_limit`/`circuit_breaker`/`output_schema`/`validation_retries`/`concurrency`/`dimensions`）、语义说明、示例与注意事项（估算口径、并发超支、纠正成本）
- [x] 5.2 配方 17「实时文档增量索引」：`examples/` 可离线校验 YAML + `docs/docs/build/recipes/17-*.md` + zh-Hans 对应页 + `docs/sidebars.ts` 配方目录 + example-manifest 登记
- [x] 5.3 配方 18「实时事件结构化抽取与语义路由」：同上（`output_schema` + `validation_retries` + `on_error: dlq` 示例）
- [x] 5.4 配方 19「带 Token 预算与熔断降级的在线 RAG 问答」：同上（`rate_limit`/`circuit_breaker` + DLQ 降级 + 指标查询示例）
- [x] 5.5 更新 `docs/docs/reference/known-limitations.md`（如有相关边界条目）与 `docs/docs/components/2-processors/embedding.md` 配对链接；运行 `pnpm docs:check` 与 `cargo test --locked -p arkflow --test examples_validate`

## Phase 6：门禁与交付

- [x] 6.1 `cargo build --locked && cargo test --locked --workspace`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo fmt --check`、feature-matrix（`engine-minimal` 不含 `text_chunk`、默认构建含全部新组件）、wasm 编译检查全过
- [x] 6.2 `openspec validate --all --strict` 过；生成物（component inventory/config-schema）与文档门禁一致
- [ ] 6.3 PR 到 main（feat(ai): AI-native pipeline primitives），报告与提案差异点
- [ ] 6.4 实现完成后按惯例归档 openspec 变更
