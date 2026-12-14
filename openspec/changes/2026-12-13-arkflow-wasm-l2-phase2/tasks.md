# Tasks: arkflow-wasm L2 第二期

## Phase 1: 内核与插件底座

- [x] 1.1 arkflow-core：`executor::window` 公开 `replay_window_operator` 构造器 + `ColumnarWindowOperator::for_replay`（验证：`cargo check -p arkflow-core --all-targets`）
- [x] 1.2 arkflow-plugin：`batch.rs` 空闲超时触发器——原用 `std::time::Instant` 的 wasm32 cfg gate，与 #1471 落地的 `web_time::Instant` 合并后取后者（全 target 可用、无 cfg 分叉；确定性仍由 count + EOS 保证；验证：`cargo check -p arkflow-core` + 嵌套 workspace 双 feature 测试）
- [x] 1.3 arkflow-plugin：`context_pool.rs` 获取截止时钟的 wasm32 gate（验证：wasm32 构建）
- [x] 1.4 arkflow-plugin：`generate.rs` 节奏门迁移至构造期判定（`paced` 字段；验证：插件既有 generate 测试全绿）
- [x] 1.5 arkflow-plugin：`component/protobuf.rs` 内联 schema（`schema_text`/`descriptor_base64` + 内存编译 resolver；验证：新增单测 `inline_schema_entries_replace_file_paths`）
- [x] 1.6 arkflow-plugin：protobuf codec/两 processor 配置结构 + 注册 schema + 4 个 init() 放宽为 pub（验证：metadata_conformance）
- [x] 1.7 arkflow-wasm `Cargo.toml`：chrono wasmbind（wasm-only）、tokio rt、`phase2` feature

## Phase 2: 沙箱执行器

- [x] 2.1 registry.rs：白名单补 10 组件 + `phase2` 条件注册（验证：`tests/registry_alignment.rs` 双 feature 全绿）
- [x] 2.2 执行器：tokio current-thread 运行时驱动（DataFusion JoinSet 要求）+ 构造/执行分离（memory input 构造期解码约束）
- [x] 2.3 执行器：整批投递 + `ProcessResult::None/Deferred/SingleWithAck` + EOS `finish()` 排空链
- [x] 2.4 窗口阶段：preflight Window 算子双路径——base 走 #1471 的 `replay_window`（processing-time 回放，语义逐字保留），phase2 走 `replay_window_operator`（event-time，`PlannedProcessor::event_time_field` 驱动 watermark；watermark 发射的 ack 在发射排空后立即结算——它持有 operation_lock guard，推迟到 drain 会与 `finish()` 死锁）
- [x] 2.5 扇入驱动：multiple_inputs 子输入 preflight 校验 + round-robin 驱动
- [x] 2.6 capability 双套语义对齐：`execute_operators()` 由 registry `executable()` 派生（#1471 架构），phase2 增量（protobuf 三件套）以 cfg 并入 `executable()`；`advertised_components()` 的 sql 标签按构建区分 subset/execute；`registry_alignment.rs` 双 feature 全绿
- [x] 2.7 宿主测试：base 38 测全绿（含 #1471 全部一二期断言）；phase2 49 测全绿（branch 12 测并入 + 有界 SQL DISTINCT 断言按构建分叉 + 扇入越界期望对齐合并后 UNSUPPORTED_OPERATOR 语义）

## Phase 3: 真构建与冒烟

- [x] 3.1 wasm32 真构建（base + phase2 双 artifact）
- [x] 3.2 `ci/smoke.mjs` 双构建模式：共享 13 态（L1 + 执行核心 + 有界窗口拒绝），base 专属 8 态（#1471 处理时间窗口回放、扇入+Debezium、有界 SQL 四态、native-only 拒绝），heavy 专属 8 态（quickstart SQL、event-time 窗口×2、扇入、protobuf 往返/编解码、debezium、batch）
- [x] 3.3 build-wasm.sh 双产物 + gzip 体积记录（base ≤2.0MB 守门不变）
- [x] 3.4 docs 站 chunk 管线（build-wasm-chunk.mjs 双产物 + manifest 双 chunk 体积；`--raw-only` 保持 cargo 新鲜度检查；wasm-opt 走 #1471 的显式 feature 集 helper，Binaryen 122/Node 20 兼容）
- [x] 3.5 Playground 双 chunk 按需加载保留 #1471 Web Worker 架构：worker 按 `variant` 动态选 glue；Playground 路由 = preset 显式 `chunk` > time_field 启发 > base 拒绝（execution_blocker）升级 heavy 一次；预设 12（#1471 全保留）+ 3 新增（event-time 窗口 / quickstart SQL / protobuf 往返）

## Phase 4: 文档与治理

- [x] 4.1 `docs/l2-execute-contract.md` 升 v1.3：#1471 有界回放序言保留为 base chunk 契约 + heavy chunk 增量序言 + §6（窗口语义、内联 schema、实测体积）；batch 超时描述更新为 web_time
- [x] 4.2 docs/docs + zh-Hans：protobuf 组件页内联 schema 字段；Playground 能力说明
- [x] 4.3 `metadata_conformance.rs` CONFIG_TYPES 行更新（protobuf codec/两 processor）
- [x] 4.4 openspec validate --all --strict
- [ ] 4.5 Playground 无头浏览器实测新组件真数据面 + 截图留证
- [ ] 4.6 PR + CI 全绿盯守
- [x] 4.7 与 #1471 的合并（merge 路线，冲突面一次性解决）：#1471 落地语义全保留（Web Worker、JSON Lines、12 presets、有界 SQL、processing-time 窗口回放、DLQ/refs 语义）；二期能力作为增量叠加（真 DataFusion SQL、event-time 窗口、protobuf 三件套、双 chunk 懒加载）。驱动引擎统一到 #1471 的 Replay：分支 PipelineDrive 不保留，其增量（窗口 watermark 驱动、扇入 preflight、runtime 包装）移植进 Replay/preflight
- [x] 4.8 文档门禁：`pnpm docs:check` 全绿（i18n 补齐 #1471 五键 + 新 preset 双语键、search index 重生成）、`pnpm typecheck` 全绿、openspec validate 119/119
