# Tasks: arkflow-wasm L2 第二期

## Phase 1: 内核与插件底座

- [x] 1.1 arkflow-core：`executor::window` 公开 `replay_window_operator` 构造器 + `ColumnarWindowOperator::for_replay`（验证：`cargo check -p arkflow-core --all-targets`）
- [x] 1.2 arkflow-plugin：`batch.rs` 空闲超时触发器的 wasm32 gate（`std::time::Instant` panic 规避；验证：`cargo check -p arkflow-plugin --no-default-features`）
- [x] 1.3 arkflow-plugin：`context_pool.rs` 获取截止时钟的 wasm32 gate（验证：wasm32 构建）
- [x] 1.4 arkflow-plugin：`generate.rs` 节奏门迁移至构造期判定（`paced` 字段；验证：插件既有 generate 测试全绿）
- [x] 1.5 arkflow-plugin：`component/protobuf.rs` 内联 schema（`schema_text`/`descriptor_base64` + 内存编译 resolver；验证：新增单测 `inline_schema_entries_replace_file_paths`）
- [x] 1.6 arkflow-plugin：protobuf codec/两 processor 配置结构 + 注册 schema + 4 个 init() 放宽为 pub（验证：metadata_conformance）
- [x] 1.7 arkflow-wasm `Cargo.toml`：chrono wasmbind（wasm-only）、tokio rt、`phase2` feature

## Phase 2: 沙箱执行器

- [x] 2.1 registry.rs：白名单补 10 组件 + `phase2` 条件注册（验证：`tests/registry_alignment.rs` 双 feature 全绿）
- [x] 2.2 执行器：tokio current-thread 运行时驱动（DataFusion JoinSet 要求）+ 构造/执行分离（memory input 构造期解码约束）
- [x] 2.3 执行器：整批投递 + `ProcessResult::None/Deferred/SingleWithAck` + EOS `finish()` 排空链
- [x] 2.4 窗口阶段：preflight 识别 Window 算子 → replay_window_operator（trigger/legacy_payload 覆盖 + durable 拒绝）+ watermark 确定性推进
- [x] 2.5 扇入驱动：multiple_inputs 子输入 preflight 校验 + round-robin 驱动
- [x] 2.6 `EXECUTE_OPERATORS` 双 feature 声明（capabilities 如实）
- [x] 2.7 宿主测试：一期 12 测保持全绿（base）；二期 12 测（quickstart SQL/窗口/扇入/protobuf/debezium/batch）全绿（`cargo test --features phase2`）

## Phase 3: 真构建与冒烟

- [x] 3.1 wasm32 真构建（base + phase2 双 artifact）
- [x] 3.2 `ci/smoke.mjs` 扩展：`--heavy` 模式（quickstart SQL、窗口、扇入、protobuf 往返、debezium、batch），base 保持 11 态
- [x] 3.3 build-wasm.sh 双产物 + gzip 体积记录（base ≤2.0MB 守门不变）
- [x] 3.4 docs 站 chunk 管线（build-wasm-chunk.mjs 双产物 + manifest）
- [x] 3.5 Playground wasmClient/PlaygroundInner 重型 chunk 按需加载 + 预设更新

## Phase 4: 文档与治理

- [x] 4.1 `docs/l2-execute-contract.md` §6 二期（组件清单、窗口语义、双 chunk、实测体积）
- [x] 4.2 docs/docs + zh-Hans：protobuf 组件页内联 schema 字段；Playground 能力说明
- [x] 4.3 `metadata_conformance.rs` CONFIG_TYPES 行更新（protobuf codec/两 processor）
- [x] 4.4 openspec validate --all --strict
- [ ] 4.5 Playground 无头浏览器实测新组件真数据面 + 截图留证
- [ ] 4.6 PR + CI 全绿盯守
