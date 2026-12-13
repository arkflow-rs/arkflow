# Proposal: arkflow-wasm L2 第二期——全部 10 个浏览器可运行纯内存组件

## Why

L2 第一期（PR #1464）在浏览器沙箱打通了 7 个组件的真执行（`generate`/`memory`/`stdout`/`drop`/`json_to_arrow`/`arrow_to_json`/`json` + `__dlq_*` 死信链路），但 Playground 的执行能力面仍然不完整：官网 Quickstart 的默认配置（`json_to_arrow` + `sql` 过滤，`docs/docs/get-started/2-quickstart.md` 第 31-45 行）在浏览器里仍以 `UNSUPPORTED_OPERATOR` 拒绝；窗口、批处理、多流扇入、Debezium CDC、Protobuf 等纯内存组件均无浏览器执行面（`crates/arkflow-wasm/src/execute.rs` 第一期 preflight 白名单仅 7 个）。

主人拍板：不分批，一次性补齐全部 10 个浏览器可运行的纯内存组件，使浏览器可行组件 + `__dlq_*` 达到 100% 全覆盖；仅排除网络/磁盘/外部服务 I/O、`vrl`（zstd C）、`python`（CPython）与已弃用的 `sliding_window`。

## What Changes

新增浏览器真执行（wasm32-unknown-unknown 真构建、Node 真 WASM 冒烟、Playground 无头浏览器实测）：

1. **processor `batch`**：按行数批量 + EOS 排空（空闲超时触发器为 native-only，wasm32 无时钟 syscall——`std::time::Instant` 在该 target panic，`generate.rs` 已有同型门）。
2. **codec `debezium_json`**：Debezium envelope JSON → 列式 Arrow（纯 JSON/Arrow，无改动直接可用）。
3. **buffer `memory`**：与内核一致编译为 no-op（bounded channel 已承担缓冲）。
4. **buffer `tumbling_window` / `session_window`**：以内核自己的 `ColumnarWindowOperator`（`arkflow-core::executor::window` 新公开的 `replay_window_operator` 构造器）按 **事件时间/Watermark 确定性推进**——watermark = 已见事件时间戳的单调 max，窗口在 watermark 越过窗口末端时发射聚合行（window_start/window_end/key/count/sum/min/max），EOS `finish()` 排空未发射窗口；不依赖真实 sleep（native 的 processing-time 墙钟节奏在 wasm32 上既 panic 又不确定）。stream 编译出的 window 算子 config 覆盖 `trigger=watermark`、`legacy_payload=false`；durable 状态声明被拒绝（沙箱仅内存态）。
5. **input `multiple_inputs`**：沙箱以确定性 round-robin 逐批驱动 generate/memory 子输入（真组件 `InputConfig::build` 构建；组件自身的 tokio reader 任务需要运行时与墙钟，均不可用）；子输入仅限 generate/memory。
6. **processor `sql`**：DataFusion 纯内存 SQL——关键解锁点：(a) `chrono` 的 `wasmbind` feature 让 `Utc::now()`（`SessionContext::new` 每次 context 构造读一次墙钟）在 wasm32 走 `js_sys::Date` 而非 panic 的 SystemTime；(b) `context_pool` 的获取截止时钟（`tokio::time::Instant`）按 wasm gate 跳过；(c) 执行器改为在 tokio current-thread 运行时（无 time/io driver）上驱动组件 future——DataFusion 的执行运行时（`datafusion-common-runtime::JoinSet`）需要 tokio context；(d) 源投递改为**整批驱动**（native 语义，Quickstart `batch_size=10` 一次 SQL 执行 10 行）。
7. **codec `protobuf` / processor `protobuf_to_arrow` / `arrow_to_protobuf`**：protox/prost-reflect 纯 Rust 栈经 plugin 的 `codecs-protobuf` feature 进入 wasm 构建；三个组件的配置新增 **内联 schema 入口**——`schema_text`（内联 .proto 文本，内存编译，无临时目录/文件系统）与 `descriptor_base64`（序列化 FileDescriptorSet）——替代本地文件路径（浏览器无文件系统；native 亦可选用）。解析优先级：`schema_text` > `descriptor_base64` > `proto_inputs`。

配套：
- `crates/arkflow-wasm` 新增 `phase2` cargo feature（= 重型执行 chunk）：默认构建保持第一期 base chunk 面（字节级不变量）；`--features phase2` 注册并执行全部 17 个浏览器可行组件 + `__dlq_*`。`capabilities.execute_caps.operators` 按构建如实声明。
- 执行器升级：`ProcessResult::None/Deferred/SingleWithAck` 处理、EOS `finish()` 排空链（window/batch 的滞留数据下流）、整批投递 + 失败批整批死信（native envelope 形态）。
- 同步更新 `docs/l2-execute-contract.md`（§6 二期）、`registry.rs`、`tests/registry_alignment.rs` 锚点、Node 冒烟（`ci/smoke.mjs` 双构建模式）、docs 站 chunk 管线（base + heavy 双产物）与 Playground 按需加载重型 chunk。

## Capabilities

### Modified Capabilities

- `wasm-playground-execute`（L2 执行契约，`crates/arkflow-wasm/docs/l2-execute-contract.md`）：执行面从 7+DLQ 扩至 17+DLQ，双 chunk 交付形态，窗口的事件时间确定性语义，内联 protobuf schema。

## Impact

- `crates/arkflow-core/src/executor/window/`：新增公开 `replay_window_operator` + `ColumnarWindowOperator::for_replay`（纯新增构造器，native 行为零改动）。
- `crates/arkflow-plugin/`：`batch.rs`/`context_pool.rs`/`generate.rs` 的 wasm32 时钟 gate；`component/protobuf.rs` 内联 schema 解析（内存编译 + descriptor 解码）；`codec/protobuf.rs`、`processor/protobuf.rs` 配置字段与 schema；4 个 `init()` 由 pub(crate) 放宽为 pub（沙箱注册需要）。
- `crates/arkflow-wasm/`：`phase2` feature、registry 白名单/注册、执行器（运行时驱动、窗口阶段、扇入驱动、finish 排空）、`Cargo.toml`（chrono wasmbind、tokio rt）。
- `docs/`：l2-execute-contract.md §6；docs 站 chunk 构建脚本（双产物 + manifest 体积）；`wasmClient.ts`/Playground 重型 chunk 按需加载；quickstart/window 预设更新；protobuf 组件文档（en/zh）内联 schema 字段。
- `crates/arkflow/tests/metadata_conformance.rs`：protobuf codec/两 processor 的 CONFIG_TYPES 行新增可选字段。

## Non-goals

- 不做 vrl（上游 v0.37 无条件依赖 zstd(C)）、python（CPython）、任何网络/磁盘/外部服务组件、已弃用 sliding_window。
- 不做窗口的 processing-time 墙钟回放（wasm32 无时钟 syscall；事件时间推进是沙箱窗口的唯一语义）。
- 不做多流 DAG/非线形拓扑（join/扇出仍结构化拒绝——沙箱保持线性单流）。
- 不做 durable 状态（沙箱窗口仅内存态，durable 声明被诚实拒绝）。
- 不做输出 codec 应用（沙箱采集 sink 直取批原文，与一期一致）。
