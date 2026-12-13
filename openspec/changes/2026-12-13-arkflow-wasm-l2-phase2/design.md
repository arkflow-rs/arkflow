# Design: arkflow-wasm L2 第二期

## Context

第一期（PR #1464）建立了浏览器执行沙箱：`run_pipeline(config_yaml, input_jsonl)` 经 L1 同源 parse/validate/compile → `StreamJobAdapter` 构建真组件 → 逐行驱动 → `__capture_*` 采集 sink + 内核 DLQ 信封。本期在不破坏该骨架的前提下补齐 10 个组件。三个硬约束驱动了全部设计决策：

1. **wasm32-unknown-unknown 无时钟**（`std::time::Instant`/`SystemTime::now()` 在该 target panic，已实测）；
2. **沙箱原无 tokio 运行时**（`datafusion-common-runtime::JoinSet` 需要 tokio context，实测 panic）；
3. **确定性回放**（主人要求：窗口事件时间/Watermark 推进，不依赖真实 sleep）。

## 决策

### D1: 窗口走内核窗口算子 + 事件时间覆盖，而非自研窗口

候选：a) 复刻旧 buffer 语义（tokio spawn + sleep——wasm32 panic，否）；b) 沙箱自研确定性窗口（第二实现，漂移，否）；c) **内核 `ColumnarWindowOperator` + 公开 replay 构造器**（选定）。

`ColumnarWindowOperator` 本就支持 `trigger: watermark`（Job DAG 窗口的默认路径）。沙箱把 stream 编译出的 window 算子 config 覆盖 `trigger=watermark`、`legacy_payload=false`，经新增的 `arkflow_core::executor::window::replay_window_operator(config, backend, namespace)` 构建（反序列化 + `validate()` 与 graph.rs 完全同路径；`for_replay` = graph 构造减去 journal 与 late-event route）。watermark 由执行器按行批 timestamp_field 列最大值单调推进（内核 Monotonous 策略语义），窗口在 `on_watermark` 中发射，EOS `finish()` 排空。

**输出形态取舍**：legacy buffer 契约（拼接原始行发射）在 watermark 触发下退化为越界后逐行发射（legacy `windows_for` 恒返回 `(0, size)` 单槽）。事件时间聚合行（window_start/count/sum…）是内核 Job 窗口的原生形态——对齐、可演示、零漂移。契约文档如实记录该语义差异。

**状态后端**：`InMemoryStateBackend`（纯内存）；durable 声明在 stream 编译层本就需要 checkpoint（`job.rs` "durable stateful or Window Jobs require a checkpoint specification"）→ CONFIG_ERROR；沙箱 `build_window_stage` 再防御性拒绝 durable。

### D2: 执行器迁入 tokio current-thread 运行时（无 time/io driver）

DataFusion 的 `collect()` 经 `datafusion-common-runtime::JoinSet` spawn 任务，需要 tokio context。运行时只开 `rt`（`Builder::new_current_thread().build()`），不开 time/io：沙箱 future 不 park 在二者上，wasm32 也没有可用的时钟/epoll。

**构造与执行分离**（关键坑）：`memory` input 在构造期用 codec 解码初始消息，其路径在 current-thread runtime 内主动报错（防死锁守卫）。因此 parse/validate/compile/**preflight（含全部组件与输入构建）在运行时之外**同步执行；仅源驱动 + EOS 排空进入 `block_on`。

**generate 节奏门迁移**：原 gate「read 时有无 tokio context」在沙箱拥有运行时后误判。改为**构造期**判定（`paced = Handle::try_current().is_ok()`，`GenerateInput::new`）：live kernel 在 spawn 的链任务里构造 → paced；沙箱在运行时外构造 → 不 paced。wasm32 整段本就 cfg-out（无时钟）。

### D3: 整批投递（native 语义）替代逐行拆分

一期把每次投递 `split_rows` 后逐行驱动——对逐行变换等价，但对 `sql` 聚合（每行一次 count=1）、窗口、batch 处理器破坏 native 语义，且 Quickstart（无界 generate + 逐行 SQL）在 5s 预算内只跑到 1.4 万行即 TIMEOUT。二期改为**投递整批驱动**（`deliver_batch`），失败批整批死信（native `build_envelope_batch` 信封形态，一条 entry 携带失败批）。逐行粒度保留在两处：JSONL 源（每行一次投递）与 codec 隔离 marker 行的分流。一期的全部测试在该语义下不变（其源皆为逐消息投递）。

### D4: 双 chunk 交付（base 不动 + phase2 重型）

DataFusion 执行引擎使模块体积远超 2.0MB 预算。`arkflow-wasm` 新增 `phase2` feature：默认构建保持第一期注册与 preflight 白名单（字节面不变）；`phase2` 注册 17 组件并放行 preflight。两个 artifact 同 crate 两构建（base / `--features phase2`），`capabilities.execute_caps.operators` 各自如实声明。前端规则：配置引用的组件超出 base operators → 懒加载 heavy chunk 再执行。

### D5: 内联 protobuf schema 进 plugin（native/wasm 共享）

`schema_text`/`descriptor_base64` 直接加进 `ProtobufConfig` trait（默认 None）+ 三个组件配置结构体；`parse_proto_file` 内按优先级解析：内联文本经 `protox::Compiler::with_file_resolver`（内存 resolver + `GoogleFileResolver` 链）纯内存编译，descriptor 经 base64 解码。native 用户同样受益（k8s 内联 schema 场景），`proto_inputs` 降为可选。

### D6: wasm32 时钟 gate 沿用既有模式

`batch.rs` 的 `Instant`（空闲超时触发器）、`context_pool.rs` 的 `tokio::time::Instant`（获取截止）按 `#[cfg(target_family = "wasm")]` gate：timeout_ms 仍参与 config 校验，触发器 native-only；池耗尽在 wasm fail closed（同错误文案）。与 `generate.rs` 第一期门同型。

## Risks / Trade-offs

- 窗口聚合输出与 legacy buffer「透传行」预期不同 → 契约文档 + 预设注释明确声明；对需要透传的用户，`batch` processor 补位。
- 沙箱内多行批死信为整批一条 entry（native 形态）→ 与一期「单脏行单 entry」在多行投递场景不同；逐消息源（memory/JSONL）粒度不变。
- Quickstart 无界 generate 在沙箱跑到硬界 10 万行 → 采集截断 1000 行，`input_truncated: true` 如实标注；Playground 预设加 `count` 以获得有界演示。
