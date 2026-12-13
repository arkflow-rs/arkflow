# Delta Spec: wasm-playground-execute（L2 第二期）

## ADDED Requirements

### Requirement: 浏览器可执行组件全集（17 + 死信）

重型执行 chunk（arkflow-wasm `phase2` feature 构建）SHALL 真构建、真执行以下 17 个浏览器可行组件 + `__dlq_*` 死信链路，覆盖度为 100%（仅排除网络/磁盘/外部服务 I/O、`vrl`（zstd C）、`python`（CPython）与已弃用 `sliding_window`）：

- input：`generate`、`memory`、`multiple_inputs`
- output：`stdout`、`drop`
- processor：`json_to_arrow`、`arrow_to_json`、`batch`、`sql`、`protobuf_to_arrow`、`arrow_to_protobuf`
- buffer：`memory`、`tumbling_window`、`session_window`
- codec：`json`、`debezium_json`、`protobuf`

每个新增组件 SHALL 通过 Node 真 WASM 运行时冒烟（`crates/arkflow-wasm/ci/smoke.mjs`，`--heavy` 模式）与宿主端 `tests/execute.rs` 双重验证。

#### Scenario: 官网 Quickstart 默认配置浏览器真跑

- **WHEN** 以官网 Quickstart 的默认 YAML（generate `batch_size: 10` → `json_to_arrow` → `sql` `SELECT * FROM flow WHERE value >= 10` → stdout + error_output stdout）调用重型 chunk 的 `run_pipeline`
- **THEN** `status` 为 `ok`，SQL 过滤真执行（无 count 的无界 generate 按硬界截停，`input_truncated: true`，采集样本为真实过滤后的行）

#### Scenario: base chunk 面保持第一期不变

- **WHEN** 默认（无 feature）构建收到窗口/SQL/Protobuf/扇入配置
- **THEN** 返回结构化 `UNSUPPORTED_OPERATOR`（消息指明需要重型执行 chunk），base chunk 的 `execute_caps.operators` 仍只列第一期 8 个名字

### Requirement: 窗口 buffer 的事件时间确定性执行

沙箱 SHALL 把 stream 的 `tumbling_window`/`session_window` buffer 编译出的 Window 算子构建为内核自己的列式窗口算子（`arkflow_core::executor::window::replay_window_operator`，与 Job DAG 窗口同一构建与校验路径），并以 **事件时间/Watermark 确定性推进**驱动：watermark = 已见事件时间戳的单调 max（行批次 timestamp_field 列的最大值），watermark 越过窗口末端时发射，EOS 时 `finish()` 排空未发射窗口。SHALL NOT 依赖真实 sleep 或墙钟（wasm32 无时钟 syscall，native 的 processing-time 节奏不可回放）。发射输出 SHALL 为窗口聚合行（`window_start`/`window_end`/`key`/`count`/`sum`/`min`/`max`，`value_fields` 由 buffer 配置的 `aggregate_fields` 决定）。durable 状态声明 SHALL 被拒绝（沙箱窗口仅内存态，`state.durability: ephemeral`）。

#### Scenario: tumbling window 按事件时间对齐发射

- **WHEN** 10 行事件时间戳为 1000..10000ms 的输入经 5s tumbling window（`time_field: ts`、`aggregate_fields: [value]`）
- **THEN** 恰好发射 3 个聚合行：`window_start` 0/5000/10000，`count` 4/5/1，`sum` 10/35/10，无墙钟参与

#### Scenario: session window 按 gap 确定性关闭

- **WHEN** 3 行输入事件时间 1000/2000/9000ms 经 3s session window（`gap: 3s`）
- **THEN** 第一个 session（window_start 1000、window_end 5000=最后活动+gap、count 2）在 watermark 达 9000 时发射；第二个 session（count 1）在 EOS 排空时发射

#### Scenario: durable 状态诚实拒绝

- **WHEN** 窗口 stream 声明 durable 状态
- **THEN** 运行被拒绝并给出人话错误（沙箱无持久化面），MUST NOT 以内存态静默冒充 durable

### Requirement: multiple_inputs 确定性扇入

沙箱 SHALL 以确定性 round-robin（按子输入声明顺序逐批轮转）驱动 `multiple_inputs` 的 generate/memory 子输入，子输入经真实 `InputConfig::build` 构建，EOF 语义与组件一致（最后一个 EOF 结束聚合）；不可执行的子输入类型 SHALL 在 preflight 以 `UNSUPPORTED_OPERATOR` 指名拒绝。

#### Scenario: generate + memory 扇入

- **WHEN** `multiple_inputs` 声明 generate(count=2) 与 memory(2 条消息) 两个子输入
- **THEN** 总计 4 行流经管道，各子输入的行保留自己的 input name 与数据

### Requirement: sql processor 浏览器真执行（DataFusion）

重型 chunk SHALL 在 wasm32 真执行 `sql` processor（纯内存 DataFusion）：chrono `wasmbind` 使 `SessionContext::new` 的墙钟读取走 `js_sys::Date`；执行器 SHALL 在 tokio current-thread 运行时（无 time/io driver）上驱动组件 future 以满足 DataFusion 执行运行时的 tokio context 要求；`context_pool` 的获取截止时钟 SHALL 按 wasm gate 跳过（沙箱顺序获取，池耗尽仍 fail closed）。源投递 SHALL 为整批驱动（native 投递语义）。

#### Scenario: SQL 过滤与投影

- **WHEN** 3 行 JSON（value 21.5/9.0/30.0）经 `SELECT sensor, value * 2 AS doubled FROM flow WHERE value >= 10`
- **THEN** 输出 2 行，`doubled` 为 43.0/60.0，schema 与 native 一致

#### Scenario: 整批聚合

- **WHEN** generate `batch_size: 4, count: 4` 经 `SELECT count(*) AS n, sum(value) AS total FROM flow`
- **THEN** 一次投递 4 行聚合为 1 行 `{n: 4, total: 12}`（整批语义，非逐行 4×{n:1}）

### Requirement: Protobuf 组件的内联 schema 入口

`protobuf` codec、`protobuf_to_arrow`、`arrow_to_protobuf` 的配置 SHALL 支持 `schema_text`（内联 .proto 源文本，纯内存 protox 编译，不落盘、不依赖 include 目录）与 `descriptor_base64`（base64 序列化 FileDescriptorSet）作为本地 `proto_inputs` 文件路径的替代；解析优先级 SHALL 为 `schema_text` > `descriptor_base64` > `proto_inputs`。三组件 MUST 至少提供其一。well-known `google/protobuf/*` import SHALL 由 protox 内置描述符池解析。

#### Scenario: 内联 schema 处理器往返

- **WHEN** 管道 `json_to_arrow → arrow_to_protobuf(schema_text) → protobuf_to_arrow(schema_text) → arrow_to_json`
- **THEN** 原始字段经二进制 protobuf 线格式往返后无损（sensor/value/ts 一致）

#### Scenario: 无 schema 入口报错

- **WHEN** 三组件配置既无 `schema_text`/`descriptor_base64` 又无可用 `proto_inputs`
- **THEN** 构建失败并给出明确的 config 错误

### Requirement: 重型执行 chunk 的按需懒加载

docs 站 SHALL 交付两个 wasm chunk：base chunk（第一期面，默认构建）守 ≤2.0MB gz 预算；heavy chunk（`phase2` 构建，含 DataFusion/Protobuf 执行面）按需懒加载——仅当待运行配置引用了 base `execute_caps.operators` 之外的组件时加载。`capabilities.execute_caps.operators` SHALL 按构建如实声明可执行集。实测 gzip 体积 SHALL 记录于 l2-execute-contract.md。

#### Scenario: 轻配置不加载 heavy chunk

- **WHEN** 用户运行仅引用 base operators 的配置
- **THEN** 执行在 base chunk 内完成，heavy chunk 不被请求

#### Scenario: 重配置按需加载

- **WHEN** 配置引用 `sql`（或任何 base 之外的组件）
- **THEN** Playground 先加载 heavy chunk 再执行，加载失败呈现诚实降级卡，MUST NOT 出现第三种半启用态
