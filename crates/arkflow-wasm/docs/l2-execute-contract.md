# WASM L2 执行契约（execute sandbox）—— v1.2（二期落地）

> 状态：已实施（一期随 PR #1464 入档；二期随本变更入档）。双向对齐基线：S2-B 前端渲染层（`docs/src/components/playground/wasmClient.ts` 的 `WasmRunResponse` 类型）⇄ L2 Rust 实现（`crates/arkflow-wasm/src/execute.rs`）。上游 L1 契约见 `crates/arkflow-wasm/src/lib.rs`（`capabilities` / `parse_and_validate` / `export_dag`）。
>
> 一期范围（最小惊艳闭环）：`json_to_arrow` / `arrow_to_json` + `generate` / `memory` + `stdout` / `drop` + `__dlq_*` 死信链路浏览器真跑（线性单流）。
>
> **二期范围（本版新增，§6）**：全部 10 个浏览器可运行纯内存组件——`batch` / `debezium_json` / `memory`(buffer) / `tumbling_window` / `session_window` / `multiple_inputs` / `sql` / `protobuf` / `protobuf_to_arrow` / `arrow_to_protobuf`——叠加一期 7 个 = **17 个浏览器可行组件 + `__dlq_*` 100% 全覆盖**；仅排除网络/磁盘/外部服务 I/O、`vrl`(zstd C)、`python`(CPython) 与已弃用 `sliding_window`。

## 1. capabilities 扩展

L1 `capabilities()` 的 `execute: false` 占位已翻真并扩展（实现见 `src/lib.rs`，常量与执行面同源）：

```json
{
  "validate": true,
  "dag": true,
  "execute": true,
  "components": [ ... ],
  "execute_caps": {
    "operators": ["generate", "memory", "json_to_arrow", "arrow_to_json",
                   "stdout", "drop", "__dlq_file", "__dlq_stream"],
    "limits": {
      "max_input_rows": 10000,
      "max_input_rows_hard": 100000,
      "max_payload_bytes": 8388608,
      "timeout_ms": 5000,
      "wasm_linear_memory_bytes": 268435456,
      "capture_rows": 1000
    }
  }
}
```

v1.0 草案 → v1.1 的两处落地修订：

- **operators 为最终可执行集**：草案仅列 `json_to_arrow`/`generate`/`__dlq_*`；落地按 S2-B 预设（`error-output` 预设需 `memory` 输入、`arrow-columnar` 预设需 `arrow_to_json`）扩充，另列 `stdout`/`drop` 两个采集型 sink。前端仅作展示读取。
- **`error{code,message,line,col}` 的 code 词表**：配置/语法类错误沿用 L1 定位结构，code ∈ `PARSE_ERROR`（YAML 语法）| `CONFIG_ERROR`（语义校验/编译）| `UNSUPPORTED_OPERATOR` | `INPUT_LIMIT` | `TIMEOUT` | `OOM` | `SOURCE_ERROR` | `INTERNAL`。L1 的 `{ok:false, errors:[...]}` 校验响应保持不变（`parse_and_validate` 仍是独立入口）。

**能力降级声明方式**：契约保留降级形态——若某构建不含执行 chunk，`execute: false` + `execute_caps: null` + 顶层 `degrade_reason`（人话字符串）声明降级——前端据 `execute` 布尔渲染「真跑面板」或既有诚实降级卡，SHALL NOT 出现第三种半启用态。

## 2. 运行 API

```
run_pipeline(config_yaml: string, input_jsonl: string) -> RunResponse
```

- L1 的 `run_sample` 占位由 `run_pipeline` 接管（占位导出已移除）。
- `input_jsonl`：JSON Lines 输入（\n 分隔，空行忽略）；空串 = 数据来自配置自身的 `generate`/`memory` 源。非空时替换源数据（配置声明的源 codec 照常应用）。行数超软界（1 万）SHALL 以 `input_truncated: true` 继续执行至硬界（10 万）；超硬界或总字节超 `max_payload_bytes`（8MB）SHALL 返回结构化 `INPUT_LIMIT` 错误，SHALL NOT 开始执行。
- 执行 SHALL 在 Web Worker 内进行（主线程零阻塞）；Rust 侧执行器在行边界推进检查时间预算（5000ms，超时结构化 `TIMEOUT` 并保留部分结果）与线性内存预算（256MB，超限结构化 `OOM`）。模块本身经 lld `--max-memory` 在链接期钉死同一上限——守卫漏判时最坏结果是 Worker trap，SHALL NOT 出现 tab 崩溃。
- 一期执行器为同步单趟回放（沙箱无 tokio 异步运行时；`std` 时钟在 wasm32 上 panic——时间读数走 `js_sys::Date`）：配置经与 L1 同源的 parse/validate/compile，算子组件经内核同源 `StreamJobAdapter` 构建，逐行驱动。

## 3. 统一结果信封 `RunResponse`

```json
{
  "status": "ok",
  "input_truncated": false,
  "outputs": {
    "<stream_id>": { "rows": 998, "truncated": false, "sample": [ { "...": "前 capture_rows 行原文" } ] }
  },
  "dlq": [
    { "ts": 1765600000000, "stage": "processor:json_to_arrow", "code": "transform_error", "message": "invalid number at line 3", "row_ref": 3 }
  ],
  "error": null
}
```

v1.0 草案 → v1.1 的落地修订：**dlq 条目的 `stage`/`code` 直接沿用引擎 DLQ 信封列**（`__dlq_operator` / `__dlq_error_kind`，与原生 `error_output` 同一构建器 `build_envelope_batch` 产出）：

- `stage` = 信封算子标签：`processor:json_to_arrow` / `codec:json` 等；
- `code` ∈ `parse_error | transform_error | sink_error | timeout`（引擎 `dlq_error_kind` 映射，小写）；
- `row_ref` = 1 基输入行号（执行器附加）；`ts` = `__dlq_timestamp_ms`。

- `status: "ok" | "error"`：**死信不改变 status**——脏行进 `dlq` 且主流程不中断（一期核心叙事：浏览器内真实展示「脏行进死信、好行继续流动」）。`status:"error"` 仅用于结构化失败（越界/资源/不支持/源错误）；`TIMEOUT`/`OOM` 的响应仍携带部分 `outputs`/`dlq` 便于调试。
- **`__capture_*` 采集 sink**：`stdout` 输出采集至多 `capture_rows`（1000）行原文（`sample`），超出置 `truncated: true`；`drop` 输出只汇总计数（`rows`），无 `sample`、`truncated` 恒为 false。
- 源 codec 的非 `fail` 策略（`on_error: dlq|drop`）走引擎的隔离解码器：坏行以 `__arkflow_row_error`/`__arkflow_row_payload` marker 行随好行返回，执行器在进图前分流——`dlq` 策略进死信（`code:"parse_error"`）、`drop` 策略静默丢弃，与原生 source loop 同语义。

## 4. 验收锚点（已验证）

1. `capabilities` 在 L2 构建下返回 `execute:true` 与 `execute_caps`（无 caps 即为前端判定的 drift 信号）；降级构建保持 `execute:false` + `degrade_reason`。
2. 正常管道：1000 行输入 → 输出行采样 + 计数正确；脏行进 `dlq` 且主流程不中断。✅ Node 真 WASM 冒烟 11 态全绿（`ci/smoke.mjs`）。
3. 越界：输入超硬界 / payload 超 8MB → `INPUT_LIMIT`（执行前拒绝）；执行超 5s → `TIMEOUT`（行界结构化终止，部分结果保留）；内存超 256MB → `OOM`（行界守卫 + 链接期硬顶）。无 tab crash。
4. 错误行列定位与 L1 同构（YAML 语法错 `PARSE_ERROR` 带 line/column，同一提取逻辑）。
5. 体积实测：wasm-opt -Oz 后 gzip 1,662,375 字节（1.59 MB；L1 为 1.52 MB）——2 MB 预算门维持不变。

## 5. 明确不做（一期遗留）

`vrl` 算子（上游 v0.37 无条件依赖 `zstd(C)`，不强 fork）、`python`（CPython）、网络类 source/sink（浏览器无意义）、持久化（durable 状态）。窗口/聚合/多流扇入由二期接手（§6）。

## 6. 二期（v1.2）：全部 10 个纯内存组件 + 双 chunk 交付

### 6.1 双 chunk（base / heavy）

DataFusion 执行引擎 + protox/prost-reflect 使全量组件面无法塞进 2.0MB 预算。交付形态为**同一 crate 的两个构建产物**：

- **base chunk**（默认构建）：一期的注册面与 preflight 白名单**逐字节不变**（8 个 operators）。预算 ≤ 2.0MB gz（wasm.yml 与 docs chunk 管线双门）。越界组件返回结构化 `UNSUPPORTED_OPERATOR`，消息注明「需要重型执行 chunk」。
- **heavy chunk**（`--features phase2`）：注册并执行全部 17 个浏览器可行组件 + `__dlq_*`（`execute_caps.operators` 17 名）。体积如实记录（本次实测见 §6.5），**不设预算门**——它按需懒加载。

`capabilities.execute_caps.operators` 按构建如实声明可执行集。**前端路由规则**（Playground 与 preset 校验一致）：配置引用的组件（DAG 节点的 `component` + 源节点 `meta.codec` 的 codec 类型）任一超出 base operators → 懒加载 heavy chunk 后整流程（validate/DAG/execute）都在 heavy 引擎上重跑。加载失败呈现诚实错误卡；SHALL NOT 出现第三种半启用态。

### 6.2 各组件执行语义（与 native 的差异面）

- **processor `batch`**：按行数批量 + EOS `finish()` 排空。空闲超时触发器（`timeout_ms`）native-only——`std::time::Instant` 在 wasm32 panic（generate 节奏门同型 divergence），wasm 构建下 count 触发 + EOS 排空照常工作。
- **codec `debezium_json` / `protobuf`**：作为 source codec 走 `run_pipeline` 的 codec 路径（含 §source-codec 的 marker 分流；protobuf codec 接收真线格式字节）。protobuf 的 schema 入口见 §6.4。
- **buffer `memory`**：与内核一致——stream 编译时 memory buffer 即 no-op（bounded channel 已承担缓冲），沙箱执行无额外算子。
- **buffer `tumbling_window` / `session_window`**：见 §6.3。
- **input `multiple_inputs`**：组件自身的 tokio reader 任务（spawn + flume）在沙箱不可用；沙箱以**确定性 round-robin**（按声明顺序逐批轮转、各自读到 EOF、最后一个 EOF 结束聚合）驱动经真实 `InputConfig::build` 构建的 generate/memory 子输入。子输入类型超出 generate/memory → preflight `UNSUPPORTED_OPERATOR` 指名拒绝。
- **processor `sql`**：纯内存 DataFusion。三个 wasm32 解锁点：(a) chrono `wasmbind`（`SessionContext::new` 的 `Utc::now()` 走 `js_sys::Date`）；(b) `context_pool` 获取截止时钟 wasm gate（沙箱顺序获取，池耗尽 fail closed）；(c) 执行器在 tokio current-thread 运行时（无 time/io driver）上驱动组件 future——DataFusion 执行运行时（`datafusion-common-runtime::JoinSet`）需要 tokio context。组件构造（preflight）保持在运行时**之外**（memory input 的构造期 codec 解码拒绝 current-thread context）。
- **generate 节奏门**：`paced` 在**构造期**判定（live kernel 在 tokio 链任务内构造 → paced；沙箱在运行时外构造 → 立即投递）。
- **processor `protobuf_to_arrow` / `arrow_to_protobuf`**：protox/prost-reflect 纯 Rust 栈，schema 入口见 §6.4。

### 6.3 窗口：事件时间确定性执行（与 legacy buffer 的语义面）

stream 的窗口 buffer 编译为 JobSpec Window 算子后，沙箱经内核公开的 `replay_window_operator` 构建同一列式窗口算子（反序列化 + validate 与 graph builder 同路径；无 journal、无 late-event route）。**执行器覆盖**：`trigger=watermark`、`legacy_payload=false`——watermark = 已见事件时间戳（buffer 配置 `time_field`/`timestamp_field` 列，批内最大值）的单调 max，窗口越过末端即发射，EOS `finish()` 排空未发射窗口。SHALL NOT 依赖真实 sleep 或墙钟。

**输出形态**：窗口聚合行（`window_start`/`window_end`/`key`/`count`/`sum`/`min`/`max` + `__arkflow_window_update`），聚合列由 buffer 配置 `aggregate_fields` 决定。这与 legacy processing-time buffer 的「拼接原始行」契约**不同**：legacy 形态在 watermark 触发下退化为越界后逐行发射（legacy `windows_for` 恒返回单槽 `(0, size)`），无法表达事件时间对齐；聚合行是内核 Job DAG 窗口的原生形态。需要透传行的用户用 `batch` processor 补位。

**状态**：`InMemoryStateBackend`（无持久化面）。durable 状态声明在 stream 编译层即被拒绝（durable Window 需要 checkpoint 规格说明）；沙箱 `build_window_stage` 再防御性拒绝 durable。迟到/无效时间戳行按内核默认 Drop 策略静默丢弃。

### 6.4 Protobuf 的内联 schema 入口

`protobuf` codec、`protobuf_to_arrow`、`arrow_to_protobuf` 的配置新增（native/wasm 共享，native 用户同样可用）：

- `schema_text`：内联 .proto 源文本——protox 内存编译（`Compiler::with_file_resolver` + 内存 resolver + `GoogleFileResolver` 链），无临时目录、无文件系统依赖（浏览器唯一可行入口）；
- `descriptor_base64`：base64 编码的序列化 `FileDescriptorSet`（prost 二进制）。

解析优先级：`schema_text` > `descriptor_base64` > `proto_inputs`（本地文件路径，native 流程不变、降为可选）。三者 MUST 至少提供其一。

### 6.5 实测体积（wasm-opt -Oz 后 gzip -9）

- base chunk：**1,684,051 bytes（1.61 MB）**——预算 ≤ 2.0MB 维持（一期 1,662,375；增幅来自白名单/注册面、DAG 源节点 codec meta 与 DLQ 信封的二期条目）。
- heavy chunk：**6,961,697 bytes（6.64 MB）**——按需懒加载，不进首包。

### 6.6 验收锚点（已验证）

1. Node 真 WASM 冒烟：base 12 态（一期 11 + #1467 own-source codec-DLQ）+ heavy 20 态全绿（`ci/smoke.mjs`，`--heavy`）。heavy 含官网 Quickstart 默认配置端到端真跑（SQL 过滤真执行）。
2. 宿主测试：`cargo test`（base 13）与 `cargo test --features phase2`（25）全绿；窗口对齐（3 个 tumbling 聚合、session gap 关闭）、整批聚合（batch_size=4 → count=4）、protobuf 内联往返、扇入交错均断言。
3. 越界语义：base 构建对越界组件结构化 `UNSUPPORTED_OPERATOR`（消息指明 heavy chunk）；heavy 构建对不可驱动子输入/非白名单 processor 仍结构化拒绝。
4. docs 站 preset 校验升级为**真执行**：8 个 preset 按路由规则在对应 chunk 上 `run_pipeline` 通过（含新 sql/protobuf/debezium/扇入/tumbling preset）。
