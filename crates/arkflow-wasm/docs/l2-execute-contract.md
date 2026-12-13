# WASM L2 有界回放契约 v1.2

`capabilities().components` 按 `kind/name` 区分 `execute`（可回放）、`subset`（受限回放）、`structure`（必填键与拓扑）和 `rejected`（废弃）。只有已显式接入真实构建器或流编译器的组件可回放。`parse_and_validate` 可返回 `ok: true` 和 `execution_blocker`，表示结构检查通过但不能执行。直接运行此类配置仍返回 `UNSUPPORTED_OPERATOR`；不连接服务，也不返回伪造行。

- 本地源：`generate`、`memory` 和只包含这些源的 `multiple_inputs`。子源分别解码，按轮次读取；某一路 EOF 不结束其他输入。JSON Lines 只可替换单一源。
- 编解码器：`json`、`debezium_json`。处理器：`json_to_arrow`、`arrow_to_json`、`batch`。输出：`stdout` 和 `drop`；`outputs[id].batches` 记录交付批数。
- 缓冲：`memory` 按统一编译器语义不插入算子。`tumbling_window`、`session_window` 使用内核处理时间窗口和当次内存状态。输入须有界；回放不等待生成器定时器，各处理器按图顺序在输入结束时排空，包括最后一个不足指定行数的批次。窗口重排后无法证明来源的死信不猜测 `row_ref`。排空失败返回 `PROCESSOR_ERROR`。
- 原六项上限保持不变，单个缓冲阶段的在途行另限 10,000 行和 8 MiB Arrow 数组。网页在独立 Worker 中运行，异常或卡死后终止 Worker，不让主线程承担执行。
- `processor/sql` 使用 DataFusion 的 sqlparser 解析器原语和 Arrow 原生算子，支持单表 SELECT、列别名、单个 WHERE 比较或 IS [NOT] NULL。查询 ≤ 4096 字节，投影列名 ≤ 64 个；不支持的语法不运行。列绑定或类型错误返回 `PROCESSOR_ERROR`。
- 按输入批次执行 COUNT(*)、COUNT(列)、SUM、AVG、MIN 和 MAX，支持单列 GROUP BY；数值聚合限 Int64/Float64，整数溢出报错，样本中的超出 JS 安全范围的整数以十进制字符串展示。批次之间不累计。
- 仅允许当前批次两个显式别名间的等值内自连接，分组和关联键支持 Int64、Utf8 和 Boolean。自连接输入限 1,024 行，先计算重复键的匹配总数和投影宽度，再按最多 10,000 对、8 MiB 物化。聚合和自连接最多投影 16 列；多源输入不是两张 SQL 表。
- 完整 SQL 查询、VRL、Python、需文件描述符的 Protobuf、网络与外部资源只做结构检查。`sliding_window` 仍拒绝。Job、WAL 和持久化状态不回放。下文是一期历史契约；上述 v1.2 条目优先。

---

## WASM L2 第一期执行契约（execute sandbox）—— v1.1（落地定稿）

> 状态：已实施（随 `crates/arkflow-wasm` L2 执行沙箱入档）。双向对齐基线：S2-B 前端渲染层（`docs/src/components/playground/wasmClient.ts` 的 `WasmRunResponse` 类型）⇄ L2 Rust 实现（`crates/arkflow-wasm/src/execute.rs`）。上游 L1 契约见 `crates/arkflow-wasm/src/lib.rs`（`capabilities` / `parse_and_validate` / `export_dag`）。
>
> 一期范围（最小惊艳闭环）：`json_to_arrow` / `arrow_to_json` + `generate` / `memory` + `stdout` / `drop` + `__dlq_*` 死信链路浏览器真跑（线性单流）。**不做**：`vrl`（上游 v0.37 无条件依赖 `zstd(C)`，不强 fork）、DataFusion SQL、窗口/聚合/_join 等非线性算子（一律 `UNSUPPORTED_OPERATOR` 结构化拒绝）。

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

## 5. 明确不做（一期）

`vrl` 算子、SQL/DataFusion 运行时、窗口/聚合/join 等非线性算子、多流编排、网络类 source/sink（浏览器无意义）、持久化。以上进入后续期（见 roadmap）。
