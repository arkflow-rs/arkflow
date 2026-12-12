# WASM L2 第一期执行契约（execute sandbox）—— v1.0 DRAFT

> 状态：契约草案（双向对齐基线：S2-B 前端渲染层 ⇄ L2 Rust 实现）。定稿后随 `crates/arkflow-wasm` 实施入档。对齐 S2-A 先例（L1 JSON 接口契约先于实现）。上游 L1 契约见 `crates/arkflow-wasm/src/lib.rs`（`capabilities` / `parse_and_validate` / `export_dag`）。
>
> 一期范围（最小惊艳闭环）：`json_to_arrow` + `generate` + `__dlq_*` 死信链路浏览器真跑。**不做**：`vrl`（上游 v0.37 无条件依赖 `zstd(C)`，不强 fork）、DataFusion SQL（浏览器 tokio 适配留后续）。

## 1. capabilities 扩展

L1 `capabilities()` 已含 `execute: false` 占位。L2 第一期翻真并扩展：

```json
{
  "validate": true,
  "dag": true,
  "execute": true,
  "components": [ ... ],
  "execute_caps": {
    "operators": ["json_to_arrow", "generate", "__dlq_file", "__dlq_stream"],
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

**能力降级声明方式**：若工程首步验证 tokio 浏览器管线受阻，L2 SHALL 以 `execute: false` 保持 + `execute_caps: null` + 顶层新增 `degrade_reason`（人话字符串，如「浏览器异步运行时适配中，当前支持校验与 DAG」）声明降级——前端据 `execute` 布尔渲染「真跑面板」或既有诚实降级卡，SHALL NOT 出现第三种半启用态。

## 2. 运行 API

```
run_pipeline(config_yaml: string, input_jsonl: string) -> RunResponse
```

- `input_jsonl`：JSON Lines 输入（\n 分隔），超 `max_payload_bytes` 或行数超 `max_input_rows`（软界：L2 可内部二次采样至硬界并附 `input_truncated: true`；超硬界）SHALL 返回结构化 `INPUT_LIMIT` 错误，SHALL NOT 开始执行。
- 执行 SHALL 在 Web Worker 内进行（主线程零阻塞）；Rust 侧 SHALL 设置 WASM 线性内存预算 256MB 与执行时间预算 5000ms（异步管线的每个 await 点推进检查，超时即结构化终止）。

## 3. 统一结果信封 `RunResponse`

```json
{
  "status": "ok",
  "input_truncated": false,
  "outputs": {
    "<stream_id>": { "rows": 998, "truncated": false, "sample": [ { "...": "前 capture_rows 行原文" } ] }
  },
  "dlq": [
    { "ts": 1765600000000, "stage": "json_to_arrow", "code": "PARSE_ERROR", "message": "invalid number at line 3", "row_ref": 3 }
  ],
  "error": null
}
```

- `status: "ok" | "error"`：`error` 非 null 时结构为 `{code, message, line, col}`——行列定位与 L1 `ValidationError` 同构（YAML 语法错、配置校验错沿用 L1 既有响应，SHALL NOT 换格式）。
- **DLQ 语义（一期核心叙事）**：数据质量行（解析失败/过滤丢弃）进入 `dlq` 数组并**不中断主流程**——`__dlq_*` 死信链路在浏览器内真实工作，展示「脏行进死信、好行继续流动」。
- **`__capture_*` 采集 sink**：内置输出采集 sink，按流收集至多 `capture_rows`（1000）行原文，超出置 `truncated: true`——保证 Playground 展示输出行与死信行不撑爆内存。未配置 capture sink 的输出流 SHALL 汇总计数（rows）不采集原文。
- 超限/资源错误结构化：内存超预算 → `{status:"error", error:{code:"OOM", ...}}`；超时 → `code:"TIMEOUT"`——SHALL NOT 出现浏览器 tab 崩溃或无限挂死。

## 4. 验收锚点（L2 实施与前端共同依据）

1. `capabilities` 在 L2 构建下返回 `execute:true` 与 `execute_caps`；L1 构建路径保持 `execute:false` + `degrade_reason`。
2. 正常管道：1000 行输入 → 输出行采样 + 计数正确；脏行进 `dlq` 且主流程不中断。
3. 越界：输入超硬界 / payload 超 8MB / 执行超 5s / 内存超 256MB 各返回对应结构化错误码，无 tab crash。
4. 错误行列定位与 L1 同构（YAML 语法错用同一响应形状）。

## 5. 明确不做（一期）

`vrl` 算子、SQL/DataFusion 运行时、多流复杂编排、网络类 source/sink（浏览器无意义）、持久化。以上进入后续期（见 roadmap）。
