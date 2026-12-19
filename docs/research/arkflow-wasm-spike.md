# arkflow-wasm 浏览器沙盒技术可行性 Spike

> 状态: 调研完成（2026-12-12）。基线 origin/main（8710cd18）。
> 验证代码留存于 spike 分支 `chenquan/arkflow-wasm-spike`（含全部编译改动与 Node 冒烟脚本），**不进 main**。
> 本报告是 main 上的唯一交付物。

## 0. 结论速览（TL;DR）

| 层级 | 结论 | 依据 |
| --- | --- | --- |
| **L1**（EngineConfig 解析 + Schema/语义校验 + JobSpec DAG 导出） | **可行，值得做** | 三条核心 API（`from_yaml_str` / `validate_config` / `compile_engine_streams`）全是 pub、同步、string-in/string-out 的纯函数；wasm32-unknown-unknown 实测**编译零错误**并在 Node WASM 运行时跑通（parse/校验/DAG 四项冒烟全过）；gz 包体实测 **1.52 MB**（含 datafusion 最小集，见 §2.4） |
| **L2**（纯内存算子子集：json_to_arrow + vrl + 轻量 SQL） | **有条件可行**；SQL 编译面已证可行、执行面待调参；vrl 被 zstd(C) 阻断需上游/工具链二选一 | 见 §3 |
| **两 chunk 拆分** | **建议拆** | L1 与 L2 包体量级差异大，文档站首屏只需 L1；拆分把 vrl/SQL 的不确定性限制在 L2 chunk 内 |

一句话：**L1 是一条「几乎没有拦路虎」的路**——引擎的校验/编译面本来就是纯函数形态，全部工作量集中在依赖表的目标化（target-scoped dependency tables）、一个 3 行的 arrow-ipc fork 和 6 处 cfg 门（都是运行时专用路径）。**L2 的算子子集多数成员已无阻断，vrl 与 SQL 执行期是两个需要单独决策的点。**

---

## 1. 背景与目标

文档站计划提供浏览器内零后端的真引擎 Playground（对齐 Stripe/DuckDB/Vercel 的文档体验）。两期设定：

- **L1**：`EngineConfig` 解析 + Schema/语义校验（含精准错误行/列定位）+ JobSpec DAG 节点/边 JSON 导出；
- **L2**：纯内存算子子集（`json_to_arrow` + `vrl` + 轻量 SQL/DataFusion 子集）编入 WASM，样本 JSON → 真实 Arrow 行 + `__dlq_*` 死信行。

本 spike 回答四个问题：L1 可行性实测（§2）、L2 阻断评估（§3）、代码组织建议（§4）、工期与风险（§5，含「不值得」选项）。

**红线遵守情况**：主干（origin/main）零改动；全部验证代码只在 spike 分支；下文严格区分「实测」与「推断」。

---

## 2. Q1 — L1 可行性实测

### 2.1 L1 的真实代码面（结论：天然适合 WASM）

| 能力 | 入口（全部 `pub`，全部同步） | 说明 |
| --- | --- | --- |
| 解析 | `arkflow_core::config::EngineConfig::from_yaml_str(&str)` | 纯内存，serde_yaml 错误自带 `line/column`；`${secret}` 引用走 `secret::resolve_document` 值树，同样纯内存 |
| 深度校验 | `arkflow_core::configuration::validate_config(&EngineConfig)` | 与 `--validate`/控制面**同一条路径**：语法、Stream/Job 身份、spec+图检查、组件构造干跑（不启动任务、不开 WAL） |
| DAG 导出 | `arkflow_core::executor::stream_compiler::compile_engine_streams(&config)` | `StreamConfig → JobSpec` 确定性编译；`JobSpec` 全量 `Serialize`，`serde_json::to_string` 即节点/边 JSON |
| 组件注册 | `register_input_builder` / `register_output_builder` / … | **运行时注入的注册表**（`RwLock<HashMap>`），由 `arkflow_plugin::initialize()` 灌入——wasm 构建可注册自己的子集，**核心无需重构** |

关键架构事实：校验逻辑不是散落的副本而是一个函数（`validate_config`），wasm 调它 = 与原生二进制**零漂移**（这决定了 §4 的组织方案）。

**精准行/列定位**：serde_yaml 的 `Display` 直接携带 `at line N column M`（非法缩进/tab/类型错误均有定位，host 测试断言过 `line 2`）；TOML 走 span→行列换算；JSON 自带 line/column。控制面路径（`ConfigCandidate::parse`）还有统一的 `ConfigIssue.path = "line X, column Y"` 结构，playground 直接复用。

### 2.2 wasm32-unknown-unknown 的两条硬约束（点名，对应「零 CGO」要求）

1. **macOS 的 Apple clang 没有 wasm target**：任何 vendored C 的 `*-sys` crate 在 macOS 构建机上**根本无法编译**（实测错误：`No available targets are compatible with triple "wasm32-unknown-unknown"`）。Linux CI 的 LLVM clang 有 wasm target，但——
2. **wasm32-unknown-unknown 无 libc malloc**：即使 clang 把 C 编成 wasm 目标码，链接期 `malloc/free` 无提供者（wasi-libc 只服务 wasip1，浏览器不能直接跑 wasip1）。⇒ **浏览器 WASM 构建必须做到依赖图零 C**，任何新 C 依赖（rdkafka/duckdb/rusqlite/…）对浏览器 WASM 都是天然禁区。

### 2.3 依赖排雷清单（全部实测，全部落在 spike 分支）

处置手段只有三类，且**原生构建逐字节不变**（`cfg(not(target_family="wasm"))` 表 re-arm 原依赖；feature 解析按 target 隔离）：

| # | 阻断 | 进入 wasm 图的路径 | 处置（spike 分支已验证） |
| --- | --- | --- | --- |
| 1 | **zstd-sys(C)** | datafusion default feature `compression` → async-compression → zstd | core wasm 表：`datafusion = { version="54.1", default-features = false }`（workspace 条目钉死 default-features，成员侧减不掉——与根 Cargo.toml 里 arkflow-plugin 条目同一坑，必须用字面量声明绕开继承） |
| 2 | **zstd-sys(C)**（第二条路） | `datafusion-common`/`datafusion-datasource-arrow` **无条件**启用 `arrow-ipc/zstd`；features 只能加不能减，下游无解 | `[patch.crates-io] arrow-ipc` → 3 行 fork（去掉 optional zstd 依赖、`zstd` feature 置空；crate 自带 `cfg(not(feature="zstd"))` 回退臂自动生效；`lz4_flex` 纯 Rust 保留）。原生引擎从不走 zstd IPC 压缩（WAL 用无压缩 StreamWriter），行为不变 |
| 3 | **mio 1.x 无 wasm 实现** | tokio workspace spec `features=["full"]` → net/process/signal → mio | core wasm 表：tokio `default-features=false, features=["sync","macros","io-util","rt","time"]`（time 模块本身无 wasm 门，可编译） |
| 4 | tokio::net / tokio::signal / tokio-rustls 类型（源码引用） | `executor/remote/`（TCP data plane + TLS）、`engine/mod.rs` 信号监听 | **6 处 cfg 门，全部是运行时专用路径**（分布式 TCP data plane、进程信号），L1/L2 校验/编译路径从不经过：`bind_tcp`、live-edge 的 TcpEdgeTransport 构造分支（wasm 下显式报错）、`TcpEdgeTransport`/`DataPlaneTlsConfig` TLS 字段与 impl、cert-SAN 校验、signal watchers（加 `not(any(unix,windows))` 臂）、`build_otel_layer`（见 #6） |
| 5 | **aws-lc-sys(C)** | rustls 默认 provider `aws_lc_rs`（经 tokio-rustls 默认特性带进图；即便 ring 的 C 核也在 macOS 上无 wasm clang） | rustls 栈整体（rustls/tokio-rustls/rustls-pemfile/x509-parser）移入 native 表；wasm 无 TLS data plane |
| 6 | reqwest wasm API 缺 `Response::chunk()` | opentelemetry-otlp → opentelemetry-http（reqwest-client） | opentelemetry-otlp 移入 native 表 + `build_otel_layer` cfg 双版本（wasm 返回 no-op 层）→ wasm 构建是 tracing-only 日志（playground 正合适） |
| 7 | getrandom 0.3 拒绝 wasm32-unknown-unknown | rand → getrandom | wasm 表加 `getrandom = { features=["wasm_js"] }` + 目标专属 rustflag `--cfg getrandom_backend="wasm_js"`（`.cargo/config.toml` 只作用于 wasm32-unknown-unknown） |
| 8 | parquet `AsBytes` trait 在 lib.rs 是**隐性承重**（`Bytes::as_bytes()` 靠它解析） | core lib.rs 一处调用 | 调用点改为 `as_ref()`（AsRef<[u8]>，语义等价），trait import 删除——**原生行为不变** |

最终结果：`cargo check -p arkflow-wasm --target wasm32-unknown-unknown` **0 error**（剩余为 wasm 下未用变量的 warning，属后续清理）；`cargo check -p arkflow-core`（原生）0 error。

> 每一处处置都在 spike 分支留下注释（指向本报告）；#2 的 fork 放在 `crates/arkflow-wasm/spike/arrow-ipc-fork`（Apache-2.0，注明 fork 来源与 3 行 diff）。

### 2.4 最小可编译验证（实测）

- 工具链：rustc/cargo 1.100.0，target `wasm32-unknown-unknown`（rustup），wasm-opt 122（binaryen 预编译版）。
- 产物：`crates/arkflow-wasm`（cdylib，3 个 C-ABI 导出：`arkflow_parse_config` / `arkflow_validate` / `arkflow_dag_export`；裸 `extern "C"` 不引 wasm-bindgen，让包体贴近引擎真实 footprint）。
- 行为验证两路：
  1. **host 测试 5/5 通过**（`tests/host_check.rs`）：解析+默认值、深度校验（含组件构造干跑与未知组件报错）、DAG 导出（operators/edges 断言）、错误行/列断言；
  2. **Node 23 真实 WASM 运行时冒烟**（`spike/smoke.mjs`，直接实例化 cdylib）：parse / validate / dag_export / 错误定位四项全过——**引擎 L1 逻辑在 WASM 运行时真实跑通**，不是「能编译」而已。
- 包体实测（构建命令与完整日志见 PR 描述）：

| 阶段 | 体积 |
| --- | --- |
| cargo build（wasm-release: opt-level=z, thin LTO, codegen-units=16, panic=abort, strip） | 8,247,779 B（7.86 MB） |
| `wasm-opt -Oz --all-features` | 5,560,892 B（5.30 MB） |
| `wasm-opt -Oz` + `gzip -9` | **1,592,642 B（1.52 MB）** |
| （对照：raw + `gzip -9`） | 1,716,212 B（1.64 MB） |

冒烟结论（Node 23 实测输出）：`PASS parse_config / PASS parse error line-column / PASS validate (deep, component construction) / PASS dag_export → SMOKE OK`；DAG 内容 `{"id":"playground","operators":["source:source","sink:sink"],"edges":["source->sink"]}`。附注：`wasm-opt` 需 `--all-features`（Rust 产物使用 post-MVP 特性）；模块携带 getrandom(wasm_js)→wasm-bindgen 占位 import，冒烟以可审计 stub 注入（L1 路径不触达，触达即失败），生产 embedder 由 wasm-bindgen 胶水接管。

- **原生回归验证**：`cargo test -p arkflow-core` **1339 passed / 0 failed**（4 ignored）——全部 cfg 门与 lib.rs 替换对原生行为零影响。

### 2.5 L1 遗留事项（不是风险，是已知账）

- **core 携带 datafusion**：即便最小特性，wasm 图里仍有 datafusion 的 common/expr/physical-plan 等子 crate——包体大头。彻底切掉需把 core 内 **39 个文件**的 `datafusion::arrow` 引用改为直连 `arrow-*`（机械但量大）。**建议首期接受现状**，把该重构列为后续减包项（1.52 MB 的现状已经可用，这不是第一优先级）。
- **上游漂移**：datafusion/arrow 升级可能改 feature 拓扑，fork 要跟。fork 仅 3 行，靠 §4 的独立 wasm CI job 兜底报警。
- wasm build 的 unused-var warnings（cfg 门后原生专用变量）——落地时清理。

---

## 3. Q2 — L2 可行性评估

### 3.1 算子子集逐 crate 排查

| 算子/组件 | 依赖 | wasm 可行性 | 备注 |
| --- | --- | --- | --- |
| `json_to_arrow`（processor） | serde_json + arrow-json + arrow | **可行**（arrow 全家已在 L1 图内编译通过；arrow-rs 本身有 wasm CI） | L2 核心算子，风险最低 |
| 输入 `generate` / 输出 log 类 | core trait + 内存实现 | **可行**（spike 的 dummy builder 已示范注册表注入路径） | 样本 JSON → Arrow 行 → `__dlq_*` 死信行的完整链路无 C 依赖 |
| 轻量 SQL（datafusion 子集） | datafusion 最小特性 | **编译可行**（L1 图内已含并实测）；**执行面未实测** | datafusion 自身 tokio 特性请求为 `macros/rt/sync`——**没有 net**（重大利好）；风险在执行期 spawn/time（浏览器需 tokio `js` feature 或单线程 LocalSet），属工程调参而非硬阻断 |
| `vrl`（processor） | vrl 0.37：`stdlib` → `stdlib-base` **无条件 `dep:zstd`** | **被阻断**（zstd-sys 是 C，§2.2 两条硬约束全中） | vrl 对 wasm 有认知（给 zstd 传 `"wasm"` feature、vector 有 wasip1 目标），但那条路依赖 wasi 工具链。unknown-unknown 下三条出路：① wasi-sdk/LLVM clang + malloc shim（C-in-wasm，能跑但引工具链负担）；② 向 vrl 上游提 PR（把 zstd 函数从 stdlib-base 拆成可选组）；③ fork vrl（不推荐，stdlib-base 面太大） |

### 3.2 硬阻断 crate（结论：全部已被插件 feature 分区隔离在默认图外）

`rdkafka`（librdkafka C+cmake）、`duckdb`（C++ 巨物，本机原生都编不过）、`sqlx`、`mongodb`、`pulsar`、`pyo3`、`tokio-tungstenite`、`async-nats`、`lapin`、`rumqttc`、`tokio-modbus`、`hdfs-native-object-store`、`iceberg-*`——全部在 `connectors-*` optional features 后面。`arkflow-plugin` 的 `--no-default-features` 就是现成的「纯内存子集」入口（`engine-minimal` meta-feature 即为此设计）。

**但注意（已实测）**：插件基座（`--no-default-features`）在 wasm 上**仍编译失败**，错误集中在 mio 的 `sys::tcp/udp`/`Selector`/`Events`——基座无条件携带的 `axum`（http_server/http_get 组件）→ hyper → tokio-net → mio 在 wasm 下编不过。**L2 落地需要给插件补一层目标化依赖表**（axum 等挪进 `cfg(not(wasm))` 表 + 对应组件源码 cfg），模式与 core 完全相同、机械量中等。这是 L2 的已知工作量，不是风险。

### 3.3 包体量级与 chunk 拆分

- L1 实测 gz **1.52 MB**（含 datafusion 最小集——比预估小得多；若 §2.5 的 39 文件重构做了还能更小）。
- L2 增量：vrl（若走 C 工具链，zstd 静态码 +1-2 MB raw）；SQL 执行面（物理计划已在 L1 图内，增量主要是 functions 集）。**预估 L2 完整 chunk gz 3-8 MB 量级（以 L1 实测为基数外推，推断值）**。
- **建议拆两个 chunk 按需懒加载**：首屏只载 L1（校验+DAG 可视化秒开）；点「Run」再拉 L2 chunk 执行算子。两 chunk 共享 L1 的解析/校验结果（JSON 接口天然解耦）。这也把 vrl/SQL 的不确定性限制在 L2 内，不阻塞 L1 上线。

---

## 4. Q3 — 代码组织建议

**推荐：新增独立 crate `crates/arkflow-wasm`（workspace 成员）+ core/plugin 的目标化依赖表；不用 feature flag 条件编译进现有二进制。**

理由：

1. **零漂移有结构性保证**：wasm crate 依赖 `arkflow-core`（path），校验/DAG 导出**直接调用** `configuration::validate_config` / `stream_compiler`——不存在第二份逻辑可漂移。feature flag 方案会在 `arkflow` 二进制里长出 wasm 分支，与 CLI/server 代码纠缠。
2. **cdylib 不该出现在原生二进制里**：`crate-type=["cdylib","rlib"]` 的产物形态与 CLI 完全不同；独立 crate 让原生路径零感知。
3. **常规 CI 白嫖逻辑测试**：workspace 成员 → `cargo test --workspace --all-targets` 天然覆盖 wasm crate 的 host 侧行为测试（同一份逻辑、host 执行，代价近零）；`cargo clippy --workspace` 照常管住它。
4. **wasm target 构建走独立 job**：`workflow_dispatch` 手动 + 可选 nightly/label 触发，跑 `cargo check/build -p arkflow-wasm --target wasm32-unknown-unknown`（Linux runner 自带 wasm-capable clang，但本方案依赖图零 C，无需 C 工具链）+ wasm-opt + 冒烟脚本 + **包体阈值告警**。该 job 同时是**漂移警报器**：主干任何改动弄坏 wasm 可编译性（新组件引入 C 依赖且没进 feature 分区、core 新引 tokio::net 等），job 红灯——比 review 纪律可靠。
5. **产物发布**：CI 把 `.wasm`(+gzip) 作为 artifact 传给文档站静态资源（或 GitHub Release），仓库不存二进制。

零漂移的最后一环——**对齐测试**：wasm crate 的 host 测试已含 5 个案例（合法/语法错/未知组件/DAG 结构/图断裂），断言与 `--validate` 同构（同一函数天然同构；测试防的是未来有人把 wasm 调用面改成复制逻辑）。

---

## 5. Q4 — 工期估算与最大风险

### L1（解析+校验+DAG 导出上线文档站）

- **估算：1.5–2 周**（1 人）。构成：wasm crate 正式化（wasm-bindgen 化 + 错误结构 JSON 化 + panic hook + console_error_panic_hook）~3 天；插件子集注册表（playground 组件白名单 + 文档元数据）~3 天；文档站接入（懒加载、编辑器、DAG 可视化复用 console 组件）~3 天；独立 CI job + 包体预算 + fork 巡检 ~2 天。
- **最大风险**：上游漂移（datafusion/arrow 升级改 feature 拓扑 → fork/tokio 表要跟）与包体回涨（core 依赖集扩大）。两者都被「独立 wasm job + 包体阈值」覆盖为可警报项，不是暗雷。
- 诚实评估：**没有「不值得」的理由**。改动面小（core 两个 Cargo 表 + 1 个 3 行 fork + 6 处运行时路径 cfg + 1 个新 crate），主干风险≈0（原生 `cargo check -p arkflow-core` 全绿 + `cargo test -p arkflow-core` 1339/0；cfg 门全部位于分布式 TCP data plane / 进程信号 / OTel 导出这些浏览器本就用不到的路径）。

### L2（纯内存算子子集）

- **估算：3–5 周**（1 人）。构成：插件目标化依赖表 + axum 拆分 ~1 周；json_to_arrow/generate/log 链路 + `__dlq_*` 死信行 ~1 周；SQL 子集执行期浏览器适配（tokio js/LocalSet、内存上限守卫）~1–2 周；vrl 出路（上游 PR 或 C 工具链二选一）~1 周（含等待/沟通）。
- **最大风险（点名）**：
  1. **vrl 的 zstd**（硬阻断二选一：上游 PR 周期不可控 vs wasi-sdk/llvm+malloc shim 的 C-in-wasm 工具链负担）；
  2. **datafusion 执行期在浏览器**（编译已证可行，tokio time/net 执行路径需要运行时适配，未探明工程量）；
  3. 插件基座 axum 拆分的主干评审成本（动插件 Cargo 结构，建议走 openspec 小 change）。
- 诚实评估：**json_to_arrow + DLQ 链路值得做**（无阻断、演示价值最高）；**vrl 与 SQL 是「按需评估」项**——若 vrl 上游短期不收 PR 且不想背 C 工具链，L2 v1 可以只上 json_to_arrow（+generate/log），SQL/vrl 留到条件成熟。**不建议**为了「全算子」强行 fork vrl。

### 总体判断

两期拆分正确：L1 全绿可上；L2 按算子分层推进、每层独立可交付。唯一否定性结论在工具链层面：**浏览器 WASM 与任何 vendored C 依赖不兼容**（macOS 无 wasm clang；unknown-unknown 无 malloc）——这是目标约束而非 arkflow 的问题；arkflow 的插件 feature 分区恰好天生适配这个约束。

---

## 6. 验证留档

- spike 分支 `chenquan/arkflow-wasm-spike`（基线 origin/main 8710cd18，已推送）：
  - `crates/arkflow-wasm/`：cdylib + host 测试（5/5）+ `spike/smoke.mjs`（4/4 SMOKE OK）+ arrow-ipc fork
  - `crates/arkflow-core/`：目标化依赖表 + 6 处运行时路径 cfg 门 + lib.rs 一处 AsRef 替换
  - `.cargo/config.toml`：wasm 目标专属 getrandom rustflag
  - 完整验证记录（编译日志 / 包体数字 / 冒烟输出）：见报告 PR 描述
- 本报告：本 PR（`docs/research/arkflow-wasm-spike.md`，main 上唯一交付物）
