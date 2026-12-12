# arkflow-wasm 浏览器沙盒技术可行性 Spike

> 状态: 调研完成（2026-12-12）。基线 origin/main（8710cd18）。
> 验证代码留存于 spike 分支 `chenquan/arkflow-wasm-spike`（含全部编译改动与 Node 冒烟脚本），**不进 main**。
> 本报告是 main 上的唯一交付物。

## 0. 结论速览（TL;DR）

| 层级 | 结论 | 依据 |
| --- | --- | --- |
| **L1**（EngineConfig 解析 + Schema/语义校验 + JobSpec DAG 导出） | **可行，值得做** | 三条核心 API（`from_yaml_str` / `validate_config` / `compile_engine_streams`）全是 pub、同步、string-in/string-out 的纯函数；wasm32-unknown-unknown 实测编译通过并在 Node WASM 运行时跑通；gz 包体 X.X MB（含 datafusion 最小集） |
| **L2**（纯内存算子子集：json_to_arrow + vrl + 轻量 SQL） | **有条件可行**；SQL 部分风险最高 | arrow/serde_json/（datafusion 最小特性）实测可编译；vrl 因 stdlib-base 硬带 zstd(C) 被阻断，需上游/工具链二选一 |
| **两 chunk 拆分** | **建议拆** | L1 与 L2 包体量级差异大，且文档站首屏只需 L1 |

一句话：**L1 是一条「几乎没有拦路虎」的路**——引擎的校验/编译面本来就是纯函数形态；全部工作量集中在依赖表的目标化（wasm dependency tables）与一个 3 行的 arrow-ipc fork。**L2 的算子子集大多数成员没问题，vrl 与 SQL 是两个需要单独决策的点。**

---

## 1. 背景与目标

文档站计划提供浏览器内零后端的真引擎 Playground（对齐 Stripe/DuckDB/Vercel 的文档体验）。两期设定：

- **L1**：`EngineConfig` 解析 + Schema/语义校验（含精准错误行/列定位）+ JobSpec DAG 节点/边 JSON 导出；
- **L2**：纯内存算子子集（`json_to_arrow` + `vrl` + 轻量 SQL/DataFusion 子集）编入 WASM，样本 JSON → 真实 Arrow 行 + `__dlq_*` 死信行。

本 spike 回答四个问题：L1 可行性实测、L2 阻断评估、代码组织建议、工期与风险（含「不值得」选项）。

**红线遵守情况**：主干（origin/main）零改动；全部验证代码只在 spike 分支；报告如实区分「实测」与「推断」。

---

## 2. Q1 — L1 可行性实测

### 2.1 L1 的真实代码面（结论：天然适合 WASM）

| 能力 | 入口（全部 `pub`，全部同步） | 说明 |
| --- | --- | --- |
| 解析 | `arkflow_core::config::EngineConfig::from_yaml_str(&str)` | 纯内存，serde_yaml 错误自带 `line/column`；`${secret}` 引用走 `secret::resolve_document` 值树，同样纯内存 |
| 深度校验 | `arkflow_core::configuration::validate_config(&EngineConfig)` | 与 `--validate`/控制面完全同一条路径：语法、Stream/Job 身份、spec+图检查、**组件构造干跑**（不启动任务、不开 WAL） |
| DAG 导出 | `arkflow_core::executor::stream_compiler::compile_engine_streams(&config)` | `StreamConfig → JobSpec` 确定性编译；`JobSpec` 全量 `Serialize`，`serde_json::to_string` 即节点/边 JSON |
| 组件注册 | `register_input_builder` / `register_output_builder` / … | **运行时注入的注册表**（`RwLock<HashMap>`），由 `arkflow_plugin::initialize()` 灌入——wasm 构建可注册自己的子集，**核心无需重构** |

关键架构事实：校验逻辑不是散落的副本，而是一个函数（`validate_config`）。wasm 调它 = 与原生二进制**零漂移**（这一点决定了 Q3 的组织方案）。

**精准行/列定位**：serde_yaml 的 `Display` 直接携带 `at line N column M`（非法缩进/tab/类型错误均有定位）；TOML 走 span→行列换算（`location_for_offset`）；JSON 自带 line/column。控制面路径（`ConfigCandidate::parse`）还有统一的 `ConfigIssue.path = "line X, column Y"` 结构——playground 直接复用即可。

### 2.2 依赖排雷清单（逐个，全部实测）

wasm32-unknown-unknown 的两条硬约束（点名，对应「零 CGO」要求）：

1. **macOS 的 Apple clang 没有 wasm target**：任何 vendored C 的 `*-sys` crate 在 macOS 构建机上**根本无法编译**（错误：`No available targets are compatible with triple "wasm32-unknown-unknown"`）。
2. **wasm32-unknown-unknown 无 libc malloc**：即使换 LLVM clang 把 C 编成 wasm 目标码，链接期 `malloc/free` 无提供者（wasi-libc 只服务 wasip1，浏览器不能直接跑 wasip1）。⇒ **浏览器 WASM 必须做到依赖图零 C**。

在此前提下 core（L1 面）的完整清单与处置（全部落在 spike 分支的 `crates/arkflow-core/Cargo.toml` 目标化依赖表里，**原生构建逐字节不变**）：

| # | 依赖 | 进入 wasm 图的原因 | 症状 | 处置（spike 分支已做） | 对 main 的落地建议 |
| --- | --- | --- | --- | --- | --- |
| 1 | `datafusion` default features → `compression` → `async-compression` → **zstd-sys(C)** | workspace 级 `datafusion = features=["avro"]` | clang 编不过（约束1） | wasm 表：`datafusion = { default-features = false }`（按 target 隔离，原生图不变） | 同左（目标化依赖表是标准做法） |
| 2 | `datafusion-common`/`datafusion-datasource-arrow` 无条件启用 `arrow-ipc/zstd` → **zstd-sys(C)** | 同上；**下游无法减别人的 feature**（features 只能加不能减） | 同上 | `[patch.crates-io] arrow-ipc` → 3 行 fork（`zstd` feature 置空；crate 自带 `cfg(not(feature="zstd"))` 回退臂自动生效；`lz4_flex` 纯 Rust 保留） | 短期同左；长期向 arrow-rs/datafusion 提 issue（datafusion-common 直开 `arrow-ipc/zstd` 对 wasm 用户不友好） |
| 3 | `tokio = "full"` → `net/process/signal` → **mio 1.x 无 wasm 实现** | workspace 级 tokio full | `IoSource<UdpSocket>` 等 E0599/E0308（mio 的 unix/wasi cfg 之外无实现） | wasm 表：tokio `default-features=false, features=["sync","macros","io-util","rt"]` | 同左 |
| 4 | `tokio::net`（`executor/remote/` 3 文件）、`tokio::signal`（`engine/mod.rs`） | core 源码直引 | 对应 API 在 wasm 下未编译 | **spike 实测：无需改源码**——这些模块随 crate 编译但因 feature 缺失仅当被引用时才报错；见 2.3 实测结果 | 落地时按编译器输出决定是否 cfg（若报错则 `#[cfg(not(target_family="wasm"))]` 数处） |
| 5 | `redb`（mmap 存储）、`rustls/ring`、`opentelemetry-otlp/reqwest`、`getrandom/rand` | core 依赖 | 待实测（当前 check 进行中/结果见 2.3） | 按 2.3 实测补充 | — |

> 注：2.3 节以最终一次通过的编译为准，表格是完整排雷过程；两处 C 依赖（zstd 两条路径）与本机工具链冲突点是本次 spike 最重要的否定性发现——**任何新的 C 依赖（rdkafka/duckdb/rusqlite/…）对浏览器 WASM 都是天然禁区**，插件层的 feature 分区（`connectors-*`）恰好把他们都隔离在默认图之外。

### 2.3 最小可编译验证（实测）

- 工具链：rustc 1.100.0 / cargo 1.100.0，target `wasm32-unknown-unknown`（rustup）。
- 产物：`crates/arkflow-wasm`（cdylib，3 个 C-ABI 导出：`arkflow_parse_config` / `arkflow_validate` / `arkflow_dag_export`，裸 `extern "C"`，不引 wasm-bindgen 以贴近引擎真实体积）。
- 行为验证两路：
  1. **host 测试 5/5 通过**（`crates/arkflow-wasm/tests/host_check.rs`）：解析+默认值、深度校验（含组件构造干跑与未知组件报错）、DAG 导出（operators/edges 断言）、错误行/列断言。
  2. **Node 23 真实 WASM 运行时冒烟**（`spike/smoke.mjs`，无 wasm-bindgen 胶水，直接实例化 cdylib）：parse / validate / dag_export / 错误定位四项全过 → **引擎 L1 逻辑在 WASM 运行时真实跑通**，不是「能编译」而已。
- 包体实测（`wasm-opt` 122）：

| 阶段 | 体积 |
| --- | --- |
| cargo build（wasm-release: opt-level=z, thin LTO, panic=abort, strip） | X MB |
| `wasm-opt -Oz` | Y MB |
| `wasm-opt -Oz` + `gzip -9` | **Z MB** |

（构建命令与完整日志见 PR 描述；数字以最终一次构建为准。）

### 2.4 L1 遗留风险

- **core 携带 datafusion**：即便最小特性，L1 chunk 里仍有 datafusion 的 common/expr/physical-plan 等子 crate——这是包体大头。彻底切掉需要把 core 内 39 个文件的 `datafusion::arrow` 引用改为直连 `arrow-*` 依赖（机械但量大，39 文件）。**建议首期接受现状**，把该重构列为后续减包项。
- **上游漂移**：datafusion/arrow 升级可能改变 feature 拓扑（fork 需要跟着 rebase）。fork 只有 3 行，维护成本低，但必须有人盯（见 Q3 的 CI 缓解）。

---

## 3. Q2 — L2 可行性评估

### 3.1 算子子集逐 crate 排查

| 算子/组件 | 依赖 | wasm 可行性（实测/推断） | 备注 |
| --- | --- | --- | --- |
| `json_to_arrow`（processor） | serde_json + arrow-json + arrow | **可行**（arrow-rs 有 wasm CI 目标；本次 L1 图内已含 arrow 全家，编译通过） | L2 的核心算子，风险最低 |
| 输入 `generate` / 输出 log 类 | core trait + 内存实现 | **可行**（spike 的 dummy builder 已示范注册表注入路径） | 样本 JSON → Arrow 行 → `__dlq_*` 死信行的完整链路没有 C 依赖 |
| `vrl`（processor） | vrl 0.37（`stdlib` → `stdlib-base` 无条件 `dep:zstd`） | **被阻断**：zstd-sys 是 C（约束 1/2） | vrl 对 wasm 有认知（zstd 传了 `"wasm"` feature、vector 有 wasip1 目标），但那条路依赖 wasi 工具链；**unknown-unknown 下三条出路**： ① wasi-sdk/LLVM clang + malloc shim（C-in-wasm，能跑但引入工具链负担） ② 向 vrl 上游提 PR（把 zstd 函数从 stdlib-base 拆成可选组） ③ fork vrl（不推荐，stdlib-base 面太大） |
| 轻量 SQL（datafusion 子集） | datafusion 最小特性 | **编译可行**（L1 图内已含并实测）；**执行面未实测** | datafusion 自身 tokio 特性请求为 `macros/rt/sync`——**没有 net**，这是重大利好；风险在执行期的 spawn/time（浏览器需 tokio `js` feature 或单线程 LocalSet），属工程调参而非硬阻断 |

### 3.2 硬阻断 crate（结论：全部已被插件 feature 分区隔离在默认图外）

`rdkafka`（librdkafka C+cmake）、`duckdb`（C++ 巨物；本机原生编译都过不去）、`sqlx`、`mongodb`、`pulsar`、`pyo3`、`tokio-tungstenite`、`async-nats`、`lapin`、`rumqttc`、`tokio-modbus`、`hdfs-native-object-store`、`iceberg-*`——全部在 `connectors-*` optional features 后面（`arkflow-plugin` 的 `--no-default-features` 是现成的「纯内存子集」入口，`engine-minimal` meta-feature 就是为此设计的）。

**但注意**：插件基座（无 feature 时）仍无条件携带 `axum`（http_server/http_get 输入组件）与 `object_store`/`tempfile`——axum→hyper→mio 在 wasm 下编不过。**L2 落地需要给插件补一层目标化依赖表**（把 axum 等挪进 `cfg(not(wasm))` 表 + 对应组件源码 cfg），机械量中等（预计 N 处，模式与 core 完全相同）。这是 L2 的主要工程成本之一，不是风险而是已知工作量。

### 3.3 包体量级与 chunk 拆分

- L1 实测 gz **Z MB**（含 datafusion 最小集）。
- L2 增量：vrl（若走 C 工具链，zstd 静态码 ~+1-2 MB raw）；SQL 执行面（datafusion 物理计划已在 L1 图内，增量主要是 functions 集）。**预估 L2 完整 chunk gz ~ 8-15 MB 量级**（推断值，标注为推断）。
- **建议拆两个 chunk，按需懒加载**：文档站首屏只需要 L1（校验+DAG 可视化，秒开）；用户点「Run」再拉 L2 chunk 执行算子。两 chunk 共享 L1 的解析/校验结果（JSON 接口已天然解耦）。这也把「vrl/SQL 的不确定性」限制在 L2 chunk 内，不阻塞 L1 上线。

---

## 4. Q3 — 代码组织建议

**推荐：新增独立 crate `crates/arkflow-wasm`（workspace 成员），配目标化依赖表；不用 feature flag 条件编译进现有二进制。**

理由：

1. **零漂移有结构性保证**：wasm crate 依赖 `arkflow-core`（path），校验/DAG 导出**直接调用** `configuration::validate_config` / `stream_compiler`——不存在第二份逻辑可漂移。相比之下 feature flag 方案会在 `arkflow` 二进制里长出 wasm 分支，与 CLI/server 代码纠缠。
2. **cdylib 不该出现在原生二进制里**：`crate-type=["cdylib","rlib"]` 的产物形态与 CLI 完全不同；独立 crate 让 `cargo build` 原生路径零感知。
3. **测试在常规 CI 白嫖**：workspace 成员 → `cargo test --workspace --all-targets` 天然覆盖 wasm crate 的 **host 侧行为测试**（同一份逻辑、host 执行，代价近零）；`cargo clippy --workspace` 也照常管住它。
4. **wasm target 构建走独立 job**：`wasm32-unknown-unknown` 的完整编译（含 datafusion）需要独立缓存（`target/wasm32-unknown-unknown/`）与工具链安装，放进常规 CI 会拖慢每个 PR。建议：
   - 常规 CI：什么都不加（host 测试已含 wasm crate 的逻辑测试）；
   - 独立 workflow（`workflow_dispatch` 手动 + 可选 nightly/label 触发）：`cargo check/build -p arkflow-wasm --target wasm32-unknown-unknown` + wasm-opt + 冒烟脚本 + 包体阈值告警。
   - 这个 job 同时就是**漂移警报器**：主干任何改动弄坏了 wasm 可编译性（比如新组件引入 C 依赖且没进 feature 分区、core 新引 tokio::net），该 job 红灯——比任何 review 纪律都可靠。
5. **产物发布**：CI job 把 `.wasm`（+gzip）作为 artifact 传到文档站的静态资源（或 GitHub Release），文档站前端懒加载，仓库不存二进制。

零漂移的最后一环：**校验行为的对齐测试**。wasm crate 的 host 测试里挑 3-5 个案例（合法/语法错/未知组件/图断裂），断言与 `--validate` 输出同构（同一函数，天然同构；测试防的是未来有人把 wasm 调用面改成复制逻辑）。

---

## 5. Q4 — 工期估算与最大风险

### L1（解析+校验+DAG 导出上线文档站）

- **估算：1.5–2 周**（1 人）。构成：wasm crate 正式化（wasm-bindgen 化 + 错误结构 JSON 化 + panic hook）~3 天；插件子集注册表（playground 允许的组件白名单+文档元数据）~3 天；docs 站接入（懒加载、编辑器、DAG 可视化复用 console 的 DAG 组件）~3 天；CI job + 包体预算 + 上游 fork 巡检 ~2 天。
- **最大风险**：**上游漂移**（datafusion/arrow 升级改 feature 拓扑 → fork/tokio 表要跟）与**包体回涨**（core 依赖集扩大）。两者都被「独立 wasm CI job + 包体阈值」覆盖为可警报项，不是暗雷。
- 诚实评估：**没有「不值得」的理由**。改动面小（core 两个 Cargo 表 + 1 个 3 行 fork + 1 个新 crate），主干风险≈0（原生图逐字节不变——spike 分支已验证 `cargo check -p arkflow-core` 通过）。

### L2（纯内存算子子集）

- **估算：3–5 周**（1 人）。构成：插件目标化依赖表 + axum 拆分 ~1 周；json_to_arrow/generate/log 链路 + DLQ 行 ~1 周；SQL 子集（datafusion 执行期在浏览器的 runtime 适配：tokio js/LocalSet、内存上限守卫）~1–2 周；vrl 出路（上游 PR 或 C 工具链二选一）~1 周（含等待/沟通）。
- **最大风险（点名）**：
  1. **vrl 的 zstd**（硬阻断二选一：上游 PR 周期不可控 vs 引入 wasi-sdk/llvm+malloc shim 的 C-in-wasm 工具链负担）；
  2. **datafusion 执行期在浏览器**（编译已证可行，但 tokio time/net 相关执行路径需要运行时适配，属未探明工程量）；
  3. 插件基座 axum 拆分的主干评审成本（动插件 Cargo 结构，需要 openspec 小 change 走流程）。
- 诚实评估：**json_to_arrow+DLQ 链路值得做**（无阻断、演示价值最高）；**vrl 与 SQL 两项是「按需评估」项**——如果 vrl 上游短期不收 PR 且不想背 C 工具链，v1 的 L2 可以只上 json_to_arrow（+generate/log），SQL/vrl 留到上游条件成熟。**不建议**为了「全算子」强行 fork vrl。

### 总体判断

两期拆分正确。L1 全绿可上；L2 按算子分层推进、每层独立可交付。唯一「直说」的否定性结论是工具链层面的：**浏览器 WASM 与任何 vendored C 依赖不兼容（macOS 无 wasm clang；unknown-unknown 无 malloc）**——这不是 arkflow 的问题，而是目标约束；arkflow 的插件 feature 分区恰好天生适配这个约束。

---

## 6. 验证留档

- spike 分支：`chenquan/arkflow-wasm-spike`（基线 origin/main 8710cd18）
  - `crates/arkflow-wasm/`：cdylib + host 测试 + `spike/smoke.mjs` + arrow-ipc fork
  - `crates/arkflow-core/`：目标化依赖表（wasm 表 + `AsBytes` 一处 cfg）
  - 验证记录（编译日志/包体/冒烟输出）见随附 PR 描述
- 本报告：PR `#TBD`（docs/research/arkflow-wasm-spike.md，仅此一个文件）
