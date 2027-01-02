# ArkFlow v0.7.0 实测基准归档（benchmark-2027-01-02）

> 本报告按《ArkFlow Benchmark 披露协议 v1.0》
> （`docs/research/benchmark-protocol.md`）执行并归档，闭环上游
> Issue [#87](https://github.com/arkflow-rs/arkflow/issues/87)。
> 所有数字为 **macOS 本机单机实测**，无任何估算、外推或借用水印；
> 与协议矩阵的出入见 [§5](#5-与协议矩阵的差异如实记录)。数字不与环境标注
> 分离使用，且**不得**与其他环境的数字并排对比（协议 §4.2）。

## 1. 环境标注（协议 §3 模板，逐项必填）

```
机型/CPU：        MacBookPro18,3 / Apple M1 Pro（8 性能核 + 2 效率核，10 逻辑核）
内存/OS：         32 GB / macOS 27.3.1 (Build 26C91)
Rust 版本：        rustc 1.100.0 (0ef1bc386 2026-11-09)
                  cargo 1.100.0 (3acc79c0c 2026-11-05)，stable-aarch64-apple-darwin
构建 profile：     release（workspace 默认：lto = true, codegen-units = 1，未自定义）
ArkFlow commit：   712a2bb4a2e8fd1a3ff1b507ef32c2eb75c42ead（tag v0.7.0）
日期：             2027-01-02（本地时间 10:10–13:00, UTC+8）
```

## 2. 复现命令（协议 §1 口径）

以 100,000 行档的一次测量为例（完整三档、每档三进程与中位数命令见[披露协议 §1](./benchmark-protocol.md)）：

```bash
cargo run -p arkflow --release --example benchmark -- --json --count 100000 --warmup 1 --runs 1
```

归档实测以编译产物直跑（与 `cargo run` 包装等价，仅消除 cargo 进程外壳）：

```bash
target/release/examples/benchmark --json --count 100000 --warmup 1 --runs 1
```

- 三档规模 `N ∈ {1000, 100000, 1000000}`，每档 3 个独立进程轮次，
  报告取**每场景中位数**（协议 §2「≥3 轮取中位数」）。套件内置的
  `--runs 3` 聚合是 best-of；为满足协议中位数口径，本归档改用
  `--runs 1 --warmup 1` × 3 独立进程。
- `--warmup 1`（协议要求 ≥1 轮）。
- 构建命令：`cargo build --release -p arkflow --example benchmark`。

### 归档 JSON 哈希（sha256）

| 输出文件 | sha256 |
| --- | --- |
| count-1000-run1.json | `d001f5a43936642ce35548155f54ac16859180b35a3c9d91f9e6e17c3a854fd1` |
| count-1000-run2.json | `a174c8143ed0c81a024d54db07b3ddf88214d2474d20167e3c505aa3e7c1627e` |
| count-1000-run3.json | `fab249f3006432e87fa2489b3b3c7cdb03dd5ada9efd95488ff5c31ddc4cd895` |
| count-100000-run1.json | `0b22426185646dfa1edfefe85275f4df3434ecfe8e5593d893b0126c85602985` |
| count-100000-run2.json | `fbe1c793718db2681f1f36dd4229f19ad0c748e943ff789d46ca0c11015ef5be` |
| count-100000-run3.json | `528b923474106e06abf345414f55a62da014466de3d217411b03ae295290e747` |
| count-1000000-run1.json | `9f30833a046f7e28213b9dd3ab008be05f4ee220d48fbb23d4492fe2a97be9f2` |
| count-1000000-run2.json | `a50f42305b8af94cb0155c2a5af798235f6cfd6c59f24c61f448782be0597e3a` |
| count-1000000-run3.json | `2530a0a665d67829b950682d2d4b3856572e8395175f580735e64f17a81f69fe` |

## 3. 结果矩阵（每场景中位数，协议 §2）

`±spread` = (max−min)/median，衡量 3 轮离散度。

### 3.1 流水线场景（unit: rows/s）

| 场景 | 1,000 行 | 100,000 行 | 1,000,000 行 |
| --- | --- | --- | --- |
| `linear-sql` | 841,928 ±4% | 4,811,557 ±2% | 5,241,109 ±2% |
| `groupby-sql` | 974,105 ±28% | 2,235,758 ±4% | 2,261,796 ±3% |
| `filter-project-sql` | 1,067,994 ±10% | 4,867,048 ±4% | 5,176,544 ±1% |
| `window-journal-n1` | 15,823 ±50% | 154,510 ±5% | 21,117 ±0% |
| `window-journal-n100` | 860 ±11% | 27,213 ±6% | 6,278 ±1% |
| `window-journal-n1k` | 89 ±3% | 3,208 ±2% | 850 ±0% |

### 3.2 编解码 / 组件场景（unit: batches/s 或 ops/s）

| 场景 | unit | 1,000 | 100,000 | 1,000,000 |
| --- | --- | --- | --- | --- |
| `codec-json` | batches/s | 7,063 ±1% | 7,071 ±2% | 7,076 ±7% |
| `json-decode` | batches/s | 9,721 ±1% | 9,601 ±3% | 9,710 ±1% |
| `json-decode-w200` | batches/s | 72 ±4% | 97 ±5% | 101 ±2% |
| `sql-hot-cache` | batches/s | 4,701 ±9% | 11,603 ±5% | 11,772 ±4% |
| `state-backend` | ops/s | 354 ±5% | 381 ±4% | 382 ±0% |
| `avro-decode-w5` | rows/s | 2,619,743 ±4% | 2,671,623 ±4% | 2,663,760 ±2% |
| `avro-decode-w25` | rows/s | 742,131 ±1% | 739,761 ±3% | 731,597 ±1% |
| `avro-decode-w100` | rows/s | 202,004 ±2% | 196,340 ±4% | 202,024 ±1% |

## 4. 观察记录（实测事实，非结论性表述）

1. **三条 SQL 流的短耗时对调度波动敏感**：1,000 行档的三个 SQL 场景
   显示 `wall_ms` 为 0–1 ms，仅此字段向下截断为整数毫秒。吞吐以
   `operations / wall.as_secs_f64()` 计算，未用 `wall_ms` 作分母。
   同档的窗口场景并非都在 1 ms 内：`window-journal-n1` 三轮为 63/80/49 ms。
2. **封顶限制工作量，不固定吞吐**。对比 100,000 与 1,000,000 两档：
   `codec-json`、`json-decode`、`sql-hot-cache` 按 `(count/100).clamp(20, 2000)`
   跑 1,000 / 2,000 批；`state-backend` 按 `(count/50).clamp(200, 4000)`
   跑 2,000 / 4,000 个键，每键一次 put 加一次 get，报告为 4,000 / 8,000 ops。
   相比之下，`json-decode-w200` 按 `(count/800).clamp(3, 30)`
   在两档均为 30 批。类似的每秒速率不等于相同的工作量。
3. **`window-journal-n1k` 在 1M 档单轮 ~19.5 分钟**，是整套时长的大头：
   EOF fire 为每个存活键提交一个 journal 事务（1k 键 = 1000 事务），
   这是套件注释中自文档化的 O(keys) 成本路径。
4. `window-journal` 三档键数的行预算一致（每档 row_budget = count）；
   从不触发的窗口把每键快照 stage 到 EOF（≈row_budget × 2 KB 量级，
   1M 档 staged 总量约 2 GB）。
5. Avro 场景走真实 `schema_registry` codec（内存 schema resolver），
   依赖 `codecs-protobuf` feature（本机为默认 features 构建）。

## 5. 与协议矩阵的差异（如实记录）

| 协议 §2 要求 | 套件现状 | 差异结论 |
| --- | --- | --- |
| 管道深度 1/3/5 跳 | 套件无深度维度场景；SQL 流和日志窗口各用固定配置，不构成深度矩阵 | **未覆盖**，归档不虚构深度数据 |
| 指标：吞吐 + P50/P95 延迟 + 内存峰值 | 套件仅报吞吐（rows/s、batches/s、ops/s）与 wall | **P50/P95 与内存峰值未覆盖** |
| 标准链 generate→json_to_arrow→filter→map→输出 | 三个 SQL 流场景覆盖 decode→SQL（聚合 / GROUP BY / filter+projection），无独立的纯 `filter`/`map` 算子链 | 部分映射，SQL 表达式内实现 filter/projection |
| json_to_arrow 独测 | `json-decode`（窄记录缓存命中路径）、`json-decode-w200`（宽记录）、`codec-json`（往返） | 已覆盖 |
| 场景配置 YAML 可粘贴复跑 | §6 列出套件内的 SQL 流和窗口配置；其他场景直调组件 API | YAML 含套件私有计数器，不能直接交给普通 CLI；实际复跑入口见 §2 |
| ≥3 轮取中位数 | 内置 `--runs 3` 取 best-of；本归档按协议改为 3 独立进程取中位数 | 已按协议执行，见 §2 |
| Avro 场景 | 依赖 `codecs-protobuf` feature，默认启用 | 无差异 |

## 6. 场景配置（仅供核对套件工作负载）

下列两段 YAML 由 benchmark 套件构造，均包含仅由其注册的
`__benchmark_count_rows`。普通 `arkflow` 不识别该处理器；不要将示例当作独立配置运行。
复跑用 §2 的 benchmark 命令。它执行整套场景，没有按名称只跑一个场景的参数。
进入协议命令打印的 JSON 输出目录后，可查看其中两个场景：

```bash
jq '.[] | select(.scenario == "linear-sql" or .scenario == "window-journal-n1")' count-100000-run1.json
```

### 6.1 SQL 流场景（linear-sql / groupby-sql / filter-project-sql）

`count` 取 `1000` / `100000` / `1000000` 三档；`query` 按场景取值见
表后注释。源码位置：`crates/arkflow-plugin/src/benchmark.rs` 的
`stream_workload()`（v0.7.0 @ 712a2bb4a）。

```yaml
streams:
  - id: benchmark
    input:
      type: "generate"
      context: '{ "value": 10, "sensor": "temp_1" }'
      interval: 1ns
      batch_size: 1000
      count: 100000            # ← 档位：1000 / 100000 / 1000000
    pipeline:
      thread_num: 1
      processors:
        - type: "json_to_arrow"
        - type: "__benchmark_count_rows"
        - type: "sql"
          query: "SELECT sum(value) as total FROM flow"
          # linear-sql:        SELECT sum(value) as total FROM flow
          # groupby-sql:       SELECT sensor, sum(value) as total FROM flow GROUP BY sensor
          # filter-project-sql: SELECT *, value * 2 as doubled FROM flow WHERE value >= 1
    output:
      type: "drop"
```

（`__benchmark_count_rows` 是套件注册的行计数处理器，统计内核实际
处理的行数——报告分母是实测行数而非请求行数。）

### 6.2 window-journal 场景（n1 / n100 / n1k）

源码位置：同文件 `window_journal_workload()`。参数化规则：
`keys ∈ {1, 100, 1000}`；`count`（行预算）同三档规模；`reads = max(1, count / keys)`；
`batch_size = (1000 / keys).max(1)`；`max_pending_transactions = keys×2 + 64`；
`max_staged_bytes = count×2048 + 64MiB`。以 n1、1M 档为例：

```yaml
streams:
  - id: benchmark-window
    input:
      type: "generate"
      context: |
        {"value":10,"sensor":"sensor_000000"}
      interval: 1ns
      batch_size: 1000          # n100 → 10，n1k → 1
      count: 1000000            # reads = count/keys；行预算恒为 count
      codec:
        type: "json"
    pipeline:
      thread_num: 1
      processors:
        - type: "__benchmark_count_rows"
    buffer:
      type: "tumbling_window"
      interval: "1h"
      key_field: "sensor"
    state:
      backend: "embedded_kv"
      durability: "ephemeral"
      max_pending_transactions: 66    # n100 → 264，n1k → 2064
      max_staged_bytes: 2115108864    # count×2048 + 64MiB
    output:
      type: "drop"
```

`context` 模板含 `keys` 行不同的 `sensor_XXXXXX`（n100 → sensor_000000…sensor_000099，n1k → sensor_000000…sensor_000999）。

### 6.3 非 YAML 场景

`codec-json` / `json-decode` / `json-decode-w200` / `sql-hot-cache` /
`state-backend` / `avro-decode-w{5,25,100}` 为进程内直调组件 API 的
微基准（无 YAML 形态）：JSON 编解码走 `component::json::try_to_arrow`，
SQL 稳态走 `ProcessorConfig{type:"sql"}` + 两批预热后计时，state 走
`RedbStateBackend::open(tempdir)` 逐 put 提交，avro 走 `schema_registry`
codec + 内存 resolver。构造代码见 `crates/arkflow-plugin/src/benchmark.rs`
（v0.7.0 @ 712a2bb4a）各同名函数。

## 7. 诚实披露声明

- 本机为 macOS（Apple M1 Pro）笔记本，数字**不可**与任何 CI runner、
  Linux 服务器或其他笔记本的数字并排比较（协议 §4.2）。
- 全部 14 个场景 × 3 档规模一次归档，无选择性展示（协议 §4.4）。
- 未做跨环境、跨版本对比；协议 §4.5（数字与代码不一致时以实测为准）
  本轮未触发。
- linux/arm64 泳道（协议 §5）本次未跑——归档只有本机一个环境，不存在
  跨环境合并表。

## 8. 原始数据留存

9 份 JSON 报告（每份 14 场景 × `{scenario, description, unit,
operations, wall_ms, per_second}`）哈希见 §2。归档时随 PR 附件或按
§2 命令即时复现；完整 JSON 单份约 3 KB。
