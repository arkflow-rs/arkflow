---
sidebar_position: 25
title: 基准测试
description: 运行 ArkFlow 可复现的基准套件——场景、方法学与报告。
---

# 基准测试

ArkFlow 内置一套自包含的基准场景，覆盖内核的主要路径。克隆仓库后任何人都可以复现——无需网络、无需外部服务、无需下载数据集。

## 这些数字是什么（以及不是什么）

本页记录的是**如何测量**、套件的诚实规则，以及实测基线。基线归档已经落地：数字来自一台具体的机器（Apple M1 Pro 笔记本，完整环境标注见下文），按基准披露协议（`docs/research/benchmark-protocol.md`）执行，连同完整出处归档于 `docs/research/benchmark-2027-01-02.md`——下方每个数字都带着这个环境标注，且**不可**与任何其他机器（CI runner、Linux 服务器、别的笔记本）的数字对比。这里不出现任何估计、推算或借用的数字——没有环境标注的数字是噪声，营销级的吞吐声明正是本页拒绝成为的东西。

真正要紧的数字仍然是你自己用下面的命令、在自己的硬件上测出来的那些。

## 运行

```bash
cargo run -p arkflow --release --example benchmark
```

必须有 release 模式（debug 构建测的是 rustc，不是 ArkFlow）。可用参数：

| Flag | 默认值 | 描述 |
| --- | --- | --- |
| `--count` | `200000` | 每个流场景的行数。codec 与 state 场景会独立缩放操作数，保证整套耗时可控。 |
| `--runs` | `3` | 测量轮数；报告取每场景最优耗时。 |
| `--warmup` | `1` | 不计时的预热轮。 |
| `--json` | 关闭 | 输出机器可读报告而非 markdown。 |

默认参数在笔记本上通常几分钟内跑完（耗时大头是持久化 state-backend 场景），输出一张 markdown 表：每个场景一行，含工作负载、操作数、耗时与吞吐。

## 场景

| 场景 | 路径 | 计量单位 |
| --- | --- | --- |
| `linear-sql` | generate → JSON 解码 → SQL 整批聚合 → drop | rows/s |
| `groupby-sql` | generate → JSON 解码 → SQL 按键聚合（有状态 GROUP BY）→ drop | rows/s |
| `filter-project-sql` | generate → JSON 解码 → SQL 过滤 + 投影 → drop | rows/s |
| `codec-json` | Arrow 批次 → NDJSON → Arrow 批次往返（1000 行/批） | batches/s |
| `json-decode` | 仅 NDJSON → Arrow 批次解码（1000 行相同缓冲；精确内容 schema 缓存在首轮后命中，测量的是缓存命中解码路径） | batches/s |
| `state-backend` | redb 状态后端持久化 put + get（逐写提交） | ops/s |
| `avro-decode-w5` / `avro-decode-w25` / `avro-decode-w100` | schema-registry Avro 解码（Confluent wire format,1000 消息/批，5/25/100 字段 schema） | rows/s |
| `window-journal-n1` / `window-journal-n100` / `window-journal-n1k` | tumbling window 经生产编译路径构建为 journaled 窗口 operator（ephemeral redb 状态）,1/100/1k 个不同存活键；窗口在运行期不触发，每批都付按键分配 + journal 持久化成本，EOF fire 时每键提交一个 journal 事务 | rows/s |
| `sql-hot-cache` | SQL 处理器稳态，analyzed/optimized/physical 三级 plan 缓存全命中（两批不计时预热，然后同 schema 1000 行批） | batches/s |
| `json-decode-w200` | 仅 NDJSON → Arrow 批次解码，200 字段宽记录（1000 行缓冲） | batches/s |

流式场景走引擎自身的公开入口（`compile_stream` + `run_job`），测的就是生产执行路径，而非专用测试台。Avro 场景同样走真实的 `schema_registry` codec（内存版 schema resolver）——消息在（不计时的）setup 阶段预编码，测量轮命中按 id 的 schema 缓存，即生产稳态路径。

## 方法学

- 套件先预热一轮，再测量 `--runs` 轮，取每场景最优耗时（在嘈杂的机器上，best-of 是吞吐测量的标准做法）。
- 基准从不对性能数值做通过/失败断言——在慢机器上会失败的基准毫无价值。回归跟踪由你完成：在同一台机器上对两个 commit 跑同一命令并对比报告。
- `--json` 输出与 markdown 相同的场景与吞吐数值，便于 CI 或仪表盘摄取。
- state-backend 场景测的是持久化写（每次 put 都提交）；其操作数刻意小于流行数。

## 实测基线（v0.7.0，2027-01-02，macOS）

按[基准披露协议]测量：每个规模档 3 个独立进程（各 `--warmup 1 --runs 1`），每场景取中位数，全矩阵归档——无任何挑选。环境：

```
机型/CPU：        MacBookPro18,3 / Apple M1 Pro（8 性能核 + 2 效率核）
内存/OS：         32 GB / macOS 27.3.1
Rust：            rustc 1.100.0 (0ef1bc386 2026-11-09)
构建 profile：    release（workspace 默认：lto = true, codegen-units = 1）
ArkFlow commit：  712a2bb4a2e8fd1a3ff1b507ef32c2eb75c42ead（tag v0.7.0）
日期：            2027-01-02
命令：            target/release/examples/benchmark --json --count 1000 --warmup 1 --runs 1
                  （另取 --count 100000、--count 1000000；每档独立运行三次）
```

吞吐中位数（± 离散度 = 3 轮 (max−min)/median）：

| 场景 | 单位 | 1,000 | 100,000 | 1,000,000 |
| --- | --- | --- | --- | --- |
| `linear-sql` | rows/s | 841,928 ±4% | 4,811,557 ±2% | 5,241,109 ±2% |
| `groupby-sql` | rows/s | 974,105 ±28% | 2,235,758 ±4% | 2,261,796 ±3% |
| `filter-project-sql` | rows/s | 1,067,994 ±10% | 4,867,048 ±4% | 5,176,544 ±1% |
| `window-journal-n1` | rows/s | 15,823 ±50% | 154,510 ±5% | 21,117 ±0% |
| `window-journal-n100` | rows/s | 860 ±11% | 27,213 ±6% | 6,278 ±1% |
| `window-journal-n1k` | rows/s | 89 ±3% | 3,208 ±2% | 850 ±0% |
| `codec-json` | batches/s | 7,063 ±1% | 7,071 ±2% | 7,076 ±7% |
| `json-decode` | batches/s | 9,721 ±1% | 9,601 ±3% | 9,710 ±1% |
| `json-decode-w200` | batches/s | 72 ±4% | 97 ±5% | 101 ±2% |
| `sql-hot-cache` | batches/s | 4,701 ±9% | 11,603 ±5% | 11,772 ±4% |
| `state-backend` | ops/s | 354 ±5% | 381 ±4% | 382 ±0% |
| `avro-decode-w5` | rows/s | 2,619,743 ±4% | 2,671,623 ±4% | 2,663,760 ±2% |
| `avro-decode-w25` | rows/s | 742,131 ±1% | 739,761 ±3% | 731,597 ±1% |
| `avro-decode-w100` | rows/s | 202,004 ±2% | 196,340 ±4% | 202,024 ±1% |

解读注意（完整细节见归档报告）：

- 1,000 行档的三个 SQL 流场景显示 `wall_ms` 为 0–1 ms。运行时间短，易受调度波动影响。只有展示的耗时截断为整数毫秒；`per_second` 按完整耗时计算。日志窗口场景更慢，例如 `window-journal-n1` 三轮耗时为 49–80 ms。
- 输入从 100,000 行增至 1,000,000 行时，`codec-json`、`json-decode`、`sql-hot-cache` 从 1,000 批增至上限 2,000 批；`state-backend` 从 2,000 个键增至 4,000 个，每键各执行一次 put 和 get，即计时操作数从 4,000 增至 8,000。上述场景与 `json-decode-w200` 不同：后者两档均已达到 30 批上限。速率相近不代表工作量相同。
- `window-journal-n1k` 在 1M 行档每轮约 19.5 分钟（EOF fire 为每个存活键提交一个 journal 事务——套件自文档化的 O(keys) 路径）；该档整套耗时由它主导。
- 套件没有管道深度（1/3/5 跳）场景，也不报延迟分位数与内存峰值——这些协议维度在归档报告中记为缺口，本页不虚构。

## CI

基准套件也会在 CI 中自动运行（`.github/workflows/benchmark.yml`）：每次合并到 `main`、手动触发、以及携带 `benchmark` 标签的 PR。结果以 markdown 表格呈现在 workflow 运行页的 job summary,JSON 报告作为以提交 SHA 命名的 artifact 上传（保留 90 天）供跨运行对比。GitHub 托管 runner 的硬件随代际波动，跨运行对比仅供参考——工作流刻意不对吞吐数值做通过/失败判定。

## 三个基准测试错误做法（以及修正）

**一、debug 构建的数字——读过参数的人都不会惊讶，但它还是被引用了。**
必须 release 模式；debug 构建测的是 rustc，不是 ArkFlow。任何被引用的运行都必须连同构建 profile 与提交号一起说明。

**二、"三轮取最优就是挑数"。**
固定轮数取最优墙钟是噪声机器上测吞吐的标准做法——**所有**场景用同一条规则，场景之间才可比。真正的挑数是只报最好的场景、藏起其余；本套件永远全部报告。

**三、拿自己笔记本的运行对比 CI 的摘要。**
GitHub 托管 runner 的硬件在运行之间有波动，也与你的机器不同——跨运行对比最多算方向性参考。可比的一对是**同一台机器**上的两个提交；协议直接禁止跨环境数字对比（各环境的方法可以各自引用，不能合并）。

## 相关

- `crates/arkflow/examples/benchmark.rs` —— CLI 入口。
- `crates/arkflow-plugin/src/benchmark.rs` —— 场景库。
- `crates/arkflow-plugin/tests/kernel_perf_baseline.rs` —— 保留的吞吐回归哨兵测试。

[基准披露协议]: https://github.com/arkflow-rs/arkflow/blob/main/docs/research/benchmark-protocol.md
