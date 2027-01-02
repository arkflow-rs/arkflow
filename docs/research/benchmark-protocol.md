# ArkFlow Benchmark 披露协议（benchmark-protocol）—— v1.0

> 目的：为 S3 文档正文与 `v0.7.0` Release 提供可复验、可诚实披露的基准口径，闭环社区 Issue #87（Benchmark 缺失）。产出物按本协议归档于 `docs/research/benchmark-<日期>.md`。

## 1. 复现命令（唯一口径）

```bash
# 从目标提交的仓库根目录运行。每次调用独立预热，只记录一次测量。
(
  set -e
  out=$(mktemp -d)
  echo "JSON reports: $out"
  cargo build --release -p arkflow --example benchmark
  for n in 1000 100000 1000000; do
    for run in 1 2 3; do
      target/release/examples/benchmark --json --count "$n" --warmup 1 --runs 1 \
        > "$out/count-${n}-run${run}.json"
    done
    # 只在同一档内按场景汇总：三个 per_second 排序后的中间值。
    jq -s 'add | group_by(.scenario) | map({
      scenario: .[0].scenario, unit: .[0].unit,
      median_per_second: (map(.per_second) | sort | .[1])
    })' "$out/count-${n}-run"{1,2,3}.json > "$out/median-${n}.json"
  done
)
```

- `--json` 机器可读报告为准，Markdown 报告仅作人话转写（数字一对一，不得另行修饰）。
- 归档报告 SHALL 附：完整命令、完整 JSON 输出（或其哈希）、`git rev-parse HEAD` 提交号、`rustc --version`。

## 2. 场景矩阵（每个场景独立成组）

| 维度 | 取值 |
|---|---|
| 输入规模 | 1,000 行 / 100,000 行 / 1,000,000 行 |
| 管道深度 | 1 跳 / 3 跳 / 5 跳 |
| 算子组合 | generate→json_to_arrow→filter→map→输出（标准链）；单算子极限（json_to_arrow 独测） |
| 指标 | 吞吐（rows/s）、P50/P95 端到端延迟、内存峰值 |

- 每档至少启动 3 个独立进程，每个进程固定 `--runs 1` 并至少预热 1 轮；按同档、同场景取吞吐中位数。省略 `--runs` 会在单进程内默认取 3 轮最短耗时，不是本协议的中位数。
- 场景配置 YAML SHALL 随归档附全文（可粘贴复跑）。

## 3. 环境标注模板（逐项必填）

```
机型/CPU：        （如 Apple M2 Pro / AWS c7g.xtal）
内存/OS：
Rust 版本：        rustc 1.xx.x
构建 profile：     release（注明 lto/codegen-units 若自定义）
ArkFlow commit：   <sha>（+ tag 若有）
日期：             YYYY-MM-DD
```

## 4. 诚实披露红线

1. 任何吞吐/延迟数字进入文档正文（`docs/`）或 README SHALL 带环境标注与本协议链接；
2. **不同环境数字 SHALL NOT 并排直接对比**（跨机器对比只允许引用双方各自公开复现方法并注明不可比性）；
3. 竞品数字仅引用其公开可复现方法与来源（含访问日期），无公开方法的 SHALL 标「无公开可复现口径」；
4. 选择性展示（只报最好场景）SHALL NOT 出现——归档即全矩阵；
5. 数字与代码不一致时以实测为准并开 issue 跟踪，SHALL NOT 倒推代码。

## 5. 归档与引用

- 实测产出：`docs/research/benchmark-<YYYY-MM-DD>.md`（含 §1–§3 全要素）；
- `linux/arm64` 镜像泳道跑数与 x86 对比 SHALL 分别独立归档（各自环境标注），SHALL NOT 合并成单表跨环境对比。
