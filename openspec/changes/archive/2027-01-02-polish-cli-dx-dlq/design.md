# 设计：polish-cli-dx-dlq

## Context

体检报告给出精确证据链：P0-1 根因 = Rust 默认忽略 SIGPIPE + `println!` 直写（cli/mod.rs:157,325,357,372,375）；P1-1 四处错误 `println!`（:172,182,189,195，且 :467 已有 eprintln 先例）；P1-2 根因 = tracing subscriber 在 run 分支才安装，validate 分支 info! 落入无 subscriber 空洞（main.rs:29 vs cli/mod.rs:203）；P1-3 根因 = `row_to_json`（executor/dlq.rs:299-319）无注释声称的 exotic 回退分支，`?` 经 task.rs 三处传播为链失败。

## Non-Goals

- 配置 lint、运行态 TUI、热重载/watch（对标差距清单阶段 2 候选）
- `arkflow test` 支持外部服务算子（kafka/sql/http——test 模式诚实跳过并列出）
- DLQ 信封 schema 变更（七列信封既有口径不动，仅 exotic 列值的序列化回退）

## Decisions

### D1：SIGPIPE 处置——main 入口恢复默认行为（方案 A，推荐）

- **A（推荐）**：`main` 入口（unix）`unsafe { libc::signal(SIGPIPE, SIG_DFL) }` 恢复进程默认——下游 `| head` 关闭时进程安静退出 141（Unix 惯例），零 panic 栈；windows 无 SIGPIPE，`println` 处统一匹配 Broken pipe 安静退出。备选（集中拦截 Broken pipe 返回 141）作为 windows 侧等价实现。
- B：全局吞掉 stdout 错误。会掩盖真实 IO 故障。

### D2：validate 成功输出——直出 stdout + 提前安装 subscriber 双保险（方案 A，推荐）

- **A（推荐）**：validate 分支成功显式 `println!("OK: config is valid")`（修 P1-2 的直接解）；同时把 `init_logging` 提前到参数解析之后（消除 info! 空洞这一结构性根因），日志层 ANSI 按 `is_terminal` 门控（顺修 P2-1）。
- B：只加 println 不修 subscriber。结构性空洞留着，后续日志仍会丢。

### D3：诊断渲染——自研最小渲染器，不引第三方诊断库（方案 A，推荐）

- **A（推荐）**：校验错误已有行列定位（serde_yaml line/col + streams[N] 路径），渲染层读取 YAML 源文件输出错位前后 3 行 + `^^^` 指示 + 短语说明（rustc 风格）；拼写纠错基于组件注册表（53 组件清单已在编译期可用）计算编辑距离 ≤2 的候选。零新依赖（miette/ariadne 引入成本大于收益，渲染面小而封闭）。
- B：引入 miette。功能重叠、依赖面扩大。

### D4：arkflow test 的算子边界——诚实能力探测（方案 A，推荐）

- **A（推荐）**：`arkflow test -c cfg.yaml --input sample.jsonl` 纯内存跑通零外部依赖算子（generate/json_to_arrow/filter/map/sql-minimal 等），输出逐流捕获行 + DLQ 行（复用 L2 执行信封的 `__capture_*`/DLQ 契约先例——浏览器沙盒与 CLI 同构）；遇到需外部服务的算子 SHALL 诚实列出「test 跳过：需外部服务（kafka）」SHALL NOT 假装执行（ArkFlow Playground 诚实红线先例）。`--dry-run` 仅编译不执行：输出编译后 DAG 摘要。
- B：test 尝试连真实外部服务。测试即依赖环境，违背「本地纯内存」定位。

### D5：泳道与 CR

进程健壮性+错误流一条、诊断+脚手架+test/completions 一条、DLQ 回退+serde default 一条，三线并行（文件域基本不相交：cli/mod.rs 主现场 / dlq.rs / config.rs）；CR 独立复审（实现者不自审）；验收 = 体检 P0-1/P1-1/P1-2/P1-3/P2-1/P2-2/P2-7 逐条复测 + 已达标清单回归（含 DLQ 九个单测）。

## 红线自查

1. **已达标不回退**：体检「防止过度打磨」清单全部列为回归门槛
2. **诚实红线**：test 跳过外部算子明示；退出汇总数字为真实计数
3. **core API 面最小**（core-api-surface 既有口径）：completions/init/test 全在 cli 层实现，SHALL NOT 泄漏内部类型进公共 API
4. **零新重依赖**：仅 clap_complete；诊断渲染自研
