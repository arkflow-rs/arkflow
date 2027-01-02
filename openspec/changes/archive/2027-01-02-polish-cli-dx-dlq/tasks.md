# Tasks：polish-cli-dx-dlq

## Phase 0：前置核对

- [x] 0.1 基于最新 main 开工，核对体检报告全部 file:line 定位（cli/mod.rs 与 dlq.rs）与现状偏移

## Phase 1：进程健壮性与错误流（修 P0-1 / P1-1 / P1-2 / P2-1）

- [x] 1.1 SIGPIPE 恢复默认（unix）+ println 层 Broken pipe 安静退出 141（windows 等价）；`schema | head` / `components list | head` / `schema | jq` 复测
- [x] 1.2 四处错误输出改 eprintln（:172,182,189,195）；`2>err.log` 抓取断言测试
- [x] 1.3 validate 分支成功输出 `OK: config is valid`；init_logging 提前至参数解析后；ANSI 按 is_terminal 门控（非 TTY 去色码）
- [x] 1.4 Ctrl+C 优雅退出：一行汇总（处理行数/DLQ 行数/耗时）
- [x] 1.5 测试：四类失败路径 stderr 断言、管道场景零 panic、exit code 语义回归（0/1/2/141）

## Phase 2：诊断渲染 + 脚手架 + test/completions

- [x] 2.1 源码上下文诊断：错位前后 3 行 + `^^^` 指示 + 编辑距离 ≤2 拼写纠错（基于 53 组件注册表）；单测 golden 快照
- [x] 2.2 `arkflow init [template]`：quickstart/cdc/iot-window/dlq 四模板（带注释可跑，init 后 `arkflow -c` 即通）
- [x] 2.3 `arkflow test --input sample.jsonl`（纯内存捕获输出行 + DLQ 行，复用 L2 信封先例）与 `--dry-run`（编译 DAG 摘要）；外部服务算子诚实跳过列出
- [x] 2.4 `arkflow completions <zsh|bash|fish>`（clap_complete）
- [x] 2.5 测试：四模板 init→run 闭环、test 固定样本断言、completions 三 shell 生成

## Phase 3：DLQ 回退与宽容编译

- [x] 3.1 `row_to_json` exotic 列 Arrow display 回退（兑现 dlq.rs:300-301 注释）+ Duration/Interval 复现单测；DLQ sink 重试预算可配 + 重试计数 metric（P2-7）
- [x] 3.2 `StreamConfig.pipeline` 与 `PipelineConfig.processors` 补 `#[serde(default)]`（P2-2）+ 最小流编译单测
- [x] 3.3 回归：DLQ 九个既有单测 + 双屏障 ack/熔断端到端测试 + 已达标清单抽查
- [x] 3.4 `openspec validate --strict` + 全量测试 + clippy/fmt 门禁
