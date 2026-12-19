# 变更提案：polish-cli-dx-dlq（CLI 一流开发者体验跃升 + 引擎 DLQ 补洞）

## Why

四维体检（基线 `f4ac3549`）把 CLI 与 DLQ 的硬伤摸排到底：**P0-1** `arkflow schema | head` 直接 panic（exit 101）——管道是文档宣称的第一动线，首次演示即崩；**P1-1** 全部错误信息走 stdout（stderr 全空，CI 按惯例抓 stderr 判错会静默放行）；**P1-2** `--validate` 成功时双流全空（无法区分「校验过了」和「卡住没跑」）；**P1-3** DLQ 信封构建对 `Duration`/`Interval` 等 exotic Arrow 类型整单失败——错误隔离机制自身被同批的列类型击穿（源码注释声称的 display 回退并不存在）。对标 Vector / Redpanda Connect / uv 的差距清单（脚手架/单测试跑/dry-run/补全/退出汇总全空缺）一次补齐，让 CLI 从「能跑」跃升为「一流开发者体验」。

## What Changes

- **cli-dx（新域，5 ADDED）**：
  - 「进程级健壮性与错误流」——SIGPIPE 恢复默认（或 Broken pipe 安静退出 141）修 P0-1；CLI 错误信息全量改走 stderr（修 P1-1）；`--validate` 成功显式输出 `OK: config is valid`（修 P1-2）；非 TTY 自动去 ANSI 色码（P2-1）；Ctrl+C 优雅退出打一行汇总（处理行数/DLQ 行数/耗时）
  - 「Rustc 级彩色源码上下文诊断」——校验失败输出错位前后 3 行 YAML + `^^^` 下划线指示 + 未知组件拼写纠错（`did you mean 'kafka'?`，基于组件注册表编辑距离）
  - 「脚手架 `arkflow init [template]`」——内置 `quickstart` / `cdc` / `iot-window` / `dlq` 等带注释可跑模板
  - 「本地单测/试跑 `arkflow test` 与 `--dry-run`」——纯内存执行（generate/json_to_arrow 等零外部依赖算子），样本 JSON 验证变换/过滤/DLQ 输出，不依赖外部 Kafka/DB
  - 「Shell 自动补全 `arkflow completions <zsh|bash|fish>`」——clap_complete 接入
- **structured-dlq（1 ADDED）**：「DLQ 信封 exotic 类型回退」——`row_to_json` 对 arrow-json 不支持的列类型按源码注释兑现 Arrow display 字符串回退（修 P1-3），补 Duration/Interval 复现单测；DLQ sink 重试预算可配 + 重试计数暴露（P2-7 顺手）
- **stream-config-compilation（1 ADDED）**：「最小流宽容编译」——`StreamConfig.pipeline` 与 `PipelineConfig.processors` 补 `#[serde(default)]`（修 P2-2，最小流不必硬写 `processors: []`）
- **specs**：cli-dx（新域 5 ADDED）/ structured-dlq / stream-config-compilation 三域 delta

## Impact

- **改动面**：`crates/arkflow-core/src/cli/`（错误流/SIGPIPE/诊断渲染/init/test/completions 子命令）、`crates/arkflow-core/src/executor/dlq.rs`（exotic 回退 + 单测）、`crates/arkflow-core/src/stream/config.rs` + `pipeline/mod.rs`（serde default）、`Cargo.toml`（clap_complete 依赖）
- **已达标清单不回退**（体检「防过度打磨」清单）：错误行列定位、`-c -` stdin、双格式 components、exit code 语义、DLQ 七列信封与九个单测、双屏障 ack、熔断——全部为回归门槛
- **明确不做**：配置 lint（vector validate 级）、运行态 TUI、热重载/watch（对标差距清单阶段 2 候选，留后续）；`arkflow test` 不覆盖需外部服务的算子（诚实报「需外部服务，test 跳过」）
