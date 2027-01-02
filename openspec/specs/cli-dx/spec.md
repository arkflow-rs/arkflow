# cli-dx Specification

## Purpose
TBD - created by archiving change polish-cli-dx-dlq. Update Purpose after archive.
## Requirements
### Requirement: CLI 进程级健壮性与错误流

`arkflow` CLI SHALL 具备 Unix 管道与流约定下的进程级健壮性：

- **SIGPIPE**：unix 入口 SHALL 恢复 SIGPIPE 默认行为（下游提前关闭管道时进程安静退出 141），stdout 写入层 SHALL 对 Broken pipe 静默处理——`arkflow schema | head`、`components list | head`、`schema | jq -e` 等管道场景 SHALL NOT panic、SHALL NOT 输出 panic 栈（修体检 P0-1）；
- **错误流**：CLI 全部错误信息（配置加载失败/校验失败/无参数指引等）SHALL 输出到 stderr——`2>err.log` SHALL 捕获全部错误且 stdout 为空（修体检 P1-1）；
- **validate 成功可见**：`--validate` 校验成功 SHALL 显式输出成功结果（如 `OK: config is valid`，stdout），SHALL NOT 静默退出——成功与失败路径 SHALL 输出对称可区分（修体检 P1-2）；
- **ANSI 门控**：stdout/stderr 非 TTY（管道/文件重定向）时日志与输出 SHALL 自动去除 ANSI 色码（或提供 `logging.ansi` 显式配置）（修体检 P2-1）；
- **优雅中断**：运行态 Ctrl+C SHALL 优雅停机并输出一行汇总（处理行数 / DLQ 行数 / 耗时），汇总数字 SHALL 为真实计数。

#### Scenario: 管道提前关闭零 panic

- **WHEN** 执行 `arkflow schema | head -3` 与 `arkflow components list | head -5`
- **THEN** 进程安静退出（141 或 0）、stderr 无 panic 栈、head 正常截断输出

#### Scenario: 错误进 stderr

- **WHEN** 分别以缺失文件/坏 YAML/语义错/无参数四种失败路径运行并重定向 `2>err.log`
- **THEN** err.log 含人话错误与定位，stdout 空，exit code 语义（0/1/2）不变

#### Scenario: validate 成功可见

- **WHEN** 对合法配置执行 `arkflow -c ok.yaml -v`
- **THEN** stdout 输出成功结果（`OK: config is valid`），exit 0

### Requirement: Rustc 级源码上下文诊断

配置校验失败时 CLI SHALL 输出 rustc 风格诊断：出错位置前后 3 行 YAML 源码 + 错误行 `^^^` 下划线指示 + 精确行列与人话说明（既有行列定位能力升级呈现）；未知组件名 SHALL 基于组件注册表给出编辑距离 ≤2 的拼写纠错建议（如 `did you mean 'kafka'?`）。诊断渲染 SHALL 自研最小实现（SHALL NOT 引入第三方诊断框架依赖）。诊断输出 SHALL 遵守 ANSI 门控（非 TTY 去色）。

#### Scenario: 上下文诊断与纠错

- **WHEN** 配置第 3 行使用不存在的组件名 `kafak`
- **THEN** 输出含第 1–6 行源码、第 3 行 `^^^` 指示、错误说明与 `did you mean 'kafka'?` 建议

### Requirement: 脚手架 arkflow init

CLI SHALL 提供 `arkflow init [template] [--dir <目录>]`：内置模板 SHALL 至少含 `quickstart` / `cdc` / `iot-window` / `dlq` 四套，每套为带注释的可跑配置（生成后 `arkflow -c <file>` 即可直跑或明确提示所需外部服务）。模板内容 SHALL 与 `examples/` 治理分类（user-manual-coverage 域）同源引用，SHALL NOT 复制出第二份漂移副本。

#### Scenario: init 后即可跑

- **WHEN** 执行 `arkflow init quickstart --dir demo` 后对生成配置执行校验与运行
- **THEN** 校验通过、管道可跑通（quickstart 为零外部依赖模板）；四模板均带注释

### Requirement: 本地单测试跑 arkflow test 与 --dry-run

CLI SHALL 提供 `arkflow test -c <配置> [--input <样本 JSONL>]`：单流、单源的纯内存试跑（不依赖外部 Kafka/DB），返回该流的输出行计数、捕获样本及 DLQ 记录（信封形状与 WASM L2 执行契约同构先例），SHALL 支持 `--max-rows` 限制捕获的输出样本。当前本地执行子集包含 `generate`/`memory` 源、`json_to_arrow`/`arrow_to_json`/`sql` 算子和 `stdout`/`drop` 端点；遇到需外部服务或不支持本地执行的组件 SHALL 诚实列出跳过的组件，SHALL NOT 假装执行。指定 `--input` 时 SHALL 使用样本替换源，而非验证真实连接器。`arkflow -c <配置> --dry-run` SHALL 仅执行编译并输出 DAG 摘要（节点/边/组件类型）不运行。二者 SHALL NOT 产生任何外部网络/存储副作用。

#### Scenario: 纯内存单测

- **WHEN** 以 `memory`→`json_to_arrow`→`sql`（`SELECT value FROM flow WHERE value > 2`）→`arrow_to_json`→`stdout` 单流管道和 value 分别为 1、3、5 的三行 JSONL 样本执行 `arkflow test`
- **THEN** 报告 3 行输入、2 行输出、0 行 DLQ，输出 value 为 3 和 5；正常 SQL 过滤 SHALL NOT 产生 DLQ，零外部连接

#### Scenario: 坏数据进入 DLQ

- **WHEN** 以 `memory` 源的 JSON codec 配置 `on_error: dlq`，配置 `stdout` 输出及 `error_output`，使用一条坏 JSON 和一条合法 JSON 的样本执行 `arkflow test`
- **THEN** 报告 1 行输出及 1 条 `parse_error` DLQ 记录，试跑成功退出，零外部连接

#### Scenario: 外部算子诚实跳过

- **WHEN** 管道含 kafka source 时执行 `arkflow test`
- **THEN** 列出 `test skipped: requires external service (kafka, source)`；如提供 `--input`，仅执行受支持的样本处理流程，不将其输出声明为 Kafka 真实读取结果

### Requirement: Shell 自动补全

CLI SHALL 提供 `arkflow completions <zsh|bash|fish>` 输出对应 shell 补全脚本（clap_complete 接入），覆盖子命令、flags 与模板名枚举；安装方式 SHALL 在 README 安装矩阵中说明（release-engineering 域翻新时同步）。

#### Scenario: 三 shell 生成

- **WHEN** 分别执行 `arkflow completions zsh|bash|fish`
- **THEN** 输出可 source 的合法补全脚本，子命令与 flags 可补全

