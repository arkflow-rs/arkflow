# 设计：productize-arkflow-agent-mcp

## Context

`tools/arkflow-agent` 是 PR #1682 合入的独立 Rust 工具（独立 Cargo workspace，`tools/arkflow-agent/Cargo.toml:9-10`，`publish = false`），面向 Hub operator API（`/api/v1`），提供三种入口：Rust 库 `HubClient`、JSON CLI（`arkflow-agent list` / `call <tool>`）、官方 `rmcp` stdio MCP Server（`arkflow-agent stdio`）。现有 10 个工具（`src/tools.rs:16-58`）：

| 工具 | 类别 | 变更面 | 备注 |
| --- | --- | --- | --- |
| `fleet_status`、`list_nodes`、`list_jobs`、`get_operation`、`get_approval`、`get_rollout` | 只读 | 无 | 字段经 `model.rs` allowlist 投影 |
| `validate_job` | 只读校验 | 无（不建 Job） | 需 `configure` 权限 |
| `validate_node_config`、`diff_node_config` | 诊断（会在节点上排队只读命令） | 无部署变更 | `readOnlyHint=false`，需 `configure`，经 `get_operation` 取回执 |
| `request_config_approval` | 受控写（仅提交审批请求） | 仅创建审批请求 | 默认隐藏，需 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` + Hub `manage_rollouts` + approval 策略开启 |

安全实现已经存在：响应投影见 `src/model.rs:1-70`，令牌脱敏见 `src/lib.rs:70-77,327`，单次尝试/无重定向/无重试客户端见 `src/lib.rs:120-128`，correlation id 见 `src/lib.rs:58-69,154-168`，stdio 调用预算（30 次/30s、串行、30 并发上限）见 `src/stdio.rs:47-95`，审批请求 opt-in 过滤见 `src/tools.rs:117-121` 与 `src/lib.rs:93-96,303-308`。

缺口是「产品化」：发布流水线、CI、版本闸门、真实 Hub 与真实 MCP Host 的验收、OpenSpec 契约、以及模糊提交后的只读对账工具。本变更把这些补齐，不改动 Hub 服务端 API 与既有 10 个工具的行为。

## Goals / Non-Goals

**Goals:**

- 让 `arkflow-agent` 随每个 ArkFlow Release 发布到四个既有平台（Linux amd64/arm64、macOS amd64/arm64），版本号与发行版一致。
- 提供一条命令即可安装的渠道：`install.sh` + Homebrew tap formula。
- 用真实同版本 Hub 与真实 MCP Host 验收矩阵证明可用性与安全边界；把边界写成可回归的 OpenSpec 需求与测试。
- 让「模糊提交后的对账」有只读工具可用（`list_approvals`），不需要操作员切到 Hub Console。
- 给操作员一份可照做的 Agentic Ops / MCP 文档（EN + zh-Hans）与三个端到端 runbook。

**Non-Goals:**

- 不新增任何变更类工具（审批决定、发布、回滚、执行、启停、任意 HTTP、shell）。
- 不修改 Hub operator API、不新增 Agent 专用 API；不修改审批门与 rollout 语义。
- 不将 agent 并入根 workspace、不发布到 crates.io、不做 Windows 目标。
- 不实现 MCP resources/prompts、长运行任务或后台轮询。
- 不对 Cursor 做 CI 自动化（GUI-only，走固定版本手工验收清单）。

## Decisions

### D1：版本线与发行版对齐（共享版本线）

`tools/arkflow-agent/Cargo.toml:3` 的版本 SHALL 等于根 `Cargo.toml` 的 `[workspace.package].version`（v0.8.0 起），并由 `ci/release/check-version.py` 在 release 前校验（与 tag、Helm chart 同检查）。release workflow 构建 agent 时使用 tag 对应的 workspace 版本命名归档。

- *Why*：验收矩阵要求「真实同版本 Hub」；同版本线让「agent 0.8.0 ↔ Hub 0.8.0」成为可承诺的兼容基线和可检查事实。
- *Alternative rejected*：保持独立版本线（0.1.0）并维护兼容矩阵——首期只有同版本协议，独立版本线不带来收益，反而让安装与验收口径分裂。
- *取舍*：每次 release 需要同步 `tools/arkflow-agent/Cargo.toml` 的 version（由 release PR/changelog 流程完成，`check-version.py` 失败会给出明确提示）。

### D2：独立发布产物（不并入引擎归档）

release workflow 在四个既有目标平台上增加构建 `arkflow-agent`（独立 workspace，`cargo build --release --locked --manifest-path tools/arkflow-agent/Cargo.toml --target <target>`），打包为独立归档 `arkflow-agent-<version>-<target>.tar.gz`（含 `arkflow-agent` 二进制、`LICENSE`、`README.md`、`skills/arkflow/SKILL.md`）与 `.sha256`，在构建主机冒烟 `arkflow-agent --version` 与离线 `arkflow-agent list`（列表模式不需要真实 Hub；`main.rs:9` 目前要求 env，`--version` 新路径不要求），并随 Release 上传。`install.sh` 作为 release 资产一并上传（`https://github.com/arkflow-rs/arkflow/releases/latest/download/install.sh` 可用）。

- *Why*：安装 agent 的用户不需要引擎与 Hub 的 ~100MB 归档；独立产物让 `install.sh` 与 Homebrew formula 只下载小二进制，且冒烟/ABI 检查可独立执行。
- *Alternative rejected*：把 `arkflow-agent` 塞进 `arkflow-<version>-<target>.tar.gz`——安装脚本与 Homebrew 需要下载整包解压，体积与耦合都不划算。

### D3：安装渠道

1. **`tools/arkflow-agent/install.sh`**（POSIX sh）：解析平台（Linux/macOS × x86_64/aarch64，拒绝其他平台并给出明确提示）；默认取最新 Release（`--version vX.Y.Z` 固定版本）；下载对应 `arkflow-agent-<version>-<target>.tar.gz` 与 `.sha256`；`shasum -a 256` / `sha256sum` 校验；默认安装到 `${ARKFLOW_AGENT_INSTALL_DIR:-$HOME/.local/bin}`（`--dir` 可覆盖），不调用 `sudo`；若目标目录不在 `PATH` 打印添加提示；`--dry-run` 只打印将下载的 URL 与目标路径。
2. **Homebrew**：在 `arkflow-rs/homebrew-tap` 维护 `Formula/arkflow-agent.rb`（`brew install arkflow-rs/tap/arkflow-agent`）。release workflow 在 tag 发布成功后渲染 formula（版本、四个平台 URL 与 sha256）并推送到 tap 仓库；需要仓库 secret `HOMEBREW_TAP_TOKEN` 与 tap 仓库存在——未配置时该 job 以提示信息跳过（不失败），release 资产与 install.sh 不受影响。
3. **安装文档**：Agentic Ops 页给出三种安装方式（install.sh / Homebrew / 从源码构建），与既有引擎安装文档区分。

### D4：治理边界（写进 spec 与测试的硬约束）

- **默认只读**：除 `request_config_approval`（默认不在目录中）外，不存在任何改变部署配置、启动/停止、执行或回滚的工具；`validate_node_config`/`diff_node_config` 只排队只读诊断命令且经 `get_operation` 获取回执，`validate_job` 不创建 Job。此条以 `tools.rs:101-121` 的显式白名单为单源，测试断言禁用时目录中不含写工具。
- **opt-in 审批请求**：只有 launcher 进程环境设置 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时 `request_config_approval` 才被编入 tools/list 与 CLI `call` 白名单（`lib.rs:95,303-308`）；工具只能提交对**已存在 Hub 版本**的审批请求，请求参数为 `config_version`、显式 `node_ids`（1–256、无重复）与 `batch_size`（1–256）。批准由另一授权主体在 ArkFlow 内完成；agent 永远不提供 approve / decide / publish / execute / rollback。SKILL.md 规定提交前必须由人工确认完整三元组（`skills/arkflow/SKILL.md:39-56`）。
- **单次尝试与模糊失败**：HTTP 客户端固定 `retry(never)`、不跟随重定向、`http1_only`、连接不复用、超时 0.1–30s（默认 10s，`lib.rs:86-128`）；传输失败/超时返回 `transport_error` 并携带 `correlation_id`（`lib.rs:154-168`）；任何工具都不重试；对 `request_config_approval` 的模糊失败禁止重发（SKILL.md:57-59），只能用只读工具对账。
- **新增 `list_approvals` 只读对账工具**：`GET /api/v1/config-approvals?status=<pending|approving|approved|rejected|expired>&page=&page_size=`（Hub 路由见 `api/routes.rs:217-220`；鉴权 `Read` + `config_approval` scope，见 `api/config_approvals.rs:73-104`）；响应经与 `get_approval` 同构的 `Approval` 投影（`request_id/status/targets/config_version_id/batch_size/requester_id/rollout_id/timestamps/correlation_id`），不返回任何配置内容或候选正文。工具描述明确：只用于对账与观察，不是提交入口。
- **stdio 运行约束**：stdout 仅承载 MCP 协议帧；调用预算 30 次/30s、串行执行、30 个待处理上限、取消在 dispatch 前生效、dispatch 后取消不撤销 Hub 操作（`stdio.rs:47-95`，README 既定语义）；测试保持既有断言并覆盖新工具。

### D5：灰度收敛观测（不新增等待工具）

`get_rollout` 的投影（`src/model.rs:52-67`）已包含 rollout 状态、`batch_size`、`current_batch`、`total_targets` 与每个 target 的 `state` + `observed_config_version`。本变更把观测契约写死：

- 收敛（converged）当且仅当 rollout 状态为成功且**每个**请求 target 的 `observed_config_version` 等于锁定的 `config_version_id`；
- `pending` / `approved` / 请求了某版本本身都不构成收敛证据；`observed_config_version` 缺失或不同的 target 必须逐条列出（`missing | mismatched`），不得用汇总状态掩盖；
- 灰度推进：`batch_size` 控制批次，`current_batch`/`total_targets` 暴露进度；验收测试用真实 Hub 以 `batch_size=1` 验证「第一批 target 收敛后才推进到下一批」的观测路径与失败 target 的暴露。
- *Why 不加 wait 工具*：stdio 适配器没有长运行 MCP 任务与后台轮询（README 已明确）；由 Host Agent 用 `get_rollout` 有界轮询即可，保持工具调用短小可预算。

### D6：端到端验收矩阵

| 层 | 内容 | 执行位置 | 证据 |
| --- | --- | --- | --- |
| L1 协议一致性 | 真实 `arkflow-agent stdio` 子进程：`initialize`（含协议版本协商）、`tools/list`（10/11 个工具、readOnlyHint 与禁用态）、`tools/call` 成功/错误、非法工具、取消（队列中取消不 dispatch）、超限预算 | CI 作业（每次 PR） | 测试断言 |
| L2 真实同版本 Hub e2e | 启动同版本 `arkflow-server`（Hub 模式、临时 SQLite、显式 operator token、approval 策略按场景开/关）：只读三工具 → `validate_job`（含缺节点/不兼容）→ `validate_node_config` → `get_operation` 轮询至 succeeded → `diff_node_config` → `request_config_approval`（opt-in）→ `get_approval` → 另一主体决定 → `get_rollout` 灰度收敛（batch=1）→ `list_approvals` 对账；错误路径：401/403、策略关闭、工具禁用、超时/模糊提交不重发 | CI 作业（每次 PR） | 测试断言 |
| L3 外部 MCP Host | Claude Code、Cursor、Codex：各自 stdio 配置形态（command/env/args）、工具发现、只读调用、Skill 发现、opt-in 审批请求流程。Claude Code 与 Codex 有可脚本化的 headless CLI：固定版本在发布候选时跑通并保存 transcript；Cursor 无稳定 headless：固定版本手工验收清单（步骤 + 截图/记录） | CI：按各主机产生的实际 command/env 形状启动 stdio 子进程做协议级实跑；发布候选：主机二进制 checklist | `docs/docs/operate/control-plane/agentic-ops.md` 的验收矩阵表 + release checklist 记录 |
| L4 安装分发 | 每个平台归档的 `--version`/`list` 冒烟；install.sh 在 Linux/macOS 上校验 sha256 并安装；Homebrew formula 语法（若 tap 已配置） | release workflow + 发布前演练（workflow_dispatch） | release 日志与 checklist |

- *为什么不把三款主机二进制都塞进每 PR CI*：第三方 CLI 的安装与登录态在 CI 上不稳定、版本漂移会掩盖本地回归；协议级实跑（L1）与真实 Hub（L2）常驻 CI 保证代码正确，主机二进制实跑用固定版本在发布候选时验收并留证据（L3）。
- *主机验收基线版本*：在 `agentic-ops.md` 记录三款主机各自的测试版本号（如 Claude Code、Codex CLI、Cursor），升级时更新记录。

### D7：CI 与发布改动

- 新增 `.github/workflows/agent.yml`：`paths` 触发 `tools/arkflow-agent/**`、`.github/workflows/agent.yml`、`ci/release/**`；job 1：fmt / clippy（`-D warnings`）/ `cargo test --locked`（在 `tools/arkflow-agent` 目录，独立 workspace）；job 2：构建根 workspace 的 `arkflow-server`（debug 或 release 均可，复用缓存）后设置 `ARKFLOW_SERVER_BIN` 跑 L2 真实 Hub e2e；两 job 进分支保护必过集合。
- `release.yml`：`build` matrix 增加构建 agent、独立归档与冒烟（见 D2）；新增 `install.sh` 上传；新增 `homebrew-tap` job（`needs: release`、`if` 配置了 `HOMEBREW_TAP_TOKEN`）；`crates-dry-run` 保持只覆盖根 workspace 4 个 crate（agent `publish=false`）。
- `ci/release/check-version.py`：增加读取 `tools/arkflow-agent/Cargo.toml` 的 `version` 并与 tag/workspace 比对；不匹配时明确提示 bump。

### D8：文档与示例（EN + zh-Hans 同变更交付）

- 新增 `docs/docs/operate/control-plane/agentic-ops.md`（侧栏 Control Plane 组，`docs/sidebars.ts:106-115`）：定位（与 Hub 内置 AI Copilot 的区别：Copilot 是坐席内提案助手；`arkflow-agent` 是外部 Agent 的 MCP/CLI 入口）、安装（install.sh / Homebrew / 源码）、配置（`ARKFLOW_HUB_URL`/`ARKFLOW_TOKEN`/`ARKFLOW_TIMEOUT_SECONDS`/`ARKFLOW_ALLOW_APPROVAL_REQUESTS`）、三主机接入（Claude Code/Cursor/Codex 的 stdio 配置样例；token 只走环境/secret store，不进参数）、工具目录与权限映射表、安全边界、审批请求与灰度收敛观测流程、对账、排障（401/403、策略关闭、超时、rate_limited、invalid_hub_response）、验收矩阵。
- 三个端到端 runbook（文档内命令片段，经 docs-check 的 YAML/命令块门禁校验）：①只读舰队巡检（fleet_status → list_nodes/list_jobs → 报告）；②配置校验与受控审批请求（validate_node_config → get_operation → 人工确认 → request_config_approval → get_approval）；③灰度 rollout 收敛观测与模糊提交对账（list_approvals → get_rollout → 逐 target observed_config_version 核对）。
- `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/operate/control-plane/agentic-ops.md` 结构对等翻译；`docs/docs/operate/control-plane/ai-copilot.md` 与 `operate/control-plane.md` 增加交叉链接；`docs/docs/reference/known-limitations.md` 声明边界（仅 stdio MCP、无长任务/无变更工具、不代批）。
- 如新增 `examples/` 示例文件，登记进 `docs/reference/example-manifest.json` 并过 `cargo test --locked -p arkflow --test examples_validate`。

## Risks / Trade-offs

- **版本同步负担**：每次 release 需同步 agent 版本；用 `check-version.py` 失败快且给出修复指引。
- **Homebrew tap 依赖外部仓库与 secret**：先做可跳过步骤；未配置时不影响发布资产与 install.sh（在提案中列为需主人确认的基础设施项）。
- **主机验收漂移**：Claude Code / Cursor / Codex 的配置格式与协议版本会演进；矩阵表固定记录验收版本，协议层 CI 保证不变（rmcp 负责版本协商并声明支持 `2025-11-25`）。
- **`list_approvals` 的泄露面**：投影与 `get_approval` 同构、只含元数据与 ID，不含配置内容/候选正文；`Read` 权限 + `config_approval` 资源 scope 由 Hub 强制。
- **64 位 Linux/macOS 之外的平台**：拒绝安装并提示源码构建；与既有四平台发布矩阵一致。
