# 变更提案：productize-arkflow-agent-mcp（v0.8.0 Wave 1：Agentic Ops / MCP 工具产品化）

## Why

PR #1682 已把 `tools/arkflow-agent`（独立 Rust Hub 客户端 + JSON CLI + 官方 `rmcp` stdio MCP Server + 内置 Skill）合入 main，但当前只是「仓库里的可运行工具」，还不是「可安装、可验收、可回归的产品」：

1. **不参与发布，用户装不上**：`tools/arkflow-agent/Cargo.toml:9-10` 声明为独立 Cargo workspace，`release-engineering` 的发布流水线只构建根 workspace 的两个二进制——`.github/workflows/release.yml:141` `cargo build --release ... -p arkflow -p arkflow-server`，归档冒烟只检查 `arkflow-server`/`arkflow`（`:185`）。没有二进制资产、没有安装脚本、没有 Homebrew 入口，用户只能装 Rust 工具链自行 `cargo build --locked`。
2. **版本与 Hub 脱轨**：`tools/arkflow-agent/Cargo.toml:3` 版本为 `0.1.0`，根 workspace 为 `0.7.0`；`ci/release/check-version.py` 只校验 tag / workspace / Helm chart 三者一致，agent 不在版本闸门内。客户端协议面向 Hub 的 `/api/v1` operator API（`tools/arkflow-agent/README.md:5-6`），却没有与发行版同版本发布与验收的约束。
3. **CI 零覆盖**：`.github/workflows/rust.yml` 只跑根 workspace（`cargo test --workspace` 不包含独立 workspace 的 `tools/arkflow-agent`）；仓库内没有任何 workflow 引用 `tools/arkflow-agent`。`tools/arkflow-agent/tests/entrypoints.rs:93` 的 `fixture()` 只起一个 loopback 假 HTTP 服务器，没有对真实同版本 Hub 的端到端测试，也没有对真实外部 MCP Host（Claude Code / Cursor / Codex）的验收矩阵。
4. **治理边界只写在代码与 README，不是可回归契约**：默认只读与工具白名单见 `tools/arkflow-agent/src/tools.rs:16-58,101-121`，审批请求 opt-in 见 `src/lib.rs:93-96,303-308`，单次尝试/无重定向/无重试的 HTTP 客户端见 `src/lib.rs:120-128`，stdio 调用预算见 `src/stdio.rs:47-95`——这些正是 Agentic Ops 的安全核心，但 `openspec/specs/` 没有任何能力域覆盖它，也没有测试把「绝不自批/发布/回滚/执行」「超时与模糊失败不得重发」「审批通过不等于收敛」钉成门禁。
5. **模糊提交缺少对账工具**：Hub 已提供 `GET /api/v1/config-approvals?status=...`（`crates/arkflow-server/src/api/routes.rs:217-220`、`api/config_approvals.rs:73-104`），但 agent 目录只有 `get_approval(request_id)`（`tools.rs:44-57`）；提交超时或回执丢失后，Agent 无法按状态列出待审批请求完成对账，SKILL 只能让操作员去 Hub Console 查（`skills/arkflow/SKILL.md:57-59`）。
6. **文档站没有 Agentic Ops / MCP 专题**：`docs/sidebars.ts:100-115` 的 Control Plane 分组没有对应页面，`docs/docs/` 中不存在 agent/MCP 专题文档；三款主机的配置方式、工具与权限映射、端到端示例都只能读仓库 README。

## What Changes

- **新增能力 `agentic-ops-mcp`**（OpenSpec spec delta），把已实现的安全边界与产品化交付固化为可验证需求：
  - **工具目录与默认只读姿态**：10 个既有工具（7 个只读 + 2 个节点诊断 + 1 个 opt-in 审批请求）保持不变；新增 1 个只读工具 `list_approvals`（按状态分页列出审批请求，供模糊提交后的对账；字段投影与 `get_approval` 同构）；工具目录严格白名单，不提供任意 HTTP、shell、执行、直接发布、直接回滚、审批决定或自批工具；响应只回传 allowlist 字段；本地调用预算/串行限流/取消语义不变。
  - **受控审批请求边界**：`request_config_approval` 仅在 `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` 时出现在 tools/list；提交前必须由人工确认完整 `config_version`、`node_ids`、`batch_size`；只提交请求，批准由另一授权主体在 ArkFlow 内完成；绝不出现 approve / publish / execute / rollback 工具。
  - **超时、模糊失败与对账幂等**：单次尝试、不跟随重定向、不自动重试（`ARKFLOW_TIMEOUT_SECONDS` 0.1–30s，默认 10s）；传输错误/超时返回 `correlation_id`；提交类调用模糊失败后禁止重发，只允许经 `list_approvals`/`get_approval`/`get_rollout` 只读对账。
  - **灰度收敛观测**：`get_rollout` 必须报告 rollout 状态与每个 target 的 `state` + `observed_config_version`；只有 target 已应用且 `observed_config_version` 等于锁定版本才算收敛；`pending`/`approved`/请求版本本身不构成收敛证据；缺失/不匹配 target 必须逐条列出。
  - **外部 MCP Host 验收矩阵与文档**：新增 `docs/docs/operate/control-plane/agentic-ops.md` 专题 + zh-Hans 对应页，含 Claude Code / Cursor / Codex 的 stdio 配置、工具目录与权限映射、安全模型、审批与灰度观测流程、排障与三个端到端 runbook；配套 `examples/` 可离线校验的示例配置/片段与 example-manifest 登记。
- **修改 `release-engineering`**（ADDED）：ArkFlow Agent 与发行版同版本线；release workflow 为四个既有目标平台构建并发布独立的 `arkflow-agent-<version>-<target>.tar.gz` + `.sha256`（含 LICENSE/README/SKILL.md），冒烟 `--version` 与离线 `list`；`ci/release/check-version.py` 校验 agent 版本与 tag 一致；仓库提供 `tools/arkflow-agent/install.sh`（校验 sha256、按平台/架构选择资产、默认装到 `~/.local/bin`、无 sudo），作为 Release 资产发布；`arkflow-rs/homebrew-tap` 的 `arkflow-agent` formula 由 release workflow 在 tag 发布后更新（需 tap 仓库与 `HOMEBREW_TAP_TOKEN`，未配置时跳过并在日志提示，不阻塞发布资产）。
- **修改 `ci-hygiene-gates`**（ADDED）：新增 `ArkFlow Agent` 独立 workspace 的 CI 作业（`tools/arkflow-agent/**` 变更触发）：`cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked`；新增真实同版本 Hub 端到端测试（启动同版本 `arkflow-server` Hub，覆盖只读、校验、诊断 operation 轮询、opt-in 审批请求、审批拒绝/超时、灰度收敛、对账与错误路径）与 MCP stdio 协议一致性测试（`initialize`/`tools/list`/`tools/call`/取消/错误），并纳入发布前必过门禁。
- **`arkflow-agent` 小幅代码增量**：新增 `--version` 子命令/参数（安装脚本与冒烟用）；新增 `list_approvals` 工具（`skills/arkflow/SKILL.md` 同步对账指引）。

## Capabilities

### New Capabilities

- `agentic-ops-mcp`：外部 Agent 经 CLI / stdio MCP 操作 ArkFlow Hub 的产品契约——有界工具目录与默认只读姿态、受控审批请求治理、超时/模糊失败对账幂等、灰度收敛观测、外部 MCP Host 验收矩阵与文档。

### Modified Capabilities

- `release-engineering`: ADDED「ArkFlow Agent 版本对齐与多平台发布产物」——独立归档、安装脚本、Homebrew formula、版本闸门。
- `ci-hygiene-gates`: ADDED「ArkFlow Agent 独立 workspace CI 门禁」——fmt/clippy/test、真实 Hub e2e 与 MCP 协议一致性测试。

## Impact

- **代码**：`tools/arkflow-agent/src/tools.rs`（新增 `list_approvals` 命令与 schema、保持白名单过滤）、`src/lib.rs`（dispatch `/config-approvals?status=&page=&page_size=`）、`src/model.rs`（审批分页投影）、`src/main.rs`（`--version`）、`skills/arkflow/SKILL.md`（对账指引）；`tools/arkflow-agent/tests/` 新增真实 Hub e2e 与 MCP 协议一致性测试；`tools/arkflow-agent/install.sh`；根仓库 `ci/release/check-version.py`。
- **CI / 发布**：新增 `.github/workflows/agent.yml`；`.github/workflows/release.yml` 扩展构建/打包/冒烟/上传 agent 归档与 install.sh；Homebrew tap 更新步骤（条件执行）；`release-engineering` 与 `ci-hygiene-gates` 门禁保持既有全绿。
- **文档**：`docs/docs/operate/control-plane/agentic-ops.md` 与 `docs/i18n/zh-Hans/.../operate/control-plane/agentic-ops.md`、`docs/sidebars.ts` 与 `spaces.tsx` 导航、`docs/docs/operate/control-plane.md` 索引、`docs/docs/operate/control-plane/ai-copilot.md` 交叉引用（区分内置 Copilot 与外部 Agent MCP）；示例 YAML/命令片段与 `docs/reference/example-manifest.json`（若新增示例文件）；docs-check 门禁全过。
- **零破坏**：既有 10 个工具的名称、参数、注解与行为不变；agent 仍为独立 Cargo workspace（不改根 workspace 成员与引擎 feature 解析，`tools/arkflow-agent/Cargo.toml:9` 既定约束不变）；不新增 Hub 服务端 API（复用既有 operator API）。
- **明确不做（Non-goals）**：
  - 不新增任何变更类工具（不提供 approve、publish、rollout 创建、rollback、启停 Job/Stream、任意 HTTP、shell 或凭据签发工具）。
  - 不把 ArkFlow Agent 并入根 Cargo workspace 或 `arkflow` 主二进制；不加入 crates.io 发布（`publish = false` 保持）。
  - 不做 Windows 发布目标（与既有 `release-engineering` 四平台矩阵一致；Windows 二进制待发布矩阵扩平台时再纳入）。
  - 不提供长运行 MCP 任务、后台轮询、资源/提示（resources/prompts）能力；不实现 Hub 侧 Agent 专用 API。
  - 不把 GUI-only 的 Cursor 自动化进 CI（采用固定版本手工验收清单 + 记录），不改动 Hub 的审批/rollout 语义。
  - 不做 Homebrew Core/官方 cask 申请，不引入除既有 rmcp/reqwest 之外的新第三方依赖。
