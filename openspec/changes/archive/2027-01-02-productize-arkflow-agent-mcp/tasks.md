# Tasks：productize-arkflow-agent-mcp

## Phase 0：前置核对

- [x] 0.1 基于最新 main 开工；核对 `tools/arkflow-agent` 现有工具/测试与 `release.yml`、`rust.yml`、`ci/release/check-version.py` 行号；确认 v0.8.0 版本计划（agent 版本对齐根 workspace 版本）
- [x] 0.2 确认 Homebrew tap 基础设施：`arkflow-rs/homebrew-tap` 仓库与 `HOMEBREW_TAP_TOKEN` secret 是否就绪（未就绪则按 D3 条件跳过实现，文档注明）

## Phase 1：治理契约与 `list_approvals` / `--version`

- [x] 1.1 `tools/arkflow-agent/src/tools.rs`：新增只读命令 `ListApprovals { status?, page?, page_size? }`，schema 与 Hub `GET /api/v1/config-approvals` 对齐（status 枚举 pending/approving/approved/rejected/expired，page/page_size 同 list_nodes），`readOnlyHint=true`、`idempotentHint=true`；保持白名单与禁用态过滤不回归
- [x] 1.2 `tools/arkflow-agent/src/lib.rs` + `model.rs`：dispatch `list_approvals` → `/config-approvals`（带 query），响应按 `Approval` 同构投影分页（`Page<Approval>`），不返回配置内容；错误态与既有 `hub_http_error`/`transport_error` 一致
- [x] 1.3 `tools/arkflow-agent/src/main.rs`：`--version`（与 `-V`）输出版本并退出 0，不要求 `ARKFLOW_HUB_URL`/`ARKFLOW_TOKEN`；非法参数仍走既有 `invalid_argument` 错误 JSON
- [x] 1.4 更新 `tools/arkflow-agent/skills/arkflow/SKILL.md`：模糊提交后的对账步骤改为 `list_approvals`（按 status=pending 过滤）→ 匹配已知 `config_version`/目标/时间 → `get_approval`/`get_rollout`；明确禁止重发
- [x] 1.5 单测/入口测试：`list_approvals` 投影与分页、状态枚举拒绝、禁用目录不含 `request_config_approval`、`--version` 离线可用；`tools/arkflow-agent/README.md` 工具表更新（10→11，对账示例）

## Phase 2：真实 Hub e2e 与 MCP 协议一致性验收

- [x] 2.1 测试支撑：`tools/arkflow-agent/tests/real_hub.rs`（或等价 e2e 二进制）通过 `ARKFLOW_SERVER_BIN` 启动同版本 `arkflow-server` Hub（临时数据目录、显式 operator token、按场景配置 approval 策略）；测试内清理进程与临时目录
- [x] 2.2 L2 场景齐全：`fleet_status`/`list_nodes`/`list_jobs` → `validate_job`（合法/缺节点/不兼容）→ `validate_node_config` → `get_operation` 轮询至 succeeded → `diff_node_config` → `request_config_approval`（`ARKFLOW_ALLOW_APPROVAL_REQUESTS=1`）→ 另一主体 `decide` → `get_approval` → `get_rollout`（`batch_size=1` 灰度，逐 target `observed_config_version`）→ `list_approvals` 对账
- [x] 2.3 L2 错误路径：未授权（401/403）、审批策略关闭、工具禁用（不设 opt-in 时 `request_config_approval` 不存在）、`validate_job` 返回 `valid:false` 仍为成功读、response 过大（4MiB 上限）、超时（`ARKFLOW_TIMEOUT_SECONDS` 小值触发）返回 `transport_error` 且无自动重试（Hub 侧只收到一次请求）
- [x] 2.4 L1 MCP 协议一致性：用真实 `arkflow-agent stdio` 子进程走 JSON-RPC：`initialize`→`tools/list`（11 个工具、读/诊/写注解与禁用态）→`tools/call` 成功与 structured error→未知工具→队列中取消不 dispatch→超过调用预算返回 `rate_limited`；stdout 仅协议帧断言
- [x] 2.5 主机配置形状 fixture：在 `tools/arkflow-agent/acceptance/` 存放 Claude Code / Cursor / Codex 的 stdio 配置样例（仅占位符，不含真实 token），L1 以各主机实际 command/args/env 形状启动子进程验证

## Phase 3：CI 与发布分发

- [x] 3.1 新增 `.github/workflows/agent.yml`：`tools/arkflow-agent/**`、`ci/release/**`、workflow 自身路径触发；job `agent-checks` 跑 fmt / clippy（`-D warnings`）/ `cargo test --locked --manifest-path tools/arkflow-agent/Cargo.toml`；job `agent-real-hub-e2e` 构建 `arkflow-server` 后设 `ARKFLOW_SERVER_BIN` 跑 L2；并入必过门禁
- [x] 3.2 `ci/release/check-version.py`：读取 `tools/arkflow-agent/Cargo.toml` 的 version，要求与 tag/workspace 一致；补充 `ci/release` 单测覆盖通过/不一致/缺失
- [x] 3.3 `tools/arkflow-agent/Cargo.toml` 版本对齐到发布版本（v0.8.0）；新增 `tools/arkflow-agent/install.sh`：平台/架构检测（Linux/macOS × x86_64/aarch64）、`--version`、`--dir`、`--dry-run`、sha256 校验、默认 `~/.local/bin`、无 sudo、不支持平台明确报错；shell 语法检查（`sh -n`）与本地干跑测试
- [x] 3.4 `.github/workflows/release.yml`：四目标构建 `arkflow-agent`（独立 manifest-path）、打包 `arkflow-agent-<version>-<target>.tar.gz`（含二进制、LICENSE、README.md、skills/arkflow/SKILL.md）与 `.sha256`、构建主机冒烟 `--version` 与离线 `list`、上传归档与 `install.sh`；`workflow_dispatch` 干跑通过
- [x] 3.5 Homebrew：`arkflow-rs/homebrew-tap` 的 `Formula/arkflow-agent.rb` 模板与 release workflow 更新 job（`HOMEBREW_TAP_TOKEN` 缺失时跳过并提示，不阻塞）；`brew style`/`ruby -c` 语法校验（若 tap 就绪）

## Phase 4：文档与示例（EN + zh-Hans）

- [x] 4.1 `docs/docs/operate/control-plane/agentic-ops.md`（新页）：定位与 AI Copilot 的区别、三种安装方式、环境变量配置、Claude Code/Cursor/Codex 接入样例、工具目录与权限映射表、安全模型、审批请求与灰度收敛观测、对账、排障、主机验收矩阵（含测试版本号记录）
- [x] 4.2 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/operate/control-plane/agentic-ops.md`：结构对等中文版
- [x] 4.3 导航与交叉链接：`docs/sidebars.ts` Control Plane 组加入 `operate/control-plane/agentic-ops`；`docs/docs/operate/control-plane.md`、`operate/control-plane/ai-copilot.md` 与 `spaces.tsx`/搜索数据按需更新
- [x] 4.4 三个端到端 runbook 纳入文档（只读巡检、校验+受控审批请求、灰度收敛观测与模糊提交对账），YAML/命令片段过 docs-check 门禁；如新增 `examples/` 文件则登记 `docs/reference/example-manifest.json` 并过 `examples_validate`
- [x] 4.5 运行 `pnpm docs:check`（含链接、i18n 结构对等、示例校验）与 `openspec validate --all --strict`

## Phase 5：门禁与交付

- [x] 5.1 `cargo build --locked` / `cargo test --locked`（根 workspace）与 `tools/arkflow-agent` 独立 workspace 的 `cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked` 全过
- [x] 5.2 PR 到 main（feat(tools): productize arkflow-agent MCP），报告与提案差异点
- [x] 5.3 实现完成后按惯例归档 openspec 变更
