## ADDED Requirements

### Requirement: ArkFlow Agent 版本对齐与多平台发布产物

`arkflow-agent` 的包版本 SHALL 等于根 workspace 版本（`Cargo.toml` 的 `[workspace.package].version`），并与 release tag 一致；`ci/release/check-version.py` SHALL 校验该一致性并在不匹配时以可操作的提示失败（与 tag/workspace/Helm chart 校验同一门禁）。

推送 `v*` tag 的 release workflow SHALL 在既有四个目标平台（`x86_64-unknown-linux-gnu`、`aarch64-unknown-linux-gnu`、`x86_64-apple-darwin`、`aarch64-apple-darwin`）上构建 `arkflow-agent`，并为每个平台产出独立归档 `arkflow-agent-<version>-<target>.tar.gz`（含 `arkflow-agent` 二进制、`LICENSE`、`README.md`、`skills/arkflow/SKILL.md`）与对应 `.sha256`，在构建主机冒烟 `arkflow-agent --version` 与离线 `arkflow-agent list` 后随 GitHub Release 上传；同时上传 `install.sh` 作为 release 资产（`releases/latest/download/install.sh` 可获取）。`workflow_dispatch` 演练 SHALL 执行同样的构建与冒烟但不创建 Release。

`install.sh` SHALL 支持 Linux/macOS 的 x86_64/aarch64 平台与 `--version`、`--dir`、`--dry-run` 选项；默认取最新 Release、校验 `.sha256`、默认安装到用户目录（不调用 `sudo`），对不支持的平台 SHALL 明确报错退出。Homebrew tap formula（`arkflow-rs/homebrew-tap` 的 `Formula/arkflow-agent.rb`）SHALL 在 tag 发布成功后由 release workflow 渲染版本、各平台 URL 与 sha256 并更新；`HOMEBREW_TAP_TOKEN` 未配置时该步骤 SHALL 以提示跳过且不影响其余发布资产。

#### Scenario: tag 构建 agent 归档

- **WHEN** 维护者推送 `vX.Y.Z` tag 且根 workspace 与 `tools/arkflow-agent` 版本均为 `X.Y.Z`
- **THEN** release workflow 在四个目标平台构建并附加 `arkflow-agent-X.Y.Z-<target>.tar.gz` 与 `.sha256`，冒烟通过，且 `install.sh` 可随 Release 获取

#### Scenario: 版本不一致阻断发布

- **WHEN** tag 为 `vX.Y.Z` 但 `tools/arkflow-agent` 版本仍为旧值
- **THEN** `check-version.py` 在构建前失败并提示更新 agent 版本

#### Scenario: dispatch 演练不发布

- **WHEN** 手动 `workflow_dispatch` 触发 release workflow
- **THEN** agent 构建/打包/冒烟全部执行，但不创建 GitHub Release

#### Scenario: Homebrew 未配置时跳过

- **WHEN** tag 发布成功但 `HOMEBREW_TAP_TOKEN` 未配置
- **THEN** Homebrew 更新步骤跳过并给出提示，release 资产与 install.sh 不受影响

### Requirement: ArkFlow Agent 独立 workspace CI 门禁

CI SHALL 在每次触及 `tools/arkflow-agent/**`、`ci/release/**` 或对应 workflow 的变更上运行独立作业：在 `tools/arkflow-agent` 目录执行 `cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked`（含 MCP stdio 协议一致性测试），并运行真实同版本 Hub 端到端测试（由 CI 先构建根 workspace 的 `arkflow-server`，以环境变量指向可执行文件启动 Hub）。该作业 SHALL 纳入合并前必过门禁。

#### Scenario: Agent 代码变更触发门禁

- **WHEN** PR 修改 `tools/arkflow-agent/src/tools.rs`
- **THEN** CI 运行 fmt/clippy/test 与真实 Hub 端到端作业，失败则 PR 不可合并

#### Scenario: 真实 Hub e2e 使用同版本服务器

- **WHEN** 端到端测试启动 Hub
- **THEN** 使用与当前提交相同构建的 `arkflow-server`，临时数据目录与测试凭据，结束后清理进程与目录
