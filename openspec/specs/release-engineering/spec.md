# Purpose

Define the release-engineering gates that make releases reproducible, reviewed, and trustworthy: CI lint/format gates that actually run, tag-driven multi-platform binary releases, crate packaging validation, and user-facing changelog and security policy maintenance.
## Requirements
### Requirement: CI SHALL enforce formatting and lint gates that actually run

The repository's Rust CI SHALL execute `cargo fmt --check` and `cargo clippy --workspace --all-targets -- -D warnings` as blocking steps on every push and pull request. Installing lint components without executing them SHALL NOT count as a gate.

#### Scenario: A pull request introduces a formatting drift

- **WHEN** a pull request contains code that `cargo fmt` would rewrite
- **THEN** the CI formatting step fails and the pull request is blocked until the drift is removed

#### Scenario: A pull request introduces a clippy warning

- **WHEN** a pull request contains code that triggers any clippy warning
- **THEN** the CI lint step fails (warnings are deny-by-default) and the pull request is blocked until the warning is fixed

### Requirement: Pushing a version tag SHALL produce multi-platform binary artifacts on a GitHub Release

Pushing a git tag matching `v*` SHALL trigger a release workflow that builds release binaries for Linux amd64, Linux arm64, macOS amd64, and macOS arm64, packages each as an archive containing the binary plus LICENSE and README, and attaches all archives to a GitHub Release for that tag. The workflow SHALL verify the tag name matches the workspace version before building.

#### Scenario: A version tag is pushed

- **WHEN** a maintainer pushes a tag `v1.0.0` while the workspace version is `1.0.0`
- **THEN** the workflow builds four platform archives named with the tag and target triple and attaches them to the `v1.0.0` GitHub Release

#### Scenario: A tag does not match the workspace version

- **WHEN** a tag `v1.1.0` is pushed while the workspace version is still `1.0.0`
- **THEN** the workflow fails before building with an actionable message telling the maintainer to bump the version first

#### Scenario: The release workflow is exercised without a tag

- **WHEN** the workflow is triggered manually via `workflow_dispatch`
- **THEN** the build matrix and packaging steps run to completion without creating or modifying any GitHub Release

### Requirement: Crate packaging SHALL be validated in CI before any publish

The release workflow SHALL include a job that runs `cargo publish --dry-run` for each publishable crate in dependency order (arkflow-core, arkflow-plugin, arkflow, arkflow-server). The job SHALL NOT perform a real publish; actual publishing remains a maintainer action.

#### Scenario: A crate's packaging metadata breaks

- **WHEN** a change introduces invalid packaging metadata (for example a missing license field or an unresolvable dependency version)
- **THEN** the dry-run job fails and the release is blocked

#### Scenario: Publish order is wrong

- **WHEN** the dry-run job executes with a crate listed before its dependency crate
- **THEN** the job configuration is defined so the workspace's publishable crates always run in dependency order, preventing false failures from ordering

### Requirement: The repository SHALL maintain a user-facing changelog

The repository root SHALL contain a CHANGELOG following the Keep a Changelog format. Until a version is released, entries accumulate under an `Unreleased` heading. When a version tag is created, the maintainer SHALL rename the `Unreleased` section to that version with a date. Changelog entries SHALL cover user-perceivable changes (new components, new configuration, behavior changes, notable fixes) and MAY summarize internal refactoring without listing every internal change.

#### Scenario: A user-visible feature lands without a changelog entry

- **WHEN** a pull request adds a new component or changes documented behavior but does not update CHANGELOG.md
- **THEN** reviewers treat the changelog update as part of the definition of done for that pull request

#### Scenario: A version is released

- **WHEN** the maintainer tags a release
- **THEN** the accumulated `Unreleased` section is renamed to the released version with the release date, and a fresh empty `Unreleased` section is in place

### Requirement: The repository SHALL publish a security policy

The repository root SHALL contain a SECURITY.md stating how to report vulnerabilities (private channels first, with a maintainer contact as fallback), which versions receive security fixes, and the vulnerability handling scope.

#### Scenario: A researcher finds a vulnerability

- **WHEN** someone discovers a security issue in a released artifact
- **THEN** SECURITY.md directs them to a private reporting channel, and the policy commits maintainers to acknowledge and fix according to the stated supported-versions table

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

