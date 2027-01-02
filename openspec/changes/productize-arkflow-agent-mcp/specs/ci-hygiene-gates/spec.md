## ADDED Requirements

### Requirement: ArkFlow Agent 独立 workspace CI 门禁

CI SHALL 为独立 Cargo workspace 的 `tools/arkflow-agent` 提供门禁作业：在触及 `tools/arkflow-agent/**`、`ci/release/**` 或门禁 workflow 本身的变更上运行 `cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings` 与 `cargo test --locked`（含 MCP stdio 协议一致性测试与真实同版本 Hub 端到端测试）。真实 Hub 端到端测试 SHALL 由 CI 构建同提交的 `arkflow-server` 并以环境变量提供其路径，测试使用临时数据目录与测试凭据并在结束后清理。该作业 SHALL 纳入合并前必过状态检查。

#### Scenario: 触及 agent 目录的 PR 触发门禁

- **WHEN** PR 修改 `tools/arkflow-agent/src/tools.rs`
- **THEN** CI 运行 agent 的 fmt/clippy/test 与真实 Hub 端到端作业；任一步失败则该 PR 的必过检查为失败

#### Scenario: 无关 PR 不被拖慢

- **WHEN** PR 仅修改 `docs/` 或根 workspace 其他 crate
- **THEN** agent 门禁作业不触发（路径过滤），既有根 workspace 门禁照常运行
