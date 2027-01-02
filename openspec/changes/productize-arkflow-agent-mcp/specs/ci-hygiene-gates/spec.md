## ADDED Requirements

### Requirement: ArkFlow Agent 独立 workspace CI 门禁

每个目标为 main 的 PR SHALL 报告固定的 `Agent compatibility` 汇总状态。Agent、Hub 服务端、共享构建配置或发布策略变更（`tools/arkflow-agent/**`、`crates/arkflow-server/**`、`ci/release/**`、Hub 使用的 Core 控制/配置/Job 模型、Job 验证入口、fixture 使用的插件注册与 generate/drop 组件、相关 Cargo 清单/根锁文件、Cargo 配置、Rust 工具链或 agent workflow）SHALL 运行独立 workspace 的 fmt、严格 Clippy、锁定依赖的测试与同提交真实 Hub 端到端验收。真实 Hub 测试使用临时数据与测试凭据，并清理进程和目录。无法确知路径时 SHALL 执行而非跳过测试。合并规则应要求该汇总状态；仓库代码不修改或证明 GitHub 分支保护设置。

#### Scenario: 触及 Agent 或 Hub 的 PR 触发门禁

- **WHEN** PR 修改 Agent 工具实现或 Hub 的配置审批接口
- **THEN** 两项重作业必须成功；路径判定失败、应跑作业跳过或任何应跑作业失败，汇总状态不得通过

#### Scenario: 无关 PR 不被拖慢

- **WHEN** PR 仅修改产品文档或无关 crate
- **THEN** 轻量路径判定及汇总仍报告，跳过 Agent 的编译和真实 Hub 验收；既有根 workspace 门禁不变
