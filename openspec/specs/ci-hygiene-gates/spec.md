# ci-hygiene-gates Specification

## Purpose
固化 CI 卫生门禁为可验证契约：cargo CI 命令一律 `--locked`（锁文件不得被 CI 静默改写）；clippy 纪律随 `[workspace.lints]` 清单走并经 `[lints] workspace = true` 继承；成员 crate 依赖 `rand` SHALL 经 `[workspace.dependencies]` 声明（锁卫生测试强制，rand 三代传递共存如实记录为不可收敛豁免）。源自 2026-11 全量代码审查（`CODE-REVIEW-2026-11-15.md`）批次 7（CI 卫生）。
## Requirements
### Requirement: CI cargo commands SHALL run with a consistent lockfile

Every CI workflow invocation of cargo build/clippy/test/coverage/benchmark SHALL pass `--locked`, so the lockfile can never be silently rewritten by a CI run: a manifest change without a matching `Cargo.lock` update fails the run instead of resolving fresh versions on the runner.

#### Scenario: Manifest change without lockfile update fails CI

- **WHEN** a pull request modifies a workspace `Cargo.toml` without committing the corresponding `Cargo.lock` update
- **THEN** the CI cargo command exits with a lockfile-consistency error instead of resolving new versions

#### Scenario: Dependabot lockfile updates stay green

- **WHEN** a dependency-refresh pull request updates both the manifest and `Cargo.lock`
- **THEN** the `--locked` cargo commands pass unchanged

### Requirement: Clippy discipline SHALL live in the workspace manifest

The clippy baseline SHALL be declared in the root `[workspace.lints]` and inherited by every workspace member via `[lints] workspace = true`; CI SHALL still deny warnings. Only lints that are clean across the entire workspace (including tests) SHALL be listed, so enabling them never breaks a build.

#### Scenario: Local clippy run enforces the same baseline as CI

- **WHEN** a contributor runs `cargo clippy --workspace --all-targets` locally without the CI `-D warnings` suffix
- **THEN** the lints declared in `[workspace.lints]` still fire, because every member crate inherits the workspace lints table

#### Scenario: Noisy lints are not enabled

- **WHEN** a lint candidate would flag existing workspace code (e.g. `unwrap_used` against thousands of test-module unwraps)
- **THEN** it MUST NOT be added to `[workspace.lints]` until the violations are cleaned up — the table stays buildable at all times

### Requirement: Member crates SHALL declare rand only through the workspace table

A workspace member's `[dependencies]`/`[dev-dependencies]` SHALL reference `rand` as `rand = { workspace = true }`, never with a direct version requirement. The lockfile MAY resolve multiple rand major versions when transitive dependencies pin incompatible ranges (as of 2026-11: `jsonwebtoken`/`nkeys`/`rsa` pin ^0.8, `arrow-avro` via datafusion pins ^0.9, `apache-avro`/`ballista`/`async-nats` pin ^0.10) — this coexistence is documented in the lock-hygiene test and MUST NOT be asserted away as a single-version failure.

#### Scenario: Direct rand declaration fails the lock-hygiene test

- **WHEN** a workspace member declares `rand = "0.10"` (or any direct version) outside `[workspace.dependencies]`
- **THEN** the `dependency_lock_hygiene` convention test fails, naming the offending manifest and line

#### Scenario: Transitive multi-major coexistence is accepted

- **WHEN** `Cargo.lock` resolves rand 0.8, 0.9 and 0.10 solely due to transitive dependency ranges
- **THEN** the single-version lock-hygiene assertions (arrow/datafusion/zstd) still pass and the convention test documents the pinned transitive dependents rather than failing

#### Scenario: Workspace-table declaration passes

- **WHEN** every member declares `rand = { workspace = true }` and version selection happens only in `[workspace.dependencies]`
- **THEN** the convention test passes

### Requirement: axum 路由与 openapi.json 对账门禁

CI SHALL 包含自动化路由对账门禁：Rust 侧测试从真实 axum Router 收集实际路由集合（method × path），与 `openapi.json` 生成产物的操作集合做**双向差集断言**——任一侧存在另一侧缺失的 path×method SHALL 测试失败并报出缺失清单。该门禁 SHALL 杜绝「新增/改动路由未登记进 API 文档即静默漂移」（体检实测当前 63/68 无漏属生成器机制无护栏）。对账测试 SHALL 同时固化生成产物（生成器改动导致产物漂移亦被捕获）。

#### Scenario: 漏登记路由被门禁拦截

- **WHEN** 新增一个 axum handler 路由但未登记进 openapi 生成
- **THEN** 对账测试失败并报出该 path×method 缺失，CI 红；补登记后转绿

### Requirement: ArkFlow Agent 独立 workspace CI 门禁

每个目标为 main 的 PR SHALL 报告固定的 `Agent compatibility` 汇总状态。Agent、Hub 服务端、共享构建配置或发布策略变更（`tools/arkflow-agent/**`、`crates/arkflow-server/**`、`ci/release/**`、Hub 使用的 Core 控制/配置/Job 模型、Job 验证入口、fixture 使用的插件注册与 generate/drop 组件、相关 Cargo 清单/根锁文件、Cargo 配置、Rust 工具链或 agent workflow）SHALL 运行独立 workspace 的 fmt、严格 Clippy、锁定依赖的测试与同提交真实 Hub 端到端验收。真实 Hub 测试使用临时数据与测试凭据，并清理进程和目录。无法确知路径时 SHALL 执行而非跳过测试。合并规则应要求该汇总状态；仓库代码不修改或证明 GitHub 分支保护设置。

#### Scenario: 触及 Agent 或 Hub 的 PR 触发门禁

- **WHEN** PR 修改 Agent 工具实现或 Hub 的配置审批接口
- **THEN** 两项重作业必须成功；路径判定失败、应跑作业跳过或任何应跑作业失败，汇总状态不得通过

#### Scenario: 无关 PR 不被拖慢

- **WHEN** PR 仅修改产品文档或无关 crate
- **THEN** 轻量路径判定及汇总仍报告，跳过 Agent 的编译和真实 Hub 验收；既有根 workspace 门禁不变
