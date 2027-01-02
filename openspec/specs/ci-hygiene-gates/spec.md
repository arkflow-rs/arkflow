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

CI SHALL 为独立 Cargo workspace 的 `tools/arkflow-agent` 提供门禁作业：在触及 `tools/arkflow-agent/**`、`ci/release/**` 或门禁 workflow 本身的变更上运行 `cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings` 与 `cargo test --locked`（含 MCP stdio 协议一致性测试与真实同版本 Hub 端到端测试）。真实 Hub 端到端测试 SHALL 由 CI 构建同提交的 `arkflow-server` 并以环境变量提供其路径，测试使用临时数据目录与测试凭据并在结束后清理。该作业 SHALL 纳入合并前必过状态检查。

#### Scenario: 触及 agent 目录的 PR 触发门禁

- **WHEN** PR 修改 `tools/arkflow-agent/src/tools.rs`
- **THEN** CI 运行 agent 的 fmt/clippy/test 与真实 Hub 端到端作业；任一步失败则该 PR 的必过检查为失败

#### Scenario: 无关 PR 不被拖慢

- **WHEN** PR 仅修改 `docs/` 或根 workspace 其他 crate
- **THEN** agent 门禁作业不触发（路径过滤），既有根 workspace 门禁照常运行

