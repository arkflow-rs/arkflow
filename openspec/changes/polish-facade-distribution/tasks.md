# Tasks：polish-facade-distribution

## Phase 0：前置核对

- [ ] 0.1 基于最新 main 开工，核对既有 Release 工作流、examples 68 文件清单、arkflow-py 现状与 maturin 配置

## Phase 1：仓库门面与 README 翻新（红线先行）

- [ ] 1.1 **红线核对步骤**：确认 `.agent`/`.claude`/`.codex`/`.zcodeignore`/`AGENTS.md`/`CLAUDE.md` 零改动后才开始门面工作
- [ ] 1.2 过程文件归档：`CODE-REVIEW-2026-11-15.md` / `PRODUCT-ITERATION-2026-11-22.md` 移入 `docs/internal/`
- [ ] 1.3 README.md / README_zh.md 翻新（照 design D1 骨架）：去 0.5 release docs 与旧版本硬编码、首屏三入口（curl 安装/stdin 直跑/WASM Playground）、能力矩阵、安装矩阵表、Benchmark 仅链接归档
- [ ] 1.4 双语一致性核对（zh 同构）+ 链接全量走查（零死链）

## Phase 2：预编译分发闭环

- [ ] 2.1 Release 工作流扩展四矩阵（darwin x86_64/aarch64 + linux x86_64/aarch64）tar.gz + SHA256SUMS 上 Release
- [ ] 2.2 `install.sh`（架构探测/下载/校验和/装入路径）+ README 安装矩阵引用
- [ ] 2.3 cargo-binstall 元数据（crate 发布时带上）+ Homebrew formula 模板（tag 自动改版本号）+ tap 分发说明
- [ ] 2.4 端到端验收：干净环境走「curl | sh → arkflow -c - 直跑」全链（含校验和失败路径）

## Phase 3：examples 治理与一键 Console

- [ ] 3.1 examples 三分层重组：quickstart（零依赖）/scenarios（需外部服务，头部注释服务清单）/internal-smoke（冒烟迁移 + CI 引用路径同步）
- [ ] 3.2 `examples/README.md` 总表（每例一句话 + 依赖标注 + 复现命令）+ 与 cli-dx init 模板同源引用核对
- [ ] 3.3 `deploy/local-console.yaml`：engine+hub+console+演示流四服务、健康检查、地址打印；起容器实测 readiness 全绿 + 文档（标注镜像架构现状）
- [ ] 3.4 新用户全链走查：安装 → stdin 直跑 → 一键 Console → examples 任选一例复跑

## Phase 4：arkflow-py 收口

- [ ] 4.1 版本同步 CI 断言（crate 版本 = workspace）
- [ ] 4.2 maturin build 进 CI 门禁（extension-module optional 口径保持）
- [ ] 4.3 `_arkflow.pyi` 完整性核对（mypy --strict 抽查）+ 报错可读性（panic 转 Python 异常 + 根因建议）
- [ ] 4.4 Polars/DuckDB 零拷贝端到端示例跑通并归档
- [ ] 4.5 `openspec validate --strict` + 全量测试 + 红线五条复查（含保留清单二次核对）
