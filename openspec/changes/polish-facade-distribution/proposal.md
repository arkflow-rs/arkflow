# 变更提案：polish-facade-distribution（仓库门面翻新 + 开箱分发闭环 + examples 治理 + 一键本地 Console + arkflow-py 收口）

## Why

体检把「新用户第一天」的摩擦摸排清楚：仓库门面残留历史内部过程文件；README 还挂着过时 `0.5 release docs` 与旧版本硬编码，新官网/WASM Playground/`-c -` 直跑这些最亮的能力首屏一概看不到；新用户要 **15 分钟源码编译**才能跑起来（无预编译二进制/安装脚本/brew）；`examples/` 68 个文件内部冒烟与用户最佳实践混作一团、零 README；本地体验引擎+Hub+Console 要手动配 3 份 YAML；`arkflow-py` 缺一次全链路收口（版本同步/wheel 门禁/类型提示/报错可读性/端到端示例）。本提案把「门面 + 分发 + 示例 + Console + Python SDK」一次收口为开箱即用。

## What Changes

- **release-engineering（2 ADDED）**：
  - 「仓库门面与 README 翻新」——清理/归档历史内部过程文件（`CODE-REVIEW-2026-11-15.md`、`PRODUCT-ITERATION-2026-11-22.md` 移入 docs/internal/ 或删除）；README.md 与 README_zh.md 全面翻新：去 `0.5 release docs` 与旧版本硬编码，首屏接入新官网、浏览器 WASM Playground 入口、10 秒 `-c -` stdin 直跑、完整安装矩阵与实景图——**严守红线：根目录 `.agent`、`.claude`、`.codex`、`.zcodeignore` 与 `AGENTS.md`/`CLAUDE.md` 绝对保留不动**；严守零 x-link 联动与零虚构数字（Benchmark 数字须符合 benchmark-protocol 披露口径）
  - 「预编译双架构开箱分发」——GitHub Releases 预编译二进制（macOS/Linux × arm64/amd64 四矩阵）+ 一行安装脚本（`curl | sh`，含校验和）+ `cargo-binstall` 元数据 + Homebrew tap/formula 模板；告别 15 分钟源码编译
- **user-manual-coverage（1 ADDED）**：「examples/ 分层治理」——68 文件分类：内部冒烟测试（`*_smoke_test.yaml`）迁入 `examples/internal-smoke/`（或对应测试目录），面向用户最佳实践按场景归类（quickstart/cdc/iot/etl/dlq…）；补齐 `examples/README.md`（每例标注「零依赖 5 秒直跑」vs「需外部服务 <服务清单>」）；与 cli-dx 域 `arkflow init` 模板同源引用不复制漂移
- **control-plane-deployment（1 ADDED）**：「一键本地 Console 编排」——单条命令（`docker compose -f deploy/local-console.yaml up`）10 秒拉起引擎 + Hub + Console + 演示流，零手动配 3 份 YAML；演示流使用零外部依赖算子；compose 文件随仓库分发并纳入对账测试（起得来、健康检查全绿）
- **python-sdk-packaging（1 ADDED）**：「arkflow-py 全链路收口」——版本号与 workspace 同步核对、wheel 构建进 CI 门禁、`_arkflow.pyi` 类型提示完整性核对、Python 侧报错可读性（Rust panic 不外泄、异常信息含根因与修复建议）、Polars/DuckDB 零拷贝端到端示例验收
- **specs**：release-engineering / user-manual-coverage / control-plane-deployment / python-sdk-packaging 四域 delta

## Impact

- **改动面**：仓库根（README×2 + 过程文件归档）、`.github/workflows`（release 四矩阵 + 安装脚本发布）、`deploy/local-console.yaml`（新增）、`examples/`（目录重组 + README）、`crates/arkflow-py`（收口五项）、`docs/scripts`（安装文档）
- **红线**：**保留清单绝对不动**——`.agent`/`.claude`/`.codex`/`.zcodeignore`/`AGENTS.md`/`CLAUDE.md`；零 x-link 联动（主人裁决延续）；零虚构数字（Benchmark 引用须按 benchmark-protocol 口径标注环境）
- **既有口径不回退**：release-engineering 既有 tag→Release 工件/changelog/security policy、maturin 打包与 wheel 特性集、extension-module 可选等语义全部保留，本提案为叠加收口
- **明确不做**：Windows 预编译矩阵（V1 macOS/Linux × arm64/amd64 四矩阵，Windows 留后续）；私有 registry 分发；Console UI 改版（提案 4 另案）；arkflow-py API 面 expansion（experimental 口径不变）
