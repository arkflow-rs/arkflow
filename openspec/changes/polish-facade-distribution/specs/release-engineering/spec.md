## ADDED Requirements

### Requirement: 仓库门面与 README 翻新

仓库门面 SHALL 收敛为对外专业形态：

- **保留红线（绝对不动）**：根目录 `.agent`、`.claude`、`.codex`、`.zcodeignore` 与 `AGENTS.md`、`CLAUDE.md` SHALL 零改动；
- **过程文件归档**：历史内部过程文件（`CODE-REVIEW-2026-11-15.md`、`PRODUCT-ITERATION-2026-11-22.md`）SHALL 移入 `docs/internal/`（保留历史、脱离门面首屏）；
- **README 翻新**：`README.md` 与 `README_zh.md` SHALL 双语同构翻新——去除过时 `0.5 release docs` 与旧版本硬编码；首屏 SHALL 含一句话定位 + 实景图与三个 10 秒入口（`curl | sh` 一行安装、`arkflow -c -` stdin 直跑样例、浏览器 WASM Playground 链接）；SHALL 含完整安装矩阵表（源码/cargo/binstall/brew/预编译下载，标注平台适用性）；Benchmark SHALL 仅链接 `benchmark-protocol` 口径归档（**零虚构数字、SHALL NOT 出现未经环境标注的吞吐宣称**）；SHALL NOT 出现任何端侧采集产品联动内容（零 x-link 红线延续）。

#### Scenario: 保留清单零触碰

- **WHEN** 本变更全部落地后核对根目录
- **THEN** `.agent`/`.claude`/`.codex`/`.zcodeignore`/`AGENTS.md`/`CLAUDE.md` 逐文件 diff 为零，过程文件已入 `docs/internal/`

#### Scenario: 双语 README 首屏

- **WHEN** 打开 README.md 与 README_zh.md 首屏
- **THEN** 三入口（安装/直跑/Playground）与安装矩阵齐全、零过时版本硬编码、零死链

### Requirement: 预编译双架构开箱分发

发布链路 SHALL 提供开箱分发闭环：

- **预编译矩阵**：版本 tag SHALL 产出四矩阵预编译二进制（macOS x86_64/aarch64 + Linux x86_64/aarch64）以 tar.gz + SHA256SUMS 形式上 GitHub Release；
- **一行安装**：仓库 SHALL 提供 `install.sh`（架构探测 → 下载 → SHA256 校验 → 装入 `~/.local/bin` 或 `/usr/local/bin`），支持 `curl | sh` 直用；校验和失败 SHALL 拒绝安装；
- **包管理器动线**：crate 发布 SHALL 携带 `cargo-binstall` 元数据；SHALL 提供 Homebrew formula 模板（tag 自动改版本号生成）与 tap 分发说明；
- **安装矩阵表**：README 安装矩阵 SHALL 列各动线适用平台与限制。

#### Scenario: 一行安装直跑

- **WHEN** 在干净环境执行 `curl -fsSL <install.sh> | sh` 后 `arkflow -c -` 粘贴最小流样例
- **THEN** 安装含校验、命令可用、直跑出输出——全程无源码编译；校验和篡改场景 SHALL 拒绝安装

### Requirement: examples 分层治理

`examples/` 目录 SHALL 分层治理（目录即语义）：

- **三分层**：`examples/quickstart/`（零依赖 5 秒直跑）、`examples/scenarios/`（需外部服务，每例头部注释列服务清单与启动方式）、`examples/internal-smoke/`（内部冒烟测试迁入处，标注「非用户示例」；`*_smoke_test.yaml` 迁入并同步 CI/脚本引用路径）；
- **`examples/README.md`**：总表 SHALL 含每例一句话说明、依赖标注（零依赖 / 需外部服务 + 清单）、复现命令；
- **同源引用**：cli-dx 域 `arkflow init` 模板 SHALL 引用 examples 路径（SHALL NOT 复制出第二份漂移副本）。

#### Scenario: 新用户选例不踩坑

- **WHEN** 用户按 examples/README.md 任选一例复跑
- **THEN** 依赖标注与实际一致（零依赖例真零依赖直跑；需外部服务例在 README 列出全部前置）
