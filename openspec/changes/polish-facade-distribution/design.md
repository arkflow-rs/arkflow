# 设计：polish-facade-distribution

## Context

分发现状：release-engineering 域已有「tag 推送 → 多平台二进制工件上 GitHub Release」的 CI 语义，但预编译矩阵与安装动线未打通成「新用户一分钟可用」闭环；examples 68 文件无 README 无分层；本地三件套（引擎+Hub+Console）无编排；arkflow-py 有 maturin 骨架但未收口。主人红线：`.agent`/`.claude`/`.codex`/`.zcodeignore`/`AGENTS.md`/`CLAUDE.md` 绝对保留。

## Non-Goals

- Windows 预编译、私有 registry、deb/rpm 包（V1 四矩阵）
- Console UI 打磨（提案 4 等 UI 交卷另案）
- arkflow-py API 面扩容（experimental 口径不变，仅收口质量）
- README 营销化改写（零虚构数字、Benchmark 引用按 benchmark-protocol 口径）

## Decisions

### D1：README 翻新结构——能力首屏 + 安装矩阵 + 三入口（方案 A，推荐）

- **A（推荐）**：新 README 骨架（中英双语同构）：首屏一句话定位 + 实景图；三个 10 秒入口——`curl | sh` 一行安装、`arkflow -c -` stdin 直跑样例、浏览器 WASM Playground 链接（新官网）；能力矩阵（连接器/算子/DLQ/WASM/控制面）；安装矩阵表（源码/cargo/binstall/brew/预编译下载）；Benchmark 引用只链接 `docs/research/benchmark-*.md` 归档（数字留在归档页，符合披露口径）。过程文件处理：`CODE-REVIEW-2026-11-15.md`/`PRODUCT-ITERATION-2026-11-22.md` 移入 `docs/internal/`（保留历史不丢，脱离门面首屏）。
- B：只删过程文件不动 README。门面最脏的部分恰是 README 过时信息。

### D2：分发矩阵——GitHub Release 工件 + 三安装动线（方案 A，推荐）

- **A（推荐）**：tag 触发的既有 Release 工作流扩展：构建 `x86_64-apple-darwin / aarch64-apple-darwin / x86_64-unknown-linux-gnu / aarch64-unknown-linux-gnu` 四矩阵二进制（tar.gz + SHA256SUMS）上 Release；仓库根 `install.sh`（探测架构 → 下载 → 校验和 → 装入 `~/.local/bin` 或 `/usr/local/bin`）；`cargo-binstall` 元数据进 crate 发布；Homebrew tap/formula 模板（formula 由 tag 自动改版本号生成，tap 仓库分发由人工推）。四件互相引用形成安装矩阵表。
- B：只出二进制不动线。下载后不知道放哪、校验无从做起，开箱目标落空。

### D3：examples 分层——目录即语义（方案 A，推荐）

- **A（推荐）**：三分层：`examples/quickstart/`（零依赖 5 秒直跑）、`examples/scenarios/`（需外部服务，每例头部注释列服务清单与启动方式）、`examples/internal-smoke/`（内部冒烟，标注「非用户示例」）——`*_smoke_test.yaml` 迁入第三层并确认 CI 引用路径同步更新；`examples/README.md` 总表（每例：一句话 + 依赖标注 + 复现命令）；与 cli-dx `arkflow init` 模板同源（模板引用 examples 路径，不复制副本）。
- B：加 README 不挪文件。冒烟测试混在用户示例里，「第一天体验」依然踩坑。

### D4：一键本地 Console——docker compose 单文件（方案 A，推荐）

- **A（推荐）**：`deploy/local-console.yaml`：engine（无头 + 内置演示流配置）+ hub + console 三服务 + 健康检查（readiness 全绿才算 up）+ 零外部依赖演示流（generate→json_to_arrow→输出）；一条命令 `docker compose -f deploy/local-console.yaml up` 后 Console 地址直接打印；对账测试起容器验证三服务健康（CI 可选门控，本地必跑文档化）。镜像缺口：`linux/arm64` 多架构镜像属另一高优项（roadmap 在案），compose 文档标注当前镜像架构要求。
- B：写文档教用户手配三份 YAML。体检指出的门槛原样保留。

### D5：arkflow-py 收口清单——五项验收（定稿，派单口径）

1. 版本同步：crate 版本 = workspace 版本，CI 断言；
2. wheel 构建：maturin build 进 CI 门禁（extension-module optional 既有口径保持，workspace 门禁绿）；
3. `_arkflow.pyi` 完整性：公开 API 全覆盖（mypy --strict 抽查零缺类型）；
4. 报错可读性：Rust panic 不外泄（转 Python 异常 + 根因 + 修复建议）；零拷贝示例（Polars/DuckDB 从 Arrow 直读）端到端跑通并归档输出。

### D6：泳道与 CR

README 门面+分发一条、examples+Console 一条、arkflow-py 一条，三线并行；CR 独立复审（实现者不自审）；验收 = 红线保留清单核对 + 新用户「安装→直跑→Console」全链走查（不含源码编译路径）+ §已达标清单回归。

## 红线自查

1. **主人保留红线绝对不动**：`.agent`/`.claude`/`.codex`/`.zcodeignore`/`AGENTS.md`/`CLAUDE.md` 零触碰（tasks 显式核对步骤）
2. **零 x-link 联动**（主人裁决延续）/ 零虚构数字（Benchmark 引用按 benchmark-protocol 口径）
3. **既有 release/sdk 口径不回退**：changelog/security policy/maturin feature 集保持
4. **分发诚实**：安装矩阵标注各动线的适用平台与限制；compose 标注镜像架构现状
