# 设计：polish-release-hotpath

## Context

发版现状（快检实锤）：历史 10 个 Release 全 0 资产；`release.yml` 引用 GitHub Actions 已退役的 `macos-13`/`macos-14` runner（矩阵必失败），`:191` 条件逻辑使打 tag 仍 0 资产；`cargo publish` 曾因 `arkflow-plugin` workspace 继承字段问题失败且无 per-PR 门禁（回归静默潜伏九个月）；文档 7 处 `ghcr.io/...:v0.x` tag 不存在、Helm 默认 tag 裸装 ImagePullBackOff、`pip install arkflow` 无对应 PyPI 包。热路径：SQL 池硬编码 4 + 无内存上限（OOM 面）、DLQ 耗尽 fatal 的 NoopAck 丢失面无声明无指标、file 组件语义无定性。

## Non-Goals

- file 组件混合语义改造（以 file_tail 独立组件规划替代，不阻塞本轮）
- SQL 处理器执行模型重构（仅资源边界可配化）
- Helm chart 结构重构、Windows/macOS 之外的发布矩阵扩展
- 与提案 1 重复的 DLQ 预算可配（仅耗尽定性 + 指标）

## Decisions

### D1：macOS runner 替代矩阵（方案 A，推荐）

- **A（推荐）**：darwin aarch64 与 darwin x86_64 共用 GitHub Actions 现役 Apple Silicon runner `macos-15`（2026-12 实施时官方现役清单核对：macos-26/macos-15 arm64 在役；`macos-13` 已于 2025-12-04 退役、`macos-14` 已于 2026-11-02 退役——原 design 草稿误写 `macos-14` 为现役，实施时核验纠偏）。aarch64-apple-darwin 原生构建（macos-15）；x86_64-apple-darwin 原生构建于现役 Intel runner（macos-15-intel）——实施核验纠偏：原设计拟从 arm64 runner 交叉编译，干跑实证两条硬伤（裸 configure 的 vendored SASL 静默按 host 编译致链接 undefined symbols；`-arch` CFLAGS 又毒化 proc-macro 的 host 侧 cc 构建），改为 Intel runner 原生构建，机械偏差记录于 workflow 矩阵注释。此外依 #1457 同款物理证据，aarch64-linux 与 darwin 双腿降 thin LTO（fat-LTO 链接峰值超出 runner RAM，干跑 1h18m/2h 实证）。支持矩阵显式化：darwin arm64（原生构建实测）+ darwin x86_64（交叉编译，冒烟验证）。runner 版本号落在矩阵两行（`env` 上下文不被 matrix 接受，dispatch 解析即 422 实证），演进再次发生时仅改两行。`macos-latest` 刻意不用：`-latest` 会在官方迁移窗口内静默换 OS，发版矩阵要的是显式固定。
- B：等 GitHub 提供旧架构 runner。发版永卡。

### D2：PyPI/crates.io 诚实门禁——先收敛文档，发布冲刺并行（方案 A，推荐）

- **A（推荐）**：门禁二选一满足即为发版合格：**A1 打通真实发布**（PyPI OIDC trusted publishing + crates.io 版本同步）**或 A2 未上架前文档收敛**（README/文档页删除 `pip install arkflow` 空头命令，改为源码构建与 Release wheel 实证命令，并加 CI 文本校验门禁防回归）。推荐执行顺序：A2 立即落（零风险诚实收敛）→ A1 作为 `v0.7.0` 发版冲刺项并行尝试——任一满足即解锁发版，未满足前发版门禁红。
- B：维持空头命令发版。诚实红线直接违规。

### D3：SQL 池可配的兼容策略——缺省零变化（方案 A，推荐）

- **A（推荐）**：`pool_size` 缺省 4（现值，零迁移零行为变化）、`memory_limit_bytes` 缺省不限制但文档标注 OOM 风险场景（大 batch + CROSS JOIN）、`query_timeout` 缺省不限；新配置均为可选键（serde default），既有配置文件零影响。gauge 暴露 `sql_pool_in_use` 等。
- B：改缺省值。行为变化无迁移语义支撑，向后兼容红线冲突。

### D4：泳道与 CR

发版链路一条（release.yml/安装命令/Helm/门禁）、热路径一条（SQL 池/DLQ 定性/file 定性），两线并行；CR 独立复审（实现者不自审）；验收 = `workflow_dispatch` 干跑演练产出真资产四矩阵 + 安装命令逐条实测可拉取 + 热路径三项定性落盘核对 + 提案 1 已达标清单回归。

## 红线自查

1. **诚实红线**：PyPI/crates.io 门禁（D2）是本提案核心——空头命令与不存在 tag 都是「假资产」，零容忍
2. **主人保留清单零触碰 / 零 x-link / 零虚构数字**：安装命令逐条实测
3. **兼容性**：SQL 池缺省零变化（D3）；file 组件行为零改动（仅定性文档）
4. **与提案 1 边界**：DLQ 预算可配（提案 1）/ 耗尽定性+指标（本提案）分工明确不重复
