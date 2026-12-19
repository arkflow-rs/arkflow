# 设计：polish-console-fixes

## Context

证据链全部来自实渲染 + 源码实锤：C1 = `runtime.rs:395,430` 本地注入 `node_id=local-node` 但 `api/mod.rs:510-512` 本地路由表纯平铺，`console/src/api.ts:744-750` 无条件带 nodeId → node-scoped 路径本地不存在 → 100% 404；C2 = `wire.rs:176-181` Hub 态枚举 vs `control_plane.rs:165-190` 本地枚举分叉 + `/system` 无 `online_nodes` + `overview.tsx:76` 只认 `online`；C3 = draft 首查 204 被 React Query 归为错误。C11 批次分母 = `rollout.rs:595-611` 0 基游标；C12 = 引擎流操作失败重派无 backoff 致审计同质刷屏 196 条。

## Non-Goals

- AI Copilot 任何改动（hogfish 实核达标，防过度设计）
- 422 信封/middleware（提案 2 文件域）；Console UI 视觉大改版（proposal 4 之外另案）；多集群 console 重构
- Hub 态枚举变更（归一化只动本地平面向 Hub 对齐，Hub 侧零改动）

## Decisions

### D1：C2 归一化的 breaking 兼容期——后端归一 + 前端双兜底一个版本周期（方案 A，推荐）

- **A（推荐）**：本地平面状态归一化为 `online/stale/offline/draining`（与 Hub 同构，`running→online`、`stopped→offline`）并在 `SystemResource` 补 `online_nodes`；前端**同时**兜底 `online || running` 一个版本周期（防第三方/embedding 消费方未跟上）；契约测试锁「本地单机健康 = 1/1」。breaking 影响显式标注：旧消费方若硬编码 `running` 需迁移，兼容期一版后移除双兜底。
- B：前端把 running 映射 online（后端不动）。契约分裂永续，第三方照旧踩坑。

### D2：C11 版本内容契约选型——content 端点（方案 A，推荐）

- **A（推荐）**：新增 `GET /configuration/versions/{id}/content`（返回脱敏后该版本完整配置内容，凭据类字段脱敏复用既有 safe-display 规则）——发布详情页与发布前 diff 均拉两端点内容在前端计算 unified diff（一次实现两处复用；diff 计算轻量纯前端）。
- B：`diff?unified=true` 参数扩展。只能给两版差异串，发布详情页要单版完整内容仍无解，且脱敏规则要在 diff 层重复实现。

### D3：C12 审计风暴根治——三管齐下（方案 A，推荐）

- **A（推荐）**：根因侧（引擎流操作失败重派补指数 backoff + 审计写侧采样：同 action+同 code 连续失败聚合为计数行）+ 查询侧（outcome 过滤 + 时间范围 + `/audit/summary` GROUP BY 聚合端点）+ 呈现侧（行着色/过滤 chips/同类连续失败聚合展示）。三层各自独立有效，合用根治 196 条刷屏。
- B：仅前端折叠。刷屏根因（无退避重派）继续烧审计表。

### D4：泳道与 CR

后端契约（归一化/audit/rollout/content 端点）一条、console 前端 C1/C3 一条、console 前端 C4–C14 一条、Nginx 一条，前后端并行（契约先定）；CR 独立复审（实现者不自审）；验收 = P0×3 逐条复现测试转绿 + C4–C14 逐项 + 跨平面 e2e + 已达标清单（AI Copilot/双主题 token/modal）回归零触碰。

## 红线自查

1. **主人保留清单零触碰**；AI Copilot 零改动（回归门槛）
2. **与提案 2 文件域隔离**：本提案不动 correlation_middleware/422 信封（前端错误横幅仅呈现层）
3. **诚实红线**：批次计数/在线节点数为真实派生；审计采样明示（聚合行标注「同类 N 条」）
4. **CI 门禁**：契约测试（本地单机 1/1、跨平面 e2e）入既有门禁族
