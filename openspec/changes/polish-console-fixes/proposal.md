# 变更提案：polish-console-fixes（console/ 控制面 P0/P1 根治 + 前后端契约闭合 + Nginx SSE 生产修补）

## Why

UI 实渲染报告与两路快检实锤出 **P0×3 发版阻断**：C1 本地模式流启停/重启 100% 404（console 无条件发 node-scoped 路由，本地平面是平铺路由表）；C2 总览页把健康的单机永久标红「在线节点 0/1」（本地平面状态枚举 `running/stopped` 与 Hub 的 `online/stale/offline` 不同构，前端只认 `online`）；C3 配置页首跑三重断裂（draft 204 裸错误屏 / 无草稿不水合活跃配置 / editable 死锁）。另有 P1×11 运维深度与质感缺陷（C4–C14：审计 196 条同质失败刷屏、rollout 批次分母错「第 2/1 批」、diff 只返回布尔导致发布前 diff 无数据可用等）。本提案逐项根治，其中 C11 的版本内容/diff 端点是唯一必须先进 spec 的新后端契约。

## What Changes

- **control-plane-api（2 ADDED）**：
  - 「本地平面状态归一化与在线节点计数」（C2 后端）——本地平面节点态 `running→online`、`stopped→offline` 归一化（与 Hub 枚举同构），`SystemResource` 补 `online_nodes`；breaking 影响与兼容期见 design D1，前端同步兜底 `online || running`
  - 「审计过滤/汇总与 Rollout 批次契约」（C11/C12 后端）——`/audit` 补 `outcome` 过滤与 `from_ms/to_ms` 时间范围、新增 `GET /audit/summary`（GROUP BY action,outcome,failure_code）；rollout 派生 `total_batches`/`completed_batches`（修 0 基游标「第 2/1 批」）；**新增 `GET /configuration/versions/{id}/content`**（脱敏版本内容，D2 选型）
  - 配套：引擎流操作重派补 backoff / 写侧采样（根治 196 条同质失败刷屏，C12 根因侧）
- **control-console（1 ADDED）**：「本地平面命令路由与配置草稿空态修复」（C1 前端：`api.command()` 在 `hubMode === false` 时忽略 `nodeId` 走平铺路由，契约不变式「响应非空 `node_id` 的平面必须接受该作用域命令」+ 跨平面 e2e；C3：draft 204 归一化为「尚无草稿」空态、无草稿时以运行中活跃配置水合编辑器、新增「从活跃配置创建草稿」解除 editable 死锁、错误横幅全量人话化）（修 P0-1/P0-3）
- **control-plane-console（1 ADDED）**：「运维面质感与信息密度修补」（C4–C14 合并：快照模式中性灰「轮询 · 30s」、/system 未决 skeleton 消闪跳、<1024 侧栏抽屉化 + nowrap 防折行、流列表放开 max-width 补吞吐/最近变更/重启计数列、统一中英术语表 tooltip 消歧、配置编辑器升 CodeMirror 6 + 发布升唯一主按钮必经 diff 预览、报错横幅 `{对象}{动作}失败·原因·[重试]` + 停止确认补后果、审计行 outcome 着色 + 过滤 chips + 同类失败聚合 + 用户页空态不塌陷、主题 icon 分段控件暗/亮/系统 + 下拉样式统一、rollout 批次 `min` 公式 + 版本下拉 + 失败 Job 折叠错误面板）（修 P1×11）
- **control-plane-deployment（1 ADDED）**：「Console 生产代理 SSE 修补与构建冒烟」——nginx 模板对 `/api/v1/events/stream` 补四行（`proxy_buffering off` / `proxy_http_version 1.1` / `Connection ""` / `proxy_read_timeout`）修生产 SSE 缓冲延迟；验收含 `vite build` 生产构建冒烟
- **specs**：control-plane-api（2 ADDED）/ control-console / control-plane-console / control-plane-deployment 四域 delta

## Impact

- **改动面**：`console/src/api.ts`（C1 路由）、`console/src/routes/overview.tsx` 等（C2 兜底/骨架）、配置草稿流（C3）、`crates/arkflow-server`（本地平面归一化 + SystemResource + audit 过滤/summary + rollout 批次派生 + content 端点）、引擎重派 backoff、`console/nginx.default.conf.template`
- **明确不做（已核实达标，防过度设计）**：AI Copilot（`hogfish` 实核两端契约健全——652 行 copilot.tsx + 20rpm 令牌桶/SSE 6 事件/17 工具鉴权/proposal-only/每会话审计，**本提案不动**）；暗/亮双主题完整 token、设置页 token 安全文案、应用内 modal 等已达标项保留为回归门槛
- **红线**：主人保留清单（`.agent`/`.claude`/`.codex`/`.zcodeignore`）零触碰；零 x-link；零虚构数字；与提案 2（polish-api-openapi-schema）文件域隔离——本提案错误横幅/信封改动仅前端呈现层，middleware 422 收编归提案 2
