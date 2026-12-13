# Tasks：polish-console-fixes

## Phase 0：前置核对

- [ ] 0.1 基于最新 main（20b64a09）开工，核对体检 file:line 偏移（runtime.rs/api.ts/mod.rs/wire.rs/control_plane.rs/overview.tsx/rollout.rs）

## Phase 1：后端契约（control-plane-api）

- [ ] 1.1 C2 归一化：本地平面 running→online / stopped→offline（对齐 Hub 枚举）+ SystemResource.online_nodes；breaking 影响标注与兼容期注释
- [ ] 1.2 audit 过滤：outcome 参数 + from_ms/to_ms 时间范围 + `GET /audit/summary`（GROUP BY action,outcome,failure_code）
- [ ] 1.3 rollout 批次派生：total_batches/completed_batches（修 0 基游标分母错）
- [ ] 1.4 `GET /configuration/versions/{id}/content`：脱敏内容端点（safe-display 规则复用）
- [ ] 1.5 引擎流操作失败重派 backoff + 审计写侧采样（同 action+code 聚合计数行）
- [ ] 1.6 契约测试：本地单机健康 1/1、四端点行为、采样聚合正确性

## Phase 2：console 前端 C1/C3（P0 修复）

- [ ] 2.1 C1：`api.command()` hubMode===false 忽略 nodeId 走平铺路由 + 契约不变式注释 + 跨平面 e2e（本地启停/重启零 404、Hub 面 node-scoped 不回归）
- [ ] 2.2 C2 前端兜底：`online || running` 双识别（兼容期一个版本）+ 总览页健康单机 1/1 断言
- [ ] 2.3 C3：draft 204 → 「尚无草稿」空态；无草稿水合运行中活跃配置；「从活跃配置创建草稿」动作解除 editable 死锁；错误横幅全量人话化
- [ ] 2.4 测试：三重断裂逐项复现转绿、React Query 空态零裸屏

## Phase 3：console 前端 C4–C14

- [ ] 3.1 C4 快照模式中性灰「轮询 · 30s」；C5 /system skeleton 消闪跳；C14 主题 icon 分段控件（暗/亮/系统）+ 下拉样式统一
- [ ] 3.2 C6/C13：<1024 侧栏抽屉化 + 顶部溢出菜单；1024 节点按钮与 1440 设置项 nowrap 防折行
- [ ] 3.3 C7 流列表放开 max-width + 吞吐速率/最近变更/重启计数列；C8 中英术语表 + tooltip 消歧（消悬挂「—」与状态歧义）
- [ ] 3.4 C9 配置编辑器升 CodeMirror 6（高亮/行号/错误定位）+「发布」唯一主按钮必经 diff 预览确认
- [ ] 3.5 C10 报错横幅 `{对象} {动作}失败 · 原因 · [重试]` + 停止确认框补影响后果
- [ ] 3.6 C11/C12 前端：批次 min 公式 + 版本下拉 + 失败 Job 折叠错误面板；审计行 outcome 着色 + 过滤 chips + 同类失败聚合 + 用户页空态不塌陷
- [ ] 3.7 回归：AI Copilot 零触碰断言、双主题 token、设置页 token 安全文案、应用内 modal

## Phase 4：Nginx 与收口

- [ ] 4.1 nginx 模板 `/api/v1/events/stream` 四行修补（proxy_buffering off / http_version 1.1 / Connection "" / read_timeout）
- [ ] 4.2 `vite build` 生产构建冒烟 + 生产形态 SSE 流式验证
- [ ] 4.3 `openspec validate --strict` + 前端测试全量 + P0×3 复现用例全绿收口
