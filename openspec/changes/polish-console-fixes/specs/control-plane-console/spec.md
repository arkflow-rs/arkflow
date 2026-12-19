## ADDED Requirements

### Requirement: 运维面质感与信息密度修补（C4–C14）

控制台运维面 SHALL 完成以下修补（SPEC 度量照 UI 实渲染报告，双主题全覆盖、三视口约束同既有口径）：

- **C4**：本地模式快照提示 SHALL 改中性灰色「轮询 · 30s」（SHALL NOT 橙色告警样式误导）；
- **C5**：`/system` 未决期间导航 SHALL 渲染 skeleton 占位（消除首帧 10→6 项闪跳）；
- **C6/C13**：<1024 视口侧栏 SHALL 抽屉化 + 顶部溢出菜单；1024 节点按钮与 1440 左下「设置」SHALL `white-space: nowrap` 防竖排折行；
- **C7**：流列表 SHALL 放开 max-width 并补吞吐速率/最近变更/重启计数列；
- **C8**：SHALL 建立统一中英术语表与 tooltip（消除悬挂「—」占位与「期望 stopped vs 实际 running」类状态歧义）；
- **C9**：配置编辑器 SHALL 升级 CodeMirror 6（语法高亮/行号/错误定位），「发布」SHALL 为唯一主按钮且必经 diff 预览确认；
- **C10**：报错横幅 SHALL 为 `{对象} {动作}失败 · 原因 · [重试]` 结构；停止确认框 SHALL 补影响后果说明；
- **C11 前端**：批次公式 `min(当前批, total)`；发布版本号输入 SHALL 改下拉（复用 `/versions` 数据源）；失败 Job SHALL 挂折叠错误详情面板与完整事件链接；
- **C12 前端**：审计行 SHALL 按 outcome 着色（failed 标红）+ 过滤 chips + 同类连续失败聚合展示；用户页空态 SHALL 保持完整 table 布局不塌陷；
- **C14**：主题 SHALL 改 icon 分段控件（暗/亮/系统），自定义下拉样式 SHALL 统一。
- **回归门槛（已达标不回退）**：AI Copilot 全功能（本提案零触碰）、暗/亮双主题完整 token、设置页 token 安全文案、应用内 modal。

#### Scenario: 质感修补逐项可验

- **WHEN** 按 UI 实渲染报告场景逐项走查（窄视口/长流列表/配置发布/审计过滤/主题切换）
- **THEN** C4–C14 各项呈现与度量达标；AI Copilot 与已达标清单零回归
