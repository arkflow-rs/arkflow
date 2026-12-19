## ADDED Requirements

### Requirement: 本地平面命令路由与配置草稿空态修复

- **C1 命令路由**：console `api.command()` 在 `hubMode === false` 时 SHALL 忽略 `nodeId` 走本地平铺路由（`/api/v1/streams/...`），SHALL NOT 拼接 node-scoped 路径——本地模式流启停/重启 SHALL 零 404。契约不变式 SHALL 写入代码与 spec：**「响应含非空 `node_id` 的平面必须接受该作用域命令；平铺平面 SHALL 忽略 nodeId」**；跨平面 e2e SHALL 覆盖（本地启停/重启零 404 + Hub 面 node-scoped 不回归）。
- **C3 配置草稿空态**：
  - 首次 `GET /api/v1/configuration/draft` 返回 204 SHALL 归一化为正常空态「尚无草稿」，SHALL NOT 以 React Query 内部错误裸屏（如 `data is undefined`）；
  - 无草稿时编辑器 SHALL 以运行中活跃配置水合（SHALL NOT 停在空 `streams: []`）；
  - SHALL 提供「从活跃配置创建草稿」动作（解除 editable 死锁）；
  - 配置页错误横幅 SHALL 全量人类可读文案。

#### Scenario: 本地启停零 404

- **WHEN** 本地模式对流执行启动/停止/重启
- **THEN** 平铺路由命中、操作成功零 404；同操作在 Hub 模式下仍走 node-scoped 路由且成功

#### Scenario: 首跑配置页三态全通

- **WHEN** 全新安装首次打开配置页
- **THEN** 呈现「尚无草稿」空态 + 活跃配置水合的编辑器（可查看）+ 「从活跃配置创建草稿」按钮；点击后创建草稿进入可编辑态，全程零裸屏零死锁
