## ADDED Requirements

### Requirement: Secrets 管理页

Hub Console SHALL 为持有 `manage_secrets` 权限的主体提供 Secrets 管理页（其他角色不可见）：列出 secret 元数据（名称、描述、最新版本、授予摘要、更新时间）；创建与轮换使用密码输入框提交值，提交后清空输入并只显示「已设置」与版本号（永不回显值）；授予编辑支持节点多选、`all_nodes` 开关与 Job ID 列表；删除使用既有二次确认组件。页面 SHALL 以 Hub API 为单源，不缓存明文，不在前端日志/状态中保留已提交的值。

#### Scenario: 创建后不回显值

- **WHEN** admin 在 Secrets 页创建 `db_pass` 并提交值
- **THEN** 提交后输入框清空、列表显示版本 1 与「已设置」，页面任何位置不显示 secret 值

#### Scenario: 非授权角色不可见

- **WHEN** operator 或 viewer 登录 Console
- **THEN** 导航中不出现 Secrets 页，直接访问路由也被拒绝并显示无权限态

#### Scenario: 授予编辑

- **WHEN** admin 在 Secrets 页为 secret 选择节点 `node-a`、开启 `all_nodes` 或添加 Job ID 并保存
- **THEN** 调用 `PUT /api/v1/secrets/{name}/grants`，页面显示最新授予摘要
