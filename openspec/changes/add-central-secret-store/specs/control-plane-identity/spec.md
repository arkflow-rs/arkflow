## ADDED Requirements

### Requirement: Secrets 管理权限（ManageSecrets）

OperatorAction 集合 SHALL 新增 `ManageSecrets`，仅 `admin` 角色持有；`operator` 与 `viewer` 角色 SHALL 被拒绝（403）。所有 `/api/v1/secrets*` 管理路由（列表、创建、详情、轮换、授予、删除、rekey）SHALL 要求该动作，拒绝 SHALL 写入审计；`/system` 的 principal 权限回显与 Console 可见性判断 SHALL 包含该动作（`OperatorAction::ALL` 同步扩展）。Hub 本地模式 SHALL NOT 挂载 secrets 路由（404）。

#### Scenario: admin 可管理 secrets

- **WHEN** admin 角色主体调用 `POST /api/v1/secrets`
- **THEN** 请求按 central-secret-store 契约处理（201 或相应校验错误）

#### Scenario: operator 与 viewer 被拒

- **WHEN** operator 或 viewer 角色主体调用任意 `/api/v1/secrets*` 路由
- **THEN** 返回 403 且写拒绝审计，不发生变更

#### Scenario: 权限回显包含新动作

- **WHEN** 请求 `GET /api/v1/system` 并读取 admin 主体的可执行动作集合
- **THEN** 集合包含 `manage_secrets`，operator/viewer 主体的集合不包含
