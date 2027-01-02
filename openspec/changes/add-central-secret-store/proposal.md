# 变更提案：add-central-secret-store（v0.8.0 Wave 1：Hub 中心化 Secret Store）

## Why

`roadmap.md`（`docs/docs/about/roadmap.md:56-58`）与 `known-limitations.md`（`docs/docs/reference/known-limitations.md:41`）把「中心化 Secret Store」列为控制面头号企业缺口。当前实现只能靠 Hub 进程环境变量：

1. **密钥裸放在 Hub 进程环境里**：`${secret:NAME}` 的既有约定是读取 `ARKFLOW_SECRET_<NAME>` 环境变量（`crates/arkflow-core/src/secret.rs:106-130,222-224`）；Hub 在 rollout 分发构建 intent payload 时按 **Hub 进程环境**预解析 `${secret:...}`（`crates/arkflow-server/src/hub/secret_dispatch.rs:26-84`，调用点为 `hub/placement.rs:1846-1885` 与 `hub/stream_startup.rs:44-70`）。没有静态加密存储、没有版本历史、没有轮换机制——轮换的现行做法是改环境变量再重新 apply（`docs/docs/operate/control-plane/secrets-and-approvals.md:122-123`），没有审计能回答「哪台节点在什么时候拿到了哪个版本的哪个密钥」。
2. **单一平铺命名空间，没有作用域隔离**：任何含 `${secret:NAME}` 的配置在分发到任意节点时都会用同一个 Hub 环境解析，无法按节点或 Job 收窄「这个密钥只允许下发给 node-a / job-x」。一处配置误引用即可把生产库口令推到不该拿到的节点。
3. **Job 计划路径完全没有 secret 解析**：`${secret:...}` / `${env:...}` / `${file:...}` 的解析只发生在物化 `EngineConfig`（`crates/arkflow-core/src/config.rs:697`）与配置校验（`configuration.rs:229`）；Job 的 `job_start` 命令载荷是 Hub 编译好的 plan/spec（`hub/placement.rs:1569-1592`），节点侧直接消费（`agent/commands.rs:830-850`）——Job 算子配置里的 `${secret:NAME}` 目前不会被解析，「按 Job 作用域下发」既无存储也无解析路径。
4. **数据库与备份里没有可加密的密钥资产，周边却已有明文先例**：Hub 备份/迁移会整库拷贝全部 `cp_*` 表（`crates/arkflow-server/src/storage/table_copier.rs:30-56`）；webhook 签名密钥当前就是明文入库（`docs/docs/operate/control-plane/webhook-alerting.md:149-152` 明确说明「the same trust level as Hub environment secrets… External secret-manager integration is tracked separately」）。缺少加密存储时，任何拿到 DB 文件或备份的人即可直读密钥。
5. **基础设施已经齐备，只差密钥域本身**：控制面已有 RBAC（`crates/arkflow-server/src/api_contract.rs:35-79` 的 `OperatorAction` 与角色/资源 scope）、审计（`cp_audit_events` 与 `GET /api/v1/audit`）、HA 租约围栏（`hub-ha`）、SQLite/PostgreSQL 双后端与 schema 版本门禁（`storage/mod.rs:1064` `SCHEMA_VERSION = 7`）、备份/迁移表拷贝器；新增 Secret Store 可以复用这些机制而不引入新基础设施。

本变更补齐 Hub 侧中心化 Secret Store：静态加密、版本与轮换、RBAC、按节点/Job 作用域安全下发、审计；平滑兼容现有 `${secret:}` / `${env:}` / `${file:}` 解析，明确威胁模型与非目标。

## What Changes

- **新增能力 `central-secret-store`**：
  - **存储模型与静态加密**：新表 `cp_secrets`（名称、描述、创建/更新元数据）、`cp_secret_versions`（不可变版本、AEAD 密文、nonce、key_id、被 KEK 包裹的 DEK、note、创建者/时间）、`cp_secret_grants`（节点/Job 作用域授予）。信封加密：每版本随机 DEK（AES-256-GCM）加密 secret 值（AAD 绑定 name+version+key_id），DEK 再由 Hub 主密钥（KEK key ring，`ARKFLOW_HUB_SECRET_KEYS` + `ARKFLOW_HUB_SECRET_ACTIVE_KEY`）包裹；DB 仅存密文。`SCHEMA_VERSION` 7→8（SQLite 与 PostgreSQL 幂等 DDL，失败回滚不推进），所有变更写经既有 HA 租约围栏；新表纳入备份/迁移表拷贝清单。
  - **版本与轮换**：同一 secret 的版本号严格递增且不可变；`POST /api/v1/secrets/{name}/rotate` 生成下一个版本；缺省引用解析到最新版本，支持固定版本 `${secret:NAME@VERSION}`；`POST /api/v1/secrets/rekey` 用当前活跃 KEK 重新包裹全部 DEK；删除 secret 后引用解析失败。
  - **解析与兼容**：Hub 派发时解析扩展为 store 优先、Hub 环境 `ARKFLOW_SECRET_<NAME>` 兜底（仅未固定版本的引用）；`${env:}`/`${file:}` 保持节点本地语义不变；`${secret:NAME:-default}` 默认值语义保留。解析只在派发时刻进行于内存：配置版本、Job 版本、intent/attempt/outbox 等持久化载荷保持引用原文（不落明文）；对 `apply_configuration`（含 `stream_startup` 重放）与 `job_start`/`job_restart` 载荷生效；解析失败（缺失/未授权/解密失败/存储未启用且无 env 兜底）时阻断该目标/命令并指明引用与原因，绝不发送半解析载荷；错误、日志、指标、事件、审计都不含明文。
  - **作用域授权**：每个 secret 的授予默认拒绝——节点作用域（显式节点 ID 列表与/或 `all_nodes` 通配，适用于配置分发与 stream 启动重放）决定可下发给哪些节点；Job 作用域（显式 Job ID 列表，适用于 `job_start`/`job_restart` 载荷）决定可解析进哪些 Job；未授予的解析按未授权失败并阻断目标。
  - **RBAC 与管理 API**：新增 `OperatorAction::ManageSecrets`（仅 admin 角色持有，`/system` 权限回显包含该动作）；管理路由 `/api/v1/secrets`、`/api/v1/secrets/{name}`、`/api/v1/secrets/{name}/rotate`、`/api/v1/secrets/{name}/grants`、`/api/v1/secrets/rekey`。secret 值为写-only：创建/轮换接受明文，任何 API/日志/审计/事件都不回显；列表/详情只返回元数据（名称、描述、版本列表、授予摘要、时间戳）。
  - **审计**：`secret.create`/`secret.rotate`/`secret.delete`/`secret.grants`/`secret.rekey` 记录操作者与标量元数据；解析记录 `secret.resolve`（成功：secret 名、版本或 env 来源、目标节点/Job、操作、correlation id）与失败/拒绝（原因类别）；全部不含明文。
  - **Console**：Hub Console 新增 Secrets 管理页（仅 `manage_secrets` 可见）：列表、创建、轮换、授予（节点/Job 作用域）与删除；值输入后只显示掩码/「已设置」，永不回显。
- **修改 `secret-references`**：
  - MODIFIED「Hub 分发时的 secret 引用预解析」——解析源改为 Secret Store 优先、Hub 环境兜底；节点作用域校验；固定版本 `@VERSION`；失败语义与既有不落明文保证保持。
  - ADDED「Job 计划分发时的 secret 引用预解析」——`job_start`/`job_restart` 载荷中的 `${secret:...}` 在派发时刻按 Job 作用域解析，持久化的 Job 版本/attempt 载荷保持引用原文，失败阻断命令且不发送半解析载荷。
- **修改 `control-plane-identity`**（ADDED）：`ManageSecrets` 动作（仅 admin）与 secrets 路由鉴权、拒绝审计、`/system` 回显。
- **修改 `control-plane-console`**（ADDED）：Secrets 管理页（角色感知、写-only、授予编辑）。
- **修改 `hub-backup-restore`**（ADDED）：secret 表纳入表拷贝清单，备份/迁移/恢复保留密文、版本、授予与元数据（恢复后需同一 KEK 才能解析）。

## Capabilities

### New Capabilities

- `central-secret-store`：Hub 中心化 Secret 存储契约——信封加密静态存储、不可变版本与轮换/rekey、版本化引用解析与兼容兜底、节点/Job 作用域授予、RBAC 与管理 API、审计与不泄漏保证、存储/HA/备份集成。

### Modified Capabilities

- `secret-references`: MODIFIED「Hub 分发时的 secret 引用预解析」；ADDED「Job 计划分发时的 secret 引用预解析」。
- `control-plane-identity`: ADDED「Secrets 管理权限（ManageSecrets）」。
- `control-plane-console`: ADDED「Secrets 管理页」。
- `hub-backup-restore`: ADDED「Secret Store 表随备份/迁移保留」。

## Impact

- **存储与迁移**：`crates/arkflow-server/src/storage/`（sqlite.rs/postgres.rs 新表 + `SCHEMA_VERSION = 8` 迁移、`mod.rs` 记录类型与 fence 命令、`table_copier.rs` 表顺序）；`hub/secret_dispatch.rs`（store 解析 + 作用域 + 版本固定 + 审计）。
- **服务端代码**：新模块 `crates/arkflow-server/src/secrets/`（密钥环/信封加密/仓库/策略）或 `hub/secrets.rs`；`api/routes.rs`、新 `api/secrets.rs`、`api_contract.rs`（`OperatorAction::ManageSecrets`、DTO）、`hub/placement.rs`（`apply_configuration` 派发解析接入 store/scope）、`hub/stream_startup.rs`、`operations.rs`（`job_start`/`job_restart` 派发解析接入）、`startup_config.rs`（KEK 配置解析与启用判定）。
- **依赖**：复用已有加密基础（`ring`/`hkdf`/`sha2`/`rand` 已在依赖树内，`ring` 作为 `arkflow-server` 直接依赖登记 `[workspace.dependencies]`；不新增 CGO 依赖）。
- **Console**：`console/src/features/secrets/` 新页面、路由/导航与权限门控、i18n 文案。
- **文档**：`docs/docs/operate/control-plane/secrets-and-approvals.md` 扩展（存储、版本/轮换、授予、`@version`、rekey、排障）+ zh-Hans；`docs/docs/reference/configuration.md#secret-references`（`@version` 语法与优先级）；`docs/docs/reference/known-limitations.md` 移除/改写「Central secret store」限制；`docs/docs/about/roadmap.md` 状态更新；`docs/docs/operate/control-plane/console.md` 增补 Secrets 页；`docs/docs/operate/control-plane/operations.md` 审计动作清单；zh-Hans 对等页与 docs-check 门禁。
- **明确不做（Non-goals）**：
  - 不接入外部密钥管理（Vault / AWS Secrets Manager / K8s External Secrets / HSM）；KEK 仅来自 Hub 启动配置的环境变量 key ring。不做托管 KMS 信封密钥获取。
  - 不做动态密钥、租约式临时凭据、自动过期或自动轮换调度（轮换由操作员显式触发；不设 TTL）。
  - 不提供任何读取明文 secret 的 API、CLI 或 MCP 工具；不提供「查看值」按钮。
  - 不保护被攻陷的 Hub 进程内存/主机、被泄漏的 KEK 或恶意 admin（沿用既有「不防恶意 admin」边界并在威胁模型写明）。
  - 不把 webhook 签名密钥、节点/用户凭据等其他表迁移进 Secret Store（后续独立评估）；不改变 `${env:}`/`${file:}` 的节点本地解析，不移除 Hub 环境兜底（`ARKFLOW_SECRET_*` 继续可用，文档标注为兼容路径）。
  - 不为非 Hub（本地引擎 `arkflow` 进程）提供 Secret Store；不做审批与密钥版本自动绑定（用户可用 `@VERSION` 显式固定，文档说明推荐做法）。
  - 不做密钥值的批量导入/导出接口（secret 值不经 API 导出）。
