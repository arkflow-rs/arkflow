# 设计：add-central-secret-store

## Context

- **引用语法与解析现状**：`${secret:NAME}` 映射到环境变量 `ARKFLOW_SECRET_<NAME>`（`crates/arkflow-core/src/secret.rs:106-130,222-224`），支持 `:-default`；`${env:NAME}`/`${file:/path}` 节点本地语义。Hub 在派发 `apply_configuration` 时用 `resolve_candidate_payload`（`crates/arkflow-server/src/hub/secret_dispatch.rs:26-84`）仅解析 `${secret:...}`，解析后的 payload 以 JSON 重写且 `format=json`，并附 `content_verbatim`（原引用文本）供节点落盘；重置值中的 `${` 被转义为 `$${` 防止二次解析。调用点在 `hub/placement.rs:1846-1885`（outbox/attempt 派发前，**仅在内存中修改 attempt 的派发副本**，持久化载荷保持原文）与 `hub/stream_startup.rs:44-70`（节点重启重放已应用配置）。
- **Job 路径**：`job_start`/`job_restart` 命令载荷在 Hub 侧由 `hub/placement.rs:1569-1592` 构造（含 `spec` 与编译后 `plan`），经 operations 入队/attempt 持久化，节点 `agent/commands.rs:830-850` 直接消费 `plan`——全链没有 secret 预解析（`resolve_document`/`resolve_value` 只在 `arkflow-core/src/config.rs:697` 与 `configuration.rs:229` 被调用）。
- **RBAC 与审计**：`OperatorAction` 枚举与角色判定（`crates/arkflow-server/src/api_contract.rs:35-79`；admin=全部、operator 除 `ApproveRollouts`/`ManageUsers`、viewer=Read+ReadAudit），资源 scope 由 `can_scope` 校验；审计表 `cp_audit_events` 与 `GET /api/v1/audit`（`ReadAudit`）。
- **存储/HA/备份**：`SCHEMA_VERSION = 7`（`crates/arkflow-server/src/storage/mod.rs:1064`），SQLite 默认 + PostgreSQL（HA 多实例）；变更写经租约 epoch 围栏（`hub-ha`）；备份/迁移由 `table_copier.rs:30-56` 的 `TABLE_ORDER` 驱动。
- **已加密的周边资产**：节点/用户凭据只存哈希（`storage/mod.rs:856-869`）；webhook 签名密钥明文入库（`docs/docs/operate/control-plane/webhook-alerting.md:149-152`）——本变更不迁移它们。
- **文档口径**：`known-limitations.md:41` 把中心化 Secret Store 标为 planned；`roadmap.md:56-58` 列在 Under consideration。

约束：不破坏现有 `${secret:}` 环境变量兜底与既有测试；Hub 存储、日志、审计、错误中绝不出现明文；`table_copier`/HA 围栏/桥接迁移必须覆盖新表；Console 与 docs 双语门禁必须一起过。

## Goals / Non-Goals

**Goals:**

- Hub 侧可管理的加密密钥库：静态加密、不可变版本、显式轮换、主密钥 rekey。
- 解析兼容：`${secret:NAME}` 在 Hub 派发时优先从 store 解析（带节点/Job 作用域），否则回退环境变量；`env:`/`file:` 保持节点本地。
- 最小权限：`ManageSecrets` 仅 admin；secret 值写-only；未授予节点/Job 解析失败并阻断派发、留审计。
- 全链路不落明文：持久化载荷、审计、日志、指标、事件、API 响应都不含明文；节点复用既有 verbatim 落盘语义。
- 备份/恢复/迁移与 HA 主备语义完整保留（密文随库走，恢复需同一 KEK）。

**Non-Goals:**

- 外部 KMS/Vault/HSM；动态密钥/租约/TTL；自动轮换调度。
- 读取明文的任何 API/CLI/MCP/Console 入口。
- 迁移 webhook/凭据等到 Secret Store；非 Hub 引擎；密钥批量导入导出。
- 审批与密钥版本自动绑定（用 `@VERSION` 显式固定）。

## Decisions

### D1：信封加密与主密钥（KEK）

- 每条 secret 的每个版本独立生成随机 32 字节 DEK；secret 值用 DEK 以 AES-256-GCM 加密（随机 96-bit nonce），AAD = `name || version || key_id`（防密文跨 secret/版本/密钥搬移）；DEK 再由当前活跃 KEK 以 AES-256-GCM 包裹，`key_id` 记录在该版本行。实现用 `ring::aead`（已在依赖树中，经 rustls 使用；登记为 `arkflow-server` 直接依赖并加入 `[workspace.dependencies]`，纯 Rust+汇编，无 CGO）。
- KEK key ring 由 Hub 启动配置提供：`ARKFLOW_HUB_SECRET_KEYS="<id>:<base64 32B>[,<id>:<base64 32B>…]"` 与 `ARKFLOW_HUB_SECRET_ACTIVE_KEY="<id>"`（可经既有启动配置 `${file:...}`/`${env:...}` 解析后注入）。所有配置的 key 都可用于解密（旧 key 保留）；只有 active key 用于新版本与 rekey。
- **启用条件**：配置了至少一个有效 key 且 active key 存在时，Secret Store 启用（管理 API、派发解析）。未配置时：管理 API 返回 `503 secret_store_disabled`，派发解析行为与现状完全一致（仅环境变量兜底），不阻塞升级。
- **KEK 轮换**：`POST /api/v1/secrets/rekey`（admin）用 active key 重新包裹所有非 active 的 DEK（值密文不重写），返回 `{rekeyed: n}`；幂等；全部版本 `key_id == active` 时返回 0。移除旧 key 前须完成 rekey（文档写明操作顺序）。
- *Alternative rejected*：直接用单一主密钥加密值（无 DEK）——KEK 轮换需要全量重加密 secret 值且密文与 KEK 强耦合；信封加密让 KEK 轮换只重包裹 DEK。

### D2：数据模型与迁移

```sql
cp_secrets(
  secret_id TEXT PRIMARY KEY,          -- 内部 ID（如 sec-<rand>），不暴露于引用语法
  name TEXT NOT NULL UNIQUE,           -- 引用名：^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$（不含 ':'，避免与 :-default 冲突）
  description TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL
)
cp_secret_versions(
  secret_id TEXT NOT NULL, version INTEGER NOT NULL,   -- 1..N 严格递增
  ciphertext BLOB NOT NULL, nonce BLOB NOT NULL, key_id TEXT NOT NULL,
  wrapped_dek BLOB NOT NULL, dek_nonce BLOB NOT NULL,
  note TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
  PRIMARY KEY(secret_id, version)
)
cp_secret_grants(
  secret_id TEXT NOT NULL, target_type TEXT NOT NULL,  -- 'node' | 'job'
  target_id TEXT NOT NULL,                              -- 节点 ID / Job ID / 节点通配 '*'
  created_by TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
  PRIMARY KEY(secret_id, target_type, target_id)
)
```

- 版本不可变：无更新/删除单版本接口；删除 secret 删除其版本与授予（审计记录删除动作，值不落审计）。
- `SCHEMA_VERSION` 7→8；SQLite（PRAGMA user_version 路径）与 PostgreSQL（`cp_schema_meta`）均以既有幂等 DDL 流程建表建索引；升级失败回滚不推进版本；旧库启动自动收敛。新表加入 `table_copier::TABLE_ORDER`（位于父表之后，无自增列），使 `backup`/`restore`/`migrate` 保留密文、nonce、key_id、wrapped DEK、授予与元数据。
- 所有 secret 变更写（创建/轮换/删除/授予/rekey）SHALL 经既有 HA 租约 epoch 围栏（与 `cp_users` 等变更一致）：standby 变更写被 `stale-leader` 拒绝。
- 备份恢复后若 KEK key ring 不含对应 `key_id`，解析/解密失败为 `secret_unreadable` 并阻断派发（不泄露任何密文细节）；文档说明恢复需同 KEK 配置。

### D3：版本、轮换与引用语法

引用解析规则（在现有 `${...}` 扫描器语义上扩展）：

- `${secret:NAME}`：解析 store 中 `NAME` 的最新版本；若 store 无该条目则回退 Hub 环境 `ARKFLOW_SECRET_<NAME>`（兼容路径）。
- `${secret:NAME@VERSION}`：仅解析 store 中该 secret 的指定版本（`VERSION` 为正整数）；store 无此 secret/版本时失败，**不**回退环境变量（固定版本只对版本化存储有意义）。
- 默认值：`${secret:NAME:-fallback}` / `${secret:NAME@VERSION:-fallback}`——解析失败（缺失/未授予/版本不存在）时若给出 `:-default` 则使用默认值（与既有 `resolve_env` 缺省语义一致）；未给出则失败。
- 名称校验：`NAME` 必须匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`；`@VERSION` 仅允许正整数。非法名称/版本按解析错误处理（指明引用，不泄露值）。
- 轮换：`POST /api/v1/secrets/{name}/rotate`（body `{value, note?}`）追加 version = max+1。无 `@` 的引用在下一次**派发**（新 rollout/重试/stream 启动重放/Job 启停）解析到新版本；已下发给节点的运行中配置保持不变，直到重新 apply/rollout——与既有「轮换后重新 apply」语义一致（`secrets-and-approvals.md:122-123`）。审计记录每次派发解析到的版本。
- 审批与轮换：审批请求锁定的是配置版本（引用原文）；若在审批后、派发前发生轮换，无 `@` 引用会解析到新版本。建议在需要「审批内容即交付内容」时用 `@VERSION` 固定（文档明示）；本变更不自动把审批与密钥版本绑定。
- 删除：`DELETE /api/v1/secrets/{name}` 删除 secret、全部版本与授予；后续解析失败（若引用带 `:-default` 则使用默认值）。

### D4：解析点、作用域与不落明文

- **解析点（均在 Hub 派发时刻、内存中进行）**：
  1. 配置分发：`apply_configuration` 的 attempt 派发前（现有 `hub/placement.rs:1846-1885` 钩子）与 `stream_startup` 重放（`hub/stream_startup.rs:44-70`）——解析时使用目标 `node_id` 做节点作用域校验。
  2. Job 分发：`job_start`/`job_restart` 的 attempt 在转换为 `AgentCommand` 派发前解析整个载荷（覆盖 `spec` 与 `plan` 中的所有字符串值）——使用 `resource_id`（Job ID）做 Job 作用域校验。入队/持久化的 `payload_json` 保持引用原文；解析只修改内存中的派发副本。
- **作用域判定（fail-closed）**：
  - 节点作用域：仅当 secret 存在 `('node', <node_id>)` 或 `('node', '*')` 授予时，配置分发/重放才允许解析；否则失败类别 `secret_not_granted`。
  - Job 作用域：仅当 secret 存在 `('job', <job_id>)` 授予时，Job 载荷才允许解析；未授予失败 `secret_not_granted`。
  - 无任何授予 = 拒绝一切解析（新 secret 必须显式授予后才可被解析）。授予变更在下一次派发生效，不影响已下发且运行中的配置。
  - 节点通配 `*` 仅适用于节点作用域；Job 作用域只允许显式 Job ID 列表（不提供 all-jobs 通配，避免一次授予扩大全部 Job 的攻击面）。
- **不落明文**：
  - 持久化层：`cp_config_versions.content_ref`、`cp_job_versions.spec_json`、`cp_intents`/`cp_attempts`/`cp_operations` 载荷（入队时）、`cp_outbox`、事件、审计、指标均只见引用原文；解析后的 payload 绝不写回存储。
  - 节点侧：配置分发沿用 `content_verbatim`（节点以引用原文落盘，解析副本仅用于内存校验与运行）；Job 载荷解析后的值不得由 Agent/Job 运行时写入磁盘（不新增明文持久化；若未来需要持久化 Job 计划，须沿用 verbatim 语义）。
  - 错误/日志：解析错误消息含引用原文（如 `${secret:db_pass}`）与原因类别（缺失/未授予/版本不存在/解密失败/存储未启用），绝不包含明文值或密文；失败时目标置失败（配置 rollout target failed；Job 命令/attempt 失败），**不发送**任何半解析载荷。
  - 解码后值的 `${` 仍需转义为 `$${`（沿用现有 `resolve_secret_only_string` 逻辑），防止节点侧二次解析注入。
- **兼容与优先级**：store 条目存在时以其为准；不存在且引用未固定版本时回退 Hub 环境 `ARKFLOW_SECRET_<NAME>`（审计 `source=env`）；`${env:}`/`${file:}` 完全不变（节点本地解析）；本地引擎进程（非 Hub）不启用 store，行为不变。

### D5：RBAC 与管理 API

- 新增 `OperatorAction::ManageSecrets`（`OperatorAction::ALL` 长度 9→10），仅 `admin` 角色持有；operator/viewer 调用任何 `/api/v1/secrets*` 路由返回 403 并写拒绝审计；`/system` 的 principal 回显包含该动作，Console 据此显示/隐藏 Secrets 页。
- 路由（Hub 专用，本地模式 404）：
  - `GET /api/v1/secrets`：列 secret 元数据（`name`, `description`, `latest_version`, `version_count`, `created_by/at`, `updated_at_ms`, 授予摘要），分页与既有集合同构。
  - `POST /api/v1/secrets`：body `{name, value, description?, grants?}` → 201 元数据（version=1）；名称冲突 409 `secret_exists`；名非法 400 `invalid_request`；值非空且 ≤64 KiB（400）。
  - `GET /api/v1/secrets/{name}`：元数据 + 版本列表（`version`, `created_by/at`, `note`, `key_id`）+ 授予；**不含值**。
  - `POST /api/v1/secrets/{name}/rotate`：body `{value, note?}` → 新版本元数据；挂审批门？不需要——轮换是密钥管理动作而非配置发布；由 `ManageSecrets` 权限 + 审计约束。
  - `PUT /api/v1/secrets/{name}/grants`：body `{nodes: [ids], all_nodes: bool, jobs: [ids]}` 原子替换授予集合；节点/Job ID 校验（1–256 个、去重、非空规则）；审计 `secret.grants`。
  - `DELETE /api/v1/secrets/{name}`：删除 secret/版本/授予；审计 `secret.delete`。
  - `POST /api/v1/secrets/rekey`：用 active KEK 重包裹 DEK；审计 `secret.rekey`。
- **写-only 保证**：所有响应、错误、事件、日志、审计从不包含 `value`；创建/轮换的请求体只经 HTTPS/回环传输；服务端不回显请求体（错误消息不引用 body 片段）；`value` 不进入任何 tracing span/字段。
- 错误信封沿用 `polish-api-openapi-schema` 统一问题 JSON（`code`/`message`/`correlation_id`）；新路由需登记路由对账与 OpenAPI 生成门禁。
- Console Secrets 页：列出元数据；创建/轮换（值输入为密码框，提交后清空并只显示掩码与版本号）；授予编辑（节点多选/通配开关/Job ID 列表）；删除二次确认（既有 destructive-confirm 组件）；仅 `manage_secrets` 主体可见。

### D6：审计

- 管理动作：`secret.create`、`secret.rotate`、`secret.delete`、`secret.grants`、`secret.rekey`——actor 为操作者，resource_type=`secret`，resource_id=名称，message 只含版本号/授予计数等标量元数据。
- 解析动作：每次派发中对每个 secret 引用的解析成功写 `secret.resolve`（actor=`system`，resource_type=`secret`，resource_id=名称，node_id=目标节点（Job 载荷时为命令目标节点），correlation_id=派发关联 ID，message 含 `v<version>` 或 `env` 来源、操作名与目标资源 ID）；失败/未授权写 `secret.resolve_denied`（原因类别，无值）。同一 attempt 的重试会重新解析并重新记录（审计如实反映每次派发）。
- 全部审计事件 SHALL 仅含标量元数据，不含明文值/密文/DEK；写入沿用既有 `cp_audit_events` 与 prune 策略。

### D7：威胁模型与边界

**防护目标**：数据库文件/备份/迁移副本泄漏时无法还原密钥值（无 KEK）；存储/备份/审计/日志/错误/API 响应中无明文；非 admin 主体无法读取或修改密钥；未获节点/Job 授予的配置或作业无法解析该密钥；密钥泄露后可通过轮换/删除收口，且审计能追溯版本与目标。

**不在防护范围**（文档明示）：被攻陷的 Hub 进程/主机（内存中的 KEK 与已解析派发载荷可见）；被泄漏的 KEK 环境变量；恶意 admin（持有 `ManageSecrets` 且可创建配置/Job 的主体可间接将其下发给受控节点——与既有「不防恶意 admin」一致）；节点侧运行时内存；传输层由既有 mTLS/agent 会话凭据保证。

**Non-goals**（同提案）：无外部 KMS/Vault/HSM；无动态密钥/TTL/自动轮换；不改 webhook/凭据表；不提供明文读接口；非 Hub 引擎不支持。

## Risks / Trade-offs

- **轮换需重新 apply/rollout**：与既有语义一致；试用 `@VERSION` 固定版本可让「审批即交付」确定；`@VERSION` 会让升级密钥成为显式操作（文档给出推荐流程：轮换 → 更新配置引用/重新 apply → 验证收敛 → 清理旧版本无从谈起，版本保留）。
- **环境变量兜底保留**：兼容旧部署但留有「未迁移的密钥仍在环境里」的路径；文档标注迁移建议，未来版本再评估移除/弃用警告。
- **KEK 轮换依赖运维顺序**：先配置新 key ring（含新旧 key）→ 切 active → 调 rekey → 再移除旧 key；文档与审计（`secret.rekey`）支撑；恢复备份需对应 key ring。
- **审计量**：每次派发解析写一条 `secret.resolve`，重试会重复；沿用既有审计 prune；如量过大可在后续加采样/汇总（本变更不引入）。
- **Job 解析范围扩大**：Job 计划里任何字符串都可能含引用，解析失败会阻断 Job 启动（fail-closed）；错误信息与文档需清楚指示缺失/未授予的 secret 名与目标。
- **加密正确性**：使用经审计的 `ring` AEAD；AAD 绑定 name/version/key_id；nonce 随机 96-bit；DEK/KEK 仅内存；需要单测覆盖篡改密文/AAD 不匹配/错 key_id/截断密文等失败路径。
