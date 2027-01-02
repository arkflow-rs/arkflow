## ADDED Requirements

### Requirement: 加密存储与信封加密

Hub SHALL 提供中心化 Secret Store，密钥值 SHALL 以信封加密形式持久化：每个 secret 的每个版本独立生成随机 32 字节数据密钥（DEK），secret 值以 DEK 经 AES-256-GCM 加密（随机 96-bit nonce，AAD 绑定 secret 名称、版本号与 KEK key id）；DEK 由 Hub 主密钥（KEK，来自启动配置的 key ring，含 key id 与 32 字节密钥；active key 用于新加密）经 AES-256-GCM 包裹。数据库 SHALL 只存密文、nonce、key id 与被包裹的 DEK，SHALL NOT 存明文值或明文 DEK。密文被篡改、AAD 不匹配、key id 未知或密文截断时解密 SHALL 返回可区分错误且不泄露任何密钥材料。

Hub 启动配置 SHALL 提供 KEK key ring（`ARKFLOW_HUB_SECRET_KEYS` 与 `ARKFLOW_HUB_SECRET_ACTIVE_KEY`）；未配置有效 key ring 时 Secret Store SHALL 处于未启用状态：管理 API 返回 `503 secret_store_disabled`，派发解析行为与未引入本能力前一致（仅环境变量兜底）。

#### Scenario: 创建后数据库不含明文

- **WHEN** 创建 secret `db_pass`（值 `s3cret`）后检查 `cp_secret_versions` 行
- **THEN** 该行只有密文、nonce、key_id 与 wrapped_dek，不含 `s3cret` 明文

#### Scenario: 密文篡改或 AAD 不匹配解密失败

- **WHEN** 篡改密文字节、把版本 1 的密文复制到版本 2、或把 key_id 改为未配置的 key
- **THEN** 解密返回可区分错误，不返回错误明文，不 panic

#### Scenario: 未配置主密钥时禁用

- **WHEN** Hub 未配置 `ARKFLOW_HUB_SECRET_KEYS`
- **THEN** `/api/v1/secrets` 返回 503 `secret_store_disabled`，既有 `${secret:}` 环境变量解析行为不变

### Requirement: 不可变版本、轮换与主密钥 rekey

每个 secret SHALL 拥有严格递增且不可变的版本号（1..N）；创建产生版本 1，每次轮换（`POST /api/v1/secrets/{name}/rotate`）追加下一个版本并记录 note/创建者/时间。系统 SHALL NOT 提供修改或删除单个版本的接口；删除 secret 删除其全部版本与授予并写审计。主密钥轮换由 `POST /api/v1/secrets/rekey` 完成：用当前 active key 重新包裹所有 key_id 不等于 active 的 DEK（不重写值密文），返回重包裹数量，幂等。

#### Scenario: 轮换递增版本

- **WHEN** 对 `db_pass` 连续两次轮换
- **THEN** 版本依次为 2、3，元数据可列出各版本创建者/时间/note，不可修改版本 1

#### Scenario: rekey 幂等

- **WHEN** 切换 active key 后调用一次 rekey，再次调用
- **THEN** 第一次返回非零重包裹数量，第二次返回 0；之后旧 key 可移除而解密仍成功

#### Scenario: 删除 secret

- **WHEN** 删除 `db_pass`
- **THEN** 其版本与授予全部删除，后续引用解析失败（未带 `:-default` 时目标派发失败），审计含 `secret.delete`

### Requirement: 节点/Job 作用域授予

每个 secret SHALL 持有显式授予集合（`cp_secret_grants`），默认拒绝：无任何授予的 secret SHALL NOT 被任何派发解析。授予分两类：

- 节点作用域（`target_type='node'`）：显式节点 ID 与/或节点通配 `*`，控制配置分发（`apply_configuration` 派发与 `stream_startup` 重放）在目标节点上的解析；
- Job 作用域（`target_type='job'`）：显式 Job ID（不提供全 Job 通配），控制 `job_start`/`job_restart` 载荷的解析。

解析时 SHALL 按目标节点 ID（配置分发）或目标 Job ID（Job 载荷）检查授予，未授予时 SHALL 以 `secret_not_granted` 失败并阻断该目标/命令，不发送半解析载荷、不泄露已解析的任何字段。授予变更经 `PUT /api/v1/secrets/{name}/grants` 原子替换（节点 ID 与 Job ID 列表校验 1–256 个、去重），在下一次派发生效，不影响已下发且运行中的配置。

#### Scenario: 未授予节点失败

- **WHEN** secret 仅授予 `node-a`，配置分发到 `node-b` 且引用该 secret
- **THEN** `node-b` 的 rollout target 置 failed（错误指明引用与未授予类别），Agent 不收到任何 payload

#### Scenario: 节点通配授予

- **WHEN** secret 授予 `all_nodes: true`
- **THEN** 配置分发到任意节点均可解析

#### Scenario: Job 作用域独立

- **WHEN** secret 仅授予 Job `job-a`，`job-b` 的 `job_start` 载荷引用它
- **THEN** `job-b` 的命令/attempt 失败（`secret_not_granted`），`job-a` 正常解析；该 secret 未授予节点 `node-x` 时配置分发到 `node-x` 仍失败

#### Scenario: 授予变更在下一次派发生效

- **WHEN** 运行中配置已下发后撤销节点授予
- **THEN** 已下发配置继续运行不受影响；下一次对该节点的派发/重放解析失败

### Requirement: 管理 API 与写-only 不泄漏

Hub SHALL 提供 admin 专用的 Secret Store 管理路由（均要求 `ManageSecrets` 权限，本地模式不挂载）：`GET /api/v1/secrets`（分页元数据列表）、`POST /api/v1/secrets`（创建，201）、`GET /api/v1/secrets/{name}`（元数据、版本列表与授予）、`POST /api/v1/secrets/{name}/rotate`、`PUT /api/v1/secrets/{name}/grants`、`DELETE /api/v1/secrets/{name}`、`POST /api/v1/secrets/rekey`。名称 SHALL 匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`；值非空且 ≤64 KiB；名称冲突返回 409 `secret_exists`，非法输入返回 400 统一问题信封，未找到返回 404。

secret 值 SHALL 为写-only：创建/轮换请求体接受值，但任何 API 响应、错误消息、审计、事件、日志与指标 SHALL NOT 返回、记录或回显该值；详情接口只返回元数据（名称、描述、版本号/创建者/时间/note/key_id、授予）。请求体 SHALL 有界且在解析前校验，错误消息 SHALL NOT 回显请求体片段。

#### Scenario: 详情与列表不回显值

- **WHEN** 创建 secret 后调用列表与详情接口
- **THEN** 响应只含元数据与版本/授予信息，任何字段都不含 secret 值

#### Scenario: 创建冲突与非法输入

- **WHEN** 创建重名 secret、非法名称（含 `:` 或超长）、空值或超过 64 KiB 的值
- **THEN** 分别返回 409 `secret_exists` 或 400 统一错误信封，且错误消息不含值

#### Scenario: 权限拒绝

- **WHEN** operator 或 viewer 角色调用任意 `/api/v1/secrets*` 路由
- **THEN** 返回 403 且写拒绝审计，不发生任何变更

### Requirement: 审计与不落明文保证

Secret Store 操作 SHALL 写入审计：管理动作 `secret.create`、`secret.rotate`、`secret.delete`、`secret.grants`、`secret.rekey`（actor=操作者，resource_type=`secret`，resource_id=名称，消息只含版本号/计数等标量元数据）；派发解析成功写 `secret.resolve`（actor=`system`，resource_id=名称，node_id=目标节点，correlation_id=派发关联 ID，消息含版本号或 `env` 来源、操作名与目标资源 ID），失败/未授权写 `secret.resolve_denied`（原因类别）。全部审计事件 SHALL NOT 含明文值、密文或 DEK。

派发解析 SHALL 只在派发时刻于内存中进行：配置版本、Job 版本、intent、attempt（含 `payload_json`）、outbox、operation、事件的持久化内容 SHALL 保持引用原文，解析结果 SHALL NOT 写回存储；解析失败（缺失、未授予、版本不存在、解密失败、存储未启用且无 env 兜底）SHALL 阻断目标/命令，SHALL NOT 发送半解析载荷；错误消息 SHALL 只含引用原文与原因类别。

#### Scenario: 解析审计记录版本与目标

- **WHEN** rollout 将含 `${secret:db_pass}` 的配置派发到 `node-a`，解析到版本 2
- **THEN** 审计含一条 `secret.resolve`（resource_id=db_pass，node_id=node-a，消息含 v2 与操作/资源），且不含 secret 值

#### Scenario: 持久化载荷保持引用原文

- **WHEN** 上述派发完成后检查 `cp_config_versions`、`cp_attempts.payload_json` 与 `cp_intents`
- **THEN** 内容仍为 `${secret:db_pass}`，任何表都不含解析后的明文

#### Scenario: 解析失败阻断且不泄露

- **WHEN** secret 不存在且引用无 `:-default`
- **THEN** 目标置 failed（错误含引用原文与缺失原因），写 `secret.resolve_denied`，Agent 不收到任何载荷，错误中无明文

### Requirement: 存储迁移、HA 围栏与恢复

Secret Store SHALL 以新表 `cp_secrets`、`cp_secret_versions`、`cp_secret_grants` 存储，并在 SQLite 与 PostgreSQL 后端以幂等 DDL 建表建索引；`SCHEMA_VERSION` SHALL 由 7 升至 8，迁移在单事务内完成、失败回滚不推进版本、重复启动幂等。所有 secret 变更写 SHALL 经既有 HA 租约 epoch 围栏（standby 的变更写被拒绝）。三张表 SHALL 加入备份/迁移/恢复的共享表拷贝清单，使备份、SQLite↔PostgreSQL 迁移与恢复保留密文、版本、授予与元数据；恢复后若 key ring 缺少对应 key_id，解析/解密失败为可区分错误并阻断派发。

#### Scenario: 旧库升级建表

- **WHEN** 版本 7 的 Hub 数据库启动新版本
- **THEN** 三张表与索引存在，`SCHEMA_VERSION=8`，既有数据不变，重复启动幂等

#### Scenario: standby 变更写被拒

- **WHEN** HA standby 实例收到 secret 创建/轮换请求
- **THEN** 按既有 stale-leader 语义拒绝，不产生变更或审计写入

#### Scenario: 备份迁移恢复保留密文

- **WHEN** 含 secret 的库执行备份→恢复或 SQLite→PostgreSQL 迁移
- **THEN** 三张表行数一致、密文与 key_id 原样保留，使用同一 key ring 时可正常解析，缺少对应 key 时返回可区分错误
