# Tasks：add-central-secret-store

## Phase 0：前置核对

- [ ] 0.1 基于最新 main 开工；核对 `secret_dispatch.rs`、`placement.rs`（apply_configuration 与 job_start 载荷构造/派发）、`stream_startup.rs`、`operations.rs`、`SCHEMA_VERSION`、`table_copier::TABLE_ORDER`、`OperatorAction`、审计与 `/system` 回显的行号与现状
- [ ] 0.2 确认 `ring` 作为 `arkflow-server` 直接依赖加入 `[workspace.dependencies]` 的许可/门禁（无新 crate 下载冲突、wasm 编译检查不受影响）

## Phase 1：加密核心、存储模型与迁移

- [ ] 1.1 `crates/arkflow-server/src/secrets/crypto.rs`：KEK key ring 解析（`ARKFLOW_HUB_SECRET_KEYS`/`ARKFLOW_HUB_SECRET_ACTIVE_KEY`，格式校验与启动失败策略）、每版本随机 DEK、AES-256-GCM 加密值（AAD=name||version||key_id）与包裹 DEK、解密/解包、rekey；单测：往返、篡改密文/AAD/错 key_id/nonce 重放拒绝、截断密文、空/非法 key ring
- [ ] 1.2 存储：`cp_secrets`/`cp_secret_versions`/`cp_secret_grants` 在 SQLite 与 PostgreSQL 的幂等 DDL；`SCHEMA_VERSION` 7→8 迁移（失败回滚不推进、重复启动幂等、旧库自动建表）；`SecretRepo`（按名/ID 读写、版本递增、授予替换、删除、列表分页）；所有变更写经 HA 租约围栏命令
- [ ] 1.3 `table_copier::TABLE_ORDER` 纳入三张表；备份/恢复/迁移 round trip 单测保留密文、版本、授予与元数据；恢复后缺对应 key_id 时解密返回可区分错误
- [ ] 1.4 迁移/单测：旧版 v7 库升级后 user_version=8、既有数据不变；PostgreSQL 侧同等测试；HA standby 变更写被拒

## Phase 2：引用解析、作用域与不落明文派发

- [ ] 2.1 `hub/secret_dispatch.rs` 扩展：解析 `NAME[@VERSION][:-default]`；store 优先、未固定版本且无 store 条目时回退 `ARKFLOW_SECRET_<NAME>`（记录 source）；保持 `$${` 转义与非 secret 引用原样；返回解析摘要（每引用：名称/版本或 env/来源）供审计
- [ ] 2.2 作用域判定：配置分发与 stream_startup 按目标 `node_id` 校验节点授予（显式或 `*`）；`job_start`/`job_restart` 派发前按 `resource_id`（Job ID）校验 Job 授予；无授予 fail-closed；成功/失败返回错误类别（缺失/未授予/版本不存在/解密失败/存储未启用）
- [ ] 2.3 派发接入：`hub/placement.rs`（apply_configuration attempt 派发前，保留仅内存修改）、`hub/stream_startup.rs`、`operations.rs`/`agent` 派发路径（job_start/job_restart 载荷在转 `AgentCommand` 前解析，入队/持久化 `payload_json` 保持原文）；解析失败阻断目标/命令且不发送半解析载荷
- [ ] 2.4 不落明文回归测试：解析成功后 DB 中 config content/attempt payload/job spec/intent/events/audit 均不含明文；错误与日志不含明文；节点收到 verbatim（配置 `content_verbatim`）；写测试触发失败路径断言 payload 不派发
- [ ] 2.5 单测/集成：`${secret:A}` 最新版本解析；`@VERSION` 固定版本且不回退 env；`:-default` 三态；store 优先于 env；env 兜底；`env:`/`file:` 不预解析；节点未授予阻断；`*` 节点通配；Job 授予；删除后解析失败；轮换后新派发取新版本、旧请求不回溯

## Phase 3：RBAC、管理 API 与审计

- [ ] 3.1 `api_contract.rs`：新增 `OperatorAction::ManageSecrets`（仅 admin；`ALL` 数组长度与 `/system` 回显更新；operator/viewer 拒绝）；路由鉴权拒绝审计
- [ ] 3.2 `api/secrets.rs` + `routes.rs`：`GET /api/v1/secrets`、`POST /api/v1/secrets`、`GET /api/v1/secrets/{name}`、`POST /api/v1/secrets/{name}/rotate`、`PUT /api/v1/secrets/{name}/grants`、`DELETE /api/v1/secrets/{name}`、`POST /api/v1/secrets/rekey`；统一错误信封与状态码（400/403/404/409 `secret_exists`/503 `secret_store_disabled`）；值写-only、请求体 ≤64KiB、响应/错误绝不含 value；路由对账与 OpenAPI 门禁登记
- [ ] 3.3 审计：`secret.create/rotate/delete/grants/rekey`（操作者、标量元数据）；派发解析 `secret.resolve` 与失败 `secret.resolve_denied`（system、secret 名、版本或 env 来源、目标节点/Job、操作、correlation id、无明文）；单测断言所有审计 payload 不含秘密值
- [ ] 3.4 API 单测：CRUD/轮换/授予/删除/rekey；403 角色矩阵（admin/operator/viewer）；名称非法/重复/值超限/未知版本错误；响应体与错误不含 value；禁用存储 503 且既有派发回落 env

## Phase 4：Console Secrets 页

- [ ] 4.1 `console/src/features/secrets/` 新页面与路由/导航：列表（名称/最新版本/授予摘要/更新时间）、创建（密码框、提交后清空只显示掩码与版本号）、轮换、授予编辑（节点多选、`all_nodes` 开关、Job ID 列表）、删除二次确认；仅 `manage_secrets` 可见（`/system` 权限回显驱动）
- [ ] 4.2 前端测试与 i18n：无明文回显断言、权限门控测试、表单校验；`npm test`/build 过

## Phase 5：文档与迁移指南（EN + zh-Hans）

- [ ] 5.1 `docs/docs/operate/control-plane/secrets-and-approvals.md` 扩展（+ zh-Hans）：Secret Store 启用与 KEK 配置、创建/轮换/授予/rekey 操作、`@VERSION` 与 `:-default` 规则、优先级（store→env）、轮换后重新 apply 流程、恢复备份需同 KEK、威胁模型与边界
- [ ] 5.2 `docs/docs/reference/configuration.md`（+ zh-Hans）：`${secret:NAME}` / `${secret:NAME@VERSION}` / `:-default` 语法与 Hub 派发解析语义
- [ ] 5.3 `docs/docs/reference/known-limitations.md` 移除/改写「Central secret store」行；`docs/docs/about/roadmap.md` 状态从 Under consideration 调整为已交付/进行中；`docs/docs/operate/control-plane/console.md` 增加 Secrets 页；`docs/docs/operate/control-plane/operations.md` 审计动作清单新增 secret.*；zh-Hans 对等
- [ ] 5.4 运行 `pnpm docs:check` 与相关文档门禁

## Phase 6：门禁与交付

- [ ] 6.1 `cargo build --locked && cargo test --locked --workspace`、clippy `-D warnings`、fmt；SQLite 与 PostgreSQL 测试通过；HA 围栏/备份恢复测试通过；`openspec validate --all --strict` 通过
- [ ] 6.2 PR 到 main（feat(control-plane): central secret store），报告与提案差异点
- [ ] 6.3 实现完成后按惯例归档 openspec 变更
