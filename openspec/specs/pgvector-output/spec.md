# Capability: pgvector Output

## Purpose

Define the configuration, SQL generation and upsert semantics, vector/payload column mapping, and error semantics of the `pgvector` output: writing streaming batches as vectors and JSON payloads into PostgreSQL tables with the pgvector extension. (Purpose derived from the `add-pgvector-output` change; refine as the capability evolves.)
## Requirements
### Requirement: pgvector output 的配置与连接语义

`pgvector` output SHALL 接受配置 `url`（必填，Postgres 连接串，支持 secret 引用）、`table`（必填）、`vector_field`（可选，默认 `embedding`）、`id_field`（可选）、`payload_field`（可选，默认 `payload`，显式置空禁用 payload 列）、`max_connections`（可选，默认 4）与 `timeout_ms`（可选，默认 30000）。`connect` SHALL 建立 sqlx PgPool（上限 `max_connections`，获取超时 `timeout_ms`）；连接或获取失败 SHALL 返回 `Error::Connection`。

#### Scenario: 连接池建立与获取超时

- **WHEN** 配置 `url` 指向不可达地址且 `timeout_ms` 超时
- **THEN** connect（或首次 write 的池获取）返回 `Error::Connection`，错误含 sqlx 原因

#### Scenario: url 支持 secret 引用

- **WHEN** 配置 `url: "${env:PG_URL}"`
- **THEN** 物化后的配置为环境变量值，配置文件不含明文凭据

### Requirement: SQL 生成与 upsert 语义

INSERT 语句 SHALL 按参数化绑定生成（id/vector/payload 各占一个绑定），并 SHALL 按行分块使单条语句的绑定参数总数不超过 Postgres 的 65,535 上限（按当前列组合计算每行绑定数，块内行数取不超过上限的最大值）；各块顺序执行，任一块失败 SHALL 停止并返回错误。SQL 标识符（表名与列名）SHALL 以双引号引用且将标识符内的 `"` 转义为 `""`，含引号的标识符 SHALL NOT 破坏语句结构或改变目标对象。

#### Scenario: 大批量按绑定上限分块

- **WHEN** 配置 id_field 与 payload_field（每行 3 个绑定）且输入 batch 含 30,000 行
- **THEN** 生成的每条 INSERT 语句绑定数不超过 65,535，语句按行序顺序执行，全部成功时输出成功返回

#### Scenario: 单小批仍为单语句

- **WHEN** 输入 batch 含 2 行且配置 id_field 与 payload_field
- **THEN** 单条 INSERT 语句含 6 个绑定参数

#### Scenario: 标识符内嵌引号被转义

- **WHEN** 配置 `table: odd"table`、`vector_field: em"bedding`、`id_field: odd"id`
- **THEN** 生成 SQL 中标识符（含 ON CONFLICT 冲突目标）以 `"odd""table"`、`"em""bedding"`、`"odd""id"` 形式引用，语句可被 Postgres 解析为对应对象

### Requirement: 输入校验与错误语义

以下情形 SHALL 返回指明列名与行号的 `Error::Process`：`vector_field` 缺失、类型不是 Float32 列表、null 向量、空向量；`payload` 打包失败。空 batch SHALL 直接成功且不执行 SQL。组件构建期 SHALL 拒绝 `url`/`table` 为空的配置。

#### Scenario: null 向量行报错

- **WHEN** 向量列某行为 null
- **THEN** write 返回 `Error::Process`，信息含列名与行号，不执行 SQL

#### Scenario: 空 batch 直通

- **WHEN** 输入 batch 为 0 行
- **THEN** write 成功返回，不产生 SQL 执行

#### Scenario: 构建期校验

- **WHEN** 配置 `url` 或 `table` 为空
- **THEN** builder 返回 `Error::Config`

### Requirement: 组件注册与文档体系一致性

组件 SHALL 以 `pgvector` 注册 builder 与 metadata schema（`components list/show/schema` 可见），SHALL 有带 `components:` front matter 的文档页、双 README 组件清单条目、注册进 example-manifest 的示例 YAML；生成的 inventory SHALL 与注册一致；真库集成测试 SHALL 标注 `#[ignore]` 并在文档说明运行方式。

#### Scenario: registry 一致性

- **WHEN** 运行 workspace 测试（registry_consistency、docs_inventory_snapshot）与 `pnpm docs:check`
- **THEN** 全部通过，生成文件无需手工编辑

### Requirement: pgvector output 的 write_batch 单事务原子性

`pgvector` output SHALL 覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` SHALL 委托至 `write_batch`），将整个 `write_batch` 调用覆盖的全部非空消息作为单个 PostgreSQL 事务原子提交。空切片或全部消息均为 0 行时 SHALL 直接成功返回，不获取连接池也不开启事务。

在调用 `pool.begin()` 开启事务前，`write_batch` SHALL 对全部非空输入消息完成向量、ID 与 payload 提取校验；任一消息校验失败 SHALL 立即返回 `Error::Process`，MUST NOT 执行任何 SQL 语句。当配置 `id_field` 时，`write_batch` SHALL 在合并后的全批行上按 `id` 执行末行胜出（last-row-wins）去重，以防止同 ID 跨消息合并到同一条 `INSERT ... ON CONFLICT DO UPDATE` 分片后触发 PostgreSQL 基数冲突。

所有分片（按 65,000 绑定上限切片）SHALL 在同一个事务内顺序执行并由单次 `transaction.commit()` 提交。任一分片执行失败（提交发出前）SHALL 立即中止并回滚整个事务，MUST NOT 继续执行后续分片，故障批在数据库中零行可见。若错误发生在提交步骤本身（如超时或连接中断），结局为未知（unknown outcome）：事务可能已经提交，MUST NOT 声称零行可见；该批按 at-least-once 处理——配置 `id_field` 时幂等重放收敛，省略 `id_field` 时重放允许追加重复行。错误分类 SHALL 继续沿用既有 `classify_sqlx_error_ctx` 映射（`Error::Process` / `Error::Connection` / `Error::Disconnection`）。文档 SHALL 明确声明：配置 `id_field` 时跨重启重放经 `ON CONFLICT DO UPDATE` 幂等；省略 `id_field` 时单次 `write_batch` 仍保证提交前失败无半批可见，但提交步骤出错（提交可能已生效）或提交后、源位点确认前崩溃引发的重放仍会追加重复行。

#### Scenario: 后置消息校验失败零 SQL 执行

- **WHEN** `write_batch` 收到 2 条消息，第 1 条合法、第 2 条含 null 向量
- **THEN** `write_batch` 返回 `Error::Process`，不开启数据库事务且不执行任何 INSERT 语句

#### Scenario: 跨消息重复 ID 末行胜出去重

- **WHEN** 配置 `id_field: doc_id`，`write_batch` 收到 2 条消息且均含 `doc_id = 42`
- **THEN** 最终执行的 INSERT 语句仅包含第 2 条消息的 `doc_id = 42` 行（保留其余行顺序），不会触发 `ON CONFLICT` 基数冲突

#### Scenario: 事务内中途分片失败整批回滚零可见

- **WHEN** `write_batch` 包含多条消息或跨多个分片，执行到后续分片时因约束冲突或数据库错误失败
- **THEN** 整个 PostgreSQL 事务回滚，前序分片已执行的行在表中均不可见，`write_batch` 返回错误并阻断上游 ack

#### Scenario: 带 id_field 的同一 write_batch 重放幂等

- **WHEN** 配置 `id_field: doc_id` 且目标列有主键/唯一约束，对同一批消息连续执行两次 `write_batch`
- **THEN** 表中仅保留对应 `doc_id` 的唯一行集，不产生重复行

