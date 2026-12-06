## ADDED Requirements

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
