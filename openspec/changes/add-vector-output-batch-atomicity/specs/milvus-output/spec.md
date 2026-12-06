## ADDED Requirements

### Requirement: milvus output 的 write_batch 合并与快败边界

`milvus` output SHALL 覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` SHALL 委托至 `write_batch`）。空切片或全部消息均为 0 行时 SHALL 直接成功返回且不发起 HTTP 请求。在发起任何 HTTP 请求前，`write_batch` SHALL 对全部非空输入消息完成向量、ID 与 payload 提取校验；任一消息校验失败 SHALL 立即返回 `Error::Process` 且 MUST NOT 发起任何 HTTP 请求。

校验通过后，`write_batch` SHALL 按输入消息与行序将所有行对象合并，并在切片前对合并后的全批行按必填 `id_field` 执行末行胜出（last-row-wins）去重：Milvus 拒绝单个 upsert 请求中的重复主键（旧版服务器可能保留旧行），去重保持各保留行的相对顺序，其最终结果与既有逐消息 upsert 的 last-write-wins 一致。随后按每请求至多 1,000 行切片顺序调用 `POST {url}/v2/vectordb/entities/upsert`：总行数不超过 1,000 时 SHALL 合并为单次 HTTP 请求；超过 1,000 且任一切片失败（含传输错误、非 2xx、或 HTTP 200 非零 `code`）时，SHALL 立即中止且 MUST NOT 继续发送后续切片。若失败发生在第 2 个或更晚的切片，返回的错误 SHALL 保持原 `Error` 变体分类（`Error::Connection` 或 `Error::Process`）并在错误信息中明确标明已有前序切片/行数可能对远端可见，重放该批依托必填 `id_field` 主键经 upsert 幂等收敛。组件元数据与中英文文档 SHALL 一致表明 `id_field` 为必填项且不支持 auto-id 集合。

#### Scenario: 多条小消息合并为单次 upsert 请求

- **WHEN** `write_batch` 收到 3 条各含 100 行的 `MessageBatchRef`（总计 300 行 ≤ 1,000，主键互不重复）
- **THEN** output 仅发起 1 次 `POST /v2/vectordb/entities/upsert` 请求，`data` 按原序包含全部 300 行

#### Scenario: 跨消息重复主键末行胜出去重

- **WHEN** `write_batch` 收到 2 条消息且均含相同 `id_field` 主键值的行
- **THEN** 合并后的 upsert 请求对该主键仅包含第 2 条消息的行（保留其余行相对顺序），单请求不携带重复主键，重放幂等

#### Scenario: 后置消息校验失败零请求快败

- **WHEN** `write_batch` 收到 2 条消息，第 1 条合法、第 2 条含 null 向量或缺失 `id_field` 列
- **THEN** `write_batch` 返回 `Error::Process`，且向 Milvus 发起的 HTTP 请求数为 0

#### Scenario: 多切片中途失败立即中止并报告部分批边界

- **WHEN** `write_batch` 收到总计 2,500 行（3 个切片：1,000 / 1,000 / 500），第 1 个切片返回 `{"code": 0}`，第 2 个切片返回 HTTP 200 且 `{"code": 100, "message": "failed"}` 或 503 重试耗尽
- **THEN** output 立即返回错误、不发送第 3 个切片，且错误消息包含前序已提交行数与基于 `id_field` 幂等重放的提示

#### Scenario: 同批重放携带相同主键幂等

- **WHEN** 对同一 `write_batch` 连续执行两次写入
- **THEN** 两次请求对同一行发送完全一致的 `id_field` 主键，经 Milvus upsert 覆盖同一实体不产生重复行
