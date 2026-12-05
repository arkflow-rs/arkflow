## MODIFIED Requirements

### Requirement: qdrant output 的配置与写入语义

`qdrant` output SHALL 接受配置 `url`（必填）、`collection`（必填）、`vector_field`（可选，默认 `embedding`）、`id_field`（可选）、`payload_fields`（可选列表，缺省为除向量/ID 列外的全部列）、`api_key`（可选）、`timeout_ms`（可选，默认 30000）、`retry_count`（可选，默认 3）与 `headers`。output SHALL 以 `PUT /collections/{collection}/points?wait=true` 批量 upsert：每行一个 point，`vector` 取 `vector_field` 列（`FixedSizeList(Float32)` 或 `List(Float32)`），`id` 取 `id_field` 列（配置了就必须存在且为非负 integer 或 utf8；省略时由 output 按行内容生成确定性 UUID，参见确定性 ID 契约），`payload` 由 payload 列按行构成 JSON 对象。

#### Scenario: 批量 upsert 携带向量与 payload

- **WHEN** 输入 batch 含 2 行（`embedding` 向量列、`text` 字符串列），配置仅 `url`/`collection`
- **THEN** 一次 PUT 请求体含 2 个 points，每个 point 的 `vector` 为对应向量、`payload` 为 `{"text": ...}`，且每个 point 携带按行内容生成的确定性 UUID

#### Scenario: id_field 指定列

- **WHEN** 配置 `id_field: doc_id` 且列存在
- **THEN** 每个 point 的 `id` 取该列对应行值（非负 integer 原样，utf8 作为字符串 id）

#### Scenario: id_field 缺失报错

- **WHEN** 配置 `id_field: doc_id` 但 batch 无该列
- **THEN** write 返回错误，指明缺失列名

#### Scenario: 鉴权头

- **WHEN** 配置 `api_key`（含 secret 引用解析后的值）
- **THEN** 请求携带 `Authorization: Bearer <值>`；未配置则不携带

#### Scenario: 5xx 重试与 4xx 不重试

- **WHEN** Qdrant 先后返回 500 与 400
- **THEN** 500 按 `retry_count` 重试后仍失败才返回错误；400 立即返回错误不重试

## ADDED Requirements

### Requirement: qdrant output 的批量写入与确定性 ID 语义

`qdrant` output SHALL 覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` SHALL 委托至 `write_batch`）。在发起任何 HTTP 请求前，`write_batch` SHALL 对全部非空输入消息完成向量、ID 与 payload 提取校验；任一消息校验失败 SHALL 立即返回 `Error::Process` 且 MUST NOT 发起任何 HTTP 请求。全部输入均为 0 行时 SHALL 直接成功返回且不发起请求。

校验通过后，`write_batch` SHALL 按输入消息与行序将所有点合并，按每请求至多 1,000 点切片顺序发送 `PUT /collections/{collection}/points?wait=true`：总点数不超过 1,000 时 SHALL 合并为单次 HTTP 请求；超过 1,000 且任一切片在重试耗尽后失败时，SHALL 立即中止且 MUST NOT 继续发送后续切片。若失败发生在第 2 个或更晚的切片，返回的错误 SHALL 保持原 `Error` 变体分类（`Error::Connection` 或 `Error::Process`）并在错误信息中明确标明已有前序切片/点数可能对远端可见，重放该批可通过幂等 upsert 收敛。

单次 HTTP 请求在 Qdrant 跨分片时仍可能部分生效（如 `InconsistentShardFailure`）：Qdrant 不提供跨分片回滚，单请求的结果可能只落了一部分分片。批量重放的收敛依赖确定性点 ID（或显式 `id_field`）与幂等 upsert。

当未配置 `id_field` 时，`qdrant` output MUST NOT 使用随机 UUID；SHALL 按固定域前缀（`arkflow:qdrant:point-id:v1\0`）、规范化向量字节（`-0.0` 归零后按小端序编码）与递归键序规范化的 payload JSON 计算 SHA-256，并将前 16 字节按 RFC 4122 v5/variant 置位格式化为稳定 UUID 字符串。相同行内容跨重试、重启与重放 SHALL 产出完全一致的点 ID。文档 SHALL 声明：未配置 `id_field` 时两行完全相同的向量与 payload 会映射到同一 ID，若需保留完全相同内容的独立点必须显式配置 `id_field`。

#### Scenario: 多条小消息合并为单次 PUT 请求

- **WHEN** `write_batch` 收到 3 条各含 100 行的 `MessageBatchRef`（总计 300 点 ≤ 1,000）
- **THEN** output 仅发起 1 次 `PUT /collections/{collection}/points?wait=true` 请求，请求体按原序包含全部 300 个 points（单请求跨分片仍可能部分生效，不构成全有或全无保证）

#### Scenario: 后置消息校验失败零请求快败

- **WHEN** `write_batch` 收到 2 条消息，第 1 条合法、第 2 条含 null 向量
- **THEN** `write_batch` 返回 `Error::Process`，且向 Qdrant 发起的 HTTP 请求数为 0

#### Scenario: 多切片中途失败立即中止并报告部分批边界

- **WHEN** `write_batch` 收到总计 2,500 行（3 个切片：1,000 / 1,000 / 500），第 1 个切片返回 200，第 2 个切片在重试耗尽后失败
- **THEN** output 立即返回错误、不发送第 3 个切片，且错误消息包含前序已提交点数与幂等重放提示

#### Scenario: 省略 id_field 时同批重放生成一致确定性 ID

- **WHEN** 配置省略 `id_field`，对同一批数据（或列顺序不同但键值相同的等价 payload）连续执行两次 `write_batch`
- **THEN** 两次请求中对应每行的 point `id` 完全一致且为合法 RFC 4122 UUID v5 字符串，重放不会在 Qdrant 中制造重复点
