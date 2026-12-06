# Capability: Milvus Output

## Purpose

Define the configuration, REST v2 upsert semantics (including Milvus's HTTP-200-with-non-zero-code failure mode), vector/payload/id field mapping, and error semantics of the `milvus` output: writing streaming batches into Milvus collections. (Purpose derived from the `add-milvus-output` change; refine as the capability evolves.)
## Requirements
### Requirement: milvus output 的配置与请求语义

`milvus` output SHALL 接受配置 `url`（必填，Milvus 基地址）、`collection`（必填）、`vector_field`（可选，默认 `embedding`）、`id_field`（必填——REST v2 upsert 契约要求每行携带主键，auto-id 集合不受支持，缺失时构建期拒绝）、`payload_field`（可选，默认 `payload`，显式置空禁用）、`api_key`（可选，`Authorization: Bearer` 原样携带）、`timeout_ms`（可选，默认 30000）、`headers`（可选 map）与 `retry_count`（可选，默认 0）。每批 SHALL 以 `POST {url}/v2/vectordb/entities/upsert` 写入，`data` 数组每行一个对象：`{"<id_field>": 值, "<vector_field>": [Float32...], "<payload_field>": {JSON 对象}}`——`payload_field` 置空时省略 payload 键。不超过 1000 行的批 SHALL 以单请求发送；超过 1000 行的批 SHALL 按 1000 行切片顺序发送多个请求。瞬时失败（连接错误与 5xx 应答）SHALL 按 `retry_count` 以 100ms 起步的指数退避重试，重试耗尽 SHALL 返回错误。

#### Scenario: 全字段 upsert 请求体

- **WHEN** 配置 `collection: docs`、`id_field: doc_id`，输入 2 行（向量列 2 维、`text` 列）
- **THEN** 请求路径为 `/v2/vectordb/entities/upsert`，`collectionName` 为 `docs`，`data[0]` 含 `doc_id`、`embedding: [f32...]`、`payload: {"text": ...}`，且 id/vector/payload 键名与配置一致

#### Scenario: 缺失 id_field 构建期拒绝

- **WHEN** 未配置 `id_field`
- **THEN** builder 以配置错误拒绝（upsert API 需要每行主键，auto-id 集合不受支持）

#### Scenario: 禁用 payload

- **WHEN** 配置 `payload_field: ""`
- **THEN** 每行对象不含 payload 键

#### Scenario: 批量多行单请求

- **WHEN** 输入 batch 含 3 行
- **THEN** 单次请求 `data` 数组含 3 个行对象

#### Scenario: 大批量按切片分请求

- **WHEN** 输入 batch 含 2500 行
- **THEN** 依次发送 3 个 upsert 请求，`data` 分别含 1000、1000、500 个行对象，顺序与行序一致

#### Scenario: 瞬时失败按退避重试

- **WHEN** upsert 请求遇 503 且 `retry_count: 2`，第三次尝试成功
- **THEN** 输出成功返回，两次重试间隔分别约为 100ms 与 200ms

### Requirement: Milvus 应答判败语义

HTTP 2xx 且响应体 `code == 0`（或 `code` 缺失）SHALL 视为成功；HTTP 2xx 且 `code != 0` SHALL 返回含 `code` 与 `message` 的 `Error::Process`；HTTP 非 2xx SHALL 返回含状态码与截断响应体的 `Error::Process`。向量列缺失、类型不是 Float32 列表、null 向量、空向量 SHALL 返回指明列名与行号的 `Error::Process`。空 batch SHALL 成功且不发起请求。构建期 SHALL 拒绝 `url`/`collection` 为空的配置。

#### Scenario: HTTP 200 且 code 为非零

- **WHEN** Milvus 返回 HTTP 200 且体为 `{"code": 100, "message": "collection not found"}`
- **THEN** write 返回错误，信息包含 `100` 与 `collection not found`

#### Scenario: HTTP 200 且 code 为零

- **WHEN** 响应体为 `{"code": 0, "data": {...}}`
- **THEN** write 成功

#### Scenario: 非 2xx 透传

- **WHEN** 返回 HTTP 401
- **THEN** write 返回错误，信息含 401 与响应体片段

#### Scenario: null 向量行

- **WHEN** 向量列某行为 null
- **THEN** write 返回错误并指明列名与行号，不发起请求

#### Scenario: 空 batch 直通

- **WHEN** 输入 batch 为 0 行
- **THEN** write 成功且不发起请求

### Requirement: 组件注册与文档体系一致性

组件 SHALL 以 `milvus` 注册 builder 与 metadata schema（`components list/show/schema` 可见），SHALL 有带 `components:` front matter 的文档页（含最低版本与 DDL 说明）、双 README 组件清单条目、注册进 example-manifest 的示例 YAML；生成的 inventory SHALL 与注册一致。

#### Scenario: registry 一致性

- **WHEN** 运行 workspace 测试（registry_consistency、docs_inventory_snapshot）与 `pnpm docs:check`
- **THEN** 全部通过，生成文件无需手工编辑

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

