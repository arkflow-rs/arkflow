## Context

ArkFlow 统一执行内核在一个 ack 范围结算时向 sink 调用一次 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（参见 `exactly-once-output` spec 与 `crates/arkflow-core/src/output/mod.rs:41-60`）。当前三个向量输出实现（`pgvector.rs`、`qdrant.rs`、`milvus.rs`）均未覆写 `write_batch`，因而落入默认的逐消息循环 + 失败继续实现。

三者底层存储事务能力不同：
- **PostgreSQL (`pgvector`)** 支持标准 ACID 事务，单个连接事务可包裹任意多个参数化 `INSERT` 分片；
- **Qdrant (`PUT /collections/{collection}/points?wait=true`)** 与 **Milvus (`POST /v2/vectordb/entities/upsert`)** 均为无跨请求事务的 REST upsert 接口，每次请求受单请求行数上限（1,000）约束，且均按主键/点 ID 提供幂等覆盖语义；单请求自身在服务端跨分片时仍可能部分生效（如 Qdrant 的 `InconsistentShardFailure`），不存在跨分片回滚。

本设计追求**最小外科手术式改动**：不改核心 `Output` trait、不新增配置字段、不引入新第三方依赖，按三者各自的能力边界提供最强的真实原子性与重放幂等性，并对无法跨越的存储边界给出诚实的错误与文档契约。

## Goals / Non-Goals

### Goals
1. 三个向量输出全部覆写 `write_batch(&self, msgs: &[MessageBatchRef])`，并将 `write(&self, msg)` 委托到 `write_batch(std::slice::from_ref(&msg))`，消灭两套路径分叉。
2. 三个输出均执行**"全消息预提取与校验 → 再发起任何 I/O"**两阶段流程，杜绝后一条消息的数据错误导致前一条消息已落库。
3. 消除默认的 continue-on-error：任何分片/SQL 失败立即中止并返回错误。
4. `pgvector` 将整个 `write_batch` 全部消息与全部分片收口进**单个 Postgres 事务**，实现真正的全有或全无提交（提交步骤本身错误的未知结局边界见 Decision 1）。
5. `qdrant` 与 `milvus` 将 `msgs` 合并后统一按 1,000 行分片发送（`<= 1,000` 行即单次请求；单请求在服务端跨分片时仍可能部分生效，重放经主键/确定性 ID 幂等收敛）；`> 1,000` 行在中途分片失败时，错误消息明确包含已成功写入的前序分片/点数与补偿（重放幂等）语义。
6. `qdrant` 在省略 `id_field` 时改为确定性内容派生 UUID，彻底消除 at-least-once 重放导致的向量库重复点污染。

### Non-Goals
- 不为 Qdrant/Milvus 增加客户端失败回滚删除（会误删被本次 upsert 覆盖的旧点，违背安全语义）。
- 不修改 `Output` trait 或引入新的 `Error` 变体（保持 `structured-dlq` 与 `connector-error-contract` 兼容）。
- 不修改 `pgvector`/`qdrant`/`milvus` 的配置结构或破坏省略 `id_field` 的既有配置。
- 不改变 `QDRANT_POINTS_PER_REQUEST = 1000`、`MILVUS_ROWS_PER_REQUEST = 1000` 或 Postgres 65,000 绑定分片阈值。

## Decisions

### Decision 1: `pgvector` 单事务 `write_batch` 与跨消息去重

- **流程**（实施采用以下顺序，两条不变量：全部消息的提取与校验先于任何数据库交互；任一消息校验失败零 SQL 执行、零事务开启，既有"未连接返回 `Error::Connection`"单测语义因既有测试均使用合法数据而不受影响）：
  1. 若 `msgs` 为空或所有 `msg.num_rows() == 0`，直接返回 `Ok(())`（不拿池锁、不开启事务）。
  2. 遍历 `msgs` 跳过 0 行消息，对每条消息完成提取与校验，将提取出的 `PointRow` 顺序追加到同一个 `Vec<PointRow>`（先于连接检查与 `pool.begin()`）。
  3. 检查 `connected` 状态与池存在性（未连接返回 `Error::Connection`），并按现有实现持有池锁直到提交。
  4. 当 `self.config.id_field.is_some()` 时，对合并后的整个 `Vec<PointRow>` 执行"同 ID 保留最后一行、保留其余行相对顺序"的去重逻辑，防止跨消息同 ID 被合并到同一条 `INSERT ... ON CONFLICT DO UPDATE` 分片触发 Postgres 基数冲突错误（SQLSTATE 21000）。
  5. 开启单个事务 `pool.begin()`，按 `rows_per_chunk = (65_000 / binds_per_row).max(1)` 切片循环执行 `build_insert(...).execute(&mut *transaction)`；任一分片失败立即 `?` 返回（sqlx `Transaction` Drop 自动回滚），全部成功后 `transaction.commit()`。提交步骤本身的错误（超时/断连）结局未知：事务可能已提交，不得声称零行可见，按 at-least-once 处理。
- **替代方案**：按每条 `msg` 在同一事务内各自发 `INSERT` 而不合并。
  - **否决理由**：多条小消息（如 10 条 × 50 行）合并后只需 1 条 `INSERT` 往返而非 10 条，减少 RTT 且实现同样简单。

### Decision 2: `qdrant` 确定性内容派生 UUID 稳定性契约（替代 `random_uuid_v4`）

- **动机**：Qdrant 要求每个 point 携带 `u64` 或 RFC 4122 UUID 字符串。现有 `random_uuid_v4()`（`qdrant.rs:436-451`）在每次 `write()` 时产生新随机值，导致任何跨重启/WAL/Kafka/中途分片失败重放都插入重复点。
- **方案**：在 `qdrant.rs`（或 `vector_util.rs`）实现纯函数 `deterministic_point_uuid(vector: &[f32], payload: &serde_json::Value) -> String`：
  1. 使用 workspace 已有 `sha2::Sha256`（零新增外部 crate；在 `crates/arkflow-plugin/Cargo.toml` 中将 `sha2 = { workspace = true, optional = true }` 加入 `ai-vector` 与 `ai-vector-rustls` 两个 feature）。
  2. 哈希输入采用明确的域分隔与规范化二进制编码，确保跨平台、跨列顺序、跨进程重启稳定：
     - 固定域前缀：`b"arkflow:qdrant:point-id:v1\0"`
     - 向量段：`(vector.len() as u64).to_le_bytes()`，随后逐元素将每个 `f32` 规范化负零（`if v == 0.0 { 0.0f32 } else { v }`）并写入 `to_le_bytes()`（非有限数已被 `vector_util::extract_vectors` 拒绝）。
     - 分隔符：`0xFFu8`
     - Payload 段：对 `payload` 做**递归按键名升序规范化**的紧凑 JSON 序列化（因 workspace 启用了 `serde_json` 的 `preserve_order`，`serde_json::Map` 默认保留插入顺序，必须显式递归按 key 排序后再写入字节流，确保两批仅列序不同但内容相同的行得到同一 ID），写入 `(bytes.len() as u64).to_le_bytes()` + `bytes`。
  3. 取 SHA-256 摘要前 16 字节，按 RFC 4122 置位 version 5（`bytes[6] = (bytes[6] & 0x0f) | 0x50`）与 variant 1（`bytes[8] = (bytes[8] & 0x3f) | 0x80`），格式化为小写连字符 UUID（`8-4-4-4-12`）。
- **稳定性与边界说明**：
  - 相同 `(vector, payload)` 在任意机器、任意重启与重放中始终生成完全相同的 UUID；
  - 若同一批或流中存在两行向量与 payload 完全一致的记录，它们会映射到同一 ID（内容寻址去重）；若业务需要把内容完全相同的两条记录存为独立点，必须显式配置 `id_field`。
  - 变更版本前缀 `v1` 锁定当前编码格式，后续若演进不得静默更改 `v1` 输出。
- **替代方案**：
  - *方案 A：构建期强制 Qdrant 必须配置 `id_field`*。否决：破坏已有未配 `id_field` 的配置与示例，违背 0.x 向后兼容原则。
  - *方案 B：哈希中包含 `collection` 名*。否决：集合名由目标配置指定，不含在行内容中反而让单测/用户更容易按行内容验证确定性，且点 ID 作用域天然在单个 collection 内部。

### Decision 3: `qdrant` / `milvus` 的 `write_batch` 合并、快败与部分批可见错误契约

- **流程（两者对称）**：
  1. 若 `msgs` 为空或全为 0 行，直接返回 `Ok(())`（零 HTTP 请求）。
  2. 先对所有非空 `msg` 完成向量/ID/payload 提取并组装所有行对象（`Vec<Value>`）。任何一条消息失败（列缺失、null/空/非有限向量、payload 序列化失败、ID null/类型非法）立即返回 `Error::Process`，**不发起任何 HTTP 请求**。ID 数值校验按输出各自既有口径：`qdrant` 与 `pgvector` 额外拒绝负数 ID；`milvus` 接受并原样发送负数整数 ID（沿用 Milvus 主键语义）。`milvus` 在合并后还需按必填 `id_field` 执行末行胜出去重（保留各保留行相对顺序）：Milvus 拒绝单个 upsert 请求中的重复主键（旧版服务器可能保留旧行），去重后的最终结果与既有逐消息 upsert 的 last-write-wins 一致，语义与 Decision 1 的 pgvector 去重相同。
  3. 将全部行合并后按 1,000 行（`QDRANT_POINTS_PER_REQUEST` / `MILVUS_ROWS_PER_REQUEST`）切片，顺序调用既有 `self.upsert(chunk).await`（保留既有 `retry_count` 有界退避重试与 4xx 快败语义）。
  4. 任一切片失败时**立即返回错误**，不再尝试后续切片（终结默认 `write_batch` 的 continue-on-error）。
  5. **部分批可见标注**：
     - 若失败发生在第 1 个切片（`chunk_idx == 0`，包括所有 `total_rows <= 1000` 的单请求批）：失败发生在请求发出之前时零数据写入远端；若传输错误发生在请求已发出之后（如服务端已接收后超时），结局未知——该请求可能已部分或全部生效（REST upsert 无跨分片回滚）。两种情况均保持既有错误文本与变体不变。
     - 若失败发生在后续切片（`chunk_idx > 0`，即 `total_rows > 1000` 的多请求批）：保留原始 `Error` 变体（`Error::Connection` 或 `Error::Process`，确保 `structured-dlq` 错误分类不变），但在错误消息中附加部分批上下文，例如：
       `partial batch written ({written} of {total} points/rows in chunks 1..={chunk_idx} of {total_chunks} already committed; safe to replay idempotently): <inner error>`。

### Decision 4: `milvus` 元数据与文档口径修正

- `crates/arkflow-plugin/src/output/milvus.rs:46` 将摘要中的 `"and an optional id column keys the row."` 修正为 `"and a required id column keys the row."`；
- `docs/docs/components/3-outputs/milvus.md` 与中文对应页同步移除过期的 "optional id column" / "auto-id" 误导描述，并与 `qdrant.md`、`pgvector.md` 一起补充 `write_batch` 合并/部分批边界、单请求跨分片可部分生效、结局未知口径与重放幂等说明。

## Risks / Trade-offs

- **Risk 1: `qdrant` 既有单测若断言"两次调用产生不同随机 UUID"会失败**
  - Mitigation: 实施阶段检查 `qdrant.rs` 现有单测；将随机性假设更新为确定性断言（同内容两次调用 ID 相同、不同内容 ID 不同、合法 RFC 4122 UUID 格式），确保没有隐藏回归。
- **Risk 2: `ai-vector` 与 `ai-vector-rustls` feature 门禁**
  - Mitigation: `sha2` 必须标为 `optional = true` 并同时加入 `ai-vector` 和 `ai-vector-rustls`，实施阶段必跑 `--no-default-features --features engine-minimal` 与 `--no-default-features --features ai-vector-rustls` 编译检查，以及 `dependency_lock_hygiene` 测试确认不引入新版本或污染 minimal 依赖树。
- **Risk 3: 极大单批在 `qdrant`/`milvus` 跨 1,000 行切片中途失败时仍存在部分批可见**
  - Mitigation: 这是 Qdrant/Milvus REST 协议客观能力边界；通过合并小消息减少跨片概率、快败避免放大写入、并在 `qdrant`（确定性 ID 或 `id_field`）与 `milvus`（强制 `id_field`）两侧保证重放幂等，再通过显式错误上下文与文档告知运维方补偿方式（重放即收敛）。
- **Risk 4: 更改组件元数据描述会影响生成快照门禁**
  - Mitigation: `tasks.md` 显式包含 `ARKFLOW_REGENERATE_DOCS=1` 再生与 `registry_consistency` / `docs_inventory_snapshot` / `pnpm docs:check` 全量校验。

## Migration Plan

- 零破坏性变更：所有既有 YAML 配置原样可用。
- Qdrant 未配置 `id_field` 的存量用户升级后：历史已写入的随机 UUID 点保持不动，新写入与后续重放自动转为内容确定性 UUID 幂等写入，不再新增重放重复点。注意过渡边界：对升级**前**以随机 UUID 写入的源行，升级后重放会在新的内容派生 UUID 下生成第二个点而非覆盖旧点；若业务要求无重复迁移，需要对历史点做一次性对账清理。
- 若需回滚：直接回退对应 PR 即可，不涉及控制面存储表结构或 WAL 格式变更。
