## Why

三个向量输出组件（`qdrant`、`milvus`、`pgvector`）均未覆写 `Output::write_batch`，继承了 `crates/arkflow-core/src/output/mod.rs:49-60` 的默认逐条循环 + 失败继续（continue-on-error）语义，导致在批处理/窗口聚合与 at-least-once 重放场景下存在两类数据完整性缺口（`PRODUCT-ITERATION-2026-11-22.md` 登记项 `PA-P1-05`）：

1. **跨消息无批量原子性且错误不快败**：
   - `pgvector`（`crates/arkflow-plugin/src/output/pgvector.rs:125-225`）：单条 `write()` 已把 65,000-bind 切片包进单个 Postgres 事务（`pgvector.rs:198-216`），但未覆写 `write_batch`。当一个 ack 范围交付多条 `MessageBatchRef` 时，每条消息各自独立提交事务，且中间某条校验或 SQL 失败时前面消息已提交、后面消息仍被继续执行（continue-on-error）。在省略 `id_field` 时，重放还会重复插入已提交的前缀消息。
   - `qdrant`（`crates/arkflow-plugin/src/output/qdrant.rs:109-160`）与 `milvus`（`crates/arkflow-plugin/src/output/milvus.rs:117-161`）：同样未覆写 `write_batch`。每条 `MessageBatchRef` 独立校验、独立发 HTTP 请求，后一条消息的校验失败（如 null 向量、缺失列）无法阻止前一条消息落库；某条消息请求失败后默认实现还会继续尝试后续消息；多条小消息无法合并进单次 1,000 行上限的 REST upsert 请求，人为放大了部分批可见窗口。
2. **Qdrant 省略 `id_field` 时重放必然产生重复点**：
   - `crates/arkflow-plugin/src/output/qdrant.rs:127-139, 436-451` 在未配置 `id_field` 时每次写入都调用 `random_uuid_v4()` 生成随机点 ID。在 WAL 重放、Kafka 重投或多分片中途失败后的重放中，同一批数据会反复写入新 UUID 点，直接污染 RAG / 语义检索的 top-k 结果。
3. **元数据与文档口径漂移**：
   - `crates/arkflow-plugin/src/output/milvus.rs:46` 与 `docs/docs/components/3-outputs/milvus.md:8,49-50` 仍将 `id_field` 描述为"optional / auto-id"，与 `milvus.rs:474-479` 构建期强制必填的真实契约不符；`docs/docs/components/3-outputs/qdrant.md:18` 存在文案笔误（"the console generates"）。

## What Changes

- **`pgvector` 单事务 `write_batch`（真正全有或全无）**：
  - 覆写 `PgVectorOutput::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` 委托到 `write_batch(std::slice::from_ref(&msg))`）。
  - 在 `pool.begin()` 之前对全部非空 `msgs` 完成向量/ID/payload 提取与校验（任一消息校验失败即返回 `Error::Process`，零数据库交互、零行可见）。
  - 配置 `id_field` 时，跨 `msgs` 做统一的同批末行胜出（last-row-wins）去重，消除合并分片触发 Postgres `ON CONFLICT DO UPDATE` 基数冲突的可能。
  - 将全部行按 65,000 绑定上限分片，在**单个 Postgres 事务**内顺序执行后统一提交；任一分片失败自动回滚整批，确保零部分批可见。
- **`qdrant` 合并快败 `write_batch` + 确定性内容派生 UUID**：
  - 覆写 `QdrantOutput::write_batch`（`write()` 委托到 `write_batch`）：先对全部 `msgs` 完成提取与校验（任一校验失败零 HTTP 请求），再将所有行合并为连续点列表，按 `QDRANT_POINTS_PER_REQUEST`（1,000）切片顺序发送，**首个切片失败立即中止**（取消 continue-on-error）。
  - 总点数 `<= 1,000` 时合并为单次 `PUT /collections/{collection}/points?wait=true` 请求（单请求在 Qdrant 跨分片时仍可能部分生效，重放收敛依赖确定性 ID 与幂等 upsert）；超过 1,000 时若第 `k > 0` 个切片失败，返回显式标明部分批可见进度与重放安全性的错误，诚实声明 Qdrant REST API 无跨请求事务的降级语义。
  - 当 `id_field` 省略时，以**确定性内容派生 UUID（RFC 4122 v5 形态，基于 workspace 已有 `sha2` 哈希规范化向量与递归键序规范化 payload JSON）**替代 `random_uuid_v4()`，使同批重放在不破坏既有配置的前提下天然幂等、不再产生重复点。
- **`milvus` 合并快败 `write_batch`**：
  - 覆写 `MilvusOutput::write_batch`（`write()` 委托到 `write_batch`）：先对全部 `msgs` 完成提取与校验（零请求快败），再合并所有行、按必填 `id_field` 执行末行胜出去重（Milvus 拒绝单个 upsert 请求中的重复主键），按 `MILVUS_ROWS_PER_REQUEST`（1,000）切片顺序发送，**首个切片失败立即中止**。
  - 总行数 `<= 1,000` 时合并为单次 upsert 请求；超过 1,000 且中途切片失败时返回显式标明部分批可见进度与依赖 `id_field` 幂等重放的错误。
- **元数据、依赖与双语文档对齐**：
  - `crates/arkflow-plugin/Cargo.toml` 复用 workspace 既有 `sha2`（`optional = true`），挂入 `ai-vector` 与 `ai-vector-rustls` 两个 feature（零新增外部 crate，不污染 `engine-minimal`）。
  - 更新 `qdrant` 元数据 `id_field` 描述与 `milvus` 组件摘要描述；同步更新中英文组件文档与生成产物（inventory / config-schema）。

## Capabilities

### New Capabilities

（无新增 capability；全部在既有三份向量输出规格内增量演进。）

### Modified Capabilities

- `ai-vector-ingestion`: 扩展 `qdrant` output 的 `write_batch` 合并与快败语义、多切片部分批降级错误契约，并将省略 `id_field` 时的点 ID 语义从随机 UUID 升级为可复现的确定性内容派生 UUID。
- `pgvector-output`: 新增 `pgvector` output 的 `write_batch` 全消息预校验、跨消息同 ID 末行去重与单事务全有或全无提交语义，明确无 `id_field` 时跨重放去重的诚实边界。
- `milvus-output`: 新增 `milvus` output 的 `write_batch` 全消息预校验、跨消息合并切片与快败语义，明确超 1,000 行多请求失败时的部分批可见降级语义并修正过期的"可选 id"表述。

## Impact

- **受影响代码**：
  - `crates/arkflow-plugin/Cargo.toml`（`sha2` 可选依赖接入 `ai-vector` / `ai-vector-rustls`）
  - `crates/arkflow-plugin/src/vector_util.rs`（可选放置确定性点 ID 派生与规范化 JSON 哈希辅助函数）
  - `crates/arkflow-plugin/src/output/pgvector.rs`
  - `crates/arkflow-plugin/src/output/qdrant.rs`
  - `crates/arkflow-plugin/src/output/milvus.rs`
- **不变量保持**：`Output::write_batch` 核心 trait 不改；三个输出组件的 `Error` 变体分类（`Process` / `Connection` / `Disconnection`）保持不变，确保与 `structured-dlq` 及 `connector-error-contract` 零冲突；无新增 YAML 配置字段，向后 100% 兼容既有配置。
- **受影响文档与门禁**：
  - `docs/docs/components/3-outputs/{qdrant,milvus,pgvector}.md`
  - `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/components/3-outputs/{qdrant,milvus,pgvector}.md`
  - `ARKFLOW_REGENERATE_DOCS=1` 同步更新 inventory 快照与元数据一致性门禁。

## Non-goals

- **不为 Qdrant / Milvus 伪造跨 HTTP 请求分布式事务或客户端补偿回滚（delete-on-failure）**：两者的 REST API 均不提供多请求事务；失败后尝试自动删除前面切片反而可能在网络抖动或并发覆盖场景误删已有旧版本点，因此多切片场景坚持"显式部分批可见错误 + 幂等 upsert 重放"的诚实契约。
- **不在构建期强制 Qdrant 或 pgvector 配置 `id_field`**：避免对现有省略 `id_field` 的配置造成破坏性变更（Qdrant 通过确定性内容派生 ID 消除重放重复；pgvector 保持表结构用户自管并诚实文档化无 `id_field` 的重放边界）。
- **不新增向量组件或扩展配置面**：遵循 `PRODUCT-ITERATION-2026-11-22.md` 明确不做清单，本变更不新增配置开关、不扩展其他向量数据库后端、不修改 `embedding`/`llm`/`*_search` 处理器。
- **不改变既有 `structured-dlq` 路由分类**：本变更保持既有 `Error` 变体语义，不做跨批次行级拆包重试。
