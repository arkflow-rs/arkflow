## Phase 1: 依赖与共享辅助准备

- [x] 1.1 在 `crates/arkflow-plugin/Cargo.toml` 中引入 `sha2 = { workspace = true, optional = true }`，并将 `"dep:sha2"` 同时加入 `ai-vector` 与 `ai-vector-rustls` feature（不加入 `engine-minimal`），验证 `cargo check -p arkflow-plugin --no-default-features --features engine-minimal` 与 `--features ai-vector-rustls` 均通过。
- [x] 1.2 在 `crates/arkflow-plugin/src/vector_util.rs`（或 `qdrant.rs` 内部辅助）实现规范化 JSON 排序与确定性 UUID v5 派生函数 `deterministic_point_uuid(vector: &[f32], payload: &serde_json::Value) -> String`（域前缀 `arkflow:qdrant:point-id:v1\0`、`-0.0` 归零、递归排序 JSON key、RFC 4122 v5/variant 置位），补充单测覆盖：同内容跨调用一致、不同列序 payload 结果一致、不同向量或 payload 结果不同、`-0.0` 与 `+0.0` 结果一致、输出匹配 RFC 4122 v5 格式。

## Phase 2: `pgvector` 单事务 `write_batch` 实现与验证

- [x] 2.1 在 `crates/arkflow-plugin/src/output/pgvector.rs` 中覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`，将 `write()` 委托到 `write_batch(std::slice::from_ref(&msg))`：空批/全零行直通、全部非空消息先完成提取与校验（先于任何数据库交互，校验失败零 SQL、零事务；连接检查随后进行）、配置 `id_field` 时跨消息统一执行末行胜出去重、在单个 Postgres 事务内按 65,000 绑定上限分片执行并统一提交（提交步骤本身的错误按未知结局处理，见 spec）。
- [x] 2.2 为 `pgvector` 补充离线与真库测试：多消息 `write_batch` 预校验快败（第 2 条消息含 null 向量时返回 `Error::Process` 且不执行任何 SQL）、跨消息重复 `id_field` 去重保留末行、多消息合并进单个事务的 `#[ignore]` 真库故障注入测试（验证中途分片/约束失败时事务整体回滚、前序消息零行可见，且同批带 `id_field` 重放两次结果幂等）。

## Phase 3: `qdrant` 合并快败 `write_batch` 与确定性 ID 实现与验证

- [x] 3.1 在 `crates/arkflow-plugin/src/output/qdrant.rs` 中用 `deterministic_point_uuid` 替换 `random_uuid_v4()`，覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` 委托到 `write_batch`）：先对全部非空消息预校验与组装 points，再合并按 1,000 点分片顺序发送；首个失败分片立即中止（非 continue-on-error）；第 `k > 0` 个分片失败时保持原 `Error` 变体并在错误消息中附带部分批已提交点数与幂等重放提示。
- [x] 3.2 更新 `qdrant.rs` 中 `init()` 的 `id_field` 元数据描述（说明省略时按行内容生成确定性 UUID），并补充 mock HTTP 故障注入测试：
  - 多条小消息（总行数 `<= 1000`）经 `write_batch` 合并为单次 PUT 请求；
  - 第 2 条消息含校验错误（如 null 向量 / 缺失列）时零 HTTP 请求发出；
  - 多分片批（> 1000 点）在第 2 个分片失败时立即停止（不发第 3 个分片），且错误消息含部分批进度说明并保持正确 `Error` 变体；
  - 配置 `id_field` 与省略 `id_field` 两种模式下，同一 `write_batch` 重放两次发出完全一致的点 ID，结果幂等。

## Phase 4: `milvus` 合并快败 `write_batch` 实现与验证

- [x] 4.1 在 `crates/arkflow-plugin/src/output/milvus.rs` 中覆写 `Output::write_batch(&self, msgs: &[MessageBatchRef])`（`write()` 委托到 `write_batch`）：先对全部非空消息预校验与组装行对象，合并后按必填 `id_field` 执行末行胜出去重（Milvus 拒绝单请求内重复主键），再按 1,000 行分片顺序发送；首个失败分片立即中止；第 `k > 0` 个分片失败时保持原 `Error` 变体并在错误消息中附带部分批已提交行数与幂等重放提示；同步修正 `init()` 第 46 行摘要中过期的 `"an optional id column"` 为 `"a required id column"`。
- [x] 4.2 为 `milvus` 补充 mock HTTP 故障注入测试：多条小消息（总行数 `<= 1000`、主键互不重复）合并为单次 upsert 请求、第 2 条消息校验错误时零 HTTP 请求发出、跨消息重复主键去重保留末行（合并后的单请求不携带重复主键）、超过 1,000 行在第 2 个分片返回 HTTP 500 或 HTTP 200 非零 `code` 时立即停止不发第 3 个分片并返回带部分批进度的错误、同一 `write_batch` 重放两次携带相同主键且幂等。

## Phase 5: 文档、快照与全量门禁验收

- [x] 5.1 更新英文组件文档 `docs/docs/components/3-outputs/{qdrant,milvus,pgvector}.md`：写明 `write_batch` 合并/部分批边界（含单请求跨分片可部分生效与提交期/传输期未知结局口径）、失败重放幂等契约、Qdrant 省略 `id_field` 的确定性内容派生 UUID 语义及同内容去重注意事项，并修正 `qdrant.md`（"the console" 笔误）与 `milvus.md`（移除过期 optional/auto-id 描述）。
- [x] 5.2 同步更新中文组件文档 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/components/3-outputs/{qdrant,milvus,pgvector}.md`，与英文版保持语义逐项对齐。
- [x] 5.3 运行 `ARKFLOW_REGENERATE_DOCS=1` 重新生成 inventory / schema 快照，并跑通全部门禁：`cargo test -p arkflow-plugin --lib output::qdrant output::milvus output::pgvector vector_util`、`cargo test -p arkflow-plugin --test registry_consistency --test connector_error_contract`、`cargo test -p arkflow --test dependency_lock_hygiene`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo fmt --check`、以及 `pnpm docs:check`。
