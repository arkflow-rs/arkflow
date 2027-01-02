# Tasks：expand-cdc-debezium-envelopes

## Phase 0：前置核对

- [ ] 0.1 基于最新 origin/main 开工；核对 `schema_registry.rs`（`resolve_cached`/`decode`/`parse_wire_format`/`SchemaResponse`）、`debezium.rs`（`flatten_envelope`/`insert_meta`）、`avro_arrow.rs`、`component/protobuf.rs` 的行号与现状；确认 `protox` 的 well-known import 行为与 `prost-reflect` serde feature 可用性
- [ ] 0.2 记录 `envelope: none` 与 `debezium_json` 的既有测试基线（全部须保持通过）

## Phase 1：共享信封契约模块（不改变 JSON 路径行为）

- [ ] 1.1 新建共享契约模块（`crates/arkflow-plugin/src/codec/debezium_contract.rs` 或等价）：六个元信息列名常量、`__debezium_` 前缀、冲突改投/追加规则（业务优先、双冲突丢弃元信息、warn 记录）、`before`/`source` JSON 文本与 `"null"` 语义、行来源规则（after→before 回退）的类型无关辅助
- [ ] 1.2 `debezium.rs` 改为引用共享契约（纯抽取，零语义变化）；既有 `debezium-cdc-parsing` 测试全量保持通过（含单趟解析、tombstone、冲突、非对象 envelope、差分等价测试）
- [ ] 1.3 共享模块单测：冲突矩阵（无冲突/单冲突/双冲突）、空信封/缺失字段、tombstone 跳过

## Phase 2：`schema_registry` 的 `envelope` 选项与 schema 校验

- [ ] 2.1 `schema_registry.rs` 配置新增 `envelope: Option<EnvelopeMode>`（`none|debezium`，缺省 `none`；非法值构建期 `Error::Config`）；metadata schema（组件注册 JSON）新增 `envelope` enum 属性与描述；`envelope: none` 行为逐项不变
- [ ] 2.2 Envelope schema 级校验（`resolve_cached` 路径，错误含 schema id）：Avro 顶层须为 record 且含 `after`/`before` 之一（record 或 `[null, record]`）与 `op`；Protobuf `message_type` 须解析到含 `after`/`before` 与 `op` 的 message（`before`/`after` 若存在须为 message 类型）；不满足返回可操作错误
- [ ] 2.3 `envelope: debezium` 的 tombstone 处理：零长度 payload 在 wire format 解析前跳过并 warn，不计入 `row_order`/组行数校验；同批其余消息正常（`envelope: none` 行为不变）
- [ ] 2.4 测试：配置校验矩阵、schema 校验失败消息（含 schema id/缺失字段）、tombstone 混批不拖垮、`envelope: none` 回归

## Phase 3：Avro Debezium 信封解码

- [ ] 3.1 `envelope: debezium` + Avro schema 的 decode 分派：读取完整 Avro envelope 值（复用按 id 的 `AvroValueReader`），提取 `op`/`ts_ms`/`source`/`before`/`after`
- [ ] 3.2 业务行构建：`after`（空则 `before`）记录字段 → 标量/逻辑类型按既有 Avro→Arrow 映射（`[null,T]` nullable）；嵌套 record/array/map 与非 `[null,T]` union → JSON 文本列（D4 规范映射）；缺字段/null → null
- [ ] 3.3 元信息列注入：共享契约冲突规则；`before`/`source` JSON 文本列（含 null → `"null"`）；`source_db`/`source_table` 取 `source.db`/`source.table`；批级 warn 汇总
- [ ] 3.4 多 schema id / 演进：复用按 id 分组列式累积 + `normalize_to_union` + `interleave`；测试同批多 schema id（新增字段补 null）、类型冲突显式失败
- [ ] 3.5 单测：c/u/d/r、truncate（before/after 均空）、缺失 source、`[null,T]` union、嵌套业务字段 JSON 文本、enum/bytes/decimal/timestamp 映射、冲突改投、乱序多 id 回填

## Phase 4：Protobuf Debezium 信封解码与 imports 边界

- [ ] 4.1 `envelope: debezium` + Protobuf schema 的 decode 分派：`prost-reflect` 动态解码 envelope `DynamicMessage`（`strip_protobuf_message_indexes` 既有步骤保持），提取 `op`/`ts_ms`/`source`/`before`/`after` 嵌套消息
- [ ] 4.2 业务行构建：标量/enum/bytes（含 proto2/proto3 optional，未设置 → null）→ 可空类型列（沿用既有类型映射：enum Int32、bytes Binary 等）；嵌套 message/repeated/map/oneof 成员 → JSON 文本列（规范 proto3 JSON，启用 `prost-reflect` serde feature 或自实现等价映射；64 位整数按 proto3 JSON 字符串规则，设计文档确认实现路径）
- [ ] 4.3 元信息列注入：与 Avro/JSON 同一共享契约；`source_db`/`source_table` 提取；`before`/`source` JSON 文本（proto3 JSON 语义）
- [ ] 4.4 imports 边界：`SchemaResponse` 增加可选 `references` 字段，非空时在解析前返回可操作错误；proto 解析失败且错误涉及 import 时附加「registry references 不支持，请使用单文件 schema」提示；测试 well-known `google/protobuf/*.proto` import 可编译
- [ ] 4.5 单测：c/u/d/r/truncate、嵌套业务字段、repeated/map/oneof/optional 夹具、多 schema id 演进、冲突改投、tombstone、references 拒绝与标准 import 放行

## Phase 5：三格式黄金对拍、文档与示例（EN + zh-Hans）

- [ ] 5.1 黄金对拍：同一逻辑事件（c/u/d/r/tombstone/冲突/嵌套/缺字段）分别以 JSON、Avro（Confluent wire format）、Protobuf（Confluent wire format + message index）编码，断言列名集合、六元信息列值、`before`/`source` JSON 语义、业务值与冲突规则一致（物理类型按设计 D2 允许差异）
- [ ] 5.2 `docs/docs/components/5-codecs/schema_registry.md`（+ zh-Hans）：`envelope` 配置项、envelope 列契约表、JSON 文本规范映射对照表、messages 要求、tombstone、imports/references 边界
- [ ] 5.3 `docs/docs/build/recipes/2-cdc-debezium.md`（+ zh-Hans）：新增 Avro 与 Protobuf envelope 两节（配置示例、失败模式表更新）；改写 `examples/howto_cdc_schema_registry.yaml` 顶部 NOTE
- [ ] 5.4 新增 `examples/cdc_debezium_avro.yaml` 与 `examples/cdc_debezium_protobuf.yaml`（可离线校验）并登记 `docs/reference/example-manifest.json`；运行 `cargo test --locked -p arkflow --test examples_validate`
- [ ] 5.5 `docs/docs/reference/known-limitations.md`（+ zh-Hans）：删除「Debezium Avro/Protobuf envelopes」行；更新「Protobuf schema references (imports)」行措辞；`docs/docs/about/roadmap.md`（+ zh-Hans）状态更新；运行 `pnpm docs:check`

## Phase 6：门禁与交付

- [ ] 6.1 `cargo build --locked && cargo test --locked --workspace`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo fmt --check`；feature-matrix（`codecs-protobuf` 关闭时不受影响，`envelope: debezium` 对 Protobuf 报既有 feature 提示）
- [ ] 6.2 `openspec validate --all --strict` 通过；生成物（component inventory / config-schema）与文档门禁一致
- [ ] 6.3 PR 到 main（feat(codec): Debezium Avro/Protobuf envelopes），报告与提案差异点
- [ ] 6.4 实现完成后按惯例归档 openspec 变更
