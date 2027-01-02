# 变更提案：expand-cdc-debezium-envelopes（v0.8.0 Wave 2：Debezium Avro/Protobuf 嵌套信封与 CDC 闭环）

## Why

ArkFlow 的 CDC 能力目前只对 JSON 编码的 Debezium Envelope 闭环，Avro / Protobuf 编码的 Debezium 事件走不通：

1. **JSON 之外的 Debezium 信封没有解码路径**：`crates/arkflow-plugin/src/codec/debezium.rs:17-27,264-265` 只注册了 `debezium_json`（JSON Envelope → 列式 Arrow：`after`/`before` 扁平化 + `op`/`ts_ms`/`source_*`/`before`/`source` 元信息列，`flatten_envelope` 见 `:155-225`）。
2. **`schema_registry` codec 只做扁平映射，遇到 Debezium 信封必败**：`schema_registry`（`crates/arkflow-plugin/src/codec/schema_registry.rs:241-455`）支持 Confluent wire format 的 Avro/Protobuf 解码，但明文拒绝一切嵌套——Avro 的嵌套 record/array/map 在 `crates/arkflow-plugin/src/codec/avro_arrow.rs:151-154` 报错；Protobuf 的嵌套 message/repeated/map/oneof/optional 在 `crates/arkflow-plugin/src/component/protobuf.rs:27-30,174-178,568-572` 被拒绝。而 Debezium 的 Avro/Protobuf 信封（`before`/`after`/`source` 都是嵌套 record/message）正是以嵌套结构注册在 Schema Registry 里的——直接配置 `schema_registry` codec 解析 Debezium 主题会在第一层嵌套字段上失败。
3. **仓库示例自证断层**：`examples/howto_cdc_schema_registry.yaml:7-12` 的 NOTE 明写「the codec maps the payload's top-level fields as declared in the registered Protobuf schema — it does NOT flatten the Debezium envelope. Nested envelope structs (`source`, `before`) are not supported by the flat Arrow mapping, so register a flat schema」——现行唯一「可用」做法是让用户在 Debezium 侧注册扁平 schema，等于放弃标准 Debezium 信封。
4. **文档与路线图已登记该缺口**：`docs/docs/reference/known-limitations.md:27`「Debezium Avro/Protobuf envelopes | current (JSON only)」；`docs/docs/about/roadmap.md:61-62`「Deeper CDC envelopes. Avro/Protobuf Debezium envelopes beyond the current JSON codec.」。
5. **Protobuf 导入边界未说明**：`schema_registry` 的 Schema Registry 响应结构 `SchemaResponse` 只读 `schema`/`schemaType`（`schema_registry.rs:552-556`），不处理 Confluent `references`；`known-limitations.md:28` 只写了一行「bundle a single-file schema」。而 `protox` 自带 Google 标准文件解析器（`GoogleFileResolver`，可导入 `google/protobuf/*.proto`）——标准导入与自定义跨 schema 引用需要明确区分。

本变更把 Debezium Avro / Protobuf 嵌套信封的解析补齐，与 `debezium_json` 共享同一套信封/列契约，并给出 Protobuf imports 的明确边界；不引入新的 CDC 运行时，不改动 Kafka input / 位点语义。

## What Changes

- **`schema_registry` codec 新增可选配置 `envelope`**：取值 `none`（缺省，行为与现行完全一致）或 `debezium`。`envelope: debezium` 时把解码到的顶层记录/消息按 Debezium 信封解释，套用与 `debezium_json` 相同的扁平化与元信息列契约：
  - 业务列取自 `after`（`after` 为 null 时回退 `before`，覆盖 delete / truncate 等事件）；元信息列 `op`、`ts_ms`、`source_db`、`source_table`、`before`、`source`（`before`/`source` 为 JSON 文本列）；业务字段与元信息列同名时的 `__debezium_<name>` 冲突改投规则与 warn 日志与 `debezium_json` 一致。
  - **Avro 信封**：顶层必须是 record，且字段包含 `after`/`before` 之一与 `op`（schema 解析阶段 fail-fast 校验，错误指明 schema id 与缺失字段）；`before`/`after` 为 `[null, record]` union（或 record）；业务行标量字段沿用既有 Avro→Arrow 映射，嵌套 record/array/map 及非 `[null,T]` union 的业务字段序列化为 JSON 文本列（Utf8）。
  - **Protobuf 信封**：`message_type` 必须解析到信封消息（含 `after`/`before`/`op` 的嵌套消息字段；缺 `message_type` 或字段不符在 schema 解析阶段 fail-fast）；`before`/`after` 嵌套消息的标量/enum 字段映射为可空类型列（未设置 = null），嵌套消息/repeated/map/oneof 成员字段序列化为 JSON 文本列（Utf8，规范 proto3 JSON 映射）。
  - **零长 payload（tombstone）**：`envelope: debezium` 下跳过零长度 payload 并 warn（与 `debezium_json` 的 tombstone 语义一致）；同批其他消息正常产出。
  - **多 schema id / schema 演进**：复用 `schema_registry` 现有的按 id 分组、列式累积与 `normalize_to_union` + 按消息序回填机制；新字段补 null，类型冲突沿用既有显式失败语义。
- **共享信封契约模块**：从 `debezium.rs` 提取信封元信息列名、冲突改投、JSON 文本序列化与 `debezium_*` 常量到共享模块，供 `debezium_json`、Avro 信封、Protobuf 信封三条路径共用；新增三格式等价事件的黄金对拍测试。
- **Protobuf imports 边界**：继续支持内建 Google well-known imports（`protox` 的 `GoogleFileResolver`）；不实现 Confluent Schema Registry `references`（自定义跨 schema import）的拉取——遇到未解析 import 时返回可操作的错误（指明未解析 import 与「references 暂不支持，请使用单文件 schema」），并更新 `known-limitations.md` 对应行。
- **文档与示例**：`schema_registry` codec 组件页配置表新增 `envelope` 与 envelope 列契约说明；`docs/docs/build/recipes/2-cdc-debezium.md` 增补 Avro/Protobuf envelope 章节与失败模式；改写 `examples/howto_cdc_schema_registry.yaml` 的 NOTE；新增可离线校验示例（Avro 与 Protobuf envelope 各一）并登记 `docs/reference/example-manifest.json`；`known-limitations.md` 移除「Debezium Avro/Protobuf envelopes」限制行；`roadmap.md` 状态更新；全部含 zh-Hans 对应页。

## Capabilities

### New Capabilities

（无新能力域；扩展 `schema-registry-integration` 与 `debezium-cdc-parsing`。）

### Modified Capabilities

- `schema-registry-integration`: ADDED「`envelope` 选项与 Debezium 信封模式」——配置取值、envelope 模式的 schema 校验、`envelope: debezium` 下嵌套业务字段的 JSON 文本列规则（不适用于默认 `none` 模式的扁平拒绝规则）、tombstone、Protobuf imports/references 边界。
- `debezium-cdc-parsing`: ADDED「Avro Debezium 信封解码」「Protobuf Debezium 信封解码」「三格式信封列契约一致性」——列契约、冲突规则、JSON 文本规范映射、多 schema 演进与 `debezium_json` 对齐的黄金对拍。

## Impact

- **代码**：`crates/arkflow-plugin/src/codec/debezium.rs`（提取共享契约模块与常量，JSON 路径行为不变）；`crates/arkflow-plugin/src/codec/schema_registry.rs`（`envelope` 配置与 schema 校验、decode 分派、tombstone、Avro/Protobuf 信封→列式构建、复用分组/union/interleave 机制）；新增信封解码模块（如 `crates/arkflow-plugin/src/codec/debezium_envelope.rs`）；`crates/arkflow-plugin/src/component/protobuf.rs`（DynamicMessage 访问与 JSON 文本转换辅助，不改扁平模式行为）；`crates/arkflow-plugin/src/codec/avro_arrow.rs`（可复用标量映射/JSON 转换辅助，不改默认行为）。
- **依赖**：无新 crate；`prost-reflect` 启用已有 `serde` feature（若静态 proto-JSON 采用其实现；workspace 依赖声明调整，无新供应链引入，无 CGO）。
- **文档与示例**：`docs/docs/components/5-codecs/schema_registry.md`（+ zh-Hans）、`docs/docs/build/recipes/2-cdc-debezium.md`（+ zh-Hans）、`examples/howto_cdc_schema_registry.yaml` 注记修订、新增 `examples/cdc_debezium_avro.yaml` / `examples/cdc_debezium_protobuf.yaml` 与 manifest、`docs/docs/reference/known-limitations.md`、`docs/docs/about/roadmap.md`（+ zh-Hans）、`docs/sidebars.ts` 如新增页面。
- **零破坏**：`envelope` 缺省 `none` 时 `schema_registry` 全部既有行为与错误语义逐字节不变；`debezium_json` 语义不变（仅内部复用共享模块）；不新增 input/codec 类型；不改 Kafka input、位点/ack 与 DLQ 语义。
- **明确不做（Non-goals）**：
  - 不实现 Confluent Schema Registry `references`（自定义跨 schema import）的拉取/递归解析；不实现非 Google 自定义 import 的自动合并。
  - 不把嵌套业务字段建成 Arrow Struct/List/Map 列（本变更选择 JSON 文本列；见 design D3）。
  - 不新增元信息列（`transaction`/`ts_us`/`ts_ns` 等保持原样可从 `source`/`before` 文本获取或后续另行评估）；不改变 `debezium_json` 现有六个元信息列契约。
  - 不支持 Canal / Maxwell / Oracle GoldenGate 等其他 CDC 信封格式；不改变 `schema_registry` 的 encoder（仍输出 JSON-lines）。
  - 不改变 `envelope: none` 的 tombstone/空 payload 行为（维持现状）；不做 Debezium 之外 Avro/Protobuf 的通用嵌套映射升级。
  - 不在 Hub/控制面或 CLI 增加任何新入口；不改 `schema_registry` 的兼容性门禁、认证、多版本缓存与错误顺序语义。
