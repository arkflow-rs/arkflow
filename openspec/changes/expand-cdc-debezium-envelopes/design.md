# 设计：expand-cdc-debezium-envelopes

## Context

- **`debezium_json`（唯一现有 Debezium 解析路径）**：`crates/arkflow-plugin/src/codec/debezium.rs`（896 行）仅处理 JSON Envelope。`flatten_envelope`（:139-204）把 `after`（或 `before`，当 `after` 为空）对象的字段提升为顶层业务列，并插入六个元信息列：`op`、`ts_ms`、`source_db`、`source_table`、`before`（JSON 文本）、`source`（JSON 文本）；同名冲突由 `insert_meta`（:114-137）把元信息改投 `__debezium_<name>` 并 warn（业务列保留原名；若 `__debezium_<name>` 也被业务占用则丢弃元信息值，业务优先）；零长 payload 跳过并 warn（:75-80）；每批一次 JSON 值域解析后经 `component::json::values_to_arrow` 列式构建（嵌套业务字段会按 JSON 推断为 Arrow Struct/List）。
- **`schema_registry` codec**：`crates/arkflow-plugin/src/codec/schema_registry.rs`（1724 行）。`decode`（:298-455）先按消息序解析 Confluent wire format（`parse_wire_format` :459），对每个 schema id 经 `resolve_cached`（:241-278）拉取并缓存 schema（`RestSchemaResolver::fetch_schema` :575 只读 `schema`/`schemaType`，`SchemaResponse` :552-556 不含 `references`）；按 id 分组列式累积（复用每 id reader / converter），多 schema id 走 `normalize_to_union` + `interleave` 按消息序回填。配置项：`registry_url`、`message_type`（Protobuf 必填）、`auth`、`subject`、`min_compatibility`（`:637-712`）。
- **扁平限制**：Avro 侧 `avro_arrow.rs:151-154` 对嵌套 record/array/map 报错、`AvroArrowAccumulator::new`（:400-425）只接受 `[null, T]` union；Protobuf 侧 `component/protobuf.rs:25-28` 明确「Not supported: nested message fields, repeated fields, map fields, oneof fields, and proto3 optional fields」，拒绝点 :174-178 / :564-570。Debezium Avro/Protobuf 信封的 `before`/`after`/`source` 恰恰全是嵌套结构，所以 `schema_registry` 目前无法解析标准 Debezium 主题（`examples/howto_cdc_schema_registry.yaml:7-12` 的 NOTE 已承认）。
- **protobuf 编译**：`component/protobuf.rs:126-144` 的 `parse_proto_source` 把单份 proto 源写入临时目录后调 `protox::compile([proto_path], [dir])`；`protox` 自带 `GoogleFileResolver`（可解析 `google/protobuf/*.proto` 标准导入），但自定义 import 无文件可找，Confluent `references` 又未被拉取。

## Goals / Non-Goals

**Goals:**

- `schema_registry` codec 支持 `envelope: debezium`：Avro 与 Protobuf 两种 Confluent wire format 的 Debezium 信封都输出与 `debezium_json` 同一套列契约（六元信息列、行来源规则、冲突改投、tombstone、JSON 文本语义）。
- 业务行标量字段保持 schema 驱动的类型化列；嵌套业务字段以 JSON 文本列落地，不因常见嵌套数据源（jsonb/数组/文档）而失败。
- 共享契约单源，加三格式等价事件黄金对拍；`envelope: none`（缺省）行为不变。
- 明确并文档化 Protobuf imports 边界（well-known 标准导入可用；registry references 不支持且报错可操作）。

**Non-Goals:**

- Confluent Schema Registry `references` 拉取与递归编译；非 Google 自定义 import 自动合并。
- 嵌套业务字段建 Arrow Struct/List/Map 列。
- 新增 `transaction`/`ts_us`/`ts_ns` 等元信息列；改 `debezium_json` 合约。
- 其他 CDC 信封（Canal/Maxwell/OGG）；encoder 变更；`envelope: none` 行为变更。

## Decisions

### D1：能力形态 —— `schema_registry` codec 的 `envelope` 选项（默认推荐）

`schema_registry` 配置新增可选 `envelope: "none" | "debezium"`（缺省 `none`，JSON schema 增加 enum 属性）。

- *推荐理由*：Debezium Avro/Protobuf 解码所需的 90% 基建都在 `schema_registry` 里——Confluent wire format 解析、registry 拉取与认证、兼容性门禁、按 id 缓存、批内多 id 分组列式累积、`normalize_to_union` + 消息序回填、tombstone 顺序语义。在该 codec 内加一个 envelope 分派即可复用全部路径，用户配置只多一个键（`type: schema_registry` + `envelope: debezium`），且与现有 `message_type`/`subject`/`min_compatibility` 直接兼容。
- *备选 A：新 codec（`debezium_avro` / `debezium_protobuf`）*——名字与 `debezium_json` 对称，但必须重复实现 registry 客户端/缓存/门禁/多版本分组，或引入「codec 组合」机制（当前 input 只挂一个 codec，无组合层）。拒绝。
- *备选 B：`envelope` 同时支持 `debezium_json` 路由（让 schema_registry 代理 JSON）*——无必要，JSON 路径已有独立 codec 与专用值域优化。拒绝。
- *权衡/确认点*：名字面上 `debezium_json`（JSON 用独立 codec）与 `schema_registry`+`envelope: debezium`（Avro/Protobuf 用选项）不完全对称；以文档与配置校验消息说明。

### D2：列契约与 `debezium_json` 对齐

| 列 | 类型 | 来源 | 冲突改投（业务列占名时） |
| --- | --- | --- | --- |
| `op` | Utf8 | 信封 `op` | `__debezium_op` |
| `ts_ms` | Int64 | 信封 `ts_ms`（Avro long / Protobuf int64；缺失/null → null） | `__debezium_ts_ms` |
| `source_db` | Utf8 | `source.db`（缺失 → null） | `__debezium_source_db` |
| `source_table` | Utf8 | `source.table`（缺失 → null） | `__debezium_source_table` |
| `before` | Utf8（JSON 文本） | 完整 `before`；null/缺失 → 文本 `"null"` | `__debezium_before` |
| `source` | Utf8（JSON 文本） | 完整 `source`；null/缺失 → 文本 `"null"` | `__debezium_source` |

- 业务行：取 `after`；`after` 为空时取 `before`；两者都空（如 truncate 或空信封）→ 仅元信息列的行，业务列为 null。
- 冲突规则与 `debezium_json` 的 `insert_meta` 完全一致（含「双重冲突时业务优先、元信息丢弃、仍 warn」）。
- 批内出现冲突时输出一条 warn 日志（每批一次，列出冲突列名），与 JSON 路径一致。
- **跨格式一致性范围**：列名集合、元信息列名与语义、行来源规则、冲突改投、tombstone 跳过、JSON 文本列的 JSON 语义内容一致；**业务列物理 Arrow 类型遵循各自 schema 驱动映射**（如 Avro `int` → Int32；JSON 路径推断为 Int64），不复刻 `debezium_json` 的 JSON 推断类型。此边界写入 spec 与文档。

### D3：业务字段映射 —— 嵌套结构序列化为 JSON 文本列（默认推荐）

对业务行（`after`/`before` 的记录/消息）逐字段映射：

- **Avro**：标量字段（含逻辑类型与 `[null, T]` union）沿用既有 Avro→Arrow 映射（`avro_arrow.rs` 的 `leaf_to_arrow` 类型表：boolean/int/long/float/double/string/enum/bytes/fixed/date/time/timestamp/decimal/uuid 等；`[null, T]` → nullable 列，缺失/null → null）。`record`/`array`/`map` 字段及非 `[null, T]` 的 union 字段 → **Utf8 JSON 文本列**（按 D4 规范映射，null → null）。
- **Protobuf**：业务消息的标量/enum/bytes 字段（含 proto2 `optional`、proto3 `optional`、未设置字段）→ 对应可空类型列（未设置 = null；enum 沿用现有映射 Int32；bytes → Binary）；嵌套 message、`repeated`、`map`、`oneof` 成员字段 → **Utf8 JSON 文本列**（规范 proto3 JSON 序列化；未设置 → null）。
- *为什么不是「嵌套即报错」*：真实 Debezium 源（Postgres jsonb/数组/复合类型、Mongo 文档）在业务行里天然带嵌套字段；报错会把大多数非平凡表挡在门外，等于只支持扁平表。
- *为什么不是 Arrow Struct/List/Map 列*：需要为 Avro/Protobuf 各自实现递归的类型化嵌套列构建，并处理跨 schema 版本的嵌套 union 归一（`normalize_to_union` 对嵌套类型的合并面显著变大）；JSON 文本列类型恒为 Utf8，schema 演进只影响内容不影响列类型，且下游可用 SQL JSON 函数（workspace 已含 `datafusion-functions-json`）查询。代价：与 `debezium_json` 的嵌套业务字段（推断为 Arrow Struct/List）表现不同——文档明确说明。
- *不提供 `nested: error` 开关*：v1 保持单一可预测默认，减少配置面；如后续有严格模式需求再评估。

### D4：JSON 文本列的规范映射（Avro / Protobuf）

`before`/`source` 列与嵌套业务字段列使用同一套规范映射，文档给出对照表：

- **Avro 值 → JSON**：record → 对象（字段名原样，缺失字段不输出或 null 按 Avro 语义）；array → 数组；map → 对象（字符串键）；union → 激活分支的值（null → null）；boolean/string → JSON 原生；int/long → JSON 数字；float/double → JSON 数字，非有限值序列化为字符串 `"NaN"`/`"Infinity"`/`"-Infinity"`；enum → 符号字符串；bytes/fixed → 标准 base64 字符串；逻辑类型：`date` → `YYYY-MM-DD`，`time-millis/micros` → ISO-8601 时间串，`timestamp-millis/micros` → ISO-8601 UTC 时间串（如 `2027-01-02T03:04:05.123Z`），`decimal` → 精确十进制字符串，`uuid` → 字符串。
- **Protobuf 值 → JSON**：规范 proto3 JSON（经 `prost-reflect` 的 serde 序列化，启用其 `serde` feature）：字段名遵循 proto JSON 规范、未设置字段省略、enum 名称字符串、int64/uint64/fixed64 等 64 位整数按 proto3 JSON 规则序列化为字符串、bytes → base64 字符串、well-known 类型（Timestamp/Duration 等）按 proto3 JSON 规范字符串化；业务行顶层列仍保持类型化映射（见 D3），仅 JSON 文本列使用该映射。
- `before`/`source` 为 null 或缺失时输出文本 `"null"`（与 `debezium_json` 一致）；`source_db`/`source_table` 直接从 `source` 嵌套记录/消息的 `db`/`table` 字段取值（标量→ Utf8；非字符串标量按文本化；缺失/null → null）。
- 反序列化后的文本值不得再被当作模板/引用重解析（纯数据列）。

### D5：Envelope schema 校验与解码错误语义

- 在 schema 解析/缓存时（`resolve_cached` 路径）做 **schema 级校验**（fail-fast，错误含 schema id）：
  - Avro：顶层必须是 `Record`；字段至少含 `after` 或 `before` 之一（其类型须为 record 或 `[null, record]` union），且含 `op` 字段。不满足 → 明确错误「schema id N is not a Debezium envelope schema（缺少字段 …）」。
  - Protobuf：`message_type` 必须存在且解析到含 `after`/`before` 之一与 `op` 字段的 message（`before`/`after` 若存在须为 message 类型）。不符 → 同上错误；`message_type` 缺失维持既有错误并追加提示「envelope 模式需指向 Debezium 信封消息」。
  - 仅做结构校验，不校验每个可选字段；单条消息中 `op`/`ts_ms`/`source`/`before`/`after` 缺失或为 null 时按 JSON 路径的字段缺失容错（null 填充、`before`/`source` 文本 `"null"`），不报错。
- 解码错误：wire format/ payload 解析失败沿用 `schema_registry` 既有错误类别与消息前缀（`Error::Process`，含 schema id 上下文），整批失败、不产出半成品；顺序语义保持（首错先报）。
- tombstone：`envelope: debezium` 下，零长度 payload（`Bytes::is_empty()`）在 wire format 解析前跳过并 warn（同 `debezium_json`）；不计入产出行的 `row_order` 与组行数校验；同批其他消息正常。
- 多 schema id / schema 演进：沿用既有流程——按 id 分组、列式累积、`normalize_to_union`、按消息序 `interleave`；信封元信息列类型固定，新业务字段在缺版行补 null；同名列类型冲突沿用既有的显式失败（`normalize_to_union` 报错，不静默错位）。
- *备选*：在 decode 阶段逐消息做信封字段检查——会把结构性 schema 问题延迟到每批首条消息才报且难以给出 schema 级指引；拒绝。

### D6：共享契约单源与三格式黄金对拍

- 把信封列名常量（`op`/`ts_ms`/`source_db`/`source_table`/`before`/`source`）、`__debezium_` 前缀、冲突改投函数与「业务行优先、元信息改投、双冲突业务优先」规则从 `debezium.rs` 抽到共享模块（如 `codec/debezium_contract.rs`）；`debezium_json` 改为引用共享模块（语义不变，现有测试全保留）。
- Avro/Protobuf 信封解码器产出与 `debezium_json` 同构的「行（业务字段 + 元信息列） + 每列 Arrow 类型」，复用同一冲突函数与序列化辅助。
- 黄金对拍测试：构造同一逻辑 Debezium 事件（c/u/d/r/tombstone、同名列冲突、嵌套业务字段、缺字段/空 source）分别编码为 JSON、Avro（Confluent wire format）、Protobuf（Confluent wire format + message index）三种载荷，断言：列名集合一致、六元信息列值一致、`before`/`source` 文本的 JSON 语义相等、业务标量值按值相等、嵌套业务列 JSON 语义相等、冲突改投一致、tombstone 一致。业务列物理类型按 D2 允许不同。

### D7：Protobuf imports 与 Schema Registry `references` 边界

- **支持**：单文件 proto 源内的全部定义；对 `google/protobuf/*.proto` 等标准导入，依赖 `protox` 内置 `GoogleFileResolver`（`parse_proto_source` 既有行为），设计文档与任务中补充测试断言标准导入可编译。
- **不支持（本变更边界）**：Confluent Schema Registry `references` 数组指向的其他 subject/version schema（自定义 `import "common.proto";` 的注册形态）不被拉取/合并。`SchemaResponse` 增加可选 `references` 字段探测：若响应声明了非空 references，在解析 proto 前返回明确错误「schema id N declares registry references ([…]); registry references are not supported by the schema_registry codec — bundle a single-file schema」；若 proto 文本含无法解析的 import，在既有 parse 错误消息后附加同一提示。
- *备选*：实现 references 递归拉取（按 name 落临时目录再编译）——需要处理 subject 版本拉取、循环引用、缓存键扩展（references 参与 id 之外的内容哈希）；Debezium 官方 Protobuf/Avro converter 生成单文件 schema，不是本变更的必需路径；留作后续。
- `known-limitations.md:28` 的措辞更新为「registry references (custom cross-schema imports) not resolved; well-known google imports supported; bundle a single-file schema」。

### D8：错误与兼容性保护

- `envelope` 缺省 `none`：`schema_registry` 全部既有测试（Avro/Protobuf 扁平映射、嵌套拒绝、批内 reader 复用、兼容门禁、认证、多版本分组）必须逐项保持通过；新增配置校验：`envelope` 仅接受 `none|debezium`，其他值构建期 `Error::Config`。
- `debezium_json` 的既有 spec 需求（含单趟解析、tombstone、冲突、非对象 envelope 语义）全部保持不变；共享模块提取后差分/黄金测试回归。
- 文档同步：`schema_registry` codec 页与 `debezium` 配方页（EN + zh-Hans）；`examples/howto_cdc_schema_registry.yaml` 的 NOTE 改写为「默认扁平模式不扁平化 Debezium 信封；使用 `envelope: debezium`」；新增 Avro/Protobuf 信封示例 YAML 并登记 `docs/reference/example-manifest.json`；`known-limitations.md` 删除「Debezium Avro/Protobuf envelopes」行；`roadmap.md` 更新状态。

## Risks / Trade-offs

- **嵌套业务字段的表示差异**：Avro/Protobuf 信封把嵌套业务字段落为 JSON 文本，而 `debezium_json` 对嵌套 JSON 推断为 Struct/List；迁移 JSON→Avro 的用户会看到列类型变化。文档明确并给 SQL JSON 查询示例；schema 驱动映射的稳定性作为补偿。
- **规范 JSON 映射的细节差异**：Avro 时间戳为 ISO-8601 UTC 串、Protobuf int64 为 JSON 字符串（proto3 JSON 规定），与 `debezium_json` 的原样 JSON 数字/字符串不同；属各格式规范的自然结果，文档对照表说明。
- **Envelope schema 校验的严格性**：若上游使用非标准字段名（非 `before`/`after`/`op`）会 fail-fast；Debezium 标准 converter 固定这些名字，非标准形态需用 `envelope: none` + 扁平 schema 或后续扩展。
- **`prost-reflect` serde feature**：启用后引入 protobuf JSON 序列化代码（同一 crate 内，无新供应链）；需验证 `codecs-protobuf` 关闭时的构建（envelope 模式只在该 feature 族可用，与现有 Protobuf 解码一致）。
- **大信封/大嵌套字段的 JSON 文本放大**：嵌套字段序列化为文本会增大列体积；与「嵌套即报错」相比换取可用性，文档提示下游按需投影。
- **Protobuf 2/3 optional 语义**：envelope 模式把业务行标量统一按「未设置 = null」映射（区别于扁平模式对 optional 的拒绝）；需用 proto2/proto3 optional 夹具测试，并在文档说明该差异仅存在于 envelope 模式。
