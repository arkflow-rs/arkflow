## ADDED Requirements

### Requirement: Avro Debezium 信封解码

`schema_registry` codec 配置 `envelope: debezium` 且 registry 返回 Avro schema（Confluent wire format）时，codec SHALL 把每条消息解码为 Debezium 信封并输出与 `debezium_json` 同一套列契约的列式 `MessageBatch`：

- 业务列取自 `after` 记录；当 `after` 为空时取自 `before`；两者皆空时产出仅含元信息列的行。业务行顶层标量字段（含逻辑类型与 `[null, T]` union）SHALL 按既有 Avro→Arrow 映射输出类型化可空列，缺失/null → null；
- 业务行中的嵌套 record/array/map 字段与非 `[null, T]` union 字段 SHALL 序列化为 Utf8 JSON 文本列（null → null），映射遵循设计文档的规范 Avro→JSON 映射（bytes/fixed → base64，enum → 符号名，decimal → 十进制字符串，timestamp → ISO-8601 UTC 字符串，非有限浮点 → `"NaN"`/`"Infinity"`/`"-Infinity"` 字符串，record → 对象，array → 数组，map → 对象）；
- 元信息列 SHALL 为 `op`（Utf8）、`ts_ms`（Int64）、`source_db`（Utf8，取 `source.db`）、`source_table`（Utf8，取 `source.table`）、`before`（Utf8，完整 `before` 的 JSON 文本；null/缺失为文本 `"null"`）、`source`（Utf8，完整 `source` 的 JSON 文本；null/缺失为文本 `"null"`）；
- 业务字段与上述元信息列同名时 SHALL 采用与 `debezium_json` 一致的改投规则：业务字段保留原名，元信息改投 `__debezium_<name>` 并 warn；若 `__debezium_<name>` 也被业务字段占用则业务优先、元信息值丢弃且仍 warn；
- 单条消息中 `op`/`ts_ms`/`source`/`before`/`after` 缺失或为 null SHALL 按字段缺失容错为 null / `"null"`，不报错；schema 级不满足信封形态在 schema 解析阶段报错（见 `schema-registry-integration`）。

#### Scenario: Avro create 事件

- **WHEN** 一条 Confluent wire format 的 Debezium Avro 信封 `op="c"`，`after` 含 `id`（long）与 `name`（string）
- **THEN** 输出行业务列 `id`、`name` 取 `after` 值，`op` 列为 `"c"`，`before` 文本列为 `"null"`，`source_db`/`source_table` 取自 `source`

#### Scenario: Avro delete 事件回退 before

- **WHEN** 一条 `op="d"` 的空信封 `after` 为空、`before` 含被删行字段
- **THEN** 顶层业务列取自 `before`，`before` JSON 文本列保留变更前值，`op` 为 `"d"`

#### Scenario: Avro 嵌套业务字段落 JSON 文本

- **WHEN** `after` 含 `tags`（array）与 `meta`（record）字段
- **THEN** 对应列为 Utf8 且值为合法 JSON（数组/对象文本），不因嵌套报错；标量字段仍为类型化列

#### Scenario: Avro 同名列冲突改投

- **WHEN** `after` 含名为 `op` 的业务字段（string `"custom"`），信封 `op` 为 `"u"`
- **THEN** 输出 `op` 列为业务值 `"custom"`，`__debezium_op` 列为 `"u"`，并记录 warn

### Requirement: Protobuf Debezium 信封解码

`schema_registry` codec 配置 `envelope: debezium` 且 registry 返回 Protobuf schema（Confluent wire format）时，codec SHALL 以配置的 `message_type` 定位 Debezium 信封消息并解码每条消息，输出与 `debezium_json` 同一套列契约的列式 `MessageBatch`：

- 业务列取自 `after` 消息；`after` 未设置时取自 `before`；两者皆未设置时产出仅含元信息列的行。业务消息的标量/enum/bytes 字段（含 proto2 optional、proto3 optional 与未设置字段）SHALL 映射为可空类型列，未设置 = null（enum → Int32、bytes → Binary，沿用既有类型映射）；
- 业务消息的嵌套 message、`repeated`、`map` 与 `oneof` 成员字段 SHALL 序列化为 Utf8 JSON 文本列（未设置 → null），遵循规范 proto3 JSON 映射（字段名按 proto JSON 规范、64 位整数为字符串、bytes 为 base64、enum 为名称字符串、well-known 类型按规范字符串化）；
- 元信息列 SHALL 与 Avro 路径完全一致（`op`/`ts_ms`/`source_db`/`source_table`/`before`/`source` 列名、类型与冲突改投规则）；`ts_ms` 缺失/null → null；`before`/`source` 缺失/null → 文本 `"null"`；
- proto 消息中未出现的可选信封字段 SHALL 按字段缺失容错处理，不报错。

#### Scenario: Protobuf update 事件

- **WHEN** 一条 Confluent wire format 的 Debezium Protobuf 信封 `op="u"`，`before`/`after` 均设置了 `id` 与 `amount` 字段
- **THEN** 业务列取自 `after`，`op` 为 `"u"`，`before` 文本列为 `before` 消息的 proto3 JSON

#### Scenario: Protobuf 嵌套/重复字段落 JSON 文本

- **WHEN** `after` 含 `repeated string tags` 与嵌套 message 字段
- **THEN** 对应列为 Utf8 且值为合法 JSON（数组/对象文本），不因嵌套/repeated/map/oneof 报错

#### Scenario: Protobuf 未设置 optional 字段为 null

- **WHEN** 业务消息中带有 proto2/proto3 `optional` 标量字段且该条消息未设置该字段
- **THEN** 输出该列对应行为 null，不报错

#### Scenario: Protobuf 零长 tombstone 跳过

- **WHEN** 一批含 1 条零长度 payload 与 2 条合法 Protobuf 信封
- **THEN** 输出 2 行，零长消息被跳过并记录 warn，整批不报错

### Requirement: 三格式信封列契约一致性

同一逻辑 Debezium 事件分别以 JSON（`debezium_json`）、Avro（`schema_registry` + `envelope: debezium`）、Protobuf（同左）编码时，三种路径 SHALL 在以下契约上保持一致：列名集合（业务列名 + 六个元信息列及冲突改投后的 `__debezium_<name>`）、行来源规则（after 优先、空则 before）、元信息列语义与值（`op`/`ts_ms`/`source_db`/`source_table` 及 `before`/`source` JSON 文本的 JSON 语义）、同名列冲突规则与 warn、tombstone 跳过、多 schema id 批内按消息序回填。业务列物理 Arrow 类型 SHALL 由各格式的 schema 驱动映射决定（不要求与 JSON 路径的推断类型逐字节相同）。

#### Scenario: 三格式等价事件对拍

- **WHEN** 同一 `op="u"` 事件（含同名列冲突与嵌套业务字段）分别编码为 JSON、Avro、Protobuf 并各自解码
- **THEN** 三条路径输出列名集合一致、`op`/`ts_ms`/`source_db`/`source_table` 值一致、`before`/`source` 文本的 JSON 语义相等、业务标量值按值相等、冲突改投列一致

#### Scenario: 三格式 tombstone 一致

- **WHEN** 三种编码的批次各混入一条零长度 payload
- **THEN** 三条路径都跳过该消息并产出其余合法行，不失败

#### Scenario: 多 schema id 回填一致

- **WHEN** 一批消息以乱序混合 schema id 1 与 id 2（additive 演进）
- **THEN** 三条路径均按消息序回填行，新增字段在旧 schema 行上为 null
