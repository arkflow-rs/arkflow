## ADDED Requirements

### Requirement: `envelope` 选项与 Debezium 信封模式

`schema_registry` codec SHALL 接受可选配置 `envelope`（取值 `none` | `debezium`，缺省 `none`）；其他取值 SHALL 在构建期返回配置错误。`envelope: none` 时 SHALL 保持既有扁平解码与嵌套拒绝行为逐项不变（Avro 嵌套 record/array/map 报错、Protobuf 嵌套 message/repeated/map/oneof/proto3 optional 拒绝）。`envelope: debezium` 时为 Debezium 信封模式：

- 该模式把 Avro record 的 `before`/`after`/`source` 与 Protobuf message 的对应嵌套字段视为信封结构而非业务字段；扁平模式对嵌套的拒绝规则 SHALL NOT 适用于业务行记录/消息内部的字段（按 `debezium-cdc-parsing` 的规则映射为类型化标量列或 JSON 文本列）；
- schema 解析阶段（按 schema id 解析并缓存时）SHALL 做信封形态校验并 fail-fast（错误含 schema id）：Avro 顶层须为 record 且至少含 `after` 或 `before` 字段（类型为 record 或 `[null, record]` union）与 `op` 字段；Protobuf 的 `message_type` 须存在且解析到含 `after`/`before` 与 `op` 字段的 message（`before`/`after` 若存在须为 message 类型）；不满足时返回指明 schema id 与缺失/不符字段的可操作错误；
- 零长度 payload（tombstone）SHALL 在 wire format 解析前跳过并记录 warn，不计入产出行的消息序回填；同批其他消息正常解码；
- 多 schema id、批内按消息序回填、`normalize_to_union` 的显式失败语义、兼容性门禁、认证与按 id 缓存 SHALL 与既有扁平模式一致。

#### Scenario: 缺省 none 模式行为不变

- **WHEN** 未配置 `envelope` 且 registry 返回含嵌套 record 的 Avro schema
- **THEN** 解码仍返回既有的「Unsupported nested Avro type」错误，既有扁平模式全部测试保持通过

#### Scenario: 非法 envelope 值构建期拒绝

- **WHEN** 配置 `envelope: avro`
- **THEN** codec 构建返回配置错误并列出支持的取值

#### Scenario: 非 Debezium schema fail-fast

- **WHEN** 配置 `envelope: debezium` 而 registry 返回的 Avro record 不含 `op`（或 Protobuf message 不含 `after`/`before`）
- **THEN** 首次解码返回错误，消息含 schema id 与缺失字段，不产出伪列

#### Scenario: Protobuf 信封缺 message_type

- **WHEN** 配置 `envelope: debezium` 且 registry 返回 Protobuf schema 但配置缺 `message_type`
- **THEN** 返回既有缺少 `message_type` 的错误并提示 envelope 模式需指向 Debezium 信封消息

#### Scenario: 标准 Google import 可编译

- **WHEN** Debezium 信封的 proto 源包含 `import "google/protobuf/timestamp.proto";` 并使用 well-known 类型
- **THEN** schema 解析成功，嵌套时间字段按 proto3 JSON 规则序列化为 JSON 文本列

### Requirement: Schema Registry references 与 Protobuf imports 边界

`schema_registry` codec SHALL NOT 拉取 Confluent Schema Registry `references`（自定义跨 schema import 指向的其他 subject/version schema）。当 `GET /schemas/ids/{id}` 响应声明了非空 `references` 时，codec SHALL 在解析前返回可操作错误，消息指明 schema id、references 数量/名称与「registry references are not supported — bundle a single-file schema」提示；当 proto 源因无法解析的 import 编译失败时，错误消息 SHALL 保留既有解析错误并附加同一提示。单文件 proto 源内的定义与内建 Google well-known imports（`google/protobuf/*.proto`）SHALL 保持可用。该边界 SHALL 在编解码文档与 `known-limitations` 中说明。

#### Scenario: 声明 references 的 schema 被明确拒绝

- **WHEN** registry 返回的 schema 响应含 `references: [{name: "common.proto", subject: "common-value", version: 1}]`
- **THEN** 解码返回可操作错误（含 schema id 与不支持 references 的说明），不尝试静默编译

#### Scenario: 自定义 import 的解析错误带提示

- **WHEN** proto 源含 `import "common.proto";` 且该文件不在请求内（无 references）
- **THEN** 解析失败的错误消息包含既有 protox 解析错误与「bundle a single-file schema」提示

#### Scenario: 无 references 的单文件 schema 正常

- **WHEN** registry 响应无 `references` 且 proto 源单文件自包含
- **THEN** schema 解析成功，解码行为不受影响
