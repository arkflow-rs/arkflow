## ADDED Requirements

### Requirement: OpenAPI 操作真实 Schema 与示例

`openapi.json` 生成机制 SHALL 升级为真实 Schema 输出：全部操作（路由对账门禁实测 102 个；提案时的 68 来自被正则漏刮的旧产物，见 proposal Why）的请求体与响应体 SHALL 携带从 Rust 请求/响应类型派生的 JSON Schema，且每操作 SHALL 附至少一个请求示例与一个响应示例（示例为真实可跑样例，SHALL NOT 编造字段）——`"See the reference page"` 类占位 SHALL 清零（正则刮源码的生成路径 SHALL 废除）。长尾操作 Schema 允许以 `{type: object}` + 字段清单为下限，SHALL NOT 少于字段级描述。生成产物 SHALL 可复现（documentation-reference-generation 既有可复现口径不变），文档站 Stripe 两栏 API 参考页消费该产物时 SHALL 展示完整 Schema 与示例。

#### Scenario: 操作 Schema 齐备

- **WHEN** 解析生成的 openapi.json 遍历全部操作（实测 102 个）
- **THEN** 每操作 requestBody/response 均带 JSON Schema 且含示例，全文检索零 `See the reference page` 占位

#### Scenario: Schema 与类型一致

- **WHEN** 对某操作的 Schema 与对应 handler 类型字段比对
- **THEN** 字段名/类型/必填一致（抽查 configuration/streams/jobs/nodes 四族各一操作）
