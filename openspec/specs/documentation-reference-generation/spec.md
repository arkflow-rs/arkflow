# Purpose

Define canonical, reproducible component and configuration reference coverage for ArkFlow documentation.
## Requirements
### Requirement: Component and configuration references SHALL have a canonical coverage contract
The documentation system SHALL define the supported component/configuration
inventory as a generated export of the engine component registry (see
`component-registry-export`) and SHALL detect entries that are implemented but
undocumented, documented but unknown, or missing required reference fields.
Each component reference page SHALL declare the component type-names it
documents in its front matter, and the documentation check SHALL validate
ownership bidirectionally against the generated inventory: an inventory name
with no declaring page is an error; a page declaring a name absent from the
inventory (or under a mismatched kind) is an error; a component page that
declares no component is an error.

#### Scenario: A new plugin is registered
- **WHEN** a supported input, buffer, processor, output, codec, or temporary
  component is added to the implementation and the inventory is regenerated
  but no page declares it
- **THEN** the documentation check reports the missing coverage with the
  component kind and type-name until a reference page declares it

#### Scenario: A stale component page remains
- **WHEN** a reference page declares a component type-name that is not
  present in the generated inventory, or declares it under the wrong kind
- **THEN** the check fails with the page, the declared name, and the expected
  inventory entry, pointing to the owning registry metadata

#### Scenario: A page stops declaring ownership
- **WHEN** a page under the components section carries no `components` front
  matter declaration
- **THEN** the documentation check fails naming the undeclared page

#### Scenario: Paired components share a page
- **WHEN** two registry components (e.g. the Arrow/JSON conversion pair) are
  documented on one page
- **THEN** the page declares both names in its front matter and the
  bidirectional check passes for both

### Requirement: Generated reference sections SHALL be reproducible
Any generated reference table or section SHALL have a deterministic source, stable formatting, and a documented command that regenerates or verifies it.

#### Scenario: A contributor regenerates references
- **WHEN** the documented generation command runs from a clean checkout
- **THEN** it produces the same output as committed content or reports a precise diff and non-zero status.

### Requirement: The generated component table SHALL join inventory and page ownership
The generated component-inventory page SHALL be reproducible from the
generated inventory JSON joined with page front-matter ownership declarations,
including a description column sourced from registry metadata. Its generation
command and markers SHALL remain documented and verified by the documentation
check.

#### Scenario: A description changes in the registry
- **WHEN** a component's registry description changes and the inventory is
  regenerated
- **THEN** the generated table is stale until regenerated, and the
  documentation check reports the precise diff when run with `--check`

### Requirement: The control-plane HTTP API reference SHALL be generated from OpenAPI

The control-plane HTTP API reference SHALL be generated from a committed OpenAPI document that covers every route under the versioned control API. The repository SHALL provide a deterministic command that regenerates the document and the reference page, and CI SHALL fail when the route set exposed by the server and the OpenAPI document diverge or when the committed generated output is stale.

#### Scenario: A new endpoint is added

- **WHEN** a pull request adds or changes a control-plane route without updating the OpenAPI document
- **THEN** the documentation/API consistency check fails naming the missing or mismatched route

#### Scenario: A maintainer regenerates the reference

- **WHEN** a maintainer runs the documented generation command
- **THEN** the OpenAPI document and the API reference page are regenerated deterministically and the documentation check passes

### Requirement: Generated API artifacts SHALL be reproducible

The OpenAPI document and any page generated from it SHALL have a stable source, stable formatting, and a documented command and CI check that verify the committed artifacts match that source.

#### Scenario: A generated artifact is stale

- **WHEN** the API reference is regenerated but the committed output differs from the source
- **THEN** CI fails with the stale artifact and the regeneration command

### Requirement: OpenAPI 操作真实 Schema 与示例

`openapi.json` 生成机制 SHALL 升级为真实 Schema 输出：全部操作（路由对账门禁实测 102 个；提案时的 68 来自被正则漏刮的旧产物，见 proposal Why）的请求体与响应体 SHALL 携带从 Rust 请求/响应类型派生的 JSON Schema，且每操作 SHALL 附至少一个请求示例与一个响应示例（示例为真实可跑样例，SHALL NOT 编造字段）——`"See the reference page"` 类占位 SHALL 清零（正则刮源码的生成路径 SHALL 废除）。长尾操作 Schema 允许以 `{type: object}` + 字段清单为下限，SHALL NOT 少于字段级描述。生成产物 SHALL 可复现（documentation-reference-generation 既有可复现口径不变），文档站 Stripe 两栏 API 参考页消费该产物时 SHALL 展示完整 Schema 与示例。

#### Scenario: 操作 Schema 齐备

- **WHEN** 解析生成的 openapi.json 遍历全部操作（实测 102 个）
- **THEN** 每操作 requestBody/response 均带 JSON Schema 且含示例，全文检索零 `See the reference page` 占位

#### Scenario: Schema 与类型一致

- **WHEN** 对某操作的 Schema 与对应 handler 类型字段比对
- **THEN** 字段名/类型/必填一致（抽查 configuration/streams/jobs/nodes 四族各一操作）

