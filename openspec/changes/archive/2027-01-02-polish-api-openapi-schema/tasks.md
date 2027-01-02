# Tasks：polish-api-openapi-schema

## Phase 0：前置核对

- [x] 0.1 基于最新 main 开工，核对体检 file:line 定位偏移（api/mod.rs:1784、configuration.rs:469-480、generate-api-reference.mjs:93-107）与 /tmp/arkflow-audit/ 探活脚本复用性

## Phase 1：错误信封与语义修正（P1-4 / P1-5 / P2-4 / P2-5 / P2-11）

- [x] 1.1 correlation_middleware 增加 422 分支：包 ApiError 信封（code=invalid_request、body 内 correlation_id 与 header 同值）
- [x] 1.2 400 `invalid_query` → `invalid_request` 纠偏（全调用点）
- [x] 1.3 rollback 存在性前置：404 `configuration_version_not_found`；错误文案净化 helper（strip 内部前缀）接入 problem() 全调用点
- [x] 1.4 `/config/diff` 短别名补齐
- [x] 1.5 测试：422 三态信封断言（hub 面 14 操作抽样 + local configuration 族）、rollback 404/422 分流、diff 别名、文案零前缀泄漏

## Phase 2：真实 OpenAPI Schema 与对账门禁

- [x] 2.1 请求/响应类型 Schema 注册（schemars derive 或注册表）+ Rust 侧导出 JSON
- [x] 2.2 生成器改造：从注册 JSON 读真实 Schema + 手写示例（每操作 ≥1 请求 + 1 响应示例）；废除正则刮源码；`See the reference page` 占位清零断言
- [x] 2.3 对账测试：axum Router 实际路由 ↔ openapi.json 操作集合双向差集断言，挂入 CI 门禁族
- [x] 2.4 文档站两栏 API 页消费核对（Schema 数据齐备、示例渲染）
- [x] 2.5 回归：全部操作运行时探活（对账实测 102 个；提案时 68 项遗留操作全部保留，见 reconciliation 测试 legacy_68_operations_survive）、鉴权默认拒绝、动线全通、validate 结构化输出
- [x] 2.6 `openspec validate --strict` + 全量测试 + clippy/fmt 门禁
