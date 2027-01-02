# 变更提案：polish-api-openapi-schema（Control Plane API 错误信封规范化 + 真实 OpenAPI Schema 与路由对账门禁）

## Why

四维体检在 API 面摸出两类系统性缺陷：**错误形态三类不同构**——合法 JSON 缺字段走 axum 原始 `422 text/plain`（无 code、无 body 内 correlation_id），坏 JSON 走自定义 400 JSON（code 还叫 `invalid_query` 名不副实），业务错误走 problem() JSON（P1-4）；**资源缺失语义分裂**——rollback 不存在的版本返回 `422` + 内部 IO 错误文案直接外泄（`Configuration error: IO error: No such file or directory`），而同族 streams 端点返回规范的 404 `stream_not_found`（P1-5）。更根本的：`openapi.json` 是正则刮源码产生的**路由桩**——68 个操作全部 `"See the reference page"` 占位、零请求/响应 Schema，且无任何机制拦截「新增路由漏刮即静默消失」（本次实测 63/68 无漏是运气不是护栏）。实现期的路由对账实测证实了这一失效模式：正则无法匹配 rustfmt 多行尾逗号格式的 `.route()` 注册，**16 个注册（34 个操作）被静默丢弃**——真实操作全集是 102 个（88 路径），提案行文中的 68 只是旧产物的下界；体检探活的 68/68「零漏」只验证了 openapi→runtime 单方向。本提案一次性规范化错误信封、把 OpenAPI 升级为真实 Schema 与示例、并建立 Rust 侧路由对账 CI 门禁。

## What Changes

- **control-plane-api（2 ADDED）**：
  - 「错误信封完整性与 422 收编」——correlation_middleware 对 axum 422 extractor 拒绝统一包入标准 `ApiError` JSON 信封（含 `code` 与 body 内 `correlation_id`，与既有 problem() 形态同构）；400 的 `invalid_query` 纠偏为 `invalid_request`（覆盖 body 反序列化错误，名实相符）；422 的 correlation_id SHALL 同时入 header 与 body（修体检 P1-4 + P2-11）
  - 「资源缺失语义与错误文案净化」——`POST /api/v1/configuration/rollback/{version}` 先判版本存在性：不存在返回 `404 configuration_version_not_found`，仅真正执行失败走 422/500；全部 API 错误 message SHALL 剥离内部错误链前缀（`Configuration error: ` / `IO error: ` 等）再输出（修体检 P1-5 + P2-5）；补齐 `/config/diff` 短别名对齐 `/configuration/diff`（P2-4）
- **documentation-reference-generation（1 ADDED）**：「OpenAPI 操作真实 Schema 与示例」——`openapi.json` 生成机制升级：全部 68 个操作输出**真实请求体/响应体 JSON Schema 与示例**（从 handler 请求/响应类型派生，取代正则刮路由产生的 `"See the reference page"` 占位），让文档站 Stripe 两栏 API 参考页名副其实
- **ci-hygiene-gates（1 ADDED）**：「axum 路由与 openapi.json 对账门禁」——Rust 侧测试自动化对账 axum Router 实际路由集合 ↔ `openapi.json` 操作集合（path×method 双向差集为零），新增/改动路由漏登记 SHALL CI 红
- **specs**：control-plane-api（2 ADDED）/ documentation-reference-generation / ci-hygiene-gates 三域 delta

## Impact

- **改动面**：`crates/arkflow-server/src/api/mod.rs`（middleware 422 收编 + 别名）、`configuration.rs`（rollback 语义）、`docs/scripts/generate-api-reference.mjs` 或替换为类型派生生成器、`crates/arkflow-server`（对账测试）、文档站 API 页消费端核对
- **已达标清单不回退**（体检 D3 达标面）：63 paths/68 operations 运行时一致、鉴权默认拒绝、动线全通、validate API 结构化输出、correlation_id 全链路——全部列为回归门槛
- **明确不做**：API 版本/路径重命名（仅别名补齐与语义纠偏，零 breaking）；422→400 的状态码改写（保持 axum extractor 422 语义，仅信封收编）；全 API 错误码重编目（仅纠偏 `invalid_query`→`invalid_request` 一处名实不符）
