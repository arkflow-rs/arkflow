# 设计：polish-api-openapi-schema

## Context

体检证据链：middleware（api/mod.rs:1784）只重写 `BAD_REQUEST`，422 直通 axum 默认文本形态；影响面实测 15+ 操作（hub 面 14 个 + local 面 configuration 族）；400 `invalid_query` 实际覆盖 body 反序列化错误。rollback handler（configuration.rs:469-480）把一切错误映射 422 + `error.to_string()`（内部枚举前缀 + os error 直泄）。OpenAPI 生成器（docs/scripts/generate-api-reference.mjs:93-107）靠正则刮 `api/mod.rs`，operation 仅 summary/tags/default 响应，无对账护栏（本次 63/68 探活零漏属运气）。

## Non-Goals

- 路径/版本 breaking 重命名（`/config` 族仅补短别名）
- 错误码全面重编目（仅 `invalid_query`→`invalid_request` 一处名实纠偏，其余 code 保持）
- 引入 utoipa 全量注解改造（68 操作一次性类型派生按 D3 折中实现）
- 文档站 Stripe 页 UI 改版（消费端只核对 Schema 数据齐备）

## Decisions

### D1：422 收编位置——correlation_middleware 统一拦截（方案 A，推荐）

- **A（推荐）**：middleware 在既有 `BAD_REQUEST` 分支旁增加 `UNPROCESSABLE_ENTITY` 分支：解析 axum 原始 422 文本（serde_json 路径/字段信息保留进 message）→ 包入标准 `ApiError` 信封（code=`invalid_request`、body 内 `correlation_id` 与 header 同值）→ 回写 JSON 响应。一处拦截覆盖全部 extractor 拒绝（现测 15+ 操作零遗漏面）。
- B：逐 handler 自行处理 422。15+ 处重复且必然漏。

### D2：rollback 语义——存在性前置判定（方案 A，推荐）

- **A（推荐）**：rollback handler 先按 version 查存在性（复用 versions 列表索引）：不存在 → `404 configuration_version_not_found`（message 剥离内部前缀）；存在但执行失败 → 422/500 + 净化 message。错误文案净化实现为统一 helper（`strip_error_prefix`），`problem()` 调用点全部过一遍（顺修 P2-5 的 stream_not_found 文案泄漏）。
- B：仅 rollback 单点修。P2-5 的前缀泄漏是全局问题，helper 统一净净化。

### D3：真实 Schema 的实现路径——serde 派生 + 生成器读类型注册（方案 A，推荐）

- **A（推荐）**：为 68 个操作的请求/响应类型建立编译期 Schema 注册（`schemars::JsonSchema` derive 或手写注册表，按操作一一对应），生成器改为从 Rust 侧导出的注册 JSON 读真实 Schema + 手写示例（每操作 ≥1 个请求示例 + 1 个响应示例）；正则刮源码路径废除。分两段交付可接受：先覆盖高频操作族（configuration/streams/jobs/nodes），长尾操作 Schema 可为 `{type: object}` + 字段清单——SHALL NOT 再出现 `See the reference page` 占位。
- B：全量 utoipa 注解重写 handler。侵入面大、排期重，折中路径已达成「无占位 + 真实 Schema」目标。

### D4：路由对账门禁——测试内建 diff（方案 A，推荐）

- **A（推荐）**：`arkflow-server` 增加对账测试：构建真实 axum Router → `Router::routes()` 收集 `(method, path)` 集合 → 与 openapi.json 生成产物的操作集合做双向差集断言（差集非空即 fail，报出缺失路径清单）；生成产物本身由同一测试固化（防生成器与源码漂移）。挂入既有 CI 门禁族（ci-hygiene-gates 域）。
- B：外部脚本对账。脱离 Rust 类型真源，仍可漂移。

### D5：泳道与 CR

错误信封+语义修正一条、Schema 生成器+对账门禁一条，两线并行；CR 独立复审（实现者不自审）；验收 = 体检 P1-4/P1-5/P2-4/P2-5/P2-11 逐条复测（实测脚本在 /tmp/arkflow-audit/ 可复用）+ D3 达标清单回归（68 操作探活/鉴权/动线）。

## 红线自查

1. **已达标不回退**：D3 达标清单（运行时一致/鉴权/动线/validate 结构化）全部回归门槛
2. **零 breaking**：路径不改名、状态码语义仅纠偏资源缺失一类、既有 code 保持
3. **诚实红线**：Schema 与示例必须来自真实类型与真实可跑样例，SHALL NOT 编造字段
4. **CI 门禁**：对账测试入 ci-hygiene-gates 既有门禁族
