## ADDED Requirements

### Requirement: axum 路由与 openapi.json 对账门禁

CI SHALL 包含自动化路由对账门禁：Rust 侧测试从真实 axum Router 收集实际路由集合（method × path），与 `openapi.json` 生成产物的操作集合做**双向差集断言**——任一侧存在另一侧缺失的 path×method SHALL 测试失败并报出缺失清单。该门禁 SHALL 杜绝「新增/改动路由未登记进 API 文档即静默漂移」（体检实测当前 63/68 无漏属生成器机制无护栏）。对账测试 SHALL 同时固化生成产物（生成器改动导致产物漂移亦被捕获）。

#### Scenario: 漏登记路由被门禁拦截

- **WHEN** 新增一个 axum handler 路由但未登记进 openapi 生成
- **THEN** 对账测试失败并报出该 path×method 缺失，CI 红；补登记后转绿
