# 变更提案：expand-documentation-content（ArkFlow 文档内容充实计划）

## Why

文档站的工程底座已经成熟（Docusaurus、生成式组件参考、YAML 片段/示例门禁、中英双语、本地搜索），但「内容层」与产品能力面和读者任务不匹配。逐项证据如下：

1. **任务型内容缺口**
   - 运维路径没有故障排查：`docs/docs/operate/` 下不存在 troubleshooting 页面；而 `openspec/specs/documentation-information-architecture/spec.md` 要求运维路径必须可到达 troubleshooting。
   - Python SDK 仅单页 95 行（`docs/docs/sdk/python-sdk.md:1-95`），与 `openspec/changes/add-python-embedded-sdk/tasks.md` 已交付的 37 项 SDK 能力不匹配。
   - SQL 参考虽深（`docs/docs/sql/` 9 页 7,540 行），但没有覆盖去重、Top-N、会话化、SCD、时间连接等任务模式；回放/回溯、对比迁移、控制面 fleet 教程也缺失。
   - 示例入口只有 22 行（`docs/docs/reference/examples.md:1-22`），与 `examples/` + `docs/reference/example-manifest.json` 的门禁能力不匹配。
2. **信息架构缺口**
   - `docs/sidebars.ts` 只有 Get Started / Build / SQL / Operate / SDK / Reference / Develop / Migration / About 分组，缺少 `documentation-information-architecture` 要求的 Concepts 与 Configuration 分组；`docs/docs/concepts/*.md` 全部是 moved stub（如 `docs/docs/concepts/1-architecture.md:1-8`）。
   - 站点无 Release Notes / What's New 入口；`docs/blog/` 最后一篇停在 2025-06（`docs/blog/2025/06/14-ArkFlow+Python-Easy-Real-time-AI.md`）。
3. **参考真实性缺口**
   - `docs/docs/reference/compatibility.md:1-15` 只有兼容性政策，没有版本/组件/配置/API/CLI 矩阵与升级路径。
   - 没有错误码参考、术语表、已知限制汇总、生产就绪清单；控制面错误码只散落在 `docs/docs/operate/control-plane/users-and-credentials.md`。
   - 控制面 HTTP API 参考为手写 647 行（`docs/docs/reference/api.md`），没有 OpenAPI 生成；`openspec/PLANNING.md` 第 11.2 节第 9 项已登记该缺口。
4. **视觉缺口**
   - `docs/static/img/` 只有 4 个 logo 资产；全站 150 个维护页中仅 2 个页面含 mermaid 图；控制台页 `docs/docs/operate/control-plane/console.md:1-245` 没有任何截图。
5. **发布与版本缺口**
   - `docs/versions.json` 只有 `0.6.x / 0.5.x / 0.3.x / 0.2.x`，没有 v0.7.x 快照；没有与发版配套的 What's New、升级指南或发版博客。
6. **内容系统风险**
   - `openspec/specs/documentation-content-contract/spec.md` 要求文档所有权与新鲜度可操作，但 `docs/DOCUMENTATION.md` 没有 owner/escalation 清单；`scripts/i18n-freshness-report.mjs` 只按 git 时间报告，不校验译文与英文源的结构一致性。

## What Changes

本变更把上述缺口一次性收口为一份可执行的文档内容计划，按七个工作面组织：

- **信息架构与导流**：新增 Concepts / Configuration 导航组；用真实概念页替换 moved stub（事件时间/水位线、流连接、投递与持久化、背压与缓冲、分布式执行）；新增产品概览/Why 页；landing 页补 Python SDK、Vector/AI、Fleet 路径；新增 Release Notes 导航。
- **故障排查与生产运维**：新增 symptom-oriented 故障排查页与 FAQ；补控制面 HA/备份恢复 DR/限流配额/节点标签与 selector rollout/审批审计/pause-resume/密钥管理 runbook；新增生产就绪检查清单。
- **Python SDK 与 AI/向量**：把 SDK 单页扩为 9 页专题（安装与 wheel、Pipeline builder、执行生命周期、UDF/Arrow、状态与恢复、错误、迁移到 server、限制）；新增向量 RAG 管线与语义检索教程；新增 AI Copilot 专题页；补向量输出批量/幂等语义。
- **任务内容与示例**：新增 SQL cookbook（6 个模式）；新增回放/回溯操作指南；新增对比（vs Flink / Kafka Streams / Kafka Connect / Vector）与迁移指南；示例画廊从 example-manifest 自动生成；新增 3 个端到端 case 与 3 篇教程；新增 feature gating 构建指南。
- **参考真相**：扩写兼容矩阵与 0.2→0.7 升级路径；新增错误码、术语表、已知限制；补全 Helm values 参考；控制面 API 参考改为 OpenAPI 生成并由 CI 校验；审计并补全 server 配置参考。
- **视觉与发布**：为架构/数据流/部署拓扑/WAL/checkpoint/shuffle 增加 mermaid 图；控制台补 light/dark 截图与 alt text；生成 v0.7.x 文档快照；发布 What's New/Release Notes/升级指南与发版博客，中英同步。
- **内容系统与验收**：建立栏目 owner/escalation 与新鲜度审查；i18n 报告加入结构一致性检查；新页同 PR 交付 zh-Hans 对照；全部文档门禁（`pnpm docs:check`、片段校验、示例 manifest、链接、构建、视觉检查）全绿。

## Capabilities

### New Capabilities

- `documentation-visual-content`：维护页的图示与截图内容标准（架构/数据流/拓扑图、控制台截图、alt text、双主题渲染、资产更新与门禁）。

### Modified Capabilities

- `user-manual-coverage`：新增故障排查/FAQ、SQL cookbook、回放/回溯、对比迁移、生产就绪清单、错误码/术语表/已知限制、SDK 专题、AI/向量与 AI Copilot 任务指南、示例画廊要求。
- `documentation-information-architecture`：新增 Concepts 与 Configuration 导航组、产品概览与 Release Notes 入口、landing 的 SDK/Vector/Fleet 路径。
- `documentation-release-lifecycle`：每个版本发布必须提供文档快照、What's New/Release Notes 与升级指南（中英双语），并从导航与 CHANGELOG 可达。
- `documentation-reference-generation`：控制面 HTTP API 参考必须由 OpenAPI 生成并在 CI 校验路由/文档一致性。
- `documentation-content-contract`：维护文档必须定义栏目 owner/escalation 与新鲜度审查；操作类页面必须包含失败模式与验证步骤。
- `documentation-i18n`：新增/变更维护页必须同 PR 交付 zh-Hans 对照；翻译新鲜度报告必须包含结构一致性（标题/YAML fence/链接）而不只是提交时间。

## Impact

- **文档树**：`docs/docs/**`（新增约 40 页、扩写约 20 页）、`docs/i18n/zh-Hans/**`、`docs/sidebars.ts`、`docs/static/img/**`、`docs/versions.json`、`docs/blog/**`、`docs/scripts/**`、`docs/DOCUMENTATION.md`。
- **示例与门禁**：`examples/**` 与 `docs/reference/example-manifest.json` 新增端到端 case；文档 CI 增加 OpenAPI 一致性、图片/alt text、结构 i18n 检查。
- **工程面零改动**：不修改引擎、协议、CLI、组件注册表或配置 schema；不新增组件，因此 `component-inventory.json` 与 `config-schema.json` 不变。
- **发布面**：v0.7.0 发版清单新增文档快照、Release Notes、升级指南与截图复核项。

## Non-goals

- 不修改引擎/协议/CLI 行为，不新增产品功能；组件参考与 SQL 语法参考的既有生成机制不重写。
- 不做官网/营销首页视觉重设计（另项工作），不做视频、交互式 playground 或文档站导航框架替换。
- 不承诺为所有历史版本补中文全文：本变更强制 current 与 v0.7.x 双语；旧版本（0.5/0.3/0.2）由 P2 任务评估，默认在版本页声明英文优先。
- 不把控制面 API 的全部细节重写一遍：只要求 OpenAPI 成为唯一事实源并由 CI 对账。
