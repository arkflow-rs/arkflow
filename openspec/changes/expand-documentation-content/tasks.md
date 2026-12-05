# Tasks: expand-documentation-content（ArkFlow 文档内容充实计划）

> 执行顺序按 Phase 1→7；每项完成后跑对应验证命令。所有新增/变更页必须同 PR 提供 `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/` 对照。YAML 片段必须带 `validate=` 标记。

## Phase 1: 信息架构与产品入口

- [ ] 1.1 `docs/sidebars.ts` 增加 Concepts 分组（事件时间/水位线、流连接、投递与持久化、背压与缓冲、分布式执行）与 Configuration 分组；保留 `docs/docs/concepts/*` moved stub 作为 redirect，不删除旧路由；`pnpm docs:check` 通过。
- [ ] 1.2 新建 `docs/docs/concepts/event-time-and-watermarks.md`：定义、watermark 推进、idle partition、late/invalid 事件、与 `build/jobs` 和 `build/distributed-jobs` 的互链；含 1 张 mermaid 图。
- [ ] 1.3 新建 `docs/docs/concepts/stream-joins.md`：keyed interval join、inner/left/right/full、`ttl_ms`、`max_per_key`、事件时间窗口界、重放恢复；互链 `distributed-jobs#stream-stream-join`。
- [ ] 1.4 新建 `docs/docs/concepts/delivery-and-durability.md`：at-least-once / exactly-once、WAL、ack、checkpoint 的关系与选择指南；互链 `delivery-semantics`、`exactly-once`、`wal`。
- [ ] 1.5 新建 `docs/docs/concepts/backpressure-and-buffering.md`：1024 消息通道阈值、buffer 类型、窗口触发、背压表现与诊断；互链 `build/backpressure` 与 buffers 组件页。
- [ ] 1.6 新建 `docs/docs/concepts/distributed-execution.md`：split placement、shuffle、网络边重连与 fail-closed、故障/恢复；互链 `distributed-jobs`。
- [ ] 1.7 新建 `docs/docs/about/product-overview.md`（What/Why、适用场景、架构一图、与 Flink/Kafka 一句话定位），并更新 `docs/docs/index.md` 的「Pick your path」增加 Python SDK、Vector/AI、Fleet operator 三条路径。
- [ ] 1.8 新增 Release Notes 顶级导航与 `docs/docs/releases/index.md`（链接 `CHANGELOG.md` 与各版本 What's New）；更新 `docs/sidebars.ts`。
- [ ] 1.9 Phase 1 全部门禁：`cd docs && pnpm docs:check` 与 `pnpm build`；检查 redirect 旧路由可达。

## Phase 2: 故障排查与生产运维

- [ ] 2.1 新建 `docs/docs/operate/troubleshooting.md` 启动/配置/WAL 部分：配置解析失败、端口/权限、WAL 本地与 S3（凭证/超时/段缺失）、checkpoint 恢复失败；每节含症状/日志特征、诊断命令、修复、相关页。
- [ ] 2.2 续写 `troubleshooting.md` 连接器/控制面/SDK 部分：Kafka SASL、MQTT TLS、SQL sslmode、控制面连接与证书、令牌、Python SDK 导入/运行时错误。
- [ ] 2.3 新建 `docs/docs/operate/faq.md`（或 troubleshooting 内 FAQ 区）：安装、版本、性能、控制面四类高频问题；从 landing 与 Operate 首页互链。
- [ ] 2.4 新建 `docs/docs/operate/control-plane/ha-and-failover.md`：选主、standby 门控、故障切换、验证与回滚。
- [ ] 2.5 新建 `docs/docs/operate/control-plane/backup-restore-dr.md`：`arkflow-server backup/restore`、快照校验、跨后端恢复、DR 演练。
- [ ] 2.6 新建 `docs/docs/operate/control-plane/rate-limits-and-quotas.md`：`ARKFLOW_RATE_LIMIT_*`、job resource requests/headroom、429 与指标排查。
- [ ] 2.7 新建 `docs/docs/operate/control-plane/node-labels-and-targeting.md`：标签管理、selector rollout、审批与回滚。
- [ ] 2.8 新建 `docs/docs/operate/control-plane/secrets-and-approvals.md`：`${env:}`/`${file:}`/`${secret:}`、审批工作流、审计与最小权限。
- [ ] 2.9 新建 `docs/docs/operate/production-readiness.md`：部署/安全/可观测/备份恢复/容量/升级六组 checklist，逐项链接到操作页。
- [ ] 2.10 从 `operate/recovery.md`、`operate/observability.md`、`reference/api.md`、`operate/control-plane/console.md` 互链 troubleshooting；`pnpm docs:check` 通过。

## Phase 3: Python SDK 与 AI/向量

- [ ] 3.1 将 `docs/docs/sdk/python-sdk.md` 拆为 `docs/docs/sdk/python/`：`overview`、`install-and-wheels`、`pipeline-builder`、`execution-lifecycle`、`udf-and-arrow`、`state-and-recovery`、`errors`、`graduation-to-server`、`limitations`；旧路由 redirect。
- [ ] 3.2 每页补实验性 `:::warning`、可运行示例与相关 API 链接；示例登记 example-manifest；`pnpm docs:check` 通过。
- [ ] 3.3 新建 `docs/docs/build/recipes/13-vector-rag-pipeline.md`（embedding → qdrant/milvus/pgvector）与 `14-semantic-search.md`（vector_search/pgvector_search），登记 `examples/` 与 manifest。
- [ ] 3.4 新建 `docs/docs/operate/control-plane/ai-copilot.md`：能力边界、proposal-only 安全模型、`ai` 配置、限额、审计与示例。
- [ ] 3.5 在 qdrant/milvus/pgvector 组件页补 `write_batch` 批量原子性/幂等语义；若 `add-vector-output-batch-atomicity` 未合入，标注版本边界与“以下版本起生效”。
- [ ] 3.6 Phase 3 新页全部补 zh-Hans 对照；`pnpm docs:check` 与 `pnpm build` 通过。

## Phase 4: 任务内容与示例

- [ ] 4.1 新建 `docs/docs/sql/cookbook/dedup.md`、`top-n-per-key.md`、`sessionization.md`、`slowly-changing-dimensions.md`、`temporal-join.md`、`late-data.md`；每篇含完整 SQL、输入/输出、manifest 示例。
- [ ] 4.2 新建 `docs/docs/operate/replay-and-backfill.md`：按 offset/时间回放、savepoint 回滚、下游幂等、验证与成本；区分自动 WAL 重放。
- [ ] 4.3 新建 `docs/docs/about/comparison.md`（vs Flink / Kafka Streams / Kafka Connect / Vector）与 `docs/docs/migration/from-kafka-connect.md`、`from-flink-sql.md`；更新 landing 的「Migrating from Kafka Connect / Flink」链接到真实指南。
- [ ] 4.4 生成 `docs/docs/reference/examples.md` 示例画廊：从 `docs/reference/example-manifest.json` 自动生成描述/前置/命令/预期输出；新增 3 个端到端 case（向量 RAG、CDC→warehouse、fleet rollout）并登记。
- [ ] 4.5 新建三篇 tutorial：`docs/docs/get-started/python-sdk.md`、`control-plane-fleet.md`、`distributed-job.md`；每篇可复现并链接相关参考。
- [ ] 4.6 新建 `docs/docs/build/feature-gating.md`：feature 组合、瘦身构建、平台矩阵、与 `release.yml` 对应。
- [ ] 4.7 Phase 4 新页补 zh-Hans；示例 manifest 校验通过。

## Phase 5: 参考真相

- [ ] 5.1 扩写 `docs/docs/reference/compatibility.md`：版本支持矩阵、组件/配置/API/CLI 引入与弃用、0.2→0.6→0.7 升级路径；更新 `migration/routes.md`。
- [ ] 5.2 新建 `docs/docs/reference/error-codes.md`：引擎 `Error` 分类、API problem body、控制面错误码、SDK 错误族；每条含含义/处理/相关页。
- [ ] 5.3 新建 `docs/docs/reference/glossary.md` 与 `docs/docs/reference/known-limitations.md`（从组件页汇总 “not supported”，标注版本与替代方案）。
- [ ] 5.4 扩写 `docs/docs/operate/helm.md`：全量 values 参考表（key/type/default/说明）覆盖 mode/agent/control-plane/config/secrets。
- [ ] 5.5 OpenAPI：新增控制面 OpenAPI 导出与 `docs/scripts/generate-api-reference.mjs`，生成/校验 `docs/docs/reference/api.md`；CI 增加路由集合与 OpenAPI 一致性检查。
- [ ] 5.6 审计 `reference/configuration.md` 与 `reference/cli.md`：补 server config 文件字段、环境变量、优先级、secret 引用，确保与二进制用法一致。
- [ ] 5.7 Phase 5 新页补 zh-Hans；全部参考页跑 `pnpm docs:check`。

## Phase 6: 视觉与发布

- [ ] 6.1 为 `about/product-overview`、`build/architecture`、`concepts/event-time-and-watermarks`、`concepts/delivery-and-durability`、`concepts/distributed-execution`、`operate/control-plane/overview` 增加 mermaid 图（产品总览、DAG、WAL/checkpoint、shuffle/placement、控制面拓扑）。
- [ ] 6.2 控制台截图：light/dark 各一套（工作台、RBAC、分页、事件、审批、AI Copilot），存入 `docs/static/img/console/`，加 alt text 并嵌入 `console.md`。
- [ ] 6.3 在 `docs/DOCUMENTATION.md` 增加截图命名/更新规则；文档检查校验图片存在与 alt text 非空。
- [ ] 6.4 生成 v0.7.x 文档快照（`pnpm docusaurus docs:version 0.7.x`），校验全页面/链接/示例与版本下拉。
- [ ] 6.5 新建 `docs/docs/releases/0.7.0.md`（What's New、破坏性变更、升级步骤）与发版博客；中英同步，导航与 CHANGELOG 互链。
- [ ] 6.6 旧版本中文决策：为仍支持的旧版本补中文快照，或在版本页声明英文优先并记录决策。

## Phase 7: 内容系统与验收

- [ ] 7.1 `docs/DOCUMENTATION.md` 增加栏目 owner/escalation 表（Build/SQL/Operate/Reference/SDK/Concepts/Release）与新鲜度审查节奏；更新贡献清单。
- [ ] 7.2 扩展 `docs/scripts/i18n-freshness-report.mjs`：增加标题数、YAML fence、链接、front matter 的结构一致性检查；新页无 zh 对照时 `docs:check` 失败。
- [ ] 7.3 全量门禁：`cd docs && pnpm docs:check && pnpm build`；Rust 片段校验（`cargo test -p arkflow --test docs_snippets_validate`，若存在）；示例 manifest 校验；内部链接检查全绿。
- [ ] 7.4 视觉/无障碍验收：所有图有 alt text、明暗主题可读、截图无溢出；控制台截图与当前 UI 一致。
- [ ] 7.5 `openspec validate expand-documentation-content --strict` 通过；完成后归档该 change（`openspec archive` 或项目既有流程）。
