# Design: expand-documentation-content

## 1. 背景与目标

ArkFlow 文档站已具备高质量底座：Docusaurus 版本化、生成式组件参考、YAML 片段和示例 manifest 门禁、zh-Hans 双语、本地搜索。问题不在基础设施，而在**内容密度、任务覆盖和可发现性**。本设计定义补内容的组织方式、页面标准、视觉标准、发布流程和验收门禁，供工程按 tasks.md 执行。

目标：

1. 新用户从安装到生产可用有一条完整、可复现的路径。
2. 运维者能从症状出发找到诊断与修复步骤，而不是通读参考。
3. 每个已交付的产品能力（八协议之外的 arkflow 能力：SDK、AI/向量、控制面、分布式）都有任务型文档。
4. 文档与代码/版本保持单一事实源，不再出现手写 API 漂移。
5. 视觉内容（图/截图）达到可对外交付的密度。

## 2. 设计原则

- **任务优先**：每页先回答「我要完成什么」，再给背景；参考页只做查阅，不承担教程职责。
- **单一事实源**：组件/配置/API/示例分别由注册表、JSON Schema、OpenAPI、example-manifest 生成或对账；手写页只写「人话」与任务步骤。
- **可验证**：每个命令/配置片段有预期输出或可执行校验；每篇操作页有「验证」和「回滚/失败处理」。
- **双语同 PR**：新增/变更维护页必须同一 PR 提供 zh-Hans 对照，禁止先英文后补中文。
- **图示优先于长文**：架构、数据流、状态机、部署拓扑用 mermaid；控制台用截图；图必须有 alt text 与双主题验证。

## 3. D1 信息架构

新增两个一级导航组，与现有 Build/Operate/Reference 并列：

- **Concepts**：
  - `concepts/event-time-and-watermarks`：事件时间、水位线、idle partition、late/invalid 事件策略；链接 `build/jobs`、`build/distributed-jobs#event-time-semantics`。
  - `concepts/stream-joins`：keyed interval join、`join_type`、`ttl_ms`、`max_per_key`、重放恢复；链接 `build/distributed-jobs#stream-stream-join`。
  - `concepts/delivery-and-durability`：at-least-once / exactly-once、WAL、ack、checkpoint 的关系；链接 `build/delivery-semantics`、`build/exactly-once`、`build/wal`。
  - `concepts/backpressure-and-buffering`：1024 消息通道阈值、buffer 类型、窗口触发、背压表现；链接 `build/backpressure` 与 components buffers。
  - `concepts/distributed-execution`：split placement、shuffle、网络边、故障与重连语义；链接 `build/distributed-jobs`。
  - 现有 `docs/docs/concepts/*` moved stub 保留为 redirect，不删除旧路由。
- **Configuration**：
  - 以 `reference/configuration` 为主入口，补 `build/feature-gating`、`reference/secret-references`（或并入 configuration 的锚点）、`operate/control-plane/deploy` 的配置章节索引。

新增 **About → Product overview / Why ArkFlow** 页；landing「Pick your path」增加 Python SDK、Vector/AI、Fleet operator 三条路径。新增 **Release Notes** 顶级导航，指向 `releases/index` 与各版本 What's New。

## 4. D2 内容模型与页面模板

每类页面强制结构：

| 类型 | 必含结构 |
|---|---|
| Tutorial | 前置条件 → 步骤（可复制命令/完整配置）→ 每步预期结果 → 下一步 → 相关概念/参考 |
| How-to | 场景 → 前置 → 完整命令/配置 → 预期结果 → 失败模式 → 回滚 → 相关页 |
| Concept | 一句话定义 → 为什么重要 → 关键参数/语义 → 图示 → 常见误解 → 深入链接 |
| Reference | 字段/参数表（类型、默认、必填、说明）→ 示例 → 版本边界 → 相关页 |
| Operations runbook | 适用场景 → 前置与影响面 → 分步操作 → 验证 → 回滚/降级 → 告警与观测 |
| Troubleshooting | 症状/日志特征 → 可能原因 → 诊断命令 → 修复步骤 → 预防 → 相关页 |

所有 YAML 块按 `docs/DOCUMENTATION.md` 的 `validate=` 词表标注；不可校验的外部配置用 `validate=foreign reason="..."`，禁止静默跳过。

## 5. D3 缺口内容设计

### 5.1 故障排查与 FAQ
单页 `operate/troubleshooting.md`，按「症状」组织，至少覆盖：启动/配置解析失败、WAL 本地与 S3（权限/超时/段缺失）、checkpoint 恢复失败、背压/延迟升高、连接器认证/TLS（Kafka SASL、MQTT TLS、SQL sslmode）、控制面连不上/证书/令牌、Python SDK 导入/运行时。每节给出日志特征、诊断命令、修复、相关页；FAQ 收安装、版本、性能、控制面四类高频问题。

### 5.2 控制面 runbook 集
在 `operate/control-plane/` 下补齐：HA 选主与故障切换、备份/恢复/DR、限流与配额、节点标签与 selector rollout、审批与审计、pause/resume、密钥与 `${secret:}` 管理。已有内容（deploy/users/reconciliation/operations）作为事实源，新页只做任务重组与交叉链接，避免复制。

### 5.3 Python SDK 专题
拆为 `sdk/python/` 九页：overview、install-and-wheels、pipeline-builder、execution-lifecycle、udf-and-arrow、state-and-recovery、errors、graduation-to-server、limitations。每页带实验性 `:::warning`、可运行示例、与 `arkflow-py` 实际 API 对齐；保留旧 `sdk/python-sdk` 路由 redirect。

### 5.4 AI/向量与 Copilot
- `build/recipes/13-vector-rag-pipeline`：embedding → qdrant/milvus/pgvector 的完整 YAML 与预期结果。
- `build/recipes/14-semantic-search`：vector_search / pgvector_search 检索模式与阈值。
- 组件页补 `write_batch` 批量原子性/幂等语义（与 `add-vector-output-batch-atomicity` 提案一致；未合入前标注版本边界）。
- `operate/control-plane/ai-copilot`：能力边界、proposal-only 安全模型、`ai` 配置（api_base/model/限额）、审计、示例。

### 5.5 SQL cookbook 与回放/回溯
- `sql/cookbook/` 六篇：dedup、top-N per key、sessionization、SCD、temporal join、late data；每篇完整 SQL、输入、输出、manifest 示例。
- `operate/replay-and-backfill`：按 offset/时间回放、savepoint 回滚、下游幂等、验证与成本；明确与自动 WAL replay 的边界。

### 5.6 对比与迁移
- `about/comparison`：vs Flink、Kafka Streams、Kafka Connect、Vector；只讲事实边界，不做营销拉踩。
- `migration/from-kafka-connect`：connector→ArkFlow 组件映射、配置转换、验收。
- `migration/from-flink-sql`：SQL 差异、状态/窗口/水位线语义差异。

### 5.7 参考真相
- 兼容矩阵：引擎版本 × 组件/配置键/API/CLI 的引入与弃用；0.2→0.6→0.7 升级步骤。
- 错误码页：引擎 `Error` 分类、API problem body、控制面错误码、SDK 错误族；每条含含义/处理/相关页。
- 术语表与已知限制：已知限制从组件页「not supported」汇总，并标注版本与替代方案。
- Helm values 参考：key/type/default/说明，覆盖 mode/agent/control-plane/config/secrets。
- OpenAPI：控制面导出 `openapi.json`，脚本生成 `reference/api`；CI 校验路由集合与 OpenAPI 一致。

### 5.8 发布内容
每个 minor/major 发布：文档版本快照 + `releases/<version>` What's New（破坏性变更、升级步骤、弃用）+ 博客发版文章；中英同步；导航与 CHANGELOG 互相链接。

## 6. D4 视觉内容标准

- 架构/数据流/状态机/拓扑用 mermaid，统一方向（LR 或 TD）、节点命名与图例；至少覆盖：产品总览、stream/job/DAG、WAL/checkpoint、shuffle/placement、控制面拓扑。
- 控制台截图：`docs/static/img/console/<page>-<theme>.png`，light/dark 各一套；必须含 alt text；截图需与当前 UI 版本一致，UI 变更时同 PR 重拍。
- 截图不替代文字：每张图配一句说明与步骤；图必须能在明暗主题下阅读（对比度）。
- 文档构建检查图片存在、alt text 非空；发布清单增加截图复核。

## 7. D5 内容系统与治理

- `docs/DOCUMENTATION.md` 增加栏目 owner/escalation 表（Build/SQL/Operate/Reference/SDK/Concepts/Release），并定义每季度新鲜度审查。
- `scripts/i18n-freshness-report.mjs` 扩展结构一致性检查：标题数、YAML fence 数、链接数、front matter；报告为 CI artifact，陈旧页进入 owner 队列。
- 新页同 PR 交付 zh-Hans；`docs:check` 对新增页强制对照存在。
- OpenAPI、example-manifest、component-inventory 各自保持唯一生成命令，CI 校验可复现。

## 8. 任务排序与依赖

1. 先做信息架构骨架（Phase 1），否则新页无处挂载。
2. 故障排查/运维与 SDK/AI 可并行；示例/教程依赖 manifest 与截图。
3. 参考真相（兼容/错误码/OpenAPI）与发布内容（v0.7）在发版前收口。
4. 视觉与截图随页面落地，不后补；i18n 每页随写随译。
5. 最后统一跑门禁与归档。

## 9. 风险与缓解

| 风险 | 缓解 |
|---|---|
| 文档内容与代码漂移 | 生成式参考 + OpenAPI + 示例 manifest 门禁；owner 审查 |
| 中英译文再次脱节 | 同 PR 双语 + 结构一致性报告；新页无中文对照则 CI 失败 |
| 截图过期 | 命名规则 + UI 变更检查清单 + 发布前截图复核 |
| 页面过多导致维护成本 | 概念页只做摘要与链接，事实源留在 build/operate/reference；不复制长文 |
| OpenAPI 导出范围失控 | 只覆盖控制面 `/api/v1` 实际路由；内部端点不进参考 |

## 10. 备选方案

- **不新增 Concepts 组，只扩写 Build**：可减少导航变更，但事件时间/Join 等语义会继续埋在 682 行分布式文档里，可发现性差；否决。
- **Python SDK 保持单页加长**：维护简单，但安装、builder、UDF、错误、迁移混在一页，读者无法按任务跳转；否决。
- **手写 API 参考继续维护**：短期省事，但 647 行已出现漂移风险；改为 OpenAPI 生成。
- **故障排查按组件分散**：贴近实现但违背「症状优先」的运维心智；采用集中页 + 组件页互链。
