# ArkFlow 战略规划与方向② Roadmap

> 沉淀于 2026-07-31 的代码库探索，2026-08-27 对齐 v1 分支实际进展，2026-09-12 对齐内核收口与未来方向探索（见第七节），2026-09-25 完成能力完备性评估并制定补齐计划（见第八节），同日完成第八节全部六项补齐及三项延后子项二轮补齐（见 8.5 进度），2026-10-24 完成控制面能力缺失盘点并制定补齐计划（见第十一节）。目的：**避免重复探索**——下次会话读本文件即可恢复全部战略上下文，不必重新调研现状。
> 维护规则：方向或现状发生变化时更新本文档；具体 change 落地后由 OpenSpec `changes/` 与归档后的 `specs/` 承载细节，本文只保留总纲。
> 产品迭代输入：[`PRODUCT-ITERATION-2026-11-22.md`](../PRODUCT-ITERATION-2026-11-22.md)（2026-11-22 快照：评分、问题登记簿与三阶段迭代路线；迭代立项前先读，归档后回填）。

---

## 一、现状画像（探索结论，2026-07-31）

版本 `0.5.0`，Rust 1.97，DataFusion 54.1。单二进制、配置式（YAML）、插件化的流处理引擎。

### 1.1 真实强项

| 维度 | 现状 | 证据 |
| --- | --- | --- |
| 插件覆盖 | 14 input / 12 output / 6 processor / 6 buffer / 2 codec | `crates/arkflow-plugin/src/{input,output,processor,buffer}/` |
| 列式数据模型 | Apache Arrow `RecordBatch`（`MessageBatch`），区别于 Vector/Benthos 的行式 JSON | `crates/arkflow-core/src/message_batch_tests.rs`、CLAUDE.md「Data Model」 |
| SQL 处理 | DataFusion 54，支持聚合/窗口/Join/UDF/临时表 | `crates/arkflow-plugin/src/processor/sql.rs`、`sql/` |
| Input 级 WAL | at-least-once、ack-gated cursor、crash recovery、S3 后端、节点隔离、segment reclaim、checksum 容错 | `openspec/specs/input-durability/`、`s3-wal-pipeline/`、`wal-manifest-write-coordination/`；`crates/arkflow-plugin/src/wal/` |
| 脚本能力 | Python UDF（PyO3）+ VRL 双脚本 | `processor/python.rs`、`processor/vrl.rs` |
| 外部认可 | CNCF Landscape 入选；`components list/show/schema` 命令支撑 IDE 自动补全 | README.md:28；commit `5c398b1` |

### 1.2 真实缺口（机会所在）

1. **AI/ML 完全空缺**。README 主打「无缝集成 AI 能力、加载执行机器学习模型、推理、异常检测、复杂事件处理」（`README.md:16-19`、`README_zh.md:16-17,31`），但：
   - `Cargo.toml` 无任何 ML 依赖（candle/ort/tract/tch 全无）
   - `git log` 全量搜索 ai/inference/onnx/tensor/anomaly **零命中**（历史从未实现）
   - processor 仅 6 种：`batch/json/protobuf/python/sql/vrl`，无原生 AI processor
   - → **宣传与实现脱节最严重处 = 最大差异化机会**
2. ~~**单节点、无分布式**~~ → 已突破：v1 分支落地分布式 Job 运行时（Hub–Agent 多 Compute Node，见第四节）。YAML Stream 仍为单节点形态。
3. ~~**无有状态计算**~~ → 已突破（v1）：keyed state、checkpoint/savepoint、事件时间/watermark 已落地 `arkflow-core/src/{state,checkpoint,event_time,job,job_runner}.rs`；端到端 exactly-once（Kafka L2 事务）已合入 main。
4. ~~**无 CDC**~~ → 已闭环：`debezium_json` codec（MySQL/PostgreSQL/MongoDB/SQLServer），2026-07-31 归档。
5. **可运维性弱**。有 `prometheus` 依赖但缺完整 metrics 导出方案；无 trace；无动态配置/管理面。
6. **processor 工具箱偏薄**。缺数据处理常用的 filter/mask/encrypt/http-lookup/schema-registry 等。
7. **文档落后于实现**。README 的 input/output 清单不全（漏 memory/multiple_inputs/pulsar、redis/sql/influxdb/pulsar output 等）。

### 1.3 生态位（2026-07-31 调研结论）

**重型有状态流——不要正面竞争**：
- **RisingWave**：92% Rust，分布式流式数据库，Snowflake 式存算分离（compute/storage 解耦，frontend/compute/meta/compactor 四类节点），状态作为数据库一等对象存对象存储；2026 路线图转向「**agentic AI** event streaming」。SQL + 物化视图为核心。
- **Arroyo**：85% Rust，**同样基于 Apache Arrow**（与 ArkFlow 同栈），分布式有状态，exactly-once、ms 级延迟，公开 benchmark 吞吐约 RisingWave 3-5x；**2025-04 被 Cloudflare 收购**，开源项目方向生变，仍 v0.15 未到 1.0。
- → 两者核心护城河正是「分布式 + 有状态 + EOS」。ArkFlow 投入分布式有状态 = 在强敌主场追赶，**必输**。

**轻量数据管道——ArkFlow 的真正赛场**：
- **Benthos / Bento**（现由 WarpStream Labs 维护）：配置式、声明式、插件丰富，但**官方定位 stateless**——无原生 exactly-once、无任意状态 checkpoint/snapshot，依赖上游 broker 的事务；CDC（MySQL/PG/Mongo）是近期才加、尚不成熟（端到端 EOS / schema 变更 / 删除处理有局限，见 bento#396）。
- **Vector**：Rust，偏可观测性数据路由，行式，无复杂 SQL/状态。

**关键差异化结论**：ArkFlow 与 Arroyo 的差异**不在数据模型**（都是 Arrow），而在「**单节点轻量 vs 分布式有状态**」。ArkFlow 的最佳生态位是 **「Benthos 的形态 + 生产级可靠性 + 列式 SQL」**：
- 对 Benthos 形成**跨代差异**：ArkFlow 已有 input WAL（at-least-once + S3），Benthos 是 stateless；方向②（EOS/状态/CDC/schema）正是踩在 Benthos 公开软肋上。
- 对 RisingWave/Arroyo 保持**轻量错位**：单二进制、配置式、不搞分布式，承接「比 Benthos 可靠、比 Flink/RisingWave 轻」的中等规模实时数据集成 / ETL 场景。

**外部认知信号**：HN / Medium 把 ArkFlow 定位为「实验性」新引擎（2025 初发布）——方向②正是摘掉「实验性」标签、走向生产可用的关键。issue #284（用户问「vs Arroyo」）也印证社区在拿它与重型引擎对标，需用「轻量 + 可靠」明确错位，而非硬比分布式。

> 来源：[RisingWave 2026 landscape](https://risingwave.com/blog/streaming-database-landscape-2026-complete-guide/)、[RisingWave 架构](https://docs.risingwave.com/get-started/architecture)、[RisingWave vs Arroyo](https://risingwave.com/blog/risingwave-vs-arroyo-rust-stream-processors/)、[Arroyo GitHub](https://github.com/ArroyoSystems/arroyo)、[Bento 文档（stateless）](https://warpstreamlabs.github.io/bento/)、[WarpStream 整合 Bento](https://www.warpstream.com/blog/fancy-stream-processing-made-even-more-operationally-mundane)、[Bento CDC 讨论 #396](https://github.com/warpstreamlabs/bento/discussions/396)

---

## 二、推荐方向清单（编号即后续 roadmap 引用）

| 编号 | 方向 | 差异化 | 可行性 | 与现状关系 |
| --- | --- | --- | --- | --- |
| **①** | **智能流处理（AI/ML）** —— 推理 processor、异常检测、向量入库、流式 embedding/RAG | ★★★（兑现 README，但 RisingWave 已转 AI、蓝海收窄） | 中（需选推理后端） | 全新战线 |
| **②** | **生产级端到端可靠性** —— CDC、schema registry、EOS、状态 checkpoint | ★★★（企业刚需，踩 Benthos 软肋） | 高（延续 WAL） | **直接延续过去一个月的全部投入** |
| ③ | 可运维性（metrics/traces 导出、管理 API、动态配置） | ★★（同质化但必备） | 高 | 补当前短板 |
| ④ | 开发者生态（WASM/外部 processor、流编排 DAG、更多 connector） | ★★（降扩展门槛，issue #88 WASM） | 高 | 长期生态 |

> **本文档聚焦方向②**（用户 2026-07-31 指示）。①③④ 的 roadmap 待后续展开。

---

## 三、方向② Roadmap：生产级端到端可靠性

### 3.1 总目标

把现有的「input 级、at-least-once、单节点 WAL」升级为「**端到端、可恢复、可对接企业数据源与数据契约**」的生产级可靠性，分 4 个可独立交付的 OpenSpec change 递进完成。

**战略对标**：这不是追赶 RisingWave/Arroyo（分布式有状态），而是**踩在 Benthos（stateless）的公开软肋上**——把「轻量配置式数据管道」做到生产级可靠，形成对 Benthos 的跨代差异、对重型引擎的轻量错位。边界：保持单节点，不引入分布式。

### 3.2 路线图与依赖（价值优先序，2026-07-31 用户确认）

```
Change 1  CDC Input (Debezium / MySQL binlog / PG WAL)     独立，复用 WAL source-commit
Change 2  Schema Registry 与 schema 演进治理                 独立，与 protobuf-codec 协同
   ‖   ← 1、2 独立可并行，先交付最直接的企业集成价值
Change 3  端到端 Exactly-Once（聚焦 output 幂等适配）         独立于 input 类型
Change 4  有状态 Processor 的 checkpoint 与恢复              依赖 Change 3 的 ack 链路；最重，最后
```

交付顺序：**1 → 2 → 3 → 4**（1、2 可并行）。理由：CDC + schema 是「可对接企业数据源 / 数据契约」最直接的价值且彼此独立，先交付；EOS 居中深化可靠性；状态 checkpoint 最重、最接近 RisingWave/Arroyo 领域，推到最后。每个 change 走 OpenSpec：`propose → apply → verify → archive`（delta 合并入 `openspec/specs/`）。

---

### Change 1 — CDC Input（Debezium / MySQL binlog / PostgreSQL WAL）

**Why**
无 CDC 是企业数据集成硬缺口（社区 issue #430/#274 侧面反映）；binlog/WAL 位点天然适配 input-WAL 的 source-commit 机制（位点 = commit point）。Benthos 的 CDC 新加且不成熟（端到端 EOS / schema 变更 / 删除处理有局限，见 bento#396），ArkFlow 借 WAL 可后发做得更稳。

**What Changes**
1. 新增 CDC input（先支持 Debezium 协议 JSON 或 MySQL binlog 直连其一）。
2. **位点管理**：把 binlog/WAL 位点作为 source-side commit，与 `input-durability` 的 ack-gated commit 复用。
3. 配套 example 与文档。

**Capabilities**
- 新增：`cdc-ingestion`
- 修改：`input-durability`（CDC 位点作为 source commit）

**Impact（初判，propose 时核实）**
- 新增 `crates/arkflow-plugin/src/input/cdc.rs`（或 `debezium.rs`）
- 注册于 `input/mod.rs`

---

### Change 2 — Schema Registry 与 Schema 演进治理

**Why**
`protobuf-codec` 目前单文件 schema，无多版本/兼容性治理；CDC + EOS 场景下数据契约稳定是刚需（CDC 的 schema 变更是已知难题）。社区 issue 也反映对 schema 能力的关注。

**What Changes**
1. 对接 Schema Registry（Confluent / Apicurio），按 schema id 解码。
2. **兼容性检查**（向后/向前兼容策略）。
3. 与 protobuf-codec、CDC 数据契约协同。

**Capabilities**
- 新增：`schema-registry-integration`
- 修改：`protobuf-codec`（支持 registry 解析）

**Impact（初判）**
- `crates/arkflow-plugin/src/processor/protobuf.rs`、`codec/`
- 新增 registry client（`reqwest`，已在依赖）

---

### Change 3 — 端到端 Exactly-Once（聚焦 Output 幂等适配）

**Why**
当前 `input-durability` spec 明确为 at-least-once：crash 后重放，output 可能收到重复消息（见 spec「Duplicate delivery after recovery」）。对 Kafka/JDBC 等支持事务或幂等的 sink，重复会导致错误结果，阻碍企业生产落地。难点在 **output 端的幂等适配**（每个 sink 不同），不在 ack 链路改造。

**What Changes**
1. 为 output 引入**幂等 / 事务写入**：按 sink 适配——Kafka 事务（事务 id 由 WAL seq 派生）、JDBC upsert（dedup key 列）等。
2. **复用现有 ack-gated cursor**（不新造两阶段 ack / epoch 机制，避免过度设计）：output 写成功 → cursor 前进 → source commit，重复时靠 sink 幂等吸收。
3. recovery 时，已 commit 序列的重复写入由 sink 幂等兜底。

**Capabilities**
- 新增：`end-to-end-exactly-once`
- 修改：`message-acknowledgment`（ack 携带写入 epoch 供 sink 去重，最小扩展）、`input-durability`（replay 与 sink 幂等协同）

**Impact（初判）**
- `crates/arkflow-plugin/src/output/{kafka,sql}.rs`（事务 / upsert 适配，主要工作量在此）
- `crates/arkflow-core/src/output/mod.rs`（幂等契约 trait）
- `crates/arkflow-core/src/wal/`（cursor seq 暴露给 sink 事务 id）

---

### Change 4 — 有状态 Processor 的 Checkpoint 与恢复（最重，最后）

**Why**
现状仅 window 内存状态，processor 无持久状态；crash 后窗口中间结果丢失，只能从 input WAL 重放原始流重新计算，代价高且对非幂等算子不可行。**注意**：此项最接近 RisingWave/Arroyo 的有状态计算领域，须严守「单节点、不引入分布式」边界。

**What Changes**
1. 可选 **state backend** 抽象（内存 + 嵌入式 `redb`，已存在于依赖；远期 RocksDB）。
2. **周期性 checkpoint**：processor 快照（state + 对应 WAL seq），与 input-WAL cursor 对齐。
3. **恢复**：startup 先恢复 processor 状态到 checkpoint，再从对应 cursor 重放（而非从零重算）。

**Capabilities**
- 新增：`processor-state-checkpoint`
- 修改：`input-durability`（checkpoint 与 WAL cursor 协调点）、window buffer specs（状态化）

**Impact（初判）**
- 新增 `crates/arkflow-core/src/state/` 或扩展 `temporary/`
- `crates/arkflow-core/src/processor/mod.rs`（stateful trait）、`stream/mod.rs`（checkpoint 协调）
- 依赖 Change 3 的 ack 链路

---

## 四、进度与状态（2026-08-27 对齐 v1 实际进展）

### 方向② 推进进度

| Change | 状态 | OpenSpec 位置 | 备注 |
| --- | --- | --- | --- |
| **1 CDC** | ✅ 全流程闭环 | `changes/archive/2026-07-31-add-cdc-debezium`；spec `debezium-cdc-parsing` 已合并 `openspec/specs/` | `debezium_json` codec，复用 Kafka input + ack-gated offset |
| **前置 refactor** | ✅ 全流程闭环 | `changes/archive/2026-07-31-refactor-codec-async`；spec `async-codec-contract` 已合并 | Codec trait async 化，**纯重构无行为变更**；为 schema_registry 解锁 reqwest async |
| **2 Schema Registry** | ✅ 全流程闭环 | `changes/archive/2026-07-31-add-schema-registry`；spec `schema-registry-integration` 已合并 | reqwest async + `SchemaResolver` trait；认证 HTTP mock 测试（wiremock） |
| **3 端到端 EOS** | ✅ 全流程闭环 | `changes/archive/2026-08-01-add-end-to-end-exactly-once`；spec `exactly-once-output` 已合并 | Kafka L2 事务 producer（opt-in `exactly_once`+`transactional_id`）；PR #1195 已合入 main |
| **4 状态 checkpoint** | ✅ 以超集形态落地 | `changes/add-distributed-stateful-streaming-runtime`（v1 分支，118/118 全 done） | 见下方「战略边界修订」——**未按原「单节点 Change 4」方案做，而是走了分布式 Job 运行时** |

### 战略边界修订（2026-08-27 记录）

原 Change 4 设想为「单节点 stateful processor + checkpoint」，严守「不引入分布式」。实际落地为 **`add-distributed-stateful-streaming-runtime`**（v1 分支，26 个提交，~10000 行）：

- 新增 `arkflow-core` 模块：`job.rs`（JobSpec/DAG/代际）、`job_runner.rs`（任务分发/locality）、`checkpoint.rs`（分布式屏障/保存/恢复）、`state.rs`（keyed state，embedded_kv）、`event_time.rs`（watermark）、`streaming_sql.rs`。
- 扩展 Hub–Agent 控制面管理 Job/Task/Checkpoint/恢复；Console Job workbench + 可视化 DAG 编排器（`add-visual-job-dag-orchestrator`）。
- 7 个 capability spec：`streaming-job-api`、`distributed-job-runtime`、`keyed-state-backend`、`checkpoint-recovery`、`event-time-processing`、`control-plane-fleet`/`control-plane-reconciliation`（扩展）。
- **突破了 3.1 节「保持单节点」的边界**：任务可分布在多 Compute Node 上。这是有意为之的路线调整（数据平台团队诉求），但与 1.3 节「不在分布式有状态领域与 RisingWave/Arroyo 正面竞争」的原始定位存在张力——定位叙事需要重新审视：ArkFlow 的差异点应表述为「轻量 Hub–Agent 编排 + 列式 Arrow + 声明式 Job」，而非重型流数据库。
- 现有 YAML 本地 Stream 运行时保持兼容，不自动转换为 Job。
- v1 分支尚未合入 main；PR #1219（`fix/distributed-job-review-remediation`，含其中 25 个提交）评审中。

### 已确认决策
- 方向② = 生产级端到端可靠性（对标 Benthos 软肋、延续 WAL 势能；详见 1.3 节）。
- 交付顺序 = 价值优先：**1 CDC → 2 Schema → 3 EOS → 4 状态**。（前三项已全部闭环）
- ~~状态 checkpoint（Change 4）守「单节点、不引入分布式」~~ → 已修订为分布式 Job 运行时（见上节）。
- Codec trait async 化（`refactor-codec-async`）作为 IO 类 codec 的前置，独立 change。
- Change 3 EOS 形态：`Output::write_batch` 默认方法（1 ack = 1 事务单元，默认实现等价逐条）；Kafka L2 事务 producer（opt-in `exactly_once`+`transactional_id`，**显式配置而非 node_id 派生**——output build 拿不到 durability 配置，transactional.id 与 WAL node_id 是不同身份概念）；SQL L1 = SQL output 的 `upsert: true` + `upsert_keys`（2026-09-16 前该能力虚标未实现，`fix-sql-output-upsert` 后实装）。L2 诚实边界：已 commit 跨重启重复靠业务幂等；L3（Kafka→Kafka `send_offsets_to_transaction`）~~留 future~~ → ✅ 2026-09-25 随 `add-kafka-l3-transactional-offsets` 闭环（同进程配对，见第八节表；跨进程配对仍 fail-closed）。

### 下一步（2026-09-12 对齐，2026-09-16 更新）

1. ~~**合入 v1**~~ → ✅ 已完成：PR #1222 squash 合入 main（`d656ae2`），main 与 v1 内容一致。
2. **关闭过时 issue**：#901（InfluxDB）、#430 等 issue 对应能力已实现，需核实后关闭并回复贡献者。（仍未做）
3. ~~**方向选择**~~ → ✅ 已确认：下一主线 = **数据面可观测性**，已立项 `changes/add-data-plane-observability`（2026-09-15，当日归档合入）。
4. ~~**方向②剩余缺口**~~ → ✅ 2026-09-16 闭环两个 change（见下节）；方向② backlog 收敛为：原生 CDC 直连 input、~~EOS L3~~（2026-09-25 闭环；split 放置下的 L3 配对 2026-10-22 由 `add-kafka-l3-placement-affinity` 放置亲和闭环——配对钉同节点、拆分即拒，真正的跨进程配对仍无语义，见第八节）、状态后端选项（rocksdb/远程）。

### 方向②收尾（2026-09-16 归档）

- **`fix-sql-output-upsert`** ✅：sql output 元数据虚标修复 + upsert 实装。此前元数据宣称 `connection`/`table`/`batch_size`/`upsert`/`upsert_keys` 与真实配置（`output_type`/`table_name`）完全不符且 upsert 无实现；现已实装两方言 upsert（MySQL `ON DUPLICATE KEY UPDATE` / PG `ON CONFLICT DO UPDATE`，作用于非 key 列）、build 期 `upsert=true ⇒ 非空 upsert_keys` 校验、写入期 key 列校验，元数据对齐真实字段。新 capability spec：`sql-output`。
- **`add-schema-registry-avro-compatibility`** ✅：补齐 Change 2 原定未交付范围。Avro wire format 解码（`apache-avro` 0.22，schemaType 分派，扁平 Arrow 映射含逻辑类型/nullable union，嵌套结构明确报错）；`message_type` 降为条件必填（仅 protobuf id 需要）；新增主题兼容性门禁（`subject` + `min_compatibility`，首条消息惰性查 `GET /config/{subject}`，秩比较 NONE<BACKWARD/FORWARD(+T)<FULL(+T)，OnceCell 缓存，fail-fast）。另修正 `howto_cdc_schema_registry.yaml` 的 envelope 扁平化失实注释。
- **修正过期表述**：本文件 Change 3 决策中「SQL L1 复用现有 upsert（零代码）」不实——sql output 此前只有裸 INSERT、元数据虚标 upsert，本次 `fix-sql-output-upsert` 后该表述才成立（即 L1 幂等吸收现可通过 `upsert: true` + `upsert_keys` 使用）。
- **CR 遗留跟进（2026-09-16 review；2026-10-06 核实修订）**：① ~~Avro 路径每条消息重建 `GenericDatumReader`~~ → 2026-10-06 源码核实升级定性：解码热路径每消息三层成本——L1 `resolve_cached` 命中深拷贝整棵 schema（apache-avro `Schema` 无 Arc）、L2 reader 构建重建名字表、L3 每字段每消息新建 Arrow array；上游 API 约束（`decode_internal` 私有、reader 只收借用型 `ResolvedSchema`、`ResolvedOwnedSchema` 不可被 reader 消费）使 reader 复用走不通。随 `optimize-schema-registry-avro-decode` 闭环：L1 以 `Arc<CachedSchema>` 缓存消灭（A/B 实测 +19.6%/+22.1%/+20.6%）+ benchmark 套件新增 avro-decode 三宽度场景；L3（每字段每消息 Arrow array 分配 + 合并重拷）随 `optimize-avro-columnar-decode`（PR #1310）以列式累积器闭环——同 schema id 批零中间批次，吞吐数据留档该 change tasks；仅剩 L2（reader 复用）因上游 API 阻塞留 backlog（需向 apache-avro 提 owned-reader 能力 PR）；Protobuf 侧同形态的逐消息单行批次随 `optimize-protobuf-batch-decode`（PR #1312）以 `ProtobufBatchConverter` 列式累积闭环（26 字段宽消息计时 ×18.5，数据留档该 change tasks），成本栈至此除 L2 外全部闭环。② ~~subject 未 URL 编码~~ → 已由 PR #1284 修复（`percent_encoding` + `SUBJECT_PATH_SEGMENT` 编码集 + wiremock 用例）。③ ~~多版本 schema 合并报错~~ → 已由 PR #1284 修复（`batch_merge::normalize_and_concat` 字段并集 + 缺列补 null + 类型冲突显式报错，schema_registry decode 已接入）。
- **PR #1309 coderabbit 复审（2026-10-06，八条全部处理）**：六条 spec 措辞修正（skip 模式推断路径、`crate::hub::*` 内外调用方区分、`__meta_ext.topic` 字段名、flush triggers 界定封存节奏而非对象存储写完成时延、`insecure_local` 外部绑定的运行期放行、`health_check.api_token` 键名）+ 两条经代码核实判定为 spec-实现措辞差而非行为缺陷：WAL flush-failure 计数器 `#[cfg(test)]` 是 core-api-surface 零引用规则的刻意决策（spec 措辞已对齐为"counter + 限流日志"）；优雅取消时 batch 尾部冲刷（`shutdown_interior_chain` 先 abort 队列再 Finish 冲刷）是刻意设计且两种交错均满足 at-least-once（spec 场景拆分为错误关闭 abort / 优雅取消冲刷两分支）。**遗留一项可立项**：WAL flush-failure 计数器接入数据面 metrics 导出（data-plane-observability 后续，需跨 wal→adapter→KernelMetricsSnapshot 三层布线）→ ✅ 2026-10-19 已由 `add-wal-flush-failure-metrics` 闭环：`Wal.flush_failures` 改 `Arc<AtomicU64>` 句柄，`KernelMetrics` 只持计数器（不持 WAL，避免延长 redb 独占锁；也避免 `Weak` 在停止后回零），新增 `arkflow_job_wal_flush_failures_total` / `arkflow_stream_wal_flush_failures_total` 两条 counter。

### 数据面可观测性（2026-09-15 立项并实施，`add-data-plane-observability`）

- **动机**：统一内核的 `KernelMetricsSnapshot` 无 Prometheus 出口——本地 `/metrics` 只导出 legacy Stream 序列、Agent 心跳指标滞留在 Hub JSON 诊断、`server.enabled=false` 时进程无可观测端点（issue #768）。
- **落点**：`RuntimeManager::job_metrics()` 注册表（本地 YAML Job 的 KernelMetrics）；`arkflow-server/src/metrics.rs` 渲染层（prometheus proto + TextEncoder，HELP/TYPE、counter `_total`/gauge 词表 `arkflow_job_chain_*` / `arkflow_job_checkpoint_*` / `arkflow_job_watermark_lag_ms` / `arkflow_job_late_events_total`，标签封闭于 node/job/chain/stream_id）；`/ready`、`/live` 统一路径 + 独立 observability 监听（默认 `127.0.0.1:8081`，API server 启用时不重复监听）；心跳新增 per-Job 快照（serde default 双向兼容），Hub `/metrics` 以 node 标签导出（lease 过期即停导出）。
- **明确不做**：OTel trace（后续独立立项）、新采集点、Console 可视化、remote write。
- **后续候选**：方向⑤ 企业集成安全（Kafka SASL/SSL，issue #902）→ 方向① AI 轻量切口。

---

## 六、统一执行内核重建（2026-08-27 启动，进行中）

用户决策（2026-08-27）：**允许破坏性更新，以 Job 运行时为本体重建引擎，对标最先进流处理产品**。OpenSpec change：`rebuild-unified-streaming-engine`（v1 分支）。

### 已落地（29/30 任务，2026-08-28 第三批：执行器删除 + 收尾）

- **executor 内核**（`crates/arkflow-core/src/executor/`）：Envelope 通道、算子链融合、per-chain 事件循环（流水线并行 + 通道反压）、partitioned/broadcast 路由；12 项单测。
- **异步 barrier checkpoint**：barrier 随数据流动、多输入对齐（有界缓冲）、异步快照不停世界、BarrierCoordinator 复用现有 checkpoint.rs 契约。
- **事件时间门控**（`event_time_gate.rs`）：watermark 追踪、行级 Hold/Emit/Route/Update/Drop、held 行 FIFO 释放、延迟 ack、idle 刷新；接入源链事件循环。
- **列式窗口算子**：向量化 tumbling 分配、keyed 聚合状态（持久化/恢复）、watermark/processing-time 双触发、迟到策略。
- **有状态算子接线**（`stateful.rs`）：图构建期 StatefulOperator 包装（keyed counter 入 state backend 命名空间），无 backend 时构建拒绝。
- **StreamConfig 编译器**：确定性编译 + buffer 映射 + error_output 侧边；全量 examples 黄金测试通过。
- **三路执行全走内核**：① YAML `jobs`（Engine 直驱）；② streams（RuntimeManager::start → compile → run_job，真实二进制验证 generate→SQL→stdout）；③ Agent（spawn_kernel_job + KernelJobHandle 命令驱动快照，生命周期测试验证快照期间数据继续流动）。
- **内核指标**（`metrics.rs`）：per-chain 吞吐/平均延迟/在途/错误 + checkpoint 时长/失败 + watermark lag + 迟到计数。
- **性能基线**：generate→json_to_arrow→sql→drop（20 万行，batch=1000）：内核 528ms vs legacy 559ms（快 6%，`kernel_perf_baseline.rs`）。

### 待办（已清零，2026-09-12 核实）

- ~~5.6 双节点 smoke~~：已由自动化测试 `crates/arkflow-server/tests/two_node_job_smoke.rs` 闭环（Hub + 双 Agent、barrier checkpoint、kill/restart 恢复、旧启动代 fencing；2026-09-12 实测通过，随 `3499843` 引入、`b17690d` 加固）。

第三批（2026-08-28）完成：5.4 双执行器删除（-2966 行；迁移 partition-guard/Route-vs-Update 测试到 executor；WAL 重放迁入 WalInput 惰性队列；temporary 表经 StreamJobAdapter::build_resource 进入内核 Resource——修复了内核丢 temporary 的缺口）；4.5 examples 等价回归（inline 管道 + durability_example 含 WAL 重放路径）；2.6 故障注入（注入 snapshot 失败→checkpoint 失败但数据继续；恢复位置 ≤ checkpoint 位点）；3.5 sliding/session 窗口（多窗口隶属分配、会话按 gap 合并扩展，编译器按 legacy 字段名 interval/gap 映射）；5.2 指标接通（run_job_with_metrics → RuntimeMetrics：input/processing/output/error 计数）；6.2 CLAUDE.md 对齐；6.3 tasks 勾选。

### 关键设计决策

- 两套运行时统一方向：**Stream 编译为 JobSpec 走内核**（编译器 + adapter 保留 YAML 零改动），不是反向。
- WAL 是 input 的持久化属性（`StreamJobAdapter::WalInput` 包装），与 Job checkpoint（barrier + 状态快照）互补：checkpoint 优先、WAL 兜底。
- `Resource` 的 `RefCell` 仅构建期使用——图构建同步完成后释放，`run_job` future 因此可 Send。
- Agent 切换内核需要"命令驱动快照"接口（现在是 barrier 注入式），是 5.3 的前置。

---

## 五、Hub 平台路线（2026-08-02 制定，2026-08-27 更新进展）

### 5.1 当前进展（对齐 main @ 2f423ef 与 v1 @ cea1e8e）

Hub 已完成从本地健康接口到单 Hub、多 Compute Node 控制面的转型，且已延伸为分布式 Job 平台：

- `add-control-plane` ✅ 已合入（PR #1200，71/71）：本地 `ControlPlane`、资源 API 和 Console 基础。
- `make-control-plane-hub` ✅ 已合入（PR #1203，33/33）：节点注册、租约、Agent 心跳与报告、节点资源聚合、目标命令派发、配置转发、Hub Console。
- `rebuild-control-plane-system` ✅ 已归档（2026-08-02，37 项收口）：服务边界、资源 API、操作模型和 Console 架构。
- `add-control-plane-reconciliation` ✅ 已合入（PR #1204）：durable reconciliation 和 HTTP contract，SQLite storage actor 持久化（`arkflow-server/src/storage.rs`）。
- `harden-control-plane-fleet` ✅ 已合入（PR #1216）：fleet rollout 操作加固。
- **分布式 Job 运行时**（v1 分支）：Hub–Agent 扩展为管理 Job/Task/Checkpoint/恢复的流计算平台，Console 含可视化 DAG 编排器（详见第四节「战略边界修订」）。

核心职责划分：Hub 管理节点目录、聚合资源和期望操作；Compute Node Agent 管理本地执行、观测状态和命令结果。

### 5.2 剩余生产化缺口（对照 2026-08-02 清单修订；2026-09-13 按 v1 代码逐项核实）

1. ~~Hub 运行历史内存态，重启丢失~~ → ✅ SQLite 持久化已落地（PR #1204）。
2. ~~操作取消/超时/重试/重连 reconciliation 未闭环~~ → ✅ 已落地（#1204、#1216）；Job 级重平衡/恢复编排仍在 v1 演进。
3. 鉴权仍以全局 operator/node token 为主，尚无用户、角色和细粒度权限模型。（未动；RBAC 属阶段 4。注意阶段 3 的配置审批流隐含依赖多身份，建议排在 RBAC 之后避免返工）
4. ~~Agent 命令轮询与结果上报用 URL 查询参数携带 session token~~ → ✅ 已完成（2026-09-13 核实）：`bearer_auth` 走 `Authorization: Bearer`（`agent.rs` `bearer_auth`），Hub 优先读 header，查询参数仅保留为升级窗口兼容。
5. ~~配置缺少版本化发布/回滚~~ → ✅ Console 已有 draft/validate/diff/publish/rollback 工作流（`harden-console-configuration-workflow` 已归档）；~~批量发布/审批流未做~~ → 2026-10-23 核实修订：**批量发布已随 `harden-control-plane-fleet` 落地**（`control-plane-rollout` spec：不可变版本 + 有界批次 + 健康门控收敛 + 暂停/回滚；实现 `hub/rollout.rs`；Console `features/rollouts.tsx` 有创建/暂停/回滚完整 UI）——阶段 3 的"滚动发布、分批发布、失败自动暂停和回滚"一条同时闭环。剩余仅**审批流**，已由 `add-config-approval-flow` 落地（2026-10-24，32/32 任务）：审批请求不可变快照 + `approval_required` 策略闸门（四创建入口全覆盖，回滚仅放行曾应用版本）+ `ApproveRollouts` 仅 Admin 与职责分离 + `APPROVING` 中间态认领防崩溃双建 + TTL/有界保留清扫 + 审计 + Console 审批队列页；策略关闭时行为逐位不变；无存储 Hub 开启策略启动即拒（fail-closed）。v1 全局开关，标签分组策略留待节点标签体系落地。
6. ~~Console Overview/Runtime/配置编辑未补全~~ → ✅ 已补齐（含组件目录、可视化 Job DAG 编排器）。
7. ~~双节点端到端测试~~ → ✅ 已闭环：`crates/arkflow-server/tests/two_node_job_smoke.rs`（Hub + 双 Agent、barrier checkpoint、kill/restart 恢复、旧启动代 fencing）；Stream 层面亦已覆盖。
8. **新增**：v1 合入 main 前需完成 PR #1219 评审闭环（`repair-v1-review-defects` 已 38/38，待归档）；分布式 Job 的生产化验证（长稳、规模上限、状态后端除 embedded_kv 外的选项）未做。
9. **2026-09-13 新核实的阶段 2 真剩余**（5.5 清单大部分已落地，勿重复立项，已完成项见下）：
   - ~~**Job 操作零审计**~~ → ✅ `add-hub-job-audit-and-command-metrics` 已归档（2026-09-13）：job_start/stop/checkpoint/savepoint 接受与拒绝均落 `cp_audit_events`（接受审计 = 首次派发去重；checkpoint 触发审计在 HTTP handler，周期调度不进审计）；
   - ~~**命令延迟/失败率直方图缺失**~~ → ✅ 同上 change：`arkflow_command_duration_bucket/_count/_sum` + `arkflow_command_total`，固定低基数标签，重启归零；
   - ~~**Job 命令幂等元数据弱于 stream intents**~~ → ✅ 同上 change：`expires_at_ms`（serde 默认字段，零迁移）+ sweep 有界重试（上限常量 3，重试继承），仅覆盖 job_start/stop，工件触发走 command-lease 重放；
   - ~~`cp_audit_events` 无界增长~~（核实中附带发现）→ ✅ 同上 change：30 天 + 100k 双界清理接入周期 sweep；
   - ~~**Session token 会话期静态**~~ → ✅ `harden-agent-session-credentials` 已归档（2026-09-13）：绝对 TTL（默认 1h，`health_check.agent_session_ttl_ms`，无滑动续期）、过期 401 走既有 re-register 循环、`RegisterResponse.session_ttl_ms` 通告、Agent 收口 query 泄漏通道（Bearer-only；Hub 保留 legacy 回退 + deprecation 警告）、重连退避 equal-jitter。混布升级顺序约束（先 Hub 后 Agent）写入 spec 与部署文档；
   - ~~长稳与规模上限验证的阻塞项~~ → ✅ `bound-control-plane-storage-history` 已归档（2026-09-13）：`cp_outbox` 已处理行与终态 `cp_attempts` 接入 24h/4096 双界清扫（未处理行/active 行永不回收）、retention 六件套移出 1s reconcile tick 改独立 60s 维护任务、vestigial `cp_job_observations` 表定义删除。
   - ~~长稳与规模上限验证（item 8 后半）~~ → ✅ `verify-hub-production-readiness` 已实施（2026-09-14）：真实 `agent::run` 舰队 harness + 四个测试（CI 门禁 `staircase_ci`/`soak_ci` + `#[ignore]` 完整版）。**容量结论（2026-09-14 实测，in-memory store，本机 macOS）**：①规模阶梯 25→64→128→256 满员，命令轮次 p99 稳定在 1044-1051ms 与舰队规模无关，未观察到膝盖，256 满员进程 RSS 441MB；②一小时长稳（N=64、session TTL 30s、重启风暴 ×10、全舰队 rebirth）：2859 轮、round p99 1055→1193ms（+13%，无漂移）、RSS 斜率 38.5 KB/s（低于 50 KB/s 门限）、全部有界历史表收敛于保留界（终态 ops 2395 < 4096 界）、双清扫稳定性通过。**过程中抓获并修复两个生产缺陷**（独立 change `repair-hub-restart-lifecycle-wedge`）：Hub 重启不恢复操作映射导致已运行 Job 被重复派发 + agent 对死 Hub 连接无超时永久挂起 + 投递失败丢终态结果；附带修复同代 `job_start` 幂等化。**阶段 2 至此全部闭环**。

### 5.3 推荐交付顺序

```text
阶段 1  Hub 当前版本收口
        E2E Smoke Test、操作重协调、API/脱敏测试、Console Runtime/配置补齐
          ↓
阶段 2  Hub 生产基础
        持久化、幂等操作状态机、认证加固、指标与审计
          ↓
阶段 3  多节点运营
        节点生命周期、标签能力、批量操作、滚动发布、配置版本治理
          ↓
阶段 4  平台化扩展
        RBAC、OIDC、Secret Manager、告警、Webhook、GitOps、Hub 高可用
```

### 5.4 阶段 1：当前版本收口

- 完成一个 Hub + 两个 Compute Node 的端到端 Smoke Test。
- 补齐操作取消、超时、重试、节点离线和重连恢复测试。
- 完成所有资源 API 的集成测试，包括分页、非法过滤器、认证失败、脱敏和兼容健康接口。
- 完成 Console Overview、Runtime 详情以及配置 YAML/JSON 编辑、校验、diff、发布和回滚。
- 验证 Rust workspace、WAL 行为、Console 构建和 Hub 断连时本地数据面不受影响。

### 5.5 阶段 2：Hub 生产基础

> **2026-09-13 状态**：本清单大部分已落地（持久化、操作状态机、幂等键、Authorization Header、审计基础、兼容性信息、记录保留）。真剩余收敛为 5.2-9 的四项，其中「Job 操作审计 + 命令延迟/失败率直方图 + Job 命令幂等元数据」立为一个收尾 change；session token 短期化涉协议演进，单独立项。

建议新增独立 OpenSpec change `harden-hub-production-foundation`，重点包括：

- 使用 SQLite 或其他嵌入式存储持久化节点身份、配置版本、操作记录和审计事件。
- 固化 `Queued → Dispatched → Acknowledged → Running → terminal` 操作状态机。
- 所有命令支持幂等键、过期时间、重试次数和重连 reconciliation。
- 将 Agent session token 改为短期凭证，并通过 Authorization Header 传输。
- 增加节点标签、能力、版本、租约状态和协议兼容性信息。
- 增加 Hub/Agent、命令延迟、失败率、租约和资源聚合的 Prometheus 指标。
- 审计事件默认不记录 token、密码和未脱敏配置。

### 5.6 阶段 3：多节点运营

- 节点注册、禁用、排空、维护、驱逐和删除。
- 按节点标签或能力批量启动、停止、重启 Stream。
- 支持滚动发布、分批发布、失败自动暂停和回滚。
- 配置草稿、schema 校验、diff、审批、发布和版本回滚。
- 节点版本检查、Agent 升级状态和能力不兼容检测。
- 展示节点、Stream、输入、处理器、输出之间的拓扑关系。

### 5.7 阶段 4：平台化扩展

- 多用户、RBAC、团队/租户隔离和 OIDC/OAuth2。
- 外部 Secret Manager、Webhook、Slack/邮件告警和事件订阅。
- GitOps 配置同步和审计追踪。
- OpenTelemetry trace 与跨节点故障诊断。
- 在单 Hub 模型验证稳定后，再评估外部数据库和 Hub 高可用。

> **2026-10-24 盘点修订**：本节中 RBAC、OIDC、Hub 高可用（Postgres + 租约选主）、OTel trace（引擎/数据面，`add-data-plane-tracing`；`arkflow-server` 独立二进制的 tracing 初始化仍是缺口，见 11.2-8）均已闭环；阶段 4 真剩余项与控制面新增缺口（限流/备份/节点标签/告警等）的完整清单与优先级见第十一节。

### 5.8 设计边界

Hub 的近期目标是成为可靠的单 Hub、多节点运营控制面，而不是立即演化为分布式调度系统。优先保证资源模型、操作一致性、配置治理、可观测性和安全边界，再考虑共识、高可用和跨 Hub 调度。

推荐 OpenSpec 顺序：

1. Hub E2E 收口与验证。
2. Hub 操作一致性与持久化。
3. 配置发布与批量节点运营。
4. RBAC、审计与告警。
5. Hub 高可用与外部存储。

---

## 七、未来方向探索（2026-09-12）

v1 评审整改全部归档、`changes/` 清空后的系统性探索。以下为候选结论，**尚未立项**，方向由用户确认后展开。

### 7.1 现状刷新（相对 2026-08-27）

- 统一内核自 2026-08-28 起是唯一运行时，其后 5 批提交全部为评审整改（kernel / event-time / control-plane / kafka-reconnect），2026-09-11/12 全部归档；5.6 双节点 smoke 已由自动化测试闭环。
- **v1 未合入 main**：`main..v1` 领先 51 提交、`v1..main` 为 0。
- 依赖盘点：`prometheus` 0.13、`redb` 2、`reqwest` 已在 workspace；**无任何 ML 推理库、无 OpenTelemetry、无 WASM 运行时**——①③④ 的基建半成品状态。

### 7.2 分布式模型的真实边界（2026-09-12 核实）

`ExecutionGraphBuilder::build_subgraph`（`crates/arkflow-core/src/executor/graph.rs:309`）注释明确：**assignment 不允许把一条边拆到两个节点，Hub placement 保证算子链共置**。因此当前分布式 = 「轻量 Hub 调度 + 按源分区/子任务水平扩展 + 分布式 barrier checkpoint 容错」：

- 水平扩展路径是源分区切分（如 Kafka 20 分区两节点各消费一半）与独立子任务；
- **没有跨节点 network shuffle**：单算子中间数据不出节点，跨节点数据交换走外部系统（如 Kafka 重分区）；
- 适用：多分区并行消费、独立子任务、多节点 IoT 就近采集；不适用：需要 shuffle 的重型有状态聚合/join——与 1.3 节「避开 RisingWave/Arroyo 主场」的定位自洽。

> **2026-09-25 修订**：本节「没有跨节点 network shuffle」已过时——`add-network-shuffle-data-plane`（含认证、Ack 三态回执、key-group 路由）连同 `split-placement`/`split-side-edge-placement` 已合入（spec `network-shuffle-data-plane`，实现 `crates/arkflow-core/src/executor/remote.rs`）。colocated 仍是默认放置，split placement 为 opt-in；「重型有状态 join」的空白依旧存在，但成因已从「无数据面」变为「join 算子未实现」（见第八节）。

### 7.3 候选方向与推荐优先序

| 序 | 方向 | 要点 |
| --- | --- | --- |
| 0 | **v1 合入 main + 收口** | 51 提交积压，一切新方向的前置 |
| 1 | **③ 数据面可观测性** | 内核已有 `KernelMetricsSnapshot`、Hub 已有控制面 metrics spec（`control-plane-observability`），缺数据面 Prometheus 导出、单进程 `/ready`（issue #768）、OTel trace；`prometheus` crate 已就位，小投入补齐「生产可用」叙事 |
| 2 | **⑤ 企业集成安全（本次新发现）** | Kafka SASL/SSL **零实现**（issue #902，核实 `input/kafka.rs`/`output/kafka.rs` 无命中）——企业环境接不了带认证的 Kafka，是入场券级缺口；延伸：全组件 TLS 核查、Secret 引用机制（为 Hub 阶段 4 Secret Manager 铺路）。**进展（2026-09-23）**：Kafka SASL/SSL 已合入（#1246，change `add-kafka-sasl-ssl` 归档）；Secret 引用机制已合入（`${env:VAR}`/`${env:VAR:-default}`/`${file:path}` + `$${` 转义，`EngineConfig::from_file` 与 `ConfigCandidate::parse` 物化时解析，change `add-secret-references` 归档，主 spec `secret-references`）。剩余：全组件 TLS 核查、Hub `secret:` scheme（阶段 4）。 |
| 3 | **① AI 轻量切口** | LLM/embedding processor（reqwest 调 OpenAI 兼容 API，列式批量天然友好）+ 向量库 output（qdrant/milvus/pgvector）；2026 行业主流叙事即 streaming + agentic AI（RisingWave 已全面转向，蓝海收窄但仍有时机）；README 宣传与实现的脱节是最大差异化机会。**进展（2026-09-23）**：`add-ai-vector-ingestion` 已合入——processor `embedding`（OpenAI 兼容 /embeddings，batch_size 分块，api_key 支持 secret 引用，追加 FixedSizeList(Float32) 列）+ output `qdrant`（REST upsert，vector/id/payload 列，5xx 重试 4xx 快败，loopback 绕过系统代理），最小 RAG 摄取管道闭环；`add-llm-processor` 已合入（processor `llm`：OpenAI 兼容 chat completions，逐行请求 + `futures_util::buffered` 有界保序并发，system_prompt/prompt_template 消息构造，api_key 支持 secret 引用，与 embedding 同鉴权/错误/loopback 语义），「LLM 补全 processor」从剩余清单划掉；`add-pgvector-output` 已合入（output `pgvector`：sqlx PgPool，向量/JSON 文本绑定 + `::vector`/`::jsonb` cast，id 列键 ON CONFLICT upsert，零新增依赖，SQL 生成为离线文本断言 + #[ignore] 真库测试）；选型评估记录：OTel trace 需全新 opentelemetry 依赖栈、独立立项。`add-vector-search` 已合入（processor `vector_search`：qdrant /points/search 逐行检索，有界保序并发，结果 JSON 数组文本列，与 embedding/llm 组成完整 RAG 查询管道示例 examples/rag_query_pipeline.yaml）；「查询侧语义检索」闭环（pgvector 查询侧按需后补）。`add-milvus-output` 已合入（output `milvus`：REST v2 `/v2/vectordb/entities/upsert`，向量/JSON payload/id 字段与 qdrant 同构，HTTP 200 + code!=0 判败语义有专测）——「向量库 output 扩展」至此 qdrant/pgvector/milvus 三后端齐备。**OTel trace 立项评估结论（2026-09-23，供专项立项取用）**：依赖选型 opentelemetry_sdk + opentelemetry-otlp(http-json) + tracing-opentelemetry；span 切面=统一内核 chain/task 循环 + Job 根 span + barrier 上下文传播，位于 `unified-execution-kernel` spec 保护的核心路径，须精读内核后单独立项；OTLP 配置挂 `observability` 节（endpoint/sampler/service_name）。`add-pgvector-search` 已合入（processor `pgvector_search`：逐行最近邻 SELECT，度量算子映射 cosine/l2/inner_product，SQL 文本断言 + #[ignore] 真库测试含失败路径）——「pgvector 查询侧」闭环，pgvector 与 qdrant 均为摄取+检索双完整后端。`add-hub-oidc-auth` 已合入（Hub 作为 OAuth2 资源服务器接受 IdP 签发的 JWT bearer：ES256/RS256 白名单 + iss/aud/exp 校验 + JWKS known-kid 缓存与节流刷新，claims 映射到既有 OperatorPrincipal 角色/scope 模型，静态凭据优先、未配置零行为变化）。**RBAC 本体（三角色 + 资源 scope 凭据文法 + operator_can_scope）此前已实现**（hub.rs parse_operator_credential，control-plane-identity spec），PLANNING 此前表述过时已修正。`add-milvus-search` 已合入（processor `milvus_search`：单次批量 data 数组检索、按位置映射归一化 id/distance/payload 键、code!=0 判败）——**三大向量库后端（qdrant/pgvector/milvus）均为摄取+检索双完整**。`add-data-plane-tracing` 已合入（OTel 专项落地：opentelemetry 0.28 线 + tracing-opentelemetry 0.29 + OTLP http-json 批量导出，`observability.tracing` 配置默认关闭，内核插桩 `job.run` 根 span + 每链 `chain.run` 子 span——跨 tokio 任务显式传递；batch/pool span 与跨节点传播为 Non-goal 留待 wire format 变更评审）——「OTel trace 专项」闭环，`add-hub-oidc-login` 已合入（浏览器授权码流：/auth/oidc/login+callback+logout，discovery、code 交换、8h 内存会话 + HttpOnly cookie，会话经 bearer() 回退参与既有 RBAC/审计）——「OIDC 授权码流」闭环；`add-console-oidc-integration` 已合入（公开 status 探测端点 + Console 401 自动跳转登录/Sign out 控件，静态 token 模式不受影响）——**OIDC/Console SSO 故事完整闭环**。`harden-test-stability` 已合入（稳定性专项：全量并行下偶发失败的根因排查与修复——remote 测试 5s 传播预算 → 30s；smoke/node_resource teardown 改「有界等待 + 显式 abort」对齐 fleet_readiness 模式，消除 ok 之后 teardown panic 导致的 exit=101 幽灵；smoke checkpoint 触发改等待期内周期重触发，条件等待 30s → 60s；tick 测试读门 600→1200ms 修复负载下空闲窗口消失，孤立复现 1/5 → 0/6；连续 3 轮全量 exit=0 验证）。`add-secret-scheme` 已合入（`${secret:NAME}` → `ARKFLOW_SECRET_<NAME>` 环境变量，`:-` 默认值，命名空间约定使凭据可独立审计与授权）；`add-hub-secret-dispatch` 已合入（`reconcile_rollouts` 分发时经 `resolve_candidate_payload` 按 Hub 环境预解析 `secret:` 引用，env:/file: 保持节点本地，解析失败 target failed；版本存储仍为引用原文）——**多节点中心化密钥模型完整闭环**。`add-wal-close-drain` 已合入（WAL 关闭排序专项落地：parked ack 在 close 后获 15s 有界 drain 窗口，前序 settle 则正常完成、超时回落既有错误路径，at-least-once 不变；确定性竞争测试以 Notify 协调无 sleep 依赖；example_equivalence WAL 预算 60→120s 并新增 recovery 文档优雅关闭节 en/zh）——「WAL 关闭排序专项」闭环，该偶发失败类已消除。另记录：`example_equivalence` WAL 关闭竞争在并行全量下偶发一次（孤立 5/5 绿），已由本专项修复。`harden-test-stability` 后续又定位并记录了 remote abort_all 的 spawn 饥饿残留（环境属性）。`harden-wal-drain-followups` 已合入（coderabbit 复审三项修复：drain 等待与截止时间竞速、竞争测试就绪信号化、spec 区分源失败/drain 超时路径）。`harden-wal-drain-followups` 三项复审修复已推送；`add-tls-support-matrix` 已合入（recovery 文档新增全组件 TLS 支持矩阵 en/zh，pulsar `pulsar+ssl://` 校验单测补齐）；PR #1247 coderabbit 二轮复审两项修复已推送（configuration 错误固定消息防泄露、remote 断连测试先等 failure 再轮询 aborted 标志）。`harden-wal-drain-followups` 三项复审修复已推送；`add-tls-support-matrix` 已合入（recovery 文档新增全组件 TLS 支持矩阵 en/zh，pulsar `pulsar+ssl://` 校验单测补齐）；`add-pulsar-tls-docs` 已合入（pulsar `pulsar+ssl://` 原生支持 + 校验单测 + 组件文档 en/zh）——全组件 TLS 核查完整闭环。`add-batch-spans` 已合入（`chain.batch` 批次级子 span：统一内核 `dispatch_data` 漏斗插桩——source 链直发、event-time 切片、interior 链非池路径全覆盖，属性 `rows`/`task`，operator 失败记为 span 事件带 `operator` id；`Instrument` 模式避免 guard 跨 await；三个 span 测试共享 OnceLock 全局 OTel exporter 消除 `set_global_default` 竞争）；`design-otel-wire-format` 评审级设计已产出（`openspec/specs/data-plane-tracing/design.md`：pool 传播方案 A=队列项携带 Span、跨节点=barrier envelope 携带 trace context、性能评估与四阶段实施计划）。`pin-pump-cancel-semantics` 已合入（pump void-write 取消语义固定：三个确定性测试——wire 写失败 abort 非 ack 且 pump Err、shutdown 后未决回执 abort 且帧先尽力送达、Acked 回执正常完成并清 pending；remote.rs 模块文档固化不变量，network-shuffle-data-plane spec 新增需求）。`add-cross-node-trace-propagation` 已合入（wire format 设计阶段 4 落地：`CheckpointBarrier.trace_context`（W3C traceparent，serde 双向兼容），`send_downstream` Barrier 分支注入、`handle_completed_barrier` 创建 `chain.barrier` span 并 set_parent 远端上下文；关键修正：trace 上下文不参与 barrier 身份比较（Eq 手写为 checkpoint_id+generation），否则全量下 7 个 barrier 测试因「expected==received 仍判 mismatch」而失败；追踪关闭字节不变、未开启节点透传；4 个新测试含真实 chain 循环端到端 parent 断言）。`add-llm-streaming-tool-use` 已合入（解挂流式 SSE/tool use：llm processor 新增 `stream`（SSE 增量聚合为整行文本，绕开非流式长补全超时）、`tools` 透传 + `tool_calls_column`（流式分片按 index 合并 arguments；未配置不追加列向后兼容）；tool-calls-only 响应 `content:null` 合法；schema 三属性同步、5 个新 mock 测试、llm.md en 更新；内核批次模型不变，逐 token 下游发射仍为 Non-goal）。剩余：Hub 高可用（远期）。**HA 子集评估（2026-09-23，对照 `openspec/specs/hub-ha/architecture.md`）**：阶段 1（SQLite→PostgreSQL）非有界子集——`storage.rs` 5204 行/52 个异步 API/actor 架构 + 迁移工具链，为周级工程，不宜在本 PR 内实施；阶段 2/3（DB 租约选主、自动接管）以阶段 1 为前置被阻塞；Agent 多 Hub 地址列表仅在多 Hub 存在后有意义（列为阶段 2 后续项）。HA 实施路线：待 PR #1247 合入后单独立项「add-hub-postgres-storage」（阶段 1），再「hub-lease-leader-election」（阶段 2）。**设计已产出（2026-09-24）**：`design-hub-postgres-storage` 归档，评审级设计见 `openspec/specs/hub-ha/postgres-storage-design.md`（StorageBackend async trait + actor FIFO 保持、17 表映射含 IDENTITY/COLLATE "C"、scheme 分派配置、migrate 子命令契约、双后端契约测试门控、六步实施分解）。 |
| 4 | **① 本地推理 + ④ 生态** | ONNX(ort)/candle 推理 processor（IoT 异常检测与 Modbus 场景契合）。**进展（2026-09-23）**：`add-public-benchmark` 已合入（issue #87 闭环：`cargo run -p arkflow --release --example benchmark` 一条命令复现，5 场景——linear-sql/groupby-sql/filter-project-sql/codec-json/state-backend，warmup+多轮取最优，markdown/JSON 双报告，不对性能数值断言；2 个 smoke 测试；docs/develop/benchmark.md en/zh）。同轮修复：组件注册幂等化——五个 `init()` 以 OnceLock+get_or_init 串行化，重复 init 不再因 duplicate registration 报错（修 benchmark 冒烟测试与 init 测试并行竞争）。**2026-09-24 修订：应维护者决策剔除 wasmtime 支持与 `wasm` processor（wasmtime 使 CI 构建时长翻倍且引入重量级依赖栈；沙箱化变换将来如需再以独立可选 crate 重新评估），组件/文档/示例/清单已移除，归档保留为历史**。**此前进展（2026-09-23）**：`add-wasm-processor` 已合入（processor `wasm`：wasmtime 24 沙箱逐行变换——NDJSON↔guest 原始内存 ABI（alloc/dealloc/transform，(ptr<<32)|len 打包），构建期校验导出面，fuel 计量默认 10M/行 + 线性内存上限 256MiB，trap/fuel 耗尽快败；5 个内联 wat hermetic 测试覆盖 echo 往返/常量输出解析/死循环截停/trap/缺导出；examples/wasm/echo.wat + 示例 yaml + 文档 en/zh + README）——issue #88 以插件化形态落地（引擎本体编译 wasm32 不可行）。ONNX/candle 缓行：无离线测试路径（需模型资产或原生库），待有模型资产策略后另立项。 |
| 5 | **Hub 平台阶段 2 穿插** | ~~Authorization Header~~ 已完成(v1);~~session token 短期化/轮换~~ 已完成(`harden-agent-session-credentials`,2026-09-13);~~Job 操作审计~~、~~命令延迟直方图~~ 已完成;剩余长稳/规模验证(5.2-9)与 RBAC/OIDC |

推荐逻辑：0-2 在 1-2 个月内把项目从「内核先进」推进到「能进企业生产」；3-4 打开差异化叙事。方向②打下的 CDC/Schema/EOS 底座恰是方向①「给 AI 供可靠数据」的叙事衔接点——两条线是承接而非切换。

### 7.5 Kubernetes 交付分层与 operator 触发条件（2026-10-03 写死）

Kubernetes 交付面按三层推进，**operator 的触发条件在此写死，未触发前不写一行 operator 代码**：

| 层 | 交付物 | 状态 |
| --- | --- | --- |
| 1 | engine-only Helm chart（`mode: standalone \| agent`）：透传式 config、\${env:} 密钥、单副本 Recreate、数据面端口 + headless Service、OCI 发布 `ghcr.io/arkflow-rs/charts/arkflow` | ✅ `add-helm-chart` 归档（issue #1225 已回复） |
| 2 | Hub/Console 容器化（`arkflow-server`/`arkflow-console` 镜像）+ 伞形 chart（`mode: control-plane`：Hub + Console + 共享凭据 + 可选 chart 内 agent，SQLite-on-PVC 默认 / Postgres 可选） | ✅ `add-control-plane-chart` |
| 3 | 瘦适配 operator：CRD → Hub API **纯翻译层** | ⏸ 触发条件未满足，见下 |

**operator 触发条件（写死）**：出现**真实的 GitOps/CRD 需求信号**——例如 issue 跟踪里有用户明确要求以 `kubectl apply`/ArgoCD/Flux 管理 ArkFlow 工作负载，或企业部署提出 CRD 集成。信号出现前不立项。

**触发后仍不可违反的设计红线**（已写入两份提案的 Non-goal，未来立项时复制进 spec）：
- operator **永不做调度/放置决策**——Hub 是唯一 reconciliation 大脑（`control-plane-reconciliation` spec 的 generation/Intent/Attempt/Convergence 语义不容第二处实现）；
- 明确拒绝 Strimzi 式全功能 operator（双大脑反模式）；形态仅限「watch CR → 调 Hub API → status 写回」的翻译层；
- 若未来引入 kube-rs 依赖，须独立立项评估依赖面。

### 7.4 本次探索同步修复的文档缺口

- `docs/docs/configuration/1-top-level.md` 补 `jobs` 字段与 JobSpec 文档（此前零覆盖）；
- `docs/docs/control-plane/http-api-v1.md` 补 Job API 路由（此前零覆盖）；
- `docs/docs/concepts/7-distributed-jobs.md` 显式声明 7.2 节的链共置/无 shuffle 边界。

---

## 八、能力完备性评估与补齐计划（2026-09-25）

> 源起：以「分布式能力是否完备」为题的系统性评估——对照 Flink 作业模型，逐项核实代码与 `openspec/specs/`。本节沉淀评估结论与补齐 roadmap，避免重复调研；各 change 立项后细节仍由 OpenSpec `changes/` 与归档 specs 承载。

### 8.1 评估结论

**总体：不完备，但缺口是「已知且被规格诚实记录」的，不是烂尾。数据面原语、容错语义、工程化质量接近一线水平；核心空白集中在流-流 join、控制面高可用、自动扩缩容三处。** 当前适用画像：单集群、作业级并行、无双流关联的管道场景（ETL/清洗/enrichment/向量管道）；尚不能替代通用流计算平台承担双流关联类核心业务。

已完备部分（规格 + 实现 + 测试三重覆盖）：

- 事件时间：分区级 watermark、窗口迟到行为显式定义、滑动窗口覆盖所有包含窗口、迟到事件专门路由边、非法时间戳不无限持有（`event-time-processing`）。
- 状态与容错：keyed state 后端、版本化状态格式、state journal 版本围栏、checkpoint 恢复（源位置 + 全部分区 watermark 一并还原）、WAL（含 S3）、端到端有界背压（含跨节点边沿 TCP 反压）。
- 投递语义：Kafka L2 事务 exactly-once（`read_committed` 原子可见、zombie producer 围栏、事务 id 稳定性契约）+ 诚实边界声明（事务提交后、offset 提交前崩溃的残留重复需下游幂等吸收；该边界后由同进程 L3 消除，见第八节）。
- 分布式运行时：代数围栏（exactly one live runner）、资源感知放置、opt-in 压力再均衡（带冷却防抖）、网络 shuffle（key-group 路由稳定、Ack 三态镜像回执、fail-closed）。
- 运维面：savepoint、Hub 生命周期 API、OIDC/RBAC、节点资源上报、Web 控制台、benchmark 套件。

缺口清单（按严重程度，均已核实）：

1. **流-流 join 完全缺失**：`OperatorKind::Join` 在 Job DAG 校验中被直接拒绝（`crates/arkflow-core/src/job.rs:574` "Join operator is not supported by the distributed runtime"）；而 stream 编译器拒绝 legacy join buffer 时却引导用户「declare a Job DAG with an explicit join operator」（`stream_compiler.rs:117`）——**两条报错互相打架，指引是死路**。SQL processor 仅支持批内对临时表 join；v1 时代的 `streaming_sql.rs` 已随内核重建消失。
2. **Hub 无 HA**：单实例 SQLite 单写者、无故障转移；阶段 1 设计文档已产出（`openspec/specs/hub-ha/postgres-storage-design.md`），实施未启动。
3. **无自动扩缩容**：全仓库无 rescale/autoscale 命中；唯一手段是 opt-in 压力再均衡——整作业粗粒度迁移，并行度不变，无 key 状态重分布。
4. **跨节点链路体验粗糙**：远程边 fail-closed、无透明重连（断链 = 作业失败重放置，网络抖动即恢复风暴）、失败发现延迟一个 drain 超时（无主动 Failed 回执）、at-least-once（下游需容忍重复）。
5. 次要：exactly-once 仅覆盖 Kafka sink（其他输出靠 `write_batch` 原子性约定 + 重放）；split placement 需显式开启（默认整作业落单节点、靠源分区并行）。

### 8.2 补齐 Roadmap（价值优先序）

```
P0  fix-join-error-guidance        修复自相矛盾的 join 报错指引      独立，半天级
P1  add-hub-postgres-storage       Hub HA 阶段 1（存储迁移）         设计已产出，周级
P1  add-stream-join-operator       双流 keyed join（内核算子）        最重；与上行可并行
P2  harden-shuffle-recovery        网络 shuffle 恢复体验             依赖 shuffle 现状稳定
P2  add-job-rescale                并行度变更 + key 状态重分布        建议 join 之后
P3  eos-l3-and-transactional-sinks offset 进事务 + 更多事务 sink      独立，随时可插
```

### 8.3 各项要点

#### P0 — fix-join-error-guidance（立即，小 change）

- **Why**：报错指引互相矛盾且是死路（见 8.1-1），用户撞墙时得到错误导航。
- **What**：两条报错统一为诚实表述——双流 join 暂不支持，给出可行替代（SQL processor 临时表 join / 借 Kafka 重分区共置）；`docs/docs/concepts/7-distributed-jobs.md` 同步声明边界。
- **Impact**：`stream_compiler.rs:117`、`job.rs:574` 错误文案 + 分布式文档边界声明。

#### P1 — add-hub-postgres-storage（设计已就绪，唯一「设计完成待实施」项）

- **Why**：控制面单点是生产化最大阻塞；评审级设计已归档（StorageBackend async trait + actor FIFO 保持、17 表映射、scheme 分派、migrate 子命令契约、双后端契约测试、六步实施分解）。
- **What**：按 `openspec/specs/hub-ha/postgres-storage-design.md` 实施；完成后再评估阶段 2（DB 租约选主、自动接管）。
- **Capabilities**：修改 `hub-ha`。

#### P1 — add-stream-join-operator（最重）

- **Why**：双流 join 缺席是最重的能力短板，也是「轻量错位」叙事下用户最先撞到的墙（enrichment / 实时合并）。地基已齐：keyed state、watermark、事件时间门控、barrier checkpoint 全部就绪，只缺算子本体。
- **What**：统一内核实现 keyed equi-join——watermark 驱动的 windowed/interval join 语义，双侧 keyed buffer + 迟到清理，状态走 keyed-state-backend 并参与屏障快照；Job DAG 放开 `OperatorKind::Join` 的同时 Stream 侧提供声明式入口。
- **Non-goals**：temporal join（维表 lookup）、非 equi-join、跨节点 shuffle join（后续）。
- **Capabilities**：新增 `stream-join-operator`；修改 `stream-config-compilation`。
- **战略注记**：与 1.3 节「避开 RisingWave/Arroyo 主场」存在张力——界定为「keyed 窗口 join 的够用实现」而非对标 Flink join 家族；temporal/lookup 形态留 backlog。

#### P2 — harden-shuffle-recovery

- **What**：① 有界窗口内有限次透明重连（幂等握手）；② 主动 Failed 回执，把失败发现从一个 drain 超时缩短到即时；③ 远程边 dedup（借 checkpoint seq），把 at-least-once 收敛到 effectively-once。
- **Capabilities**：修改 `network-shuffle-data-plane`。

#### P2 — add-job-rescale

- **What**：savepoint → 变更 `parallelism` → 从 savepoint 恢复（key-group 重映射 + 状态重分布）；与既有再均衡策略衔接。
- **Capabilities**：新增 `job-rescale`。

#### P3 — eos-l3-and-transactional-sinks

- **What**：Kafka→Kafka `send_offsets_to_transaction`（源 offset 进 producer 事务，消灭「提交后-偏移提交前」残留重复，闭环 L3）；sql output 按方言的事务批次。
- **Capabilities**：修改 `exactly-once-output`。

### 8.4 与既有路线的关系

- P1（Postgres）即 7.3 序 5 已排的 HA 路线，本节确认其优先级与前置关系不变。
- P1（join）为本次评估**新增项**，7.3 未收录——1.1 节「SQL 处理支持 Join」指批内临时表 join，此前掩盖了双流 join 的真实空缺。
- 其余项（EOS L3、shuffle 体验）在既有 backlog 中已有踪迹，本节按完备性视角重排优先级。

### 8.5 补齐进度（2026-09-25 全部闭环，分支 capability-completion-plan）

全部六项以 openspec 全流程（propose → apply → verify → archive）在同一分支交付：

| 计划项 | 交付 change | 状态 | 备注 |
| --- | --- | --- | --- |
| P0 fix-join-error-guidance | `fix-join-error-guidance` | ✅ 归档 | 两条报错统一为诚实指引；specs（stream-config-compilation MODIFIED、streaming-job-api ADDED）同步 |
| P1 add-hub-postgres-storage | `add-hub-postgres-storage` | ✅ 归档 | 按既有评审级设计全量实施：StorageBackend trait（52 方法）、PostgresBackend（sqlx，?N→$N 运行时重写共享 SQL 文本）、scheme 分派、`arkflow-server migrate` 子命令、PG 门控契约测试（`ARKFLOW_TEST_POSTGRES_URL`）；SQLite 行为零变化（184 server 测试绿） |
| P1 add-stream-join-operator | `add-stream-join-operator` | ✅ 归档 | 统一内核 keyed interval join：`executor/join.rs`（watermark/容量双界、`l_*`/`r_*`/`join_key` 输出、重放重建状态）；侧别按生产者声明（`left_from`/`right_from`）——通道顺序是内核内部细节；8 单测 + E2E + 实跑验证（examples/job_join.yaml 真实输出）。附带修复：Job SourceSpec/SinkSpec 一等 `codec` 字段（修复 jobs_local 既有运行时缺口）。新 capability spec `stream-join-operator` |
| P2 harden-shuffle-recovery | `add-remote-failed-receipt` | ✅ 归档（第一增量） | Ack 回执扩展四态（+Failed）：下游处理失败即时中止上游分支，drain 超时降级为丢帧兜底；fail-closed 不变。透明重连与远程边去重仍留 backlog（协议状态机工程） |
| P2 add-job-rescale | `add-job-rescale-guard` | ✅ 归档（正确性守卫） | 调研结论：keyed 状态命名空间内嵌 task id，并行度变更=静默状态失联；真 key 重分布需逐算子状态键解码（窗口键内嵌 window_start），独立立项。本变更交付恢复侧任务集兼容性守卫（显式失败替代静默空状态） |
| P3 eos-l3-and-transactional-sinks | `add-sql-transactional-batch` | ✅ 归档（SQL 增量） | SQL output `write_batch` 单事务原子（双方言）；Kafka L3 明确延后——`send_offsets_to_transaction` 需输入侧 cgm 经 ack 链交接（跨组件协议改造），理由入档 exactly-once-output spec |

**验证**：`cargo test --workspace --all-targets` 全绿、clippy 无新增告警、`pnpm docs:check` 通过（138 页/49 组件）、examples 清单与 snippets 校验通过、join 示例实跑验证。

**二轮补齐（2026-09-25 同日，三项延后子项全部交付）**：

| 子项 | 交付 change | 状态 | 备注 |
| --- | --- | --- | --- |
| 远程边透明重连 + seq 去重 | `add-remote-transparent-reconnect` | ✅ 归档 | 预算内重拨（默认 5 次）+ 未回执帧原 seq 重放；接收端投递级去重（重复帧丢弃并镜像补发 Acked）——重连路径 effectively-once；接收端丢连宽限（10s）内重注册抑制失败；`reconnect_attempts=0` 保留逐位旧的立即 fail-closed |
| 真 key 重分布 rescale | `add-job-rescale` | ✅ 归档 | `JobSpec.rescale` 显式声明后跨任务集恢复：按状态键编码白名单还原路由哈希输入（窗口剥 window_start / Stateful 剥类型前缀），key-group 归属重写命名空间；未声明仍走守卫 fail-closed；不可解码键显式失败 |
| Kafka L3 | `add-kafka-l3-transactional-offsets` | ✅ 归档 | 进程内组注册表交接 ConsumerGroupMetadata；输入 transactional_offsets 停用本地 store；输出 offset_commit_group 从批次元数据推导位点，send_offsets_to_transaction 折入事务；真实 broker 端到端验证（同组零重投递，kafka_eos 5/5） |

**三轮 CR 修复（2026-09-25 同日）**：深度 CR + 活库实证后修复四项——PG `record_audit` 错表/NULL 匹配（改 `RETURNING`）与裸 `?` 占位符穿透方言改写（乐观并发路径）两个 P1（门控套件首次对真库运行时实证，套件自身的三处断言笔误一并修复并补乐观并发/幂等复用用例）；重放去重镜像回执违反处理门控不变量（改会话级回执路由，镜像整体删除，`fix-remote-replay-ack-semantics`）；L3 注册表强 Arc 与规格相悖（改 Weak + async 读，`fix-l3-registry-lifecycle`）。顺修 P2 两项（try_read 假性失败、重放保留无门控）。

**四轮 CR 修复**：会话回执槽位清空竞态（same_channel 守卫）与转发器关停监视（fix-session-receipt-lifecycle）；迁移自引用 FK 父母先行行序（fix-migrate-self-reference-ordering）；L3 与分区指派组合的构建期显式拒绝（fix-l3-assign-mode-validation）。

**剩余边界（更新）**：~~远程边透明重连与去重~~、~~真 key 重分布~~、~~Kafka L3~~ 已闭环；仍开放：temporal/outer join、Hub 阶段 2（选主）、~~L3 的跨进程配对~~（2026-10-22 `add-kafka-l3-placement-affinity` 闭环：分布式 Job 经 builder 放置亲和钩子把配对钉到同节点，Hub/Agent 双侧校验 fail-closed——注意闭环的是"分布式 Job 可用 L3"，真正的跨进程配对仍无语义（拆分即拒、从不执行），跨节点元数据协议仍 Non-goal——CGM 可经 librdkafka FFI 跨进程重建的可行性结论留档该 change design）、远程边去重的处理级残留（投递级已覆盖）。

---

## 九、v1.0 就绪度代码审查与修复 roadmap（2026-09-29）

> 源起：以「能否发布 v1.0」为题的两轮深潜——第一轮发布就绪度（四道 CI 门禁实测全绿 + 发布工程盘点），第二轮纯代码层（执行内核/并发纪律/持久化正确性/控制面/插件层/core API 面/console 七路深潜，全部论断带 file:line）。**详细修复清单见 `openspec/CODE_REVIEW_2026-09-29.md`（12 个 P1 + 分层 P2/P3 + 五个修复批次），本节只存总纲；各项立项落地后从该清单划掉。**

### 9.1 总体结论

- **技术内核已达 v1.0 水准，发布工程与插件层未就绪**。质量排序：内核执行器 > 持久化本地后端 ≈ 并发纪律 > 控制面领域逻辑 > console > core API 外壳 > **插件层（质量断层）**。
- 关键洞察：openspec 规格与测试覆盖重心全在内核/控制面（近三个月演进重心），而插件层（用户真正接 Kafka/MQTT/Pulsar 之处）契约纪律失控——14 个 input 中 6 个违反 `Input::read` 取消安全契约，静默丢消息属常规路径。
- **8.5 节「剩余边界」部分过时**：outer join（#1266）与 Hub 阶段 2 选主（#1264）已闭环；但 #1264 的 fencing 承诺未兑现（epoch 不上写路径，P1-2）。

### 9.2 12 个 P1（均已核实，P1-1 为运行时实证）

S3 WAL 异步路径必崩（tokio 嵌套 runtime panic，实测复现）｜租约 fencing epoch 纸面围栏｜remote 去重竞态（无条件 insert 非 max）｜Kafka L3 行级 topic 归因错误（多源图丢数据）｜6 input 取消安全违例｜SQL processor 池泄漏→4 错静默挂死｜Pulsar output 功能损坏（build 无 topic + fire-and-forget）｜multiple_inputs 重连任务翻倍+热循环+无界通道｜batch/memory buffer 失败与关闭路径丢数据｜HTTP input bind 失败被吞｜Pulsar input ack 活锁｜Console operator token 内联进公开 bundle。

### 9.3 修复批次（合计约 3-5 周，详见 CODE_REVIEW 文档）

1. **批次 A 数据正确性**：S3-WAL、remote 去重、L3 归因、input 取消安全、SQL 池、buffer 丢数据。
2. **批次 B 组件可用性**：租约 epoch、Pulsar output/input、multiple_inputs、HTTP bind、console token 链。
3. **批次 C API 面收缩**（v1.0 semver 前一次性） ✅ 2026-10-05 已落地（`shrink-core-api-surface`）：pub item 修剪（318→221 顶层，139 降级 + 死代码删除 + 测试专用项 cfg(test) 门控）、5 个 builder trait `Option<&String>`→`Option<&str>`、删 Pipeline（此前已删）/dead Error variants、`HealthCheckConfig`→`NodeConfig` 改名拆分（serde flatten，YAML 逐字节不变）、`resolve_candidate_payload` 迁 server、`Temporary::get` 不泄漏 `ColumnarValue`。
4. **批次 D P2 高优** ✅ 2026-10-05 已全部落地（`fix-checkpoint-round-timeouts` / `fix-runtime-manager-races` / `fix-input-name-invariant` / `harden-operator-auth-middleware` / `fix-control-plane-quick-wins` / `fix-console-p2-batch` 分批交付 + `fix-review-p2-remainder` 收尾（PR #1301/#1302，30/30））：内核无界缓冲/超时、RuntimeManager 两并发缺陷、认证中间件化+401 矩阵测试、Error Boundary、文档脱节批全清。**至此批次 A-E 全部闭环，v1.0 前置清零，可直接打 v1.0。**
5. **批次 F P3 结构债** ✅ 2026-10-05 已落地（四 change 全流程归档：`refactor-p3-misc-batch`（init 失败可重试/断点续跑、checkpoint worker 化、SQL 重写缓存、watcher watch 通道唤醒、console 三项+ESLint 门禁）；`refactor-storage-delegation`（storage_ops! 宏表五层样板 ~1.9k 行收敛、DB schema 版本号 SQLite/PG；ControlPlaneStore 委托层因 async_trait 嵌套宏限制保持手写）；`refactor-executor-file-splits`（remote.rs 7.3k→`remote/` 7 文件、window.rs 7.5k→`window/` 5 文件、三个兼容壳删除）；`refactor-server-file-splits`（lib.rs 11.3k→24 行+`api/` 9 模块、agent.rs 9.1k→`agent/` 7 模块，字符串命令协议逐字保留）。~~仍开放（Non-goal 划出）：字符串命令协议强类型化、CheckpointHook 拆解、hub/ 子模块 `use super::*` 显式化~~ → ✅ 2026-10-06 全部闭环（`refactor-batchf-structural-debt` 三步交付：①hub/ 18 子模块显式导入+hub.rs glob 再导出删除；②`AgentCommand`/`HubOperation.operation` 改 `AgentOperation` 封闭枚举——自定义 serde wire 字节零变化、`Unknown(String)` 无损回退保留 fail-closed 文案、Agent 分发穷尽 match、job/config payload 类型化构造器错误文案逐字节保留、存储 DTO 边界保持 String；③`CheckpointHook` 拆为 CheckpointHook+EventTimeBinding+ChainHooks，单关注点助手签名收窄。三步各自全绿：server 414 / core 1,135 / workspace CI 形态全量+clippy+fmt）。验证：四批各自 `cargo test`（core 1,111 / server 397+集成）+ clippy/fmt + console 五件套全绿，收尾跑 CI 形态全量。）
5. **批次 E 发布工程** ✅ 2026-10-04 已落地（`release-engineering-batch-e`；~~发 0.6 释放积压~~ 2026-10-04 曾决策作废（随 v1.0 一次性释放），**2026-10-06 恢复——先发 0.6**，见 9.4 发版决策修订）：release.yml（tag 校验 + linux/macOS 四平台二进制 + GitHub Release + crate `publish --dry-run` 校验）、rust.yml fmt/clippy 门禁、CHANGELOG.md/SECURITY.md、reference/versioning.md 版本策略与升级指南（en/zh）、cli.md `arkflow-server` 章节、distributed-jobs 运营上限（en/zh）；插件层契约合规测试框架已随 P1-5 提前落地。

### 9.4 发布路径判断

批次 A+B 完成前不建议宣传 at-least-once 以外的可靠性语义；批次 A-E 全部完成即可打 v1.0（当前瓶颈是插件层与内核的质量断层，不是版本号或流程）。

> **发版决策（2026-10-04，维护者确认）**：不先发 0.6 中间版，v0.5.0 以来的全部积压随 v1.0 一次性释放。批次 E 中「发 0.6」一项作废，其余子项（release 自动化、CHANGELOG/SECURITY.md/版本策略、CI clippy/fmt 门禁、`arkflow-server` CLI 与 MAX_NODES 用户文档）不变；发布顺序变为：批次 E（除 0.6）→ 批次 C → 直接打 v1.0。
> **修订（2026-10-06，维护者确认）**：撤销「直接打 v1.0」，**先发布 0.6.0**，v1.0 推后另行决策。批次 E 各子项（release 自动化、CHANGELOG/SECURITY.md/版本策略、CI 门禁、`arkflow-server` CLI 与 MAX_NODES 文档）保持有效；发布顺序变为：批次 A-F 已全部闭环 → workspace 版本 bump `0.6.0` + CHANGELOG `[Unreleased]` 定稿为 `[0.6.0]` → CI 形态全量验证 → 打 tag `v0.6.0`（release.yml 自动出四平台二进制与 GitHub Release）→ v1.0 时机与范围待后续决策。

---

## 十、热路径性能审计与分批优化（2026-10-07）

> 源起：codec 解码栈闭环（Avro 列式 +4.7~8.7×、Protobuf ×18.5、Arc 缓存）后的四路热路径审计（codec / 执行内核 / processor+MessageBatch / input-output IO），结论按梯队沉淀于此，避免重复调研；各批落地后从对应条目划掉。

### 10.1 审计基线（release，本机）

linear-sql 676K rows/s、groupby-sql 832K、filter-project 849K、codec-json 往返 1.7M、avro-decode w5/w25/w100 = 1.05M/396K/109K。关键事实：Kafka input 每次 read() 只取一条消息（input/kafka.rs:413），Kafka→Kafka 下所有"每批"开销实际是"每条"频率（批粒度放大器）。

### 10.2 优化点梯队清单

**第一批（机械修复，change `optimize-hotpath-mechanical-batch`，2026-10-07 实施）**：
1. ✅ 独立 protobuf codec/processor decode 接入现成 `ProtobufBatchConverter`（codec/protobuf.rs、processor/protobuf.rs；schema_registry 路径已实测 ×18.5）；
2. ✅ 窗口算子行循环内整列 cast 的 O(n²)（operator.rs accumulate，Int8/16/32、UInt* value 列每行每窗口成员重 cast 整列）→ 批前一次 `BatchValueColumn` 规整；
3. ❌（已实测剔除）SQL SessionContext `target_partitions=1`：审计初判千行小批可省 RepartitionExec+concat 固定开销，实施后同机四轮实测 groupby-sql -11%、filter-project -12%（linear 噪声内）——多分区给聚合提供**查询内跨核并行**（partial aggregate 并行），收益超过 spawn/concat 开销；已回退。**后续重估必须以 EXPLAIN 物理计划对比立项，不得直接改配置**；
4. ✅ `ChainHooks.chain_metrics` 构建期解析一次（原每批 2 次 `KernelMetrics::chain()` = Mutex+String alloc+BTreeMap 查找；task.rs/kernel_handle.rs 两个 hook 构造点接线，worker pool 同步传）。

**第二批候选（各自独立 change）**：
- ~~JSON 双遍解析 + 零 schema 缓存~~ → ✅ `optimize-json-decode-inference`（2026-10-08）：出批改 `build_decoder()` + 按行数估计容量的单次 flush（删 1024 行分块 + concat 拷贝；多记录挤一行回退块拼接兜底）；推断趟以借用树（`CowValue`）逐行镜像上游 `InferredType` 状态机（不物化 Value 树，差分测试钉死 schema 逐字节等价 + 失败集一致；合并容器与上游同为 IndexMap/IndexSet，配 Fx 快速哈希器——coderabbit 复审指出的宽记录 O(f²) 查找已修，窄记录从纯 Vec 的 1.77M 退到 1.52M 是 O(1) 查找的合理代价）。release 计时（`json_decode_timing`，200k 行）：4 列 1.52M vs 0.98M rows/s **≈1.55×**；200 列宽记录 31.6K vs 23.9K rows/s **≈1.33×**（两侧瓶颈均在 200 列 tape 解码本身）。**schema 缓存经实测否决**：tape 解码对 Int64 列遇浮点是 `NumCast` 静默截断（`1.5→1`）而非报错，错误回退检测不到该漂移；投影列集固定也不安全；任何精确漂移检测需一次与推断等价的扫描——两趟（廉价推断 + tape）为精确语义下的最优形态。benchmark 新增 `json-decode` 场景；
- ~~Kafka input 逐条出批~~ → ✅ `optimize-kafka-input-batching`（2026-10-07）：read() 改「阻塞 recv 首条 + `now_or_never` 无挂起点排空」（`batch_max_rows` 默认 1024 / `batch_max_bytes` 默认 8 MiB 双上界，=1 回退逐条），元数据一次重建（core 新增 `attach_row_source_metadata` 逐行助手），codec 每批一次解码 + 行数不符回退逐 payload 保对齐，ack 按 (topic,partition) 连续段（undo 整段重投）。release 计时（`kafka_batch_assembly_timing`，200k 行含 key/timestamp/headers 元数据）：批组装 8.87M rows/s vs 旧逐条 7×重建链 135K rows/s，**≈65.6×**（批组装路径；端到端收益受 IO/下游摊薄）；取消安全契约保持（排空为非 async 函数，编译器强制无挂起点）；
- ~~窗口算子每批全量状态快照（operator.rs runtime_snapshot `buffers.clone()` ∝ 打开窗口数，高基数天花板）+ `extract_keys` 每行 String ×2-3 次/批 + accumulate 行循环 3-4 次 String clone/BTreeMap 查找~~ → ✅ `optimize-hotpath-mechanical-batch-2`（2026-10-14）：状态键 `String`→`Arc<str>`，accumulate entry 单趟，`runtime_snapshot` 改仅 touched 窗口 before-image（回滚等价、分配不随打开窗口数增长）；
- ~~event_time_gate：classify_row 每行 3-5 Vec 分配、split_by_physical_partition 每行 format!/to_owned~~ → ✅ 同 batch 2（scratch 复用 + 每批 distinct 分区构造一次身份）。**审计修正**：`collect_outcomes` 全 Emit 批在 arrow-select 58.4 已走 `IterationStrategy::All` 零拷贝切片，"全批深拷贝"原述过时；~~仅混合结果组仍按组拷贝，收益不明确，观察 profile 后再定（batch 2/3 均列为 Non-goal）~~ → ✅ 2026-10-18 `optimize-hotpath-mechanical-batch-4` 实测定夺不做：`event_time_gate_group_copy_timing`（release）实测 2 组分拆拷贝（与真实形状同构：2048 行源 × 两组全量掩码各一次）≈4.7ns/行（裸 filter：all-true 0.15µs/批 vs 分拆 9.7µs），端到端占比 ≈0.32%，每行跨组恰好拷贝一次已是分拆下界，连续段 slice 化不值得加分支——证据留档该 change results；
- ~~SQL processor 物理计划每批重建~~ → ✅ `cache-sql-physical-plan`（2026-10-14）：SwapBatchTable 改懒 `DataSource`（执行期读槽），physical 按池化上下文+schema 缓存；重执行经定向刷新（仅重建带一次性态节点：repartition/join/sort 家族，0.4μs/批 vs create_physical_plan 74.5μs/批），`now()` 时间折叠与 WITH RECURSIVE 排除。隔离 1.59x/1.34x（aggregate/filter-project），端到端 linear/groupby/filter-project +1.7%/+1.8%/+6.8%。坑：二次执行必须刷新（RepartitionExec 通道态 panic）；TopK 动态过滤由 SortExec::reset_state 重建；官方 reset_plan_states 全树重建慢于定向刷新；计时臂标签传反曾致假阴性，阶段分解计时定位；
- ~~protobuf encode 逐 cell `set_field_by_name`~~ → ✅ batch 2：每列 `FieldDescriptor` 预解析，逐 cell `set_field`，输出字节级一致；
- ~~debezium 每消息 3 次 JSON 遍历 + before 深拷贝~~ → ✅ `optimize-hotpath-mechanical-batch-3`（2026-10-17）：单趟借用解析（`CowValue`，补 `Serialize`）→ 原地扁平化（before 先序列化后 move）→ 值域推断（复用 `infer.rs` 同一 `InferredType` 内核，`infer_schema_from_objects`）→ 值域 builder 解码（新 `component/json/values.rs`，角点对齐 arrow-json 默认 tape 语义：严格类型、Int64 列浮点截断、缺失字段 null、struct/list 递归），消灭重新序列化与解码侧二次解析。14 条差分语料 schema+值逐字节等价、失败集一致。release 计时（`debezium_decode_timing`，200k 行）：329.8K vs 121.1K rows/s **≈2.72×**。关键前置事实：serde_json 全图启用 `preserve_order`（Cargo.lock 依赖 indexmap），`serde_json::Map` 与 `CowValue` 同为插入序，列序天然一致；
- ~~VRL 每行独立 MessageBatch + 每格 key String~~ → ✅ 同 batch 3：输出行扁平化为单批（`ProcessResult::Multiple` 分支删除；字段并集首现序、首个非 null 值定型、逐行 `require_row_object` 守 D4 显式报错——合并后非首行标量不得退化为全 null 行），`message_batch_to_vrl_values` 改借用消灭整批 clone。release 计时（`vrl_merge_timing`，200k 行）：2.54M vs 483.7K rows/s **≈5.26×**。**审计修正**：vrl 0.36 `KeyString(String)` 为 String 支撑，每格键分配为值模型固有，不可消除、不立项。语义收窄（单输出批）以 `vrl-processor` spec delta + vrl.md en/zh 钉死；
- ~~SQL output 逐 cell async 转换 + 三重深拷贝~~ → ✅ 同 batch 3：转换 sync 化、每列 downcast 一次（`column_values`）、按列构建后单趟 transpose（`batch_rows`），消灭整批 `clone()`、`chunks().to_vec()`、事务路径 `rows.clone()`（改借用绑定 `&str`；sqlx 0.9 `QueryBuilder<DB>` 无生命周期参数、绑定值立即编码）。`columnar_rows_match_per_cell_oracle_exactly` 0/1/3/7/64 行 × 18 类型逐值相等。release 计时（`sql_output_conversion_timing`，3.6M cells）：36.7M vs 22.4M cells/s **≈1.64×**（转换本身；真实写入受网络摊薄）；
- ~~Kafka output 冗余 to_vec + 逐条 send_futures mutex；stdout 每行 2 syscall~~ → ✅ batch 2（删冗余拷贝、tokio Mutex→std Mutex、flush/close 有界并发观察回执；stdout `BufWriter` 整批一次落盘）。**审计修正**：Kafka 事务路径为每 `write_batch` 1-2 次 broker 往返而非"每条两次"，不立项；
- ~~小项：generate input 每条 clone 相同 context、memory buffer 写锁内全队列求和、partitioned 路由 per-subtask 全批重扫、fanout_ack 状态机 3n+3 次分配、TrackingAck 每源批 tokio Mutex~~ → ✅ 全部随 batch 2 闭环（模板预计算/解码一次按行复制、增量计数 O(1)、单趟按哈希分组 + 每子任务一次 gather、`Box<[BranchFlags]>` 打包降到 ≈n+3、std Mutex + `inner.ack().await` 移出 guard）。

**第二批候选至此全部闭环**（Avro L2 阻塞项与 event_time_gate 混合组观察项已随 `optimize-hotpath-mechanical-batch-4`（2026-10-18）收口，见 10.3 修订）。

### 10.3 已阻塞项（2026-10-18 全部收口）

- ~~Avro L2 reader 复用：apache-avro 上游 API（`decode_internal` 私有、reader 只收借用型 `ResolvedSchema`），需上游 owned-reader PR~~ → ✅ 2026-10-18 `optimize-hotpath-mechanical-batch-4` 闭环——**"阻塞"只对跨批长生命周期缓存成立，批内作用域复用不需要上游**：`GenericDatumReader::read_value` 接收 `&self`（0.22 reader/datum.rs:132），`SchemaRegistryCodec::decode` 改两段式（pass 1 逐消息 parse+resolve 保持历史错误顺序，pass 2 逐消息解码、`AvroValueReader` 按 id 构建一次复用），隔离 A/B +41.7%/+12.8%/+6.7%（w5/w25/w100），官方套件 avro-decode 1.05M→1.71M / 396K→442K / 109K→116K rows/s；错误顺序钉死测试保持绿。仅剩的"跨批 reader 缓存"仍需上游 owned-reader API，不再立项（收益已被批内摊销覆盖大半）。

---

## 十一、控制面能力缺失盘点与补齐 Roadmap（2026-10-24）

> 源起：以「控制面有哪些能力缺失」为题的系统探查——两路全量扫描（`arkflow-server` 代码面 + `console/` 前端面）交叉本文件与 `specs/` 核实，全部论断带 file:line。结论沉淀于此避免重复调研；各 change 立项后细节由 OpenSpec `changes/` 与归档 `specs/` 承载，落地后从 11.4 表划掉。

### 11.1 总体结论

控制面完成度高：`arkflow-server` 约 5.6 万行（其中约 2.2 万行测试）**非测试代码无一处 TODO/FIXME/unimplemented 标记**。缺口形态是「能力维度整体未建」或「后端已有、Console 未消费」，不是代码里的洞。盘点时 `openspec/changes/` 为空，下列缺口均无在建工作覆盖。

### 11.2 后端能力缺失（需立项）

1. ~~**节点标签体系**~~ → ✅ 已由 #1336（`add-node-labels`）落地：Hub 管理标签 + 列表过滤 + selector rollout；剩余「按标签批量流命令」「标签分组审批策略」仍开放。
2. ~~**告警/webhook/事件订阅**~~ → ✅ 已由 #1338（`add-alerting-webhooks`，2026-10-25 归档，新 spec `webhook-alerting`）落地：订阅全量替换 + 前缀过滤转发 + HMAC 签名 + 退避重试 + 连续失败自动暂停 + leader-only 投递 + Console Settings 管理面。5.7 阶段 4 中 Slack/邮件原生通道仍开放（可经 webhook 接入）。
3. ~~**控制面限流**~~ → ✅ `add-control-plane-rate-limiting` 已于 2026-10-31 归档：两 API 面按 operator 凭证/浏览器会话与 Agent 节点身份分桶，429 + Retry-After、有界桶表及拒绝计数器；#1346 补身份 keying。per-principal 资源配额在立项时由维护者明确从范围中移除，不作为本轮遗留。
4. ~~**控制面 DB 备份/恢复**~~ → ✅ 已由 #1349（`add-hub-backup-restore`，2026-11-12 归档，spec `hub-backup-restore`）落地：`backup --from <store> --to <file>` 统一 SQLite 快照（SQLite 源 VACUUM INTO / PG 源 REPEATABLE READ 单事务，cp_hub_lease 不进快照）+ `restore --from <file> --to <store>` 空库 fail-closed（跨后端恢复成立）；附修 migrate 漏 cp_webhooks（sqlite→pg 迁移曾静默丢全部订阅）。任务 4.2 真机验证：恢复后审计/webhook/job 立即可见、节点重注册可见、未处理 outbox 经 reconciliation 重放、快照→PG 恢复 + PG Hub 启动全数据可见。
5. ~~**用户/凭证管理面**~~ → ✅ 2026-11-01 `add-multi-user-credential-management` 已归档：用户目录、托管凭证签发/轮换/吊销、持久会话与 OIDC 主体吊销、Console 用户面板及运行期 token。租户/团队隔离、自助服务仍为 Non-goals；HA 吊销跨 leader 验证与 operations-level actor 已于 2026-11-12 随 `close-control-plane-validation-and-audit` 补齐（真实 PostgreSQL 双 Hub 选主、旧 epoch 身份写拒绝、请求身份持久化与重试）。
6. **mTLS/客户端证书**：TLS 仅服务端加密，显式 `with_no_client_auth`（`api/mod.rs:974`）。
7. ~~**Job 级 pause/resume**~~ → ✅ 2026-11-01 `add-job-pause-resume` 归档：`desired_state` 三值（running/stopped/paused）+ 持久暂停相位（capturing/stopping/paused/resuming），先按 `spec.recovery` 落工件再停机、resume 从工件恢复（replay 边界与无 checkpoint 冷启动已文档化），保留期 pin、崩溃续跑、升级双向互斥、审计/指标/SSE、Console 与 en/zh 文档齐备。真实双 Agent 端到端与 operations-level 审计 actor 已于 2026-11-12 随 `close-control-plane-validation-and-audit` 补齐；E2E 同时修复 capture 在途判定漏 commit 与 resume 收敛校正两处缺陷。
8. **arkflow-server 独立二进制短板**：无 tracing/OTel 初始化（引擎二进制有，Hub 二进制没有）；仅环境变量配置、无配置文件支持（`bin/arkflow-server.rs`）。
9. **OpenAPI 文档生成**：仅 `api_contract.rs:4` 意向注释，未实现。
10. 小项：本地 standalone 面无 `/audit` 路由（审计仅 Hub 面）；Agent query-param 传 token 旧通道处弃用兼容期（`agent_endpoints.rs:85`）。
11. **`file_tail` 流式文件采集组件**（`polish-release-hotpath` 规划记录，留后续小版本，不阻塞）：既有 `file` 输入定性为一次性批读取器（NoopAck、无 offset 持久化、无轮转处理、重连/重启全量重读——组件文档与 input-durability 已明示该边界），需要 tail/watch/断点续读语义的场景应使用独立新组件 `file_tail`（持久化 offset + 日志轮转），既有 `file` 组件不做混合语义改造。

### 11.3 Console 缺口（后端 API 已有、前端未消费或空壳）

1. ~~**角色感知 UI**~~ → ✅ `console-rbac-and-pagination` 已于 2026-10-31 归档：`/system` principal/actions 回显、按动作门控、身份展示、403 友好降级。
2. ~~**服务端分页/过滤**~~ → ✅ 同上：Events/Audit/Operations 透传后端分页和过滤参数，URL 持久化查询状态，第 51 条起可达。
3. **监控时序图表**：无图表库，Overview/Runtime 仅最新标量快照（`overview.tsx:163-176`）。
4. ~~**本地模式死页面**~~ → ✅ `console-rbac-and-pagination` 按 capabilities 隐藏 Hub-only 的 Jobs/Rollouts/Approvals/Audit，并隐藏 Settings 的 Webhook 区；本地 Events 本来已有路由，原盘点将其列为死页面不准确。
5. ~~**运行时 token 输入/身份切换**~~ → ✅ `add-multi-user-credential-management` 已交付 Settings/401 运行期 Bearer 输入、sessionStorage 保存、清除与切换；`VITE_API_TOKEN` 仅为可选默认值。
6. 小项：Rollout 创建手输版本号（未接现成版本选择器，`rollouts.tsx:81-86`）；每节点指标下钻、`/operations/status` 协议/能力兼容矩阵页、流 desired-state（含 generation CAS）入口、TOML 编辑（后端 `ConfigCandidate` 支持 toml）均无 UI；~~Settings 页空壳~~（#1338 已填入 Webhook 管理面）；~~zh 字典为 Partial，缺 key 静默回落英文无完整性校验~~（2026-10-25 核实：`zh.ts` 自 #1261 起 `satisfies Record<keyof typeof en, string>`，缺 key 编译期报错）。

### 11.4 补齐 Roadmap（价值优先序）

| 序 | 方向 | 要点 | 备注 |
| --- | --- | --- | --- |
| P0 | ~~`add-node-labels`~~ | 节点标签体系 + 按标签批量操作 | ✅ 已落地 #1336（标签 + 过滤 + selector rollout；审批分组策略仍留 `add-approval-label-scoping`） |
| P0 | ~~`add-alerting-webhooks`~~ | webhook/事件订阅转发 | ✅ 已落地：订阅全量替换 + 前缀过滤转发（HMAC 签名头、3 次退避重试、连续 5 败自动暂停 + `webhook.paused/resumed` 生命周期事件、leader-only 投递、Console Settings 管理面；新动作 `ManageWebhooks`；新 spec `webhook-alerting`，`control-plane-identity` RBAC 动作面扩展）|
| P1 | ~~控制面限流~~ | per-principal/per-node 限速 | ✅ `add-control-plane-rate-limiting` 已归档，资源配额按维护者决策不做 |
| P1 | ~~控制面 DB 备份/恢复~~ | 快照/导出/恢复工具 | ✅ 已落地 #1349（`add-hub-backup-restore`），见 11.2-4 |
| P1 | ~~`console-rbac-and-pagination`~~ | 角色感知 UI + 服务端分页/过滤 + 本地死页面清理 | ✅ 2026-10-31 归档（#1343）；含 `/system` principal/actions 回显后端增量 |
| P2 | ~~Job 级 pause/resume~~ | ✅ 2026-11-01 落地（`add-job-pause-resume`）：三值 desired + 持久相位 + 工件 pin + 崩溃续跑 + Console/文档 | 见 §11.2-7 |
| P2 | server 二进制可观测 | arkflow-server tracing/OTel 初始化 + 配置文件 | 小工程 |
| P2 | mTLS | 客户端证书认证 | 等企业需求信号 |
| P2 | Console 监控增强 | 时序图表、per-node 指标下钻、`/operations/status` 页、rollout 版本选择器 | 可拆分交付；运行期 token 已交付，见 11.3-5 |
| P3 | ~~多用户/凭证管理面~~ | ✅ 2026-11-01 落地（`add-multi-user-credential-management`）：`cp_users`/`cp_credentials`/`cp_sessions`、`ark_` 托管凭证签发/轮换/吊销、会话持久化、OIDC 主体吊销（epoch/iat + `MANAGED_USERS_ONLY`）、`ManageUsers` 管理 API、Console `/users` 面板 + 运行期 token、en/zh 文档 | 租户隔离/自助服务/纯目录启动仍为 Non-goals |
| P3 | 外部 Secret Manager | Vault/K8s Secret 集成（现为 Hub env 预解析 `${secret:}`） | 阶段 4 |
| P3 | OpenAPI 生成 + Agent 自升级编排 | API 文档生成；Agent 二进制升级编排（区别于 Job 升级） | 低频，按需 |

### 11.5 已知设计边界（有文档记录、刻意为之，非缺口）

- fleet 上限 256 节点硬编码（`hub.rs:56`）；placement_order/start 指纹仅内存、Hub 重启丢失（`hub.rs:150-171`）。
- SQLite HA 仅开发用途；生产 HA 限 Postgres（租约选主 + epoch WriteFence 已闭环——7.3 序 5「Hub 高可用（远期）」的表述已过时）。
- 自动扩缩容无：rescale 为显式声明的手动操作（`add-job-rescale`），压力再均衡不改并行度。
- 审计未覆盖本地 standalone 面（仅 Hub 面）。
