# data-plane-observability Specification

## Purpose
Process-level observability for ArkFlow: Prometheus metrics and health endpoints served independently of the control-plane API server, covering legacy streams and kernel Jobs. Synced from change add-data-plane-observability (implemented in PR #1224).
## Requirements
### Requirement: Process observability endpoints independent of the API server

The process SHALL expose observability endpoints — a Prometheus metrics endpoint and process health endpoints (`/ready`, `/live`, paths configurable) — even when the control-plane API server is disabled (`server.enabled=false`). The observability listener SHALL bind a configurable address (default loopback), SHALL serve only metrics and health responses, and MUST NOT expose resource APIs, configuration content, or credentials. When the API server is enabled, the existing endpoint paths and semantics SHALL remain unchanged and compatible.

#### Scenario: Metrics and readiness without the API server

- **WHEN** the process runs with `server.enabled=false` and a scraper requests the observability metrics endpoint and `/ready`
- **THEN** both respond successfully: `/metrics` returns a valid Prometheus exposition and `/ready` returns the process readiness status

#### Scenario: API server endpoints remain compatible

- **WHEN** the process runs with the API server enabled
- **THEN** the existing `/metrics`, `/health`, `/readiness`, and `/liveness` endpoints continue to respond with their current paths and semantics, including the legacy `arkflow_stream_*` series

### Requirement: Kernel Job metrics export

The metrics endpoint SHALL export Prometheus series for each unified-kernel Job visible to the process: per-chain counters `batches_in`, `batches_out`, `rows`, `errors`, `dlq_routed`, `dlq_dropped`, and `circuit_breaker_trips`; per-chain gauges `in_flight` and mean processing latency; Job-level checkpoint duration and checkpoint failure counter; Job-level watermark lag and late-event counter; and a Job-level WAL background-flush failure counter. Series SHALL be labeled by Job identifier and, where the metric is per-chain, by chain (task) identifier. When no kernel Job is registered, the exposition SHALL remain valid with no Job series.

#### Scenario: Scrape a process running a kernel Job

- **WHEN** a kernel Job is running with an input chain and an SQL processor chain and a scraper requests the metrics endpoint
- **THEN** the exposition contains per-chain counters and gauges for each chain plus Job-level checkpoint, watermark-lag, late-event, and WAL flush-failure series, all labeled with the Job and chain identifiers

#### Scenario: Scrape with no kernel Jobs

- **WHEN** only legacy Streams are configured and no kernel Job is registered
- **THEN** the metrics endpoint still returns a valid exposition containing the legacy Stream series and no kernel Job series

#### Scenario: Job without a WAL exports a zero WAL flush-failure counter

- **WHEN** a kernel Job runs without input WAL durability and a scraper requests the metrics endpoint
- **THEN** the WAL flush-failure counter is exported with value 0 for that Job, without creating any additional series or labels

#### Scenario: Dead-letter counters are exported per chain

- **WHEN** a kernel Job has dead-lettered and dropped records on one of its chains and a scraper requests the metrics endpoint
- **THEN** the exposition contains `arkflow_job_chain_dlq_routed_total`, `arkflow_job_chain_dlq_dropped_total` and `arkflow_job_chain_circuit_breaker_trips_total` for that chain, labeled only with the Job and chain identifiers

### Requirement: Prometheus exposition format

All data-plane series SHALL use the `arkflow_` prefix, monotonically increasing counters MUST be declared with `# TYPE ... counter` and named with the `_total` suffix, and gauges MUST be declared with `# TYPE ... gauge`. Every exported series family SHALL include HELP and TYPE metadata, and the exposition SHALL be parseable as Prometheus text format version 0.0.4.

#### Scenario: Type declarations match semantics

- **WHEN** a scraper parses the exposition of a process that has processed batches and experienced a checkpoint failure
- **THEN** batches/rows/errors/checkpoint-failure/late-event families are declared as counters with `_total` names, and in-flight, latency, checkpoint-duration, and watermark-lag families are declared as gauges

### Requirement: Legacy Stream series compatibility

The existing `arkflow_stream_*` series with the `stream_id` label SHALL continue to be exported with their current names, labels, and meanings after this change, and the Stream-level WAL background-flush failure counter SHALL be exported alongside them under the same `stream_id` labeling.

#### Scenario: Upgrade preserves stream series

- **WHEN** a process that previously exported `arkflow_stream_input_messages{stream_id=...}` runs the updated build with the same configuration
- **THEN** the same series name, label set, and meaning are still present in the exposition

#### Scenario: Stream WAL flush failures are exported

- **WHEN** a Stream with input WAL durability experiences background flush failures and a scraper requests the metrics endpoint
- **THEN** the Stream-level WAL flush-failure counter reflects the failures accumulated by that Stream's WAL, labeled only by `stream_id`

### Requirement: Hub export of Agent-reported data-plane metrics

The Hub metrics endpoint SHALL export the data-plane metric vocabulary defined in this capability for metrics reported by Agents, using the same series names plus a `node` label identifying the reporting Agent. The export SHALL reflect the most recently reported values per (node, job) and SHALL be subject to the same authorization as the existing Hub metrics endpoint. When an Agent stops reporting (expired lease or deregistration), its series SHALL stop being exported.

#### Scenario: Scrape the Hub with two reporting Agents

- **WHEN** two Agents report Job chain metrics via heartbeat and an authorized scraper requests the Hub metrics endpoint
- **THEN** the exposition contains the reported data-plane series distinguished by the `node` label alongside the existing control-plane series

#### Scenario: Agent goes offline

- **WHEN** an Agent's lease expires and it stops reporting metrics
- **THEN** subsequent Hub scrapes no longer contain that node's data-plane series while other nodes' series remain

### Requirement: Bounded label vocabulary

Data-plane metric labels SHALL be limited to a fixed vocabulary: metric-name-defining identifiers (Job id, chain/task id, Stream id, node id). Message content, error messages, correlation IDs, SQL text, and credentials MUST NOT appear as metric labels or in metric names. The number of series per process SHALL be bounded by the configured workload (jobs, chains, streams), not by message volume or error counts.

#### Scenario: Errors do not create series

- **WHEN** a Job's processor fails repeatedly with distinct error messages while a scraper polls the metrics endpoint
- **THEN** only the corresponding error counter increments and no series is created or labeled by the error text

### Requirement: Process readiness and liveness semantics

The `/ready` endpoint SHALL report process readiness: it returns success once the engine runtime has finished starting the configured Streams and Jobs (and, when the control plane is enabled, startup recovery has completed), and failure with a stable machine-readable reason otherwise. The `/live` endpoint SHALL report process liveness and MUST NOT depend on external systems. The existing API-server `/readiness` and `/liveness` semantics SHALL remain unchanged.

#### Scenario: Ready after streams and jobs start

- **WHEN** the engine has finished starting all configured Streams and Jobs and a client requests `/ready`
- **THEN** the endpoint responds with success and a machine-readable ready status

#### Scenario: Not ready during startup

- **WHEN** a client requests `/ready` before the engine runtime has finished starting the configured workload
- **THEN** the endpoint responds with a failure status code and a stable not-ready reason

### Requirement: Node resource gauges SHALL flow to the Hub metrics export

The Hub metrics export SHALL emit node resource gauges as series carrying the node label, within the closed label vocabulary, using the reported values as-is (gauges, not derived rates). No resource series SHALL be emitted for a node that has not reported resource gauges.

#### Scenario: Resource gauges export with the node label

- **WHEN** the Hub metrics endpoint is scraped after a node reports `node_cpu_usage_percent` and memory gauges
- **THEN** series named for the resource keys are exported carrying that node's label and the reported values unchanged

#### Scenario: Absent gauges export nothing

- **WHEN** a node has not reported resource gauges (old Agent, sampler failure, or fresh Hub restart)
- **THEN** no resource series are emitted for that node, and no zero-valued placeholders appear

### Requirement: 指标栈依赖升级保持导出契约

prometheus 客户端依赖升级（0.13 → 0.14，含其 protobuf 后端 rust-protobuf 2.x → 3.x）SHALL 保持 Prometheus 文本导出契约不变：exposition 采用文本格式 0.0.4（含 HELP/TYPE 元数据行）、指标族/序列命名（`arkflow_job_*`、legacy `arkflow_stream_*`）、闭合标签词汇表（`node`/`job`/`chain`/`stream_id`）与数值渲染逐项与升级前一致。升级引入的依赖版本 SHALL 消除 CVE-2025-53605（protobuf 2.28.0 递归崩溃）对应的告警。

#### Scenario: exposition 文本与升级前一致

- **WHEN** 同一 Kernel Job / Stream 指标快照在升级前后分别渲染为 Prometheus 文本
- **THEN** 两次输出的 HELP/TYPE 行、样本行（指标名、标签集、值）与非空序列集合完全一致

#### Scenario: 指标端点行为不受依赖升级影响

- **WHEN** 抓取本地数据面指标端点（或 Hub 聚合导出，含 `node` 标签）
- **THEN** 返回的 exposition 可被标准 Prometheus 解析器解析，序列词汇表不出现 `node`/`job`/`chain`/`stream_id` 之外的标签

#### Scenario: 漏洞依赖从图中消失

- **WHEN** 升级落地后检查依赖图
- **THEN** `protobuf` 2.x 不再出现（prometheus 0.14 解析到 `protobuf ^3.7.2`），dependabot 对应告警（#3，CVE-2025-53605）重扫描后关闭

### Requirement: WAL flush-failure counters

The data-plane exposition SHALL expose the cumulative count of WAL background-flush failures as monotonically increasing counters named `arkflow_job_wal_flush_failures_total` (labels `job`, plus `node` on the Hub export) and `arkflow_stream_wal_flush_failures_total` (label `stream_id`). The values SHALL be sampled from the WAL when the snapshot is taken, so a failure is observable at the next scrape or Agent heartbeat without requiring further data to flow. The counters SHALL NOT expose consecutive-failure counts, timestamps, error text, or any other label beyond the existing closed vocabulary.

#### Scenario: Failure becomes visible at the next scrape

- **WHEN** a WAL background flush fails and the write path retries the staged batch
- **THEN** the next metrics scrape reports an incremented WAL flush-failure counter while the retry behavior and the staged entries' durability semantics are unchanged

#### Scenario: Hub exports Agent-reported WAL failures

- **WHEN** an Agent reporting kernel Job snapshots includes a non-zero WAL flush-failure count and an authorized scraper requests the Hub metrics endpoint
- **THEN** the Hub exports the same series name with the reporting node's label and the reported value

#### Scenario: Older reports and newer Hub interoperate

- **WHEN** a Hub receives a kernel Job snapshot from an Agent version that does not include the WAL flush-failure field, or a newer Agent reports to an older Hub
- **THEN** both sides decode the snapshot successfully, treating the absent field as zero, and the remaining series are unaffected

### Requirement: Data-plane rejected connection counter export

当节点启用跨节点 shuffle 数据面时，进程 `/metrics` 端点 SHALL 导出低基数计数器 `arkflow_data_plane_rejected_connections_total`（声明 `# TYPE arkflow_data_plane_rejected_connections_total counter` 与 `# HELP` 元数据，反映 `NetworkManager::rejected_connections()` 累计值）。Agent SHALL 通过节点报告将该累计值上报至 Hub，Hub `/metrics` 端点 SHALL 为每个租约有效且启用数据面的节点导出 `arkflow_data_plane_rejected_connections_total{node="<node_id>"}`，并在节点租约过期或注销后停止导出。该指标 MUST NOT 携带源地址、对端 ID 或错误消息等高基数标签。

#### Scenario: Agent 与 Hub 同步导出连接拒绝计数

- **WHEN** 节点 `node-1` 的数据面因连接上限拒绝了 2 次连接，采集器分别抓取该节点 `/metrics` 与 Hub `/metrics`
- **THEN** 节点导出 `arkflow_data_plane_rejected_connections_total 2`，Hub 导出 `arkflow_data_plane_rejected_connections_total{node="node-1"} 2`，且均声明为 `counter`

#### Scenario: 节点租约过期后 Hub 停止导出该序列

- **WHEN** `node-1` 租约过期且不再上报
- **THEN** Hub `/metrics` 不再包含 `arkflow_data_plane_rejected_connections_total{node="node-1"}`

### Requirement: Local Job restart and failure counters

Prometheus `/metrics` 端点 SHALL 为单进程 standalone 模式下通过 `jobs:` 运行的每个本地 Job 导出两条低基数计数器：`arkflow_job_restarts_total`（累计发起的重启次数）与 `arkflow_job_failures_total`（累计发生的启动或运行失败次数）。两条指标 MUST 声明 `# TYPE ... counter` 与 `# HELP` 元数据，并 SHALL 仅使用 `job` 标签（值为本地 Job ID），MUST NOT 将错误消息或异常详情放入标签。

#### Scenario: 重启与失败计数随本地 Job 故障增长

- **WHEN** 本地 Job `ingest-a` 在 `restart` 模式下首次失败并执行 2 次重启后再次失败，采集器请求 `/metrics`
- **THEN** 响应包含 `arkflow_job_restarts_total{job="ingest-a"} 2` 与 `arkflow_job_failures_total{job="ingest-a"} 3`，且两条指标均声明为 `counter`、不含除 `job` 外的额外高基数标签

#### Scenario: 无故障本地 Job 导出零值计数器

- **WHEN** 本地 Job `healthy-job` 正常启动运行且未发生故障，采集器请求 `/metrics`
- **THEN** 响应包含 `arkflow_job_restarts_total{job="healthy-job"} 0` 与 `arkflow_job_failures_total{job="healthy-job"} 0`

### Requirement: AI 调用 Token 与延迟指标导出

`ChainMetrics`/`ChainMetricsSnapshot` SHALL 新增 AI 调用计数（全部 `serde(default)` 以兼容旧控制面载荷）：`ai_requests_total`（逻辑调用数）、`ai_retries_total`（瞬时错误重试尝试数）、`ai_errors_total`（逻辑调用最终失败数）、`ai_tokens_in_total`/`ai_tokens_out_total`（输入/输出 Token，`usage` 优先、缺失按估算）、`ai_latency_us_total`（逻辑调用端到端耗时总和，μs）、`ai_rate_limit_wait_us_total`（限流等待总时长，μs）、`ai_rate_limit_timeouts_total`（等待超时次数）、`ai_circuit_open_total`（熔断进入 open 次数）、`ai_circuit_rejected_total`（熔断拒绝请求数）、`ai_validation_failures_total`（结构化输出校验失败次数）。`llm` 与 `embedding` 处理器 SHALL 在每次逻辑调用（含 `llm` 结构化输出纠正调用）时更新这些计数。

Prometheus 导出 SHALL 在 `kernel_job_families` 中增加对应 Job 链系列 `arkflow_job_chain_ai_requests_total`、`arkflow_job_chain_ai_retries_total`、`arkflow_job_chain_ai_errors_total`、`arkflow_job_chain_ai_tokens_in_total`、`arkflow_job_chain_ai_tokens_out_total`、`arkflow_job_chain_ai_latency_us_total`、`arkflow_job_chain_ai_rate_limit_wait_us_total`、`arkflow_job_chain_ai_rate_limit_timeouts_total`、`arkflow_job_chain_ai_circuit_open_total`、`arkflow_job_chain_ai_circuit_rejected_total`、`arkflow_job_chain_ai_validation_failures_total`，标签 SHALL 仍仅为 `job` 与 `chain`（不加入模型名/端点等高基数标签）。`StreamMetricsSnapshot` SHALL 增加 Stream 级聚合 AI 计数（对其 `kernel_chains` 求和），`stream_families` SHALL 导出 `arkflow_stream_ai_requests_total`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_tokens_out_total`、`arkflow_stream_ai_errors_total`、`arkflow_stream_ai_mean_latency_us`（`ai_latency_us_total / ai_requests_total`，0 请求时为 0）、`arkflow_stream_ai_rate_limit_wait_us_total` 与 `arkflow_stream_ai_circuit_rejected_total`。未使用 AI 处理器的 Job/Stream SHALL 导出零值或保持既有系列集合结构不变。

#### Scenario: Job 链导出 AI 指标

- **WHEN** 一个 Job 的 `llm` 链完成 3 次逻辑调用（含 1 次重试与 1 次校验失败）后抓取 `/metrics`
- **THEN** 导出 `arkflow_job_chain_ai_requests_total{job=...,chain=...}`、`_ai_retries_total`、`_ai_tokens_in_total`、`_ai_latency_us_total` 等系列且数值与调用计数一致；标签仅含 job 与 chain

#### Scenario: Stream 聚合指标

- **WHEN** 一个 Stream 运行 `embedding` 处理器并完成调用后抓取 `/metrics`
- **THEN** 导出 `arkflow_stream_ai_requests_total{stream_id=...}`、`arkflow_stream_ai_tokens_in_total`、`arkflow_stream_ai_mean_latency_us` 等系列

#### Scenario: 旧载荷兼容

- **WHEN** 反序列化不含 `ai_*` 字段的旧 `ChainMetricsSnapshot`/`StreamMetricsSnapshot`
- **THEN** 反序列化成功且新字段为零值，旧系列导出不变

#### Scenario: 零请求均值安全

- **WHEN** 已配置 AI 处理器但尚未完成任何调用（`ai_requests_total=0`）
- **THEN** 平均延迟导出为 0，不发生除零或 panic

