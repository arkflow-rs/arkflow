---
sidebar_position: 6
title: 可观测性
description: 在生产环境运行 ArkFlow 所需的指标、事件、日志与仪表盘。
---

# 可观测性

ArkFlow 可通过三个通道观测：**Prometheus 指标**、结构化**事件日志**（附带实时 SSE 流）以及
**tracing 日志**。三者都能在单节点上使用，配合控制平面还可以跨机群聚合。

## 运维的阅读顺序

按这个顺序搭建，多数事故能自行诊断：先抓 `/metrics`，把下文的[建议告警](#建议的告警)配上；再把 JSON 日志（`logging.format: json`）交给能 grep 的东西；然后把事件日志查询写进 runbook;OTel 追踪最后加，而且只在需要跨节点 span 时。每个通道都独立可用——谁也不是谁的前置。

## 指标

引擎节点与 Hub 都在 `GET /metrics` 暴露 Prometheus 文本格式指标。可使用任何 Prometheus
兼容的采集器抓取：

```yaml validate=foreign reason="Prometheus scrape config"
scrape_configs:
  - job_name: arkflow
    static_configs:
      # Engine nodes: dedicated observability listener (default 127.0.0.1:8081).
      # Hub: the control-plane API server (default 127.0.0.1:8080).
      - targets: ["node-a.example:8081", "hub.example:8080"]
```

### 数据平面指标

每个进程都会为它所运行的数据平面导出指标：旧版 Stream 位于 `arkflow_stream_*`，统一内核
Job 位于 `arkflow_job_*`。所有序列都携带 `# HELP`/`# TYPE` 元数据；单调递增的计数器类型为
`counter` 并以 `_total` 后缀命名，积压与延迟序列则是 `gauges`。

| 指标 | 类型 | 标签 | 含义 |
|--------|------|--------|---------|
| `arkflow_job_chain_batches_in_total` / `_batches_out_total` | counter | `job`, `chain` | 每条链路接收/发出的批次数。 |
| `arkflow_job_chain_rows_total` | counter | `job`, `chain` | 流经链路的行数。 |
| `arkflow_job_chain_errors_total` | counter | `job`, `chain` | 处理错误。 |
| `arkflow_job_chain_in_flight` | gauge | `job`, `chain` | 停留在链路出边上的信封（积压）。 |
| `arkflow_job_chain_mean_latency_us` | gauge | `job`, `chain` | 平均每批处理时间（µs）。 |
| `arkflow_job_chain_ai_requests_total` / `_ai_retries_total` / `_ai_errors_total` | counter | `job`, `chain` | AI 逻辑调用数（`llm`/`embedding`，含结构化校验纠正重试）、暂态 HTTP 重试次数与最终失败数。 |
| `arkflow_job_chain_ai_tokens_in_total` / `_ai_tokens_out_total` | counter | `job`, `chain` | AI 调用累计输入 / 输出 Token 数（优先响应 `usage`，缺失时按 `ceil(chars / 4)` 估算）。 |
| `arkflow_job_chain_ai_latency_us_total` | counter | `job`, `chain` | AI 逻辑调用端到端累计耗时（µs）。 |
| `arkflow_job_chain_ai_rate_limit_wait_us_total` / `_ai_rate_limit_timeouts_total` | counter | `job`, `chain` | AI 限流与 Token 预算累计等待时长（µs）及等待超时次数。 |
| `arkflow_job_chain_ai_circuit_open_total` / `_ai_circuit_rejected_total` | counter | `job`, `chain` | AI 熔断器进入 open 的次数，以及 open / 半开饱和期间快速拒绝的请求数。 |
| `arkflow_job_chain_ai_validation_failures_total` | counter | `job`, `chain` | `llm` 的 `output_schema` 结构化输出校验失败次数（含触发纠正重试的尝试）。 |
| `arkflow_job_checkpoint_duration_ms` | gauge | `job` | 最近一次检查点耗时。 |
| `arkflow_job_checkpoint_failures_total` | counter | `job` | 失败的检查点。 |
| `arkflow_job_watermark_lag_ms` | gauge | `job` | 各源中最大的水位线滞后。 |
| `arkflow_job_late_events_total` | counter | `job` | 被丢弃/路由/更新的迟到事件。 |
| `arkflow_job_wal_flush_failures_total` | counter | `job` | 作业输入 WAL 的后台刷盘失败次数（无 WAL 时为 0）。 |
| `arkflow_job_restarts_total` | counter | `job` | 本地声明作业在 `job_failure_policy: restart` 下发起的重启次数（健康作业为 0）。 |
| `arkflow_job_failures_total` | counter | `job` | 本地声明作业在 `job_failure_policy` 监管下发生的启动或运行失败次数（健康作业为 0）。 |
| `arkflow_data_plane_rejected_connections_total` | counter | —(Hub 侧： `node`) | 节点因有界资源上限（连接数上限、队列满、握手许可）拒绝的 shuffle 连接累计数。仅在节点运行数据面时导出；仅共置（colocated）的节点不导出该序列。 |
| `arkflow_stream_input_messages` / `_output_messages` / `_restarts` / `_checkpoint_failures` / `_late_events` | counter | `stream_id` | 旧版 Stream 计数器（名称不变）。 |
| `arkflow_stream_wal_flush_failures_total` | counter | `stream_id` | Stream 输入 WAL 的后台刷盘失败次数（未启用持久化时为 0）。 |
| `arkflow_stream_in_flight` / `_mean_latency_us` / `_checkpoint_duration_ms` / `_watermark_lag_ms` | gauge | `stream_id` | 旧版 Stream gauge 指标。 |
| `arkflow_stream_ai_requests_total` / `_ai_tokens_in_total` / `_ai_tokens_out_total` / `_ai_errors_total` | counter | `stream_id` | Stream 级聚合 AI 调用数、输入/输出 Token 与错误数（对 `kernel_chains` 求和）。 |
| `arkflow_stream_ai_rate_limit_wait_us_total` / `_ai_circuit_rejected_total` | counter | `stream_id` | Stream 级聚合 AI 限流等待时长（µs）与熔断拒绝次数。 |
| `arkflow_stream_ai_mean_latency_us` | gauge | `stream_id` | Stream 级 AI 调用平均端到端耗时（µs，`ai_latency_us_total / ai_requests_total`，0 请求时为 0）。 |

标签使用固定词表——作业/链路/Stream 标识符，外加可选的 `node` 标签。消息内容、关联 ID
与错误文本绝不会成为标签，因此基数受限于所配置的负载规模（每个进程 O（作业数 × 链路数））。
进程重启、Stream 重新注册或原地重启（重启会打开新的 WAL，同一 `stream_id` 序列从零开始）时
计数器会归零；停止 Stream 会保留最后上报的总量。请在稳定窗口上使用 `rate()`/`increase()`。

### 就绪与存活

每个进程都暴露 `GET /ready` 与 `GET /live`（路径可在 `health_check.observability` 下配置）:

- `/ready` 在引擎完成启动所有已配置的 Stream 与 Job 之后返回成功；启动期间——或启动失败后——它会以稳定的
  `not_ready` 状态响应 `503`。
- `/live` 在进程运行期间返回成功，不依赖任何外部系统。

启用控制平面 API 服务时，它会在自己的地址上提供相同的端点；为了兼容，旧版 `/health`、`/readiness`
与 `/liveness` 路径保留原有语义。禁用 API 服务时，一个专用监听器（默认 `127.0.0.1:8081`）会继续提供
`/metrics`、`/ready` 与 `/live`——因此纯数据平面部署仍然可以被抓取和探测。参见
[`health_check.observability`](/zh-Hans/docs/reference/configuration#health_checkobservability)。

### Hub 机群导出

Hub 会在自己的 `/metrics` 端点上重新导出其 Agent 上报的内核 Job 数据平面指标（`arkflow_job_*`），并附加一个 `node`
标签以区分上报者。Stream 级序列（`arkflow_stream_*`）仅由运行该 Stream 的引擎节点直接导出——如需采集 Stream 指标请直接抓取对应引擎节点（注意独立可观测端口 `8081` 仅在禁用本地 API 服务或以 Agent 模式运行时启用，否则 `/metrics` 由 API 地址提供，默认 `127.0.0.1:8080`）。Job 序列只为持有有效租约的 Agent 导出——停止上报的 Agent（租约过期或已注销）会从暴露中消失；
原始的 `arkflow_node_metric` 序列则保留最后一次上报的值。配置了运维令牌时，该端点要求携带它
(`Authorization: Bearer <operator token>`)；无令牌的 Hub 只存在于 `ARKFLOW_HUB_INSECURE_LOCAL`
环回开发模式——生产 Hub 必有凭据，该端点始终要求认证。

Hub 侧的指标族：

| 指标 | 含义 |
|--------|---------|
| `arkflow_control_plane_ready` | Hub 完成恢复并接受写入时为 1。 |
| `arkflow_command_duration_bucket{command,le}` / `_count` / `_sum` | 每类命令从入队到确认的延迟。 |
| `arkflow_command_total{command,outcome}` | 分发计数器。结果类别包括 `succeeded`、`failed`、`timed_out`、`node_unavailable`、`capacity`、`rejected`、`cancelled`、`superseded`、`acknowledged` 与 `expired`。 |
| `arkflow_reconciliation_runs_total` / `_failures_total` | 调和循环的活动与失败次数。 |
| `arkflow_outbox_pending` / `arkflow_outbox_claimed` | 命令 outbox 深度。 |
| `arkflow_stale_nodes` / `arkflow_active_attempts` / `arkflow_non_terminal_intents` | 机群收敛态势。 |
| `arkflow_nodes_state{state}` / `arkflow_nodes_maintenance_state{state}` | 按生命周期/维护状态统计的节点数。 |
| `arkflow_intents_state{state}` / `arkflow_attempts_state{state}` / `arkflow_rollouts_state{state}` | 按状态统计的 Intent/Attempt/灰度发布数量。 |
| `arkflow_node_compatibility{...}` / `arkflow_node_capability{...}` | 每节点的协议兼容性与声明的能力（如 `network_shuffle`）。 |
| `arkflow_node_metric{node_id,metric}` | 每个节点上报的最近一个流/处理指标值。 |
| `arkflow_data_plane_rejected_connections_total{node}` | 每个上报节点的数据面连接拒绝数（要求有效租约；租约过期后序列随之消失）。 |
| `arkflow_job_*{node,job,chain}` | 上述数据平面指标，按上报节点区分。 |

## 事件

每一次被接受或拒绝的变更、节点状态转换与收敛变化都会记录到事件日志中：

```bash
# 查询机群事件日志
curl -H "Authorization: Bearer $TOKEN" \
  "https://hub.example/api/v1/events?node_id=node-a&page_size=50"

# 或者通过 SSE 订阅实时事件
curl -N -H "Authorization: Bearer $TOKEN" \
  "https://hub.example/api/v1/events/stream"
```

单节点会在本地 `GET /events` 暴露同一通道。控制台的[事件视图](./control-plane/console.md)
同时呈现查询与实时流。

## 日志

引擎通过 `tracing` 记录日志。级别与输出是配置项（不是 CLI 标志）:

```yaml validate=fragment wrap=engine
logging:
  level: info        # trace | debug | info | warn | error
  format: json       # json | plain
  file_path: /var/log/arkflow/arkflow.log   # omit for stdout
```

`json` 格式适合日志采集器（Vector、Fluent Bit、Loki）;`plain` 适合交互式调试。
当 `file_path` 无法打开时，引擎会退回 stdout 日志，并在 stderr 上说明。

### Hub 进程日志（`arkflow-server`）

Hub 二进制在启动时即初始化 tracing subscriber——不做任何配置也会以
`info` 级别向控制台输出日志，选主、租约、会话与 webhook 输出均可见。
(HTTP 中间件 `TraceLayer` 默认以 `debug` 发射：HTTP span 与逐请求事件
只在级别允许时可见，例如 `RUST_LOG=tower_http=debug`。)
级别、文件与格式与引擎同构，可经 `--config`
启动文件或环境变量配置：

```yaml validate=foreign reason="arkflow-server --config startup file; parsed by the server binary, not the engine parser"
logging:
  level: info
  format: json
  file_path: /var/log/arkflow/hub.log
observability:
  tracing:
    enabled: true
    endpoint: "http://localhost:4318/v1/traces"
    service_name: "arkflow-hub"
```

级别优先级为 `RUST_LOG` > `ARKFLOW_LOG_LEVEL` > `logging.level` > 默认
`info`；无法解析的 `RUST_LOG` 会告警并回落。环境变量
`ARKFLOW_LOG_LEVEL`、`ARKFLOW_OTEL_TRACING_ENABLED`、
`ARKFLOW_OTEL_ENDPOINT`、`ARKFLOW_OTEL_SERVICE_NAME` 为纯 env 部署
（Helm 的 env-only 配置保持不变）提供文件字段的镜像。完整变量表与
`--config` 文件 schema 见 [CLI 参考](../reference/cli.md#arkflow-server)。

## 追踪 {#tracing}

在 `health_check.observability.tracing` 下启用 OTel trace 导出。span 经
OTLP HTTP-JSON 批量导出；默认关闭该节，对行为没有任何影响。

```yaml validate=fragment wrap=engine
health_check:
  observability:
    tracing:
      enabled: true
      endpoint: "http://localhost:4318/v1/traces"
      service_name: "arkflow"
```

v1 的 span 模型是每次 Job 执行的生命周期骨架：

- `job.run` —— 一次图执行的根 span，带 `chains` 属性（链数）。
- `chain.run` —— 每条链一个子 span（属性 `task`，链的入口任务 id）,
  覆盖从启动到资源关闭的全程。
- `chain.batch` —— `chain.run` 的子 span，链处理的每个批次一个
  （属性 `rows` 即批行数，`task` 即链入口任务 id）。批次内 operator
  失败会作为事件记录在该 span 上，带失败 `operator` id。
- `chain.barrier` —— 每个对齐完成的 checkpoint barrier 一个子 span
  （属性 `task`/`checkpoint_id`/`generation`）。barrier 跨节点时携带
  W3C `traceparent`，接收节点的 `chain.barrier` span 以远端 trace 为父，
  而非重新作为根；未开启追踪的节点原样透传。数据帧不携带 trace 上下文。

已知的 v1 边界：没有 worker 池 span（池的上下文传播是后续工作）。
导出器故障绝不影响数据面。

### Hub 进程追踪（`arkflow-server`）

`observability.tracing` 启用时（经 `--config` 启动文件或
`ARKFLOW_OTEL_TRACING_ENABLED=1`),Hub 将其 HTTP span 经 OTLP/HTTP-JSON
导出到配置的端点。生效日志级别同样门控 span 导出——低于级别的 span
不会被导出。导出器构建失败会告警并禁用导出，不阻塞启动；优雅关闭
（Ctrl-C）时缓冲的 span 在进程退出前冲刷。追踪关闭（默认）时不构建任何
OTel 对象、不发起 OTLP 请求。当 collector 同时接收引擎 trace 时，设置
`service_name: arkflow-hub`（或 `ARKFLOW_OTEL_SERVICE_NAME`）以区分两个进程。

## 面向仪表盘的运维状态

`GET /api/v1/operations/status` 返回一个为状态页与告警设计的有界摘要：分发健康状况、待处理操作与机群收敛情况。
应基于这些字段告警，而不是抓取原始操作列表。

## 建议的告警

- 节点心跳/租约丢失（节点离线或被网络分区）。
- `arkflow_command_total{outcome="timed_out"|"failed"}` 持续增长。
- 流的收敛长时间停留在 `pending`/`applying`，超出灰度发布预算，或出现 `degraded`/`blocked`。
- Hub 就绪探测失败（存储/恢复受损）。
- `arkflow_job_chain_errors_total` 增长、`arkflow_job_checkpoint_failures_total`
  增长，或 `arkflow_job_watermark_lag_ms` 呈上升趋势。
- `arkflow_job_wal_flush_failures_total` 或 `arkflow_stream_wal_flush_failures_total`
  增长：WAL 追加未能写入存储，暂存条目并不持久，崩溃时会丢失。存储短暂抖动时的零星增长会自动重试；
  持续增长（连续 8 次失败后进程还会把日志升级为 error 级）说明存储已无法推进。
- `arkflow_data_plane_rejected_connections_total` 增长：节点的 shuffle 数据面正在按有界资源上限
  拒绝连接——通常是 split 放置的规模超出了节点的 `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS`。
  Hub 的准入闸门正常情况下会在派发前拒绝超限放置，因此这里的持续增长指向运行期压力（或过期的
  assignment)；请复核[容量估算公式](/zh-Hans/docs/build/distributed-jobs#数据面容量估算sizing)。

## 三个可观测性事故与修复

**一、告警："吞吐降到零"——管道其实没事。**
计数器在**进程重启时清零**（流重新注册同理）。跨越重启的 `rate()` 窗口读起来像崩溃式下跌。用稳定窗口的 `increase()` 查询，把清零边界（日志里的重启事件）当窗口边缘，而不是当事故。

**二、`/ready` 返回 503 但 `/live` 返回 200——节点是不是坏了？**
它们回答不同的问题：`/live` 是"进程活着";`/ready` 是"引擎已完成流的启动"。进程活着而 `/ready` 503，是一次还没收敛（或失败）的启动——去读日志尾部，不是读 pod。对 `/ready` 告警；`/live` 只用于重启策略。

**三、加了几个作业之后，Prometheus 存储爆了。**
基数按设计有界（标签只有 Job/chain/Stream id 加 `node`——绝不含消息内容），但它仍随负载量伸缩：每进程 O(jobs × chains) 条序列。一万个单链作业是存储决策，不是引擎泄漏。在 Prometheus 里聚合（recording rules）或在采集端设上限，别急着怪引擎。

## 相关页面

- [HTTP API 参考](/zh-Hans/docs/reference/api) —— 所有指标/事件路由。
- [恢复](./recovery.md) —— 这些信号触发时该做什么。
- [故障排查](./troubleshooting.md) —— 症状式诊断与日志特征。
