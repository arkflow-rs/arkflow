## ADDED Requirements

### Requirement: Local Job restart and failure counters

Prometheus `/metrics` 端点 SHALL 为单进程 standalone 模式下通过 `jobs:` 运行的每个本地 Job 导出两条低基数计数器：`arkflow_job_restarts_total`（累计发起的重启次数）与 `arkflow_job_failures_total`（累计发生的启动或运行失败次数）。两条指标 MUST 声明 `# TYPE ... counter` 与 `# HELP` 元数据，并 SHALL 仅使用 `job` 标签（值为本地 Job ID），MUST NOT 将错误消息或异常详情放入标签。

#### Scenario: 重启与失败计数随本地 Job 故障增长

- **WHEN** 本地 Job `ingest-a` 在 `restart` 模式下首次失败并执行 2 次重启后再次失败，采集器请求 `/metrics`
- **THEN** 响应包含 `arkflow_job_restarts_total{job="ingest-a"} 2` 与 `arkflow_job_failures_total{job="ingest-a"} 3`，且两条指标均声明为 `counter`、不含除 `job` 外的额外高基数标签

#### Scenario: 无故障本地 Job 导出零值计数器

- **WHEN** 本地 Job `healthy-job` 正常启动运行且未发生故障，采集器请求 `/metrics`
- **THEN** 响应包含 `arkflow_job_restarts_total{job="healthy-job"} 0` 与 `arkflow_job_failures_total{job="healthy-job"} 0`
