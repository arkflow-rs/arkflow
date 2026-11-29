## MODIFIED Requirements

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
