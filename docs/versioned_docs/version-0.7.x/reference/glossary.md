---
sidebar_position: 10
description: Glossary of ArkFlow terms.
---

# Glossary

| Term | Definition |
| --- | --- |
| **Ack** | The downstream-confirmed completion of an input message. Source offsets and the WAL cursor advance only on ack — the rule behind at-least-once delivery. |
| **Agent** | The per-node control-plane process that registers with a Hub, reports runtime state, and executes commands. |
| **ArkFlowError** | The Python SDK base exception; `ConfigError`, `ConnectorError`, and `ExecutionError` derive from it. |
| **Barrier** | A marker injected into the data stream to bound a checkpoint cut; multi-input tasks align barriers from all inputs. |
| **Buffer** | An optional component between input and processors (memory, tumbling/session window) that holds batches, e.g. until a window closes. |
| **Checkpoint** | A consistent cut of state, source positions, and watermarks persisted to object storage; the recovery point for stateful jobs. |
| **Codec** | A component that decodes/encodes raw bytes into/out of the Arrow batch (json, protobuf, debezium_json, schema-registry). |
| **Colocated placement** | The default Job placement: adjacent operators stay on one node; edges never cross nodes. |
| **Console** | The web frontend of the control plane, deployed separately from the Hub. |
| **DLQ (dead-letter queue)** | The `error_output` path with the seven-column `__dlq_*` envelope receiving records that failed processing after isolation. |
| **Desired state** | The Hub-persisted intent for a stream/job (`running`, `stopped`, `paused`); observation never rewrites it. |
| **Event time** | When an event happened at its source, carried in the data; the basis for watermarks and windows. |
| **Generation** | A monotonic fencing token per job configuration; stale reports and writes are rejected against it. |
| **Hub** | The control-plane server: authoritative registry, command broker, durable store, audit, and console API. |
| **Idempotent sink** | A sink whose re-application converges (UPSERT, point-id overwrite) — the counterpart of at-least-once replay. |
| **Idle partition** | A source partition without events for `idle_timeout_ms`; it stops holding the chain watermark back. |
| **Job** | A DAG of operators (sources, processors, sinks, joins) with event time, state, checkpointing, and placement; compiled to a JobSpec. |
| **JobSpec / JobPlan** | The declarative job definition and its compiled physical plan of tasks. |
| **Key group** | The hashed key space partition range that decides which subtask owns a key in a partitioned edge. |
| **Late event** | A row whose timestamp is below the current watermark; handled by the source's `drop`/`route`/`update` policy. |
| **L3 exactly-once** | The Kafka input/output pairing (`transactional_offsets` + `offset_commit_group`) that commits source offsets inside the producer transaction. |
| **MessageBatch** | The engine's data unit: an Arrow `RecordBatch` wrapper with `__meta_*` metadata columns. |
| **OpenAPI reference** | The control-plane HTTP API reference generated from the committed OpenAPI document and checked in CI. |
| **Placement** | The mapping of a job's physical tasks to nodes (`colocated` or `split`). |
| **Processor** | A component transforming each batch (sql, python, vrl, embedding, …). |
| **Proposal (AI Copilot)** | A validated config/job card produced by the Copilot; applied only through a human-confirmed action. |
| **Replayable source** | A source that can re-deliver unacknowledged messages after a crash (Kafka, MQTT QoS ≥ 1, NATS JetStream, Pulsar). |
| **Rollout** | A Hub-managed batch application of a configuration version to nodes, optionally gated by approval and targeted by selector. |
| **Savepoint** | A checkpoint-like artifact taken on demand, retained independent of checkpoint retention; used for pause and manual reruns. |
| **Secret reference** | `${env:VAR}`, `${file:PATH}`, `${secret:NAME}` placeholders resolved once when configuration materializes. |
| **Selector rollout** | A rollout whose target set is a label selector resolved once at creation/approval time. |
| **Split placement** | Job placement that round-robins tasks across nodes; split edges become bounded network shuffle channels. |
| **Standby** | A Hub instance serving only health probes and metrics while another holds the lease. |
| **Stream** | The linear pipeline unit (input → buffer → processors → output) defined per YAML config; the legacy/companion form alongside Jobs. |
| **WAL** | Write-ahead log persisting input messages so non-replayable sources survive crashes; local (redb) or object-store (S3). |
| **Watermark** | The engine's progress claim ("no older events expected"), derived from source data; drives window closing and outer-join emission. |

## Related pages

- [Product overview](/docs/about/product-overview)
- [Concepts](/docs/concepts/event-time-and-watermarks)
- [Delivery and durability](/docs/concepts/delivery-and-durability)
- [Known limitations](/docs/reference/known-limitations)
