---
sidebar_position: 2
description: Factual boundaries between ArkFlow and Flink, Kafka Streams, Kafka Connect, and Vector.
---

# Comparison

This page states factual boundaries — where each system starts and stops — so
you can decide what to migrate and what to keep. It is not a scorecard.

## vs Apache Flink

| Aspect | ArkFlow | Flink |
| --- | --- | --- |
| Deployment | Single binary; optional Hub–Agent control plane | Cluster runtime (JobManager/TaskManager) |
| SQL dialect | DataFusion SQL, per-batch by default | Flink SQL with streaming-specific semantics |
| Event time | Declared on Job sources; watermarks, allowed lateness | Rich event-time layer |
| State | Embedded KV store, checkpoints to object storage | RocksDB/heap state backends |
| Language surface | YAML + SQL + Python/VRL UDFs | Java/Scala/Python APIs |
| Operation model | Streams (linear) and Job DAGs | DataFlow programs |

Choose ArkFlow when a single process with YAML config and embedded state fits;
choose Flink when you need its scale, ecosystem, or Flink SQL semantics.

## vs Kafka Streams

| Aspect | ArkFlow | Kafka Streams |
| --- | --- | --- |
| Form | Standalone process, any connectors | Library embedded in a JVM app |
| Sources/sinks | Kafka + many others | Kafka only (Kafka-centric) |
| Config | Declarative YAML | Code |
| Processing | SQL / Python / VRL / Job DAG | Kafka Streams DSL |

Choose ArkFlow when the pipeline spans non-Kafka systems or you want
declarative config without a JVM application; Kafka Streams is strongest when
the whole pipeline already lives in Kafka and in-JVM processing is acceptable.

## vs Kafka Connect

| Aspect | ArkFlow | Kafka Connect |
| --- | --- | --- |
| Purpose | Processing: transforms, stateful jobs, SQL | Moving data between systems |
| State | Checkpointed state, windows, joins | Stateless per-record conversion (SMTs) |
| Delivery | At-least-once engine-wide with WAL/exactly-once options | Connector-specific offsets |
| Extensibility | Component registry + UDFs | Connector plugins |

Connect moves data; ArkFlow transforms it. Common pattern: replace a
Connect-based pipeline when per-record transforms grow into stateful logic —
see [migrating from Kafka Connect](/docs/migration/from-kafka-connect).

## vs Vector

| Aspect | ArkFlow | Vector |
| --- | --- | --- |
| Focus | General stream processing (state, SQL, jobs) | Observability data (logs/metrics/traces) |
| Processing | SQL, Python, VRL, windowed state | VRL remapping, transforms |
| Durability | WAL, checkpoints, exactly-once options | Buffers, disk buffers |
| Topology | Streams + distributed Job DAG | Single topology per agent |

Vector is excellent for telemetry pipelines with VRL; ArkFlow overlaps on VRL
and topology but adds SQL, stateful windows, joins, and a control plane. VRL
experience transfers — the [VRL processor](/docs/components/processors/vrl)
uses the same language.

## What all four share

Streams, backpressure, and at-least-once defaults. The differences that decide
migrations are usually: deployment shape, state semantics, and the config
surface — which is why the migration guides focus on mapping configuration and
verifying delivery.

## Related pages

- [Product overview](/docs/about/product-overview)
- [From Kafka Connect](/docs/migration/from-kafka-connect)
- [From Flink SQL](/docs/migration/from-flink-sql)
- [Delivery and durability](/docs/concepts/delivery-and-durability)
