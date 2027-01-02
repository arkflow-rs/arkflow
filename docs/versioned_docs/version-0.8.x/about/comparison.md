---
sidebar_position: 2
description: Factual comparison with Redpanda Connect, Arroyo, and RisingWave across seven dimensions — plus factual boundaries with Flink, Kafka Streams, Kafka Connect, and Vector.
---

# Comparison

Two tools live on this page. The **matrix** answers "how do the streaming
engines differ" across seven closed dimensions — every fact sourced from
public documentation with its access date, unverifiable cells marked
*unverified* rather than guessed. The **boundaries** section answers "where
does ArkFlow start and stop" against adjacent systems, so you can decide
what to migrate and what to keep.

Both are statements of difference, not scorecards: these products optimize
for different goals, and the right choice follows from your workload.

## The seven-dimension matrix

Redpanda Connect, Arroyo, and RisingWave — compared as of **2026-12-13**.
Click any cell for the fact and its source.

<ComparisonMatrix />

### How the dimensions were chosen

Seven dimensions, closed set (no ad-hoc rows): deployment shape, time to a
first real pipeline, sandbox/embedding surface, connector breadth, backpressure
and fault-tolerance semantics, license, and benchmark reproducibility. The
rules the matrix obeys:

- **Public sources only.** Every fact links the page it was read on, with
  the access date — facts drift, dates make claims auditable.
- **Unverified beats guessed.** A cell that could not be confirmed from
  public materials says so. Second-hand reviews and benchmarks are not
  sources.
- **Versions noted.** Products move fast; the matrix states which point in
  time each column describes.
- **Neutral phrasing.** Differences are stated; no ranking, no derogatory
  framing — the migration decision needs facts, not cheering.
- **No self-made numbers.** ArkFlow's own cells cite the repository and its
  docs; benchmark claims follow the disclosure protocol. For example,
  the [v0.7.0 baseline](/docs/develop/benchmark) describes only the Apple M1 Pro
  macOS machine on which it was measured. It is not a comparison with other products.

## Factual boundaries

### vs Apache Flink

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

### vs Kafka Streams

| Aspect | ArkFlow | Kafka Streams |
| --- | --- | --- |
| Form | Standalone process, any connectors | Library embedded in a JVM app |
| Sources/sinks | Kafka + many others | Kafka only (Kafka-centric) |
| Config | Declarative YAML | Code |
| Processing | SQL / Python / VRL / Job DAG | Kafka Streams DSL |

Choose ArkFlow when the pipeline spans non-Kafka systems or you want
declarative config without a JVM application; Kafka Streams is strongest when
the whole pipeline already lives in Kafka and in-JVM processing is acceptable.

### vs Kafka Connect

| Aspect | ArkFlow | Kafka Connect |
| --- | --- | --- |
| Purpose | Processing: transforms, stateful jobs, SQL | Moving data between systems |
| State | Checkpointed state, windows, joins | Stateless per-record conversion (SMTs) |
| Delivery | At-least-once engine-wide with WAL/exactly-once options | Connector-specific offsets |
| Extensibility | Component registry + UDFs | Connector plugins |

Connect moves data; ArkFlow transforms it. Common pattern: replace a
Connect-based pipeline when per-record transforms grow into stateful logic —
see [migrating from Kafka Connect](/docs/migration/from-kafka-connect).

### vs Vector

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

## What they all share

Streams, backpressure, and at-least-once defaults. The differences that decide
migrations are usually: deployment shape, state semantics, and the config
surface — which is why the migration guides focus on mapping configuration and
verifying delivery.

## Related pages

- [Product overview](/docs/about/product-overview)
- [From Kafka Connect](/docs/migration/from-kafka-connect)
- [From Flink SQL](/docs/migration/from-flink-sql)
- [Input delivery semantics](/docs/build/delivery-semantics)
- [Benchmarks](/docs/develop/benchmark) — the reproducibility protocol behind the matrix's honesty rules.
