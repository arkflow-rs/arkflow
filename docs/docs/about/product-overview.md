---
sidebar_position: 1
pagination_next: about/comparison
description: What ArkFlow is, why it exists, and where it fits.
---

# Product overview

ArkFlow is a **single-binary stream processing engine**: it reads from
sources, transforms data with SQL, Python, or VRL, and writes to sinks, all
declared in one hierarchical YAML file. It runs on the Tokio + Apache
Arrow/DataFusion kernel, with optional write-ahead-log durability,
checkpointed state, and a control plane for operating many nodes as a fleet.

It is designed for teams that want streaming without a cluster: one process,
one config, and the same engine from a laptop to Kubernetes.

## Why ArkFlow

- **One binary, no required cluster.** Start with the binary and a YAML file;
  add the control plane only when you operate a fleet.
- **Columnar by default.** `MessageBatch` wraps an Arrow `RecordBatch`, so SQL
  runs directly on data without re-serializing rows.
- **Durability is explicit.** At-least-once delivery with a WAL for
  non-replayable sources, checkpoints for state, and opt-in transactional Kafka
  output for exactly-once effects.
- **Flexible processing.** SQL for analytics, Python for custom logic, VRL for
  field shaping, and vector/AI processors for embedding and LLM pipelines.
- **Embeddable.** The experimental Python SDK runs the same engine in-process,
  and exported YAML graduates a pipeline to `arkflow-server`.

## What it looks like

```mermaid
flowchart LR
    subgraph Sources
        K["Kafka"]
        M["MQTT"]
        H["HTTP"]
        D["SQL / files / generate"]
    end
    K --> STREAM["streams or jobs<br/>Arrow MessageBatch"]
    M --> STREAM
    H --> STREAM
    D --> STREAM
    STREAM --> PROC["SQL · Python · VRL<br/>vector / AI processors"]
    PROC --> DUR["WAL · checkpoints"]
    PROC --> SINK["Kafka · SQL · object store<br/>Qdrant · stdout"]
    HUB["control plane (Hub)"] -. desired state .-> STREAM
    CONSOLE["web console"] --> HUB
```

## One engine, four deployment tiers

The same binary runs at every scale — pick the tier that matches the
operation you actually want to run, and move up only when the workload
demands it:

<DeploymentTiers />

| Tier | You operate | Durability story |
| --- | --- | --- |
| Standalone binary | A process and a YAML file | Local WAL/state/checkpoint paths |
| Container | A container and a volume | Same paths, on a mounted volume |
| Kubernetes | A Deployment (+ ConfigMap/Service) | PVC or S3-backed WAL/state/checkpoints |
| Hub–Agent fleet | One Hub, N Agents, jobs over the API | Checkpoints + savepoints, fenced recovery |

Details per tier: [Docker](/docs/operate/docker),
[Kubernetes](/docs/operate/kubernetes), the
[control plane](/docs/operate/control-plane/overview).

## Supported scenarios

| Scenario | Start with |
| --- | --- |
| Ingest and transform events | [Quickstart](/docs/get-started/quickstart) and [Streams](/docs/build/streams) |
| Stateful windows, joins, and event time | [Streaming jobs](/docs/build/jobs) and [Distributed Jobs](/docs/build/distributed-jobs) |
| Durable delivery and recovery | [Input delivery semantics](/docs/build/delivery-semantics) |
| CDC and warehouse loading | [Debezium recipe](/docs/build/recipes/cdc-debezium) |
| Vector search and RAG | [Vector RAG pipeline](/docs/build/recipes/vector-rag-pipeline) |
| Many nodes as a fleet | [Control plane](/docs/operate/control-plane/overview) |
| Embedded use in Python | [Python SDK](/docs/sdk/python/overview) |

## How it relates to other tools

- **Apache Flink** — a distributed stateful engine with a cluster runtime;
  ArkFlow is a single binary that adds a Hub–Agent control plane when needed.
  ArkFlow's SQL is a DataFusion dialect, not Flink SQL.
- **Kafka Streams** — a library embedded in a JVM application; ArkFlow is a
  standalone process with YAML config and connectors beyond Kafka.
- **Kafka Connect** — connector-centric pipelines; ArkFlow adds processors,
  stateful jobs, SQL, and the same component system for non-Kafka sources.
- **Vector** — an observability data pipeline; ArkFlow targets general stream
  processing with state, SQL, and durability.

These are factual boundaries, not a scorecard. See
[Comparison](/docs/about/comparison) for the full comparison and
[Migration guides](/docs/migration/routes) when moving from one of them.

## Next steps

- [Install](/docs/get-started/install) and run the quickstart.
- Read [Architecture](/docs/build/architecture) for the execution model.
- Browse the [component catalog](/docs/components) or the
  [example catalog](/docs/reference/examples).
