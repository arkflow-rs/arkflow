---
sidebar_position: 11
description: Consolidated known limitations with version boundaries and alternatives.
---

# Known limitations

Aggregated from the component and concept pages: what ArkFlow explicitly does
not support today, the version boundary, and the practical alternative. When a
limitation is removed, this page and the owning component page change together.

## Engine and processing

| Limitation | Boundary | Alternative |
| --- | --- | --- |
| Per-batch SQL: the `sql` processor has no continuous aggregation state | current | Job event-time windows / window buffers for continuous aggregates |
| `MATCH_RECOGNIZE` / CEP patterns in SQL | current | chained processors, Python UDF, or a custom plugin |
| Temporal (lookup) joins, non-equi joins, cross-node shuffle joins in the Job DAG join | current | `lookup` processor for enrichment; colocated join; repartition via a topic |
| HA across nodes for the WAL (replicated WAL / consensus) | current | object-store WAL, or a durable replayable source (Kafka) in front |
| Multi-input `sliding_window` / `join` legacy buffers | rejected at compile time since 0.6 | Job DAG window/join operators |

## Connectors

| Limitation | Boundary | Alternative |
| --- | --- | --- |
| Kafka Streams-style exactly-once on non-transactional sinks | current | transactional Kafka output (optionally L3), idempotent sinks |
| Debezium Avro/Protobuf envelopes | current (JSON only) | schema-registry Avro codec on plain topics, or JSON envelopes |
| Protobuf schema references (imports) in the schema-registry codec | current | bundle a single-file schema |
| Pulsar basic username/password auth | current | `token` or `o_auth2` (client credentials) |
| NATS comma-separated cluster URL list | current | single URL behind a load balancer / connection pool |
| MongoDB output: nested Arrow values and codecs | current (first version) | flatten before writing |
| Milvus auto-id collections (no `id_field`) | current | carry an explicit id column |

## Control plane

| Limitation | Boundary | Alternative |
| --- | --- | --- |
| Hub HA with SQLite storage | current | PostgreSQL for multi-instance lease election |
| Malicious-admin self-approval prevention (admin holds `ManageUsers`) | current (by design) | external review/alerting on the audit trail |
| Node fleet cap of 256 agents per Hub | current | multiple Hubs with agent multi-Hub discovery |
| Central secret store | planned (Hub references resolve node-local `${secret:}`) | `${secret:}`/`${env:}` references resolved at dispatch |
| Agentic Ops is stdio-only; no direct deploy, rollback or approval decision | Node diagnostics can enqueue operations; opt-in submission can create an approval request. Neither changes deployed configuration | [Agentic Ops](/docs/operate/control-plane/agentic-ops) documents the bounded catalogue; humans decide in the console |

## Python SDK

| Limitation | Boundary | Alternative |
| --- | --- | --- |
| API stability | experimental — may break in any release | pin the exact version |
| Builder covers `from_iter`/`from_kafka`/`from_http` and `to_kafka`/`to_qdrant`/`to_stdout` only | current | full YAML via `run_yaml` |
| `from_iter` pipelines cannot be exported or resumed | current | connector sources for resume/export |
| Multi-stream configs and Job DAG features not in the builder | current | YAML + `run_yaml`, or `to_yaml` graduation |

Full SDK boundary list: [SDK limitations](/docs/sdk/python/limitations).

## Documentation-side boundaries

- Versioned snapshots older than 0.7.x are English-first (zh-Hans ships for
  current, 0.8.x, and 0.7.x).
- The examples gallery is generated; hand edits between the gallery markers
  are overwritten by the generator.

## Related pages

- [Compatibility and upgrade matrix](/docs/reference/compatibility)
- [SDK limitations](/docs/sdk/python/limitations)
- [Troubleshooting](/docs/operate/troubleshooting)
