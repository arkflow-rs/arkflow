---
slug: recipes
title: Recipes
description: Task-focused recipes — guided how-tos and end-to-end cases, each backed by a runnable example YAML from the repository.
sidebar_position: 8
---

# Recipes

Task-oriented guides for the things you actually build. Every recipe ships a
runnable YAML under `examples/` in the repository, and every one of those is
deep-validated by CI — the config you read is the config that runs.

## How-tos

1. [Consume Kafka and write to SQL](./recipes/1-kafka-to-sql.md)
2. [Ingest CDC with Debezium](./recipes/2-cdc-debezium.md)
3. [Aggregate in windows](./recipes/3-windowed-aggregation.md)
4. [Ingest over HTTP](./recipes/4-http-ingestion.md)

## AI / vector

5. [Vector RAG pipeline](./recipes/13-vector-rag-pipeline.md) — embed documents and answer questions with retrieval
6. [Semantic search](./recipes/14-semantic-search.md) — embed a query and retrieve the nearest neighbors
7. [Incremental document indexing](./recipes/17-incremental-doc-indexing.md) — chunk documents with `text_chunk`, embed with concurrency/dimensions, and upsert idempotently
8. [Event structured extraction & routing](./recipes/18-event-structured-extraction.md) — extract validated JSON with `llm` (`output_schema` + `validation_retries`), route via SQL, and isolate failures to DLQ
9. [Governed RAG Q&A](./recipes/19-governed-rag-qa.md) — protect online RAG with `rate_limit` (RPM + TPM), `circuit_breaker`, and DLQ degradation

## End-to-end cases

- [Durable webhook collection](./recipes/10-case-webhook-durable.md)
- [Order stream into MySQL](./recipes/11-case-order-stream-sql.md)
- [IoT telemetry with windowed aggregation](./recipes/12-case-telemetry-windows.md)
- [CDC to warehouse](./recipes/15-case-cdc-warehouse.md) — Debezium changes into an upserting table
- [Fleet rollout](./recipes/16-case-fleet-rollout.md) — Hub-managed nodes with a selector-targeted rollout

Control-plane rollout is covered under
[Operate → Rollout](../operate/rollout.md).
