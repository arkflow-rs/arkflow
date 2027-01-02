---
description: Curated end-to-end ArkFlow examples, generated from the example manifest.
---

# Example catalog

These examples are maintained with the repository. Service-backed examples
require the corresponding local service; use the quickstart first when learning
the configuration shape. The three end-to-end cases walk a whole flow:

- **[Vector RAG](/docs/build/recipes/vector-rag-pipeline)** — embed, store,
  retrieve, and answer (recipes `vector-rag-pipeline` / `semantic-search`).
- **[CDC to warehouse](/docs/build/recipes/case-cdc-warehouse)** — Debezium CDC into
  an upserting warehouse table (recipe `cdc-warehouse`).
- **[Fleet rollout](/docs/build/recipes/case-fleet-rollout)** — use node labels
  to roll out a configuration to selected agents and verify the result.

<!-- EXAMPLES_GALLERY:START -->

70 examples are registered in `docs/reference/example-manifest.json`. Every YAML under `examples/` must be registered there — an unregistered file is a gate failure. "Validated offline" means the registered example is deep-validated through the real engine parser by a workspace test; exceptions carry an explicit reason in the manifest.

| Name | File | Validation |
| --- | --- | --- |
| `amqp09` | [`amqp09_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/amqp09_example.yaml) | validated offline |
| `case-cdc-warehouse` | [`case_cdc_warehouse.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_cdc_warehouse.yaml) | validated offline |
| `case-fleet-rollout` | [`case_fleet_rollout.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_fleet_rollout.yaml) | validated offline |
| `case-order-stream-sql` | [`case_order_stream_sql.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_order_stream_sql.yaml) | validated offline |
| `case-telemetry-windows` | [`case_telemetry_windows.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_telemetry_windows.yaml) | validated offline |
| `case-webhook-durable` | [`case_webhook_durable.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_webhook_durable.yaml) | validated offline |
| `cdc-debezium` | [`cdc_debezium.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/cdc_debezium.yaml) | validated offline |
| `control-plane` | [`control_plane_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/control_plane_example.yaml) | validated offline |
| `control-plane-hub` | [`control_plane_hub.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/control_plane_hub.yaml) | validated offline |
| `control-plane-node` | [`control_plane_node.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/control_plane_node.yaml) | validated offline |
| `control-plane-smoke` | [`control_plane_smoke.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/control_plane_smoke.yaml) | validated offline |
| `dlq-structured` | [`dlq_structured_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/dlq_structured_example.yaml) | validated offline |
| `drop-output` | [`drop_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/drop_output_example.yaml) | validated offline |
| `durability` | [`durability_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example.yaml) | validated offline |
| `durability-aggressive` | [`durability_example_aggressive.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example_aggressive.yaml) | validated offline |
| `durability-compressed` | [`durability_example_compressed.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example_compressed.yaml) | validated offline |
| `durability-parallel` | [`durability_example_parallel.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example_parallel.yaml) | validated offline |
| `durability-s3` | [`durability_example_s3.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_example_s3.yaml) | validated offline |
| `durability-smoke` | [`durability_smoke_test.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/durability_smoke_test.yaml) | validated offline |
| `embedding-milvus-pipeline` | [`embedding_milvus_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/embedding_milvus_pipeline.yaml) | validated offline |
| `embedding-pgvector-pipeline` | [`embedding_pgvector_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/embedding_pgvector_pipeline.yaml) | validated offline |
| `embedding-processor` | [`embedding_processor.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/embedding_processor.yaml) | validated offline |
| `embedding-qdrant-pipeline` | [`embedding_qdrant_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/embedding_qdrant_pipeline.yaml) | validated offline |
| `eos-kafka` | [`eos-kafka.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/eos-kafka.yaml) | validated offline |
| `eos-kafka-l3` | [`eos-kafka-l3.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/eos-kafka-l3.yaml) | validated offline |
| `howto-cdc-schema-registry` | [`howto_cdc_schema_registry.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/howto_cdc_schema_registry.yaml) | validated offline |
| `http-client` | [`http_client_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/http_client_example.yaml) | validated offline |
| `http-server` | [`http_server_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/http_server_example.yaml) | validated offline |
| `iceberg-output` | [`iceberg_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/iceberg_output_example.yaml) | validated offline |
| `job_join` | [`job_join.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/job_join.yaml) | validated offline |
| `job_join_outer` | [`job_join_outer.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/job_join_outer.yaml) | validated offline |
| `jobs-local` | [`jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml) | validated offline |
| `join-buffer` | [`join_buffer_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/join_buffer_example.yaml) | offline: The legacy join buffer cannot compile to the unified kernel by design; the file is kept as a migration reference pointing to the Job DAG join operator. |
| `kafka-input` | [`kafka_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/kafka_example.yaml) | validated offline |
| `kafka-input-sasl-ssl` | [`kafka_input_sasl_ssl.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/kafka_input_sasl_ssl.yaml) | validated offline |
| `kafka-input-sasl-ssl-secrets` | [`kafka_input_sasl_ssl_secrets.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/kafka_input_sasl_ssl_secrets.yaml) | validated offline |
| `kafka-output-sasl-ssl` | [`kafka_output_sasl_ssl.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/kafka_output_sasl_ssl.yaml) | validated offline |
| `llm-rewrite-pipeline` | [`llm_rewrite_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/llm_rewrite_pipeline.yaml) | validated offline |
| `lookup-processor` | [`lookup_processor.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/lookup_processor.yaml) | validated offline |
| `milvus-rag-query-pipeline` | [`milvus_rag_query_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/milvus_rag_query_pipeline.yaml) | validated offline |
| `mongodb-output` | [`mongodb_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/mongodb_output_example.yaml) | validated offline |
| `mqtt` | [`mqtt_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/mqtt_example.yaml) | validated offline |
| `nats-input` | [`nats_input_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/nats_input_example.yaml) | validated offline |
| `nats-output` | [`nats_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/nats_output_example.yaml) | validated offline |
| `pgvector-rag-query-pipeline` | [`pgvector_rag_query_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/pgvector_rag_query_pipeline.yaml) | validated offline |
| `protobuf` | [`protobuf_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/protobuf_example.yaml) | validated offline |
| `pulsar-tls` | [`pulsar_tls_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/pulsar_tls_example.yaml) | validated offline |
| `python-processor` | [`python_processor_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/python_processor_example.yaml) | validated offline |
| `quickstart` | [`generate_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/generate_example.yaml) | validated offline |
| `rag-query-pipeline` | [`rag_query_pipeline.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/rag_query_pipeline.yaml) | validated offline |
| `recipe-17-incremental-doc-indexing` | [`recipe_17_incremental_doc_indexing.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_17_incremental_doc_indexing.yaml) | validated offline |
| `recipe-18-event-structured-extraction` | [`recipe_18_event_structured_extraction.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_18_event_structured_extraction.yaml) | validated offline |
| `recipe-19-governed-rag-qa` | [`recipe_19_governed_rag_qa.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_19_governed_rag_qa.yaml) | validated offline |
| `redis-input` | [`redis_input_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/redis_input_example.yaml) | validated offline |
| `redis-output` | [`redis_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/redis_output_example.yaml) | validated offline |
| `redis-temporary` | [`redis_temporary_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/redis_temporary_example.yaml) | validated offline |
| `schema-registry` | [`schema_registry.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/schema_registry.yaml) | validated offline |
| `schema-registry-avro` | [`schema_registry_avro.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/schema_registry_avro.yaml) | validated offline |
| `semantic-search-pgvector` | [`semantic_search_pgvector.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/semantic_search_pgvector.yaml) | validated offline |
| `sql-dedup` | [`sql_dedup.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_dedup.yaml) | validated offline |
| `sql-input` | [`sql_input_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_input_example.yaml) | validated offline |
| `sql-output` | [`sql_output_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_output_example.yaml) | validated offline |
| `sql-output-upsert` | [`sql_output_upsert.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_output_upsert.yaml) | validated offline |
| `sql-scd` | [`sql_scd.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_scd.yaml) | validated offline |
| `sql-sessionization` | [`sql_sessionization.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_sessionization.yaml) | validated offline |
| `sql-temporal-join` | [`sql_temporal_join.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_temporal_join.yaml) | validated offline |
| `sql-top-n-per-key` | [`sql_top_n_per_key.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/sql_top_n_per_key.yaml) | validated offline |
| `text-chunk` | [`text_chunk_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/text_chunk_example.yaml) | validated offline |
| `vrl` | [`vrl_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/vrl_example.yaml) | validated offline |
| `websocket-input` | [`websocket_input_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/websocket_input_example.yaml) | validated offline |

<!-- EXAMPLES_GALLERY:END -->

For each service-backed example, validate credentials and endpoints before
running it in a shared environment.

## Related pages

- [Recipes](/docs/build/recipes)
- [Quickstart](/docs/get-started/quickstart)
- [Feature-gated builds](/docs/build/feature-gating) — what a reduced binary can run
