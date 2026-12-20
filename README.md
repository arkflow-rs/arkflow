# ArkFlow

English · [简体中文](README_zh.md)

[![Rust CI](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml/badge.svg)](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml)

ArkFlow is a Rust stream processing engine. Define a pipeline in YAML: read events from Kafka or MQTT, transform them with SQL over Apache Arrow batches, and send the results to a database or another topic.

## Try a pipeline

1. Open the [SQL quickstart](https://arkflow-rs.com/docs/get-started/quickstart/#check-output) and launch its example in the browser. No installation or account needed.
2. Press **Run**. Of three sensor readings, only `north` (21.5) and `south` (14.2) meet the filter `value >= 10`. Try changing the threshold to `20`: only `north` remains.

The [Playground](https://arkflow-rs.com/playground/) uses in-memory data; it does not connect to your brokers. To run the same filter locally, [build the CLI](https://arkflow-rs.com/docs/get-started/install/) and save the [example configuration](https://arkflow-rs.com/docs/get-started/quickstart/#run-the-same-filter-from-a-terminal) as `readings-sql.yaml`. From the checkout:

```sh
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

## Where to go next

- [Choose a component](https://arkflow-rs.com/docs/components/): find configuration fields and examples, including Debezium CDC and Confluent Schema Registry codecs.
- [Recover after a crash](https://arkflow-rs.com/docs/build/wal/): enable a write-ahead log (WAL) for an input. For Kafka, see [exactly-once output](https://arkflow-rs.com/docs/build/exactly-once/) for the supported source/sink combinations and where duplicates are still possible.
- [Publish and roll back in the console](https://arkflow-rs.com/docs/get-started/control-plane-fleet/): start a Hub and one Agent, publish two versions to a test node, and compare the actual output after rollback.

These docs track `main`. For a [released version](https://github.com/arkflow-rs/arkflow/releases), use its matching documentation in the site's version menu.

<details>
<summary>Component type names for YAML configuration</summary>

**Inputs**

<!-- README_COMPONENTS:input START -->

- **Message brokers** (`kafka` / `mqtt` / `nats` / `amqp09` / `pulsar`): Consume messages.
- **Network** (`http` / `websocket` / `modbus`): Read network events or device data.
- **Storage** (`file` / `redis`): Read from files or Redis.
- **SQL** (`sql`): Query a database.
- **Testing** (`generate` / `memory`): Generate records or supply sample messages.
- **Multiple inputs** (`multiple_inputs`): Combine input streams.

<!-- README_COMPONENTS:input END -->

**Processors**

<!-- README_COMPONENTS:processor START -->

- **Query and transform** (`sql` / `vrl` / `python`): Process each batch.
- **Convert** (`json_to_arrow` / `arrow_to_json` / `protobuf_to_arrow` / `arrow_to_protobuf`): Convert between bytes and Arrow batches.
- **Batch** (`batch`): Group messages.
- **Enrich** (`lookup` / `embedding` / `llm`): Look up values, compute embeddings or call a language model.
- **Vector search** (`vector_search` / `milvus_search` / `pgvector_search`): Query an external vector store.

<!-- README_COMPONENTS:processor END -->

**Outputs**

<!-- README_COMPONENTS:output START -->

- **Messaging** (`kafka` / `mqtt` / `nats` / `amqp09` / `pulsar` / `http`): Publish or send messages.
- **Storage** (`sql` / `redis` / `mongodb` / `influxdb` / `iceberg`): Write records to a database or table.
- **Vector stores** (`qdrant` / `milvus` / `pgvector`): Store vectors.
- **Local** (`stdout` / `drop`): Print or discard results.

<!-- README_COMPONENTS:output END -->

**Buffers**

<!-- README_COMPONENTS:buffer START -->

- **Memory** (`memory`): Pass-through in compiled Streams.
- **Windows** (`session_window` / `tumbling_window`): Group records by session or interval.
- **Legacy** (`sliding_window`): Rejected in Streams; use a Job window operator instead.

<!-- README_COMPONENTS:buffer END -->

**Codecs**

<!-- README_COMPONENTS:codec START -->

- **Payloads** (`json` / `protobuf`): Encode and decode messages.
- **Wire formats** (`debezium_json` / `schema_registry`): Decode Debezium envelopes and Confluent Schema Registry messages.

<!-- README_COMPONENTS:codec END -->

**Temporary storage**

<!-- README_COMPONENTS:temporary START -->

- **Redis** (`redis`): Store external lookup state.

<!-- README_COMPONENTS:temporary END -->

</details>

## Project

[Contribute](https://arkflow-rs.com/docs/contribute/) · [CNCF Landscape listing](https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow) · [Apache License 2.0](LICENSE)

**Users:** Conalog (South Korea). To be listed, share your use case in [Who's using ArkFlow?](https://github.com/arkflow-rs/arkflow/issues/252).
