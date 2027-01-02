# ArkFlow

English · [简体中文](README_zh.md)

[![Rust CI](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml/badge.svg)](https://github.com/arkflow-rs/arkflow/actions/workflows/rust.yml)

**ArkFlow is a Rust stream processing engine for routing, filtering, and transforming data in flight.** Define your inputs, processing steps, and outputs in YAML. Run a pipeline in one process, or use the control plane to manage a fleet. SQL operates on Apache Arrow batches through DataFusion.

[Try in the browser](https://arkflow-rs.com/playground/) · [Install](https://arkflow-rs.com/docs/get-started/install/) · [Documentation](https://arkflow-rs.com/docs/) · [Releases](https://github.com/arkflow-rs/arkflow/releases)

> **Installing v0.7.0?** The original macOS and Linux executables require the Python library they were built against, even if your pipeline does not use Python. On Linux they also need a compatible glibc. If the executable fails at startup, use the [Docker image](https://arkflow-rs.com/docs/operate/docker/) or [build v0.7.0 from source](https://github.com/arkflow-rs/arkflow/tree/v0.7.0).
>
> If your download includes a `python/` directory, move the **whole extracted directory** when installing. Keep `python/` beside `arkflow` and `arkflow-server`, rather than copying just the executable to your `PATH`. Use the bundled `python/bin/python3`, not the system Python, for Python processor dependencies.

## What you can build

- **Route or reshape events.** Read orders from Kafka, filter and reshape them with SQL, and send the result to another topic. For telemetry, read MQTT or Modbus and group readings into [time windows](https://arkflow-rs.com/docs/solutions/industrial-iot/).
- **Move database changes downstream.** Decode Debezium CDC events, or read Confluent Schema Registry payloads with the matching codec. See the [component catalog](https://arkflow-rs.com/docs/components/) for connectors, schemas, and examples.
- **Plan for failures.** Use a [dead-letter queue](https://arkflow-rs.com/docs/build/dead-letter-queues/) to inspect bad records. Enable a [write-ahead log (WAL)](https://arkflow-rs.com/docs/build/wal/) when an input cannot replay on its own. [Exactly-once output](https://arkflow-rs.com/docs/build/exactly-once/) depends on the configured source and sink; check the supported modes before relying on it.

## Quickstart: filter three sensor readings

**No install:** open the [SQL example in the quickstart](https://arkflow-rs.com/docs/get-started/quickstart/#check-output), launch it in the Playground, and press **Run**. The browser example uses sample data; it does not test broker connectivity or crash recovery.

**Run locally:** [build the CLI](https://arkflow-rs.com/docs/get-started/install/) and save this complete configuration as `readings-sql.yaml` in the checkout. It needs no broker, database, or credentials.

```yaml
streams:
  - id: readings
    input:
      type: memory
      messages:
        - '{"sensor":"north","value":21.5}'
        - '{"sensor":"west","value":9.8}'
        - '{"sensor":"south","value":14.2}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT sensor, value AS reading FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
```

```sh
./target/release/arkflow --config readings-sql.yaml --validate &&
  ./target/release/arkflow --config readings-sql.yaml
```

Look for `north` (21.5) and `south` (14.2), in either order, then stop with Ctrl+C. Change the threshold to `20` and run again: only `north` should remain. The [full quickstart](https://arkflow-rs.com/docs/get-started/quickstart/) shows how to try your own JSONL and tell an empty result from a bad record.

## From a local pipeline to a fleet

Start with a **standalone engine** when one machine can run your pipelines. Use the CLI to validate YAML before starting it, or see the [Docker guide](https://arkflow-rs.com/docs/operate/docker/) for container deployment.

When you need to manage several nodes, add the **Hub, Agents, and web console**. The Hub tracks the intended configuration; Agents report what they are actually running. In the console you can validate a candidate configuration, publish it to a node, and inspect release history before rolling back.

![ArkFlow web console: validated YAML for node-a, with Publish enabled and version and rollback history on the right](docs/static/img/console/workflows/config-validated-en-light.webp)

*Console screenshot from a test node: the candidate passed validation. It is not live until it is published and the node reports the new version.*

Follow the [first console publish and rollback](https://arkflow-rs.com/docs/get-started/control-plane-fleet/) with one Hub and one Agent. Check the node's version **and** its output, not just the success message. For architecture and operations, see the [control-plane guide](https://arkflow-rs.com/docs/operate/control-plane/).

## Reference and community

- Start with a [Stream](https://arkflow-rs.com/docs/build/streams/) for a pipeline with an input, processing steps, and an output. Use a [Job DAG](https://arkflow-rs.com/docs/build/jobs/) when you need joins or branching.
- To test whether a specific record replays after a crash, run the local [durable pipeline tutorial](https://arkflow-rs.com/docs/get-started/durable-pipeline/).

[Contribute](https://arkflow-rs.com/docs/contribute/) · [Apache 2.0 License](LICENSE) · [CNCF Landscape listing](https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow)

The website's **Next** docs track `main`. If you use a released version, select its matching documentation in the version menu.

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
- **Enrich** (`lookup` / `text_chunk` / `embedding` / `llm`): Split text into chunks, look up external values, compute embeddings, or call a language model.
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

**Users:** Conalog (South Korea). Share your use case in [Who's using ArkFlow?](https://github.com/arkflow-rs/arkflow/issues/252) if you want to be listed. Join the [Discord community](https://discord.gg/CwKhzb8pux) to discuss the project.
