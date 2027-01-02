---
sidebar_position: 1
---

# Install

## Use a prebuilt CLI

From the [v0.7.0 release](https://github.com/arkflow-rs/arkflow/releases/tag/v0.7.0), download the archive for your OS and CPU and its matching `.sha256` file.

| Platform | Archive |
| --- | --- |
| macOS Apple silicon | `arkflow-0.7.0-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `arkflow-0.7.0-x86_64-apple-darwin.tar.gz` |
| Linux amd64 | `arkflow-0.7.0-x86_64-unknown-linux-gnu.tar.gz` |
| Linux arm64 | `arkflow-0.7.0-aarch64-unknown-linux-gnu.tar.gz` |

In the download directory, use the archive name without `.tar.gz` for `pkg`. For example, on Linux amd64:

```bash
pkg=arkflow-0.7.0-x86_64-unknown-linux-gnu
shasum -a 256 -c "$pkg.tar.gz.sha256" &&
  tar -xzf "$pkg.tar.gz" &&
  export PATH="$PWD/$pkg:$PATH" &&
  arkflow --version
```

On Linux, `sha256sum -c "$pkg.tar.gz.sha256"` also works. No Rust toolchain is required. The original v0.7.0 archives contain `arkflow` and `arkflow-server` and require the matching Python dynamic library even when the pipeline does not use a Python processor. Linux also requires a compatible glibc. If the executable cannot start, use the [Docker image](../operate/docker.md) or build from source on your machine.

## Build from source

- **Rust ≥ 1.97**, a C/C++ toolchain (including Clang and CMake), and `pkg-config`.
- For a full Linux build, install `protoc` (Debian: `protobuf-compiler`) and development packages for OpenSSL, SQLite, Python and libcurl. The Protobuf codec uses `protox` at runtime; this does **not** remove the full build's tool requirements.

```bash
git clone --branch v0.7.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --locked --release -p arkflow
export PATH="$PWD/target/release:$PATH"
arkflow --version
```

## Build profiles (feature gating)

Connector families are gated behind cargo features. A default build enables
every family; a minimal build compiles only the core engine plus the light
component set — useful for custom images and edge deployments.

| Feature | Components |
| --- | --- |
| `connectors-sql` | `sql` input/output (DuckDB, Ballista, MySQL/PostgreSQL/SQLite table providers) |
| `connectors-kafka` | `kafka` input/output |
| `connectors-python` | `python` processor |
| `connectors-mongodb` | `mongodb` output |
| `connectors-pulsar` | `pulsar` input/output |
| `connectors-hdfs` | `hdfs` object store of the `file` input |
| `connectors-mqtt` | `mqtt` input/output |
| `connectors-nats` | `nats` input/output |
| `connectors-amqp09` | `amqp09` (RabbitMQ) input/output |
| `connectors-iceberg` | `iceberg` (Apache Iceberg) output |
| `connectors-redis` | `redis` input/output/temporary |
| `connectors-websocket` | `websocket` input |
| `connectors-modbus` | `modbus` input |
| `ai-vector` | `embedding` / `llm` / `vector_search` / `milvus_search` / `pgvector_search` processors, `qdrant` / `milvus` / `pgvector` outputs |
| `processors-vrl` | `vrl` processor |
| `codecs-protobuf` | `protobuf` / `schema_registry` codecs, `arrow_to_protobuf` / `protobuf_to_arrow` processors |

```bash
# Default build: every family enabled (identical behavior to a build
# without the feature layer)
cargo build --release -p arkflow

# Minimal build: core engine + light components only.
# Cargo features are additive, so engine-minimal removes anything only
# together with --no-default-features.
cargo build --release -p arkflow --no-default-features --features engine-minimal

# Minimal build plus one family
cargo build --release -p arkflow --no-default-features --features engine-minimal,connectors-kafka
```

Always compiled regardless of features: `file` / `generate` / `http` /
`memory` / `multiple_inputs` inputs, `drop` / `http` / `influxdb` / `stdout`
outputs, `lookup` / `batch` / `arrow_to_json` / `json_to_arrow` / `sql`
processors, every buffer kind, and the `json` / `debezium_json` codecs. In a
build without a family, a config referencing its types fails validation and
names the missing feature, e.g. `Unknown input type: kafka (requires the
'connectors-kafka' feature)`.

## Run

```bash
# Run with a config file
arkflow --config config.yaml

# Validate a config without starting the engine
arkflow --config config.yaml --validate
```

## Component discovery & schema

ArkFlow exposes CLI commands that list every registered component and print its
configuration schema. These power editor auto-completion and are handy when
writing a config.

```bash
# List every input / output / processor / buffer / codec
arkflow components list
arkflow components list --kind input

# Print the config schema for one component (text or JSON)
arkflow components show input kafka
arkflow components show processor sql --format json

# Emit a complete JSON Schema for the whole engine config
arkflow schema > arkflow.schema.json
```

Point your editor's YAML language server at the generated schema for
field-level completion and validation.

Continue to [Quickstart](./2-quickstart.md).
