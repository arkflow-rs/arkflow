---
title: Install
sidebar_position: 1
---

<TrackMark track="quickstart" />

# Install

ArkFlow runs as a standalone executable. Install it from a prebuilt archive
attached to the GitHub release, by building from source (Cargo on a supported
platform), or by pulling a published container image. This page gets you a
working binary, verifies it against a real pipeline, and covers the deployment
shapes production uses.

## Stable or Next?

- **Stable**: use the [latest GitHub release](https://github.com/arkflow-rs/arkflow/releases/latest), and read the matching version of the docs in the version menu. The commands on this page use `v0.7.0`. It ships prebuilt binary archives for macOS and Linux (below), engine and Hub server container images for `linux/amd64` and `linux/arm64`, and a Python SDK wheel.
- **Next**: build a specific commit from `main` to try unreleased features. Record the source commit: `arkflow --version` alone may show the same version string on both builds.

## Install a prebuilt archive

Every release publishes archives for macOS (Apple silicon and Intel) and Linux
(amd64 and arm64). Each archive and its SHA-256 checksum file carry the same
name plus a `.sha256` suffix:

| Platform | Archive |
| --- | --- |
| macOS Apple silicon | `arkflow-0.7.0-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `arkflow-0.7.0-x86_64-apple-darwin.tar.gz` |
| Linux amd64 | `arkflow-0.7.0-x86_64-unknown-linux-gnu.tar.gz` |
| Linux arm64 | `arkflow-0.7.0-aarch64-unknown-linux-gnu.tar.gz` |

Download the archive for your platform, verify the checksum, and unpack —
substitute the file names that match your platform:

```bash
VER=0.7.0
ARCH=aarch64-apple-darwin # x86_64-apple-darwin | x86_64-unknown-linux-gnu | aarch64-unknown-linux-gnu
curl -fLO "https://github.com/arkflow-rs/arkflow/releases/download/v${VER}/arkflow-${VER}-${ARCH}.tar.gz"
curl -fLO "https://github.com/arkflow-rs/arkflow/releases/download/v${VER}/arkflow-${VER}-${ARCH}.tar.gz.sha256"
shasum -a 256 -c "arkflow-${VER}-${ARCH}.tar.gz.sha256" # sha256sum -c on Linux
tar -xzf "arkflow-${VER}-${ARCH}.tar.gz"
./arkflow-${VER}-${ARCH}/arkflow --version
```

Each archive contains the `arkflow` engine binary and the `arkflow-server`
control-plane binary next to a copy of `LICENSE` and `README.md`.

## Build the stable CLI from source

Use Rust 1.97 or later. A full Linux build needs a C/C++ toolchain (including
Clang and CMake), `pkg-config`, `protoc`, and development packages for OpenSSL, SQLite,
Python, and libcurl. See the [v0.7.0 Dockerfile](https://github.com/arkflow-rs/arkflow/blob/v0.7.0/docker/Dockerfile)
for the Debian build dependencies used by the published image.

```bash
git clone --branch v0.7.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --locked --release -p arkflow
./target/release/arkflow --version
```

If you build an unreleased commit instead, check out that exact commit before
building and record `git rev-parse HEAD` with your deployment.

## Verify with the four-stage pipeline

Copy `readings-sql.yaml` from the [terminal quickstart](./2-quickstart.md#run-the-same-filter-from-a-terminal).
Run these commands from the checkout:

```bash
./target/release/arkflow --config readings-sql.yaml --validate
./target/release/arkflow --config readings-sql.yaml
```

The filter should print the `north` and `south` readings, but not `west`.
Press Ctrl+C to stop. Validation checks the configuration with the installed
binary; it does not prove broker access, storage permissions, or delivery to
a real destination. For containers, see the [Docker guide](../operate/docker.md).

## Production deployment shapes

### Build profiles (feature gating)

Connector families are gated behind Cargo features. A default build enables
every family; a minimal build compiles only the core engine plus the light
component set — useful for custom images and edge deployments.

Select the CLI package with `-p arkflow`. Without it, Cargo also builds the
Python package and enables its VRL and vector features in the shared plugin.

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

### Container images

Images are published for `linux/amd64` and `linux/arm64`:

```bash
docker pull ghcr.io/arkflow-rs/arkflow:v0.7.0
```

Deployment on Docker or Kubernetes — volumes for WAL/state, health checks,
resource limits — is covered in [Docker](../operate/docker.md) and
[Kubernetes](../operate/kubernetes.md). Release builds use fat LTO, so build
with headroom (CI reserves extra memory/swap for exactly this reason); debug
builds are the right tool for iterating on the engine itself.

### Component discovery & schema

Every registered component and its full config schema is queryable offline —
this powers editor autocompletion and saves a round trip to the docs:

```bash
# List every input / output / processor / buffer / codec
./target/release/arkflow components list
./target/release/arkflow components list --kind input

# Print the config schema for one component (text or JSON)
./target/release/arkflow components show input kafka
./target/release/arkflow components show processor sql --format json

# Emit a complete JSON Schema for the whole engine config
./target/release/arkflow schema > arkflow.schema.json
```

Point your editor's YAML language server at the generated schema for
field-level completion and validation.

## Three install-time failures (and their fixes)

**1. `linker: No such file or directory` during `cargo build`.**
A fresh container or minimal image lacks a C toolchain; the build needs a
linker plus OpenSSL/libcurl headers. Install the system packages your
distro's Rust guide names (on Debian: `build-essential pkg-config libssl-dev`),
or skip source builds entirely and use a prebuilt archive or the published
image.

**2. `Unknown input type: kafka (requires the 'connectors-kafka' feature)` at validation.**
The binary was built with `--no-default-features --features engine-minimal`
and the config references a gated component. Rebuild with the family added
(`--features engine-minimal,connectors-kafka`) or use the default build. The
error names the feature — there is no hidden registry.

**3. `port is already in use` on first run.**
A previous `arkflow` process (or another service) holds the HTTP health port
or an input's listen address. `lsof -i :8080` finds the holder; either stop it
or move the stream's `address`. Because bind failures surface synchronously at
startup — the process exits instead of running half-alive — this failure shows
up immediately, not mid-stream.

```diff
 # config.yaml — the stream's HTTP input collided with another service
-    input:
-      type: http
-      address: "0.0.0.0:8080"
+    input:
+      type: http
+      address: "0.0.0.0:8081"
```
