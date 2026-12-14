---
title: Install
sidebar_position: 1
---

<TrackMark track="quickstart" />

# Install

ArkFlow runs as a standalone executable. Install it by building from source
(Cargo on a supported platform) or by pulling a published container image. This page gets you a working binary, verifies it against a real
pipeline, and covers the deployment shapes production uses.

## When to use which path

**Build from source** when you want the smallest possible image, a custom
feature set (see [build profiles](#build-profiles-feature-gating) below), or
you are developing on the engine. Use Rust ≥ 1.97 and the native build
dependencies for your enabled features. The full Linux build uses a C/C++
toolchain (including Clang and CMake), `pkg-config`, and development packages
for OpenSSL, SQLite, Python, and libcurl. See the [Dockerfile](https://github.com/arkflow-rs/arkflow/blob/main/docker/Dockerfile)
for the exact Debian package list used by the container build.

**Use the container image** for Docker or Kubernetes. A released image uses
the Git tag including its `v`, for example `ghcr.io/arkflow-rs/arkflow:v0.6.0`.
That image is Linux amd64 only; on ARM64 use Docker emulation or build the
native image from source.

Don't overthink a first install: a plain `cargo build --release` gives you the
full-featured binary. The one habit to avoid is floating `:latest` in
production — pin a released tag (or digest) so a redeploy never silently picks
up a different engine.

## Minimal runnable example

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow
cargo build --release          # the binary lands at ./target/release/arkflow
```

After creating `config.yaml` from the next section, validate it before running:

```bash
./target/release/arkflow --config config.yaml --validate
```

Success is silent (exit code 0); a bad config prints the reason and exits 1:

```text
Invalid configuration: streams[0]: Configuration error: Unknown input type: kafak
```

Validation compiles the config through the real engine kernel: YAML syntax,
stream id syntax and uniqueness, unknown component types, missing required
fields, job graph references, and engine-level settings all fail here — with
the failing stream named — before any data flows.

## Verify with the four-stage pipeline

The [quickstart](./2-quickstart.md) uses saved readings. This check instead generates a fresh batch every second: `generate` → `json_to_arrow` → `sql` → `stdout`. Run it once after installing; if it prints filtered rows, your
toolchain, binary, and config loader all work.

```bash title="config.yaml"
cat > config.yaml <<'EOF'
logging:
  level: info
streams:
  - input:
      type: generate
      context: '{ "timestamp": 1757000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 10
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT * FROM flow WHERE value >= 10"
    output:
      type: stdout
      codec:
        type: json
EOF
./target/release/arkflow --config config.yaml --validate
./target/release/arkflow --config config.yaml
```

Stop with `Ctrl+C`. To compare filtered rows with failed records, follow the [Quickstart](./2-quickstart.md).

## Production deployment shapes

### Build profiles (feature gating)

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
cargo build --release

# Minimal build: core engine + light components only.
# Cargo features are additive, so engine-minimal removes anything only
# together with --no-default-features.
cargo build --release --no-default-features --features engine-minimal

# Minimal build plus one family
cargo build --release --no-default-features --features engine-minimal,connectors-kafka
```

Always compiled regardless of features: `file` / `generate` / `http` /
`memory` / `multiple_inputs` inputs, `drop` / `http` / `influxdb` / `stdout`
outputs, `lookup` / `batch` / `arrow_to_json` / `json_to_arrow` / `sql`
processors, every buffer kind, and the `json` / `debezium_json` codecs. In a
build without a family, a config referencing its types fails validation and
names the missing feature, e.g. `Unknown input type: kafka (requires the
'connectors-kafka' feature)`.

### Container images

```bash
docker pull --platform linux/amd64 ghcr.io/arkflow-rs/arkflow:v0.6.0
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
or skip source builds entirely and pull the published image.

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
