---
description: Run ArkFlow as a Docker container.
---

# Docker

The repository ships a multi-stage [`docker/Dockerfile`](https://github.com/arkflow-rs/arkflow/blob/main/docker/Dockerfile)
that builds the release binary with `cargo-chef` layer caching and runs it on
`debian:bookworm-slim`. Release-tagged builds are published by CI as container
images; the sections below cover running the engine, persisting state, and
building your own image.


Pin a published image tag (for example `v0.7.0`, including the `v`) or a digest; avoid floating `:latest` in production. Images from `v0.7.0` onward are multi-arch (linux/amd64 and linux/arm64). Image `v0.6.0` is Linux amd64 only; on ARM64, use Docker emulation or build a native image.

## Run the engine

The image entrypoint is `arkflow --config /app/etc/config.yaml`, so mounting
your configuration at that path is all a single-node deployment needs:

```bash
docker run -d --name arkflow \
  -v $PWD/config.yaml:/app/etc/config.yaml:ro \
  -v arkflow-data:/app/data \
  ghcr.io/arkflow-rs/arkflow:v0.7.0   # pin a released tag (or digest); do not float :latest in production
```

- **`-v arkflow-data:/app/data`** persists only files under `/app/data`.
  Put the local WAL, embedded state, and any local checkpoint store under
  this volume; a mount does not preserve files written elsewhere.

The default health listener binds to `127.0.0.1:8080` **inside the container**;
a Docker port mapping alone cannot reach it. If the Docker host needs a
probe, add this block to the mounted private config. Replace the placeholder
with a strong random token and keep it out of source control:

```yaml validate=fragment wrap=engine
health_check:
  enabled: true
  address: "0.0.0.0:8080"
  api_token: "<replace-with-a-random-token>"
```

Publish with `-p 127.0.0.1:8080:8080`, then run
`curl -fsS http://127.0.0.1:8080/readiness` on the Docker host. Health routes
share this listener with the control API: keep the token and do not publish
the port directly to the internet.

### Distributed jobs

Use compatible engine and Hub/Agent builds. Basic split placement is
available in `v0.6.0`; coordinated recovery of a durable split Job is Next
only. Pin images to a recorded digest or source commit.

A node participating in a `split` placement must publish a routable data
plane: set `health_check.data_port` and `health_check.data_host` (the LAN
address peers dial, not `0.0.0.0`), and publish the port with
`-p <data_port>:<data_port>`. Nodes without `data_port` keep the co-located
placement behavior and never advertise the `network_shuffle` capability —
see [Distributed Jobs](../build/distributed-jobs.md).

## Validate before containerizing

The image carries the full binary, so a misconfigured deployment can be caught
before it enters orchestration:

```bash
docker run --rm \
  -v $PWD/config.yaml:/app/etc/config.yaml:ro \
  ghcr.io/arkflow-rs/arkflow:v0.7.0 \
  /app/arkflow --config /app/etc/config.yaml --validate
```

## Build your own image

The Dockerfile needs the full toolchain headers (clang, protobuf-compiler,
OpenSSL, libcurl, python3-dev for the Python UDF processor); the
`cargo-chef` planner/builder split keeps dependency rebuilds out of the
per-change path:

```bash
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow
docker build -f docker/Dockerfile -t arkflow:local .
```

:::note
The release profile uses fat LTO; the build needs ample disk and memory
(BuildKit cache plus link-time optimization). CI prunes the local image cache
and adds swap before building for the same reason.
:::

## Control plane and console

The Hub and its console ship separately from the engine container — their
deployment model (binary flags, SQLite/PostgreSQL storage, static console
assets) is covered in
[Control plane deployment](./control-plane/deploy.md).
