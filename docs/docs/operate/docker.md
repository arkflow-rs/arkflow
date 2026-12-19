---
description: Run ArkFlow as a Docker container.
---

# Docker

The repository ships a multi-stage [`docker/Dockerfile`](https://github.com/arkflow-rs/arkflow/blob/main/docker/Dockerfile)
that builds the release binary with `cargo-chef` layer caching and runs it on
`debian:bookworm-slim`. Release-tagged builds are published by CI as container
images; the sections below cover running the engine, persisting state, and
building your own image.

## Choosing the image tag

Pin a published image tag (for example `v0.6.0`, including the `v`) or a
digest. Avoid floating `:latest` in production. The `v0.6.0` image is Linux
amd64 only. On ARM64, run the commands below with Docker emulation enabled
or [build a native image from source](#build-your-own-image).

## Run the engine

The default image command is `/app/arkflow --config /app/etc/config.yaml`, so mounting
your configuration at that path is all a single-node deployment needs:

```bash
docker run --platform linux/amd64 -d --name arkflow \
  -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
  -v arkflow-data:/app/data \
  ghcr.io/arkflow-rs/arkflow:v0.6.0   # pin a released tag (or digest); do not float :latest in production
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
docker run --rm --platform linux/amd64 \
  -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
  ghcr.io/arkflow-rs/arkflow:v0.6.0 \
  /app/arkflow --config /app/etc/config.yaml --validate
```

Validation does not prove the running container can bind ports, write to
mounts, reach a broker, or deliver records. Start it and verify a real input
and output before deployment.

## Build your own image

The Dockerfile needs the full toolchain headers (clang, protobuf-compiler,
OpenSSL, libcurl, python3-dev for the Python UDF processor); the
`cargo-chef` planner/builder split keeps dependency rebuilds out of the
per-change path:

```bash
git clone --branch v0.6.0 --depth 1 https://github.com/arkflow-rs/arkflow.git
cd arkflow
docker build -f docker/Dockerfile -t arkflow:local .
```

:::note
The release profile uses fat LTO; the build needs ample disk and memory
(BuildKit cache plus link-time optimization). CI prunes the local image cache
and adds swap before building for the same reason.
:::

## Three Docker incidents (and their fixes)

**1. The container restarts and the pipeline starts cold.**
Everything the default relative paths write lands under `/app` — WAL
directories, embedded state, checkpoint stores. Without a volume, a
recreated container loses all of it. Mount one volume and point the
durable paths inside it:

```diff
 docker run --platform linux/amd64 -d --name arkflow \
    -v "$PWD/config.yaml:/app/etc/config.yaml:ro" \
-  ghcr.io/arkflow-rs/arkflow:v0.6.0
+  -v arkflow-data:/app/data \
+  ghcr.io/arkflow-rs/arkflow:v0.6.0
```

**2. Split-placement node never advertises `network_shuffle`.**
The data plane needs a routable port: `health_check.data_port` +
`health_check.data_host` (the LAN address peers dial, not `0.0.0.0`) and
`-p <data_port>:<data_port>`. Without them the node keeps colocated
placement — quiet, and useless for split jobs (see
[Distributed Jobs](../build/distributed-jobs.md)).

**3. `--validate` passes on the host, the container fails at startup.**
The container mounts the config read-only at `/app/etc/config.yaml` — a
config with relative paths (`./data/wal`) resolves inside the container,
not the host directory you tested against. Validate *inside* the image
(the exact command is under "Validate before containerizing" below) and
keep durable paths under the mounted volume.

## Control plane and console

The Hub and its console ship separately from the engine container — their
deployment model (binary flags, SQLite/PostgreSQL storage, static console
assets) is covered in
[Control plane deployment](./control-plane/deploy.md).
