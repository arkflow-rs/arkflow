---
sidebar_position: 9
description: What the embedded Python SDK does not do yet.
---

# Limitations

:::warning Experimental — breaking changes may land in any release

Pin your version and read the changelog before upgrading.

:::

The embedded SDK is a subset of the engine, exposed through a small builder.
Know these boundaries before you commit to it:

| Area | Limitation | Workaround |
| --- | --- | --- |
| API stability | May change or break in any release. | Pin the exact version; read the changelog before upgrading. |
| Sources | Builder methods cover `from_iter`, `from_kafka`, `from_http`. Other inputs (MQTT, NATS, SQL, files, …) are not exposed as builder methods. | Export/import YAML with `run_yaml` and use the full input catalog, or ask for a builder method. |
| Sinks | Builder methods cover `to_kafka`, `to_qdrant`, `to_stdout`. Other outputs are not exposed. | Same as sources: `run_yaml` with a full YAML config. |
| In-memory source | `from_iter` pipelines have no offsets; every run replays the container, and they cannot be exported with `to_yaml`. | Use a connector source when resume or export matters. |
| Delivery semantics | Only `run()` is end-to-end under the durability contract; `take`/`collect`/`iter_batches` are sampling and never rewind. | Use `run()` for consumption that must be crash-safe. |
| Multiple pipelines | Each `Pipeline` is one stream; multi-stream configs are not expressed in the builder. | Write a YAML config with several streams and run it with `run_yaml`. |
| Job DAG features | Joins, distributed placement, and the Job DAG are not exposed in the builder. | Export YAML, add the job section, deploy on the server. |
| Feature gating | Connector types require their cargo feature on the wheel; a missing feature raises `ConfigError`. | Build with the required feature or use a full binary/server. |
| Error typing | Error messages are strings; there is no structured error-code API yet. | Match on the three exception classes; see [errors](/docs/sdk/python/errors). |

## What is explicitly supported

- In-process execution with bounded backpressure (same 1024-batch channel).
- Arrow PyCapsule interchange with Polars/DuckDB/PyArrow — zero-copy, no
  `pyarrow` dependency.
- Ephemeral, local-durable, and S3 WAL state via `state_path`.
- `to_yaml` graduation with `python` processor placeholders restored through
  `run_yaml(..., python_processors=...)`.

## Status and stabilization

The SDK follows the workspace version while experimental (0.x). Stabilization
will be announced in the release notes; until then treat every upgrade as a
potentially breaking one.

## Related pages

- [Overview](/docs/sdk/python/overview)
- [Install and wheels](/docs/sdk/python/install-and-wheels)
- [Graduation to server](/docs/sdk/python/graduation-to-server)
