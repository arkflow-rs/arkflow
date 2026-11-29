---
title: Python SDK (Experimental)
components: []
---

# Python SDK (Experimental)

:::warning Experimental — breaking changes may land in any release

The embedded Python SDK is **experimental**: the API may change or break in
**any release** until stabilization is announced. Pin your version and read
the changelog before upgrading.

:::

`pip install arkflow` embeds the ArkFlow engine in your Python process:
in-process stream execution on the Tokio + Arrow kernel, zero-copy Arrow
PyCapsule interchange with Polars/DuckDB/PyArrow, optional durable state, and
a graduation path to `arkflow-server` via YAML export.

## Quickstart

```python
import arkflow

flow = (
    arkflow.Pipeline()
    .from_iter([{"user": "a", "amount": 10}, {"user": "b", "amount": 25}])
    .sql("SELECT user, SUM(amount) AS total FROM flow GROUP BY user")
    .to_stdout()
)
flow.run()  # blocks until EOS or Ctrl-C (graceful cancel)
```

## Execution primitives

| Primitive | Behavior |
| --- | --- |
| `run()` | Blocks until EOS or SIGINT. **End-to-end delivery semantics** — the only primitive that consumes to a sink under the durability contract. |
| `take(n)` | Up to `n` batches, then cancels. **Sampling semantics**: abandoning does not rewind offsets/state. |
| `collect(duration=seconds)` | Runs for at most `duration`, then cancels. Sampling semantics. |
| `iter_batches()` | Lazy iterator; abandoning cancels; prefetch is bounded. Sampling semantics. |
| `start_background()` | Returns a `PipelineHandle` with `metrics()` and idempotent `stop()`. Ctrl-C does not reach background pipelines. |

## Zero-copy interchange

Batches implement the Arrow PyCapsule interface (`__arrow_c_array__` and
`__arrow_c_stream__`). No `pyarrow` needed:

```python
import polars, duckdb

df = polars.DataFrame(batch)                      # DataFrame
rows = duckdb.sql("SELECT * FROM batch").fetchall()
```

## State persistence

```python
flow = arkflow.Pipeline(state_path="./state.db")   # durable embedded state
flow = arkflow.Pipeline(state_path="s3://bucket/prefix")  # S3 WAL
flow = arkflow.Pipeline()                          # ephemeral (default)
```

Only checkpointed sources (e.g. Kafka) resume across restarts; `from_iter`
pipelines have no offsets to persist.

## Graduation to arkflow-server

```python
flow = (
    arkflow.Pipeline()
    .from_kafka(brokers=["b:9092"], topics=["events"], group_id="g")
    .to_kafka(brokers=["b:9092"], topic="out")
)
flow.to_yaml("./flow.yaml")  # deploy to arkflow-server / the binary
```

Pipelines with an in-memory source (`from_iter`) or no sink cannot be
exported — swap in a connector source/sink first. A `map_batches` callable
exports as a `python` processor placeholder; run it back in-process with:

```python
arkflow.run_yaml("./flow.yaml", python_processors={"enrich": enrich})
```

`run_yaml` also runs standard YAML configs locally; injected callables work
even on wheel builds without the `python` processor feature (non-injected
`python` entries require the `connectors-python` feature).

## Errors

`arkflow.ArkFlowError` base; `ConfigError` (configuration), `ConnectorError`
(connection/auth), `ExecutionError` (runtime, including captured Rust panics
and UDF tracebacks — the interpreter never dies).
