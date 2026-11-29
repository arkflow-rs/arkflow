---
title: Python SDK (Experimental)
components: []
---

# Python SDK（实验性）

:::warning 实验性功能，随时可能有破坏性变更

嵌入式 Python SDK 为**实验性**：在正式宣布稳定之前，API 可能在**任意版本**变更或破坏。
请锁定版本并在升级前阅读变更日志。

:::

`pip install arkflow` 将 ArkFlow 引擎嵌入你的 Python 进程： the ArkFlow engine in your Python process:
in-process stream execution on the Tokio + Arrow kernel, zero-copy Arrow
PyCapsule interchange with Polars/DuckDB/PyArrow, optional durable state, and
a graduation path to `arkflow-server` via YAML export.

## 快速开始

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

## 执行原语

| Primitive | Behavior |
| --- | --- |
| `run()` | Blocks until EOS or SIGINT. **End-to-end delivery semantics** — the only primitive that consumes to a sink under the durability contract. |
| `take(n)` | Up to `n` batches, then cancels. **Sampling semantics**: abandoning does not rewind offsets/state. |
| `collect(duration=seconds)` | Runs for at most `duration`, then cancels. Sampling semantics. |
| `iter_batches()` | Lazy iterator; abandoning cancels; prefetch is bounded. Sampling semantics. |
| `start_background()` | Returns a `PipelineHandle` with `metrics()` and idempotent `stop()`. Ctrl-C does not reach background pipelines. |

## 零拷贝数据交换

Batches implement the Arrow PyCapsule interface (`__arrow_c_array__` and
`__arrow_c_stream__`). No `pyarrow` needed:

```python
import polars, duckdb

df = polars.DataFrame(batch)                      # DataFrame
rows = duckdb.sql("SELECT * FROM batch").fetchall()
```

## 状态持久化

```python
flow = arkflow.Pipeline(state_path="./state.db")   # durable embedded state
flow = arkflow.Pipeline(state_path="s3://bucket/prefix")  # S3 WAL
flow = arkflow.Pipeline()                          # ephemeral (default)
```

Only checkpointed sources (e.g. Kafka) resume across restarts; `from_iter`
pipelines have no offsets to persist.

## 毕业到 arkflow-server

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

## 错误

`arkflow.ArkFlowError` base; `ConfigError` (configuration), `ConnectorError`
(connection/auth), `ExecutionError` (runtime, including captured Rust panics
and UDF tracebacks — the interpreter never dies).
