---
sidebar_position: 5
description: Arrow PyCapsule 交换、dict 摄入与向量化 UDF。
---

# UDF 与 Arrow

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

数据通过 PyCapsule 接口(`__arrow_c_array__` / `__arrow_c_stream__`)以
**Arrow 批次**跨越 Python/Rust 边界。`pyarrow` 永远不是必需品。

## 零拷贝交换

SDK 返回的批次实现两个 capsule 方法,因此 Polars、DuckDB 与 PyArrow 可以直接
消费:

```python
import polars, duckdb

df = polars.DataFrame(batch)                      # DataFrame
rows = duckdb.sql("SELECT * FROM batch").fetchall()
```

安装了 pyarrow 时,`pyarrow.record_batch(batch)` 同样可用。

## dict 摄入

`from_iter` 接受 dicts。类型按第一个非空值推断:

| Python 类型 | Arrow 类型 |
| --- | --- |
| `int` | `int64` |
| `float` | `float64`(出现 float 时 int 列会被提升) |
| `str` | `utf8` |
| `bool` | `bool` |
| `dict` / `list` | JSON 编码为 `utf8` |
| `None` | 可空列(全 `None` 的列会被拒绝) |

所有行必须共享相同的键(参差行会被拒绝);混合不兼容类型的列(例如 `int` 与
`str`)会被拒绝,并抛出指名列名的 `ConfigError`。

## 编写 UDF

`map_batches(callable)` 是向量化的:可调用对象接收一个批次,返回以下之一:

- 一个 Arrow PyCapsule 批次(通常是输入,可能经过变换),
- `None` —— 该批次被丢弃,
- dict 列表 —— 按相同推断规则重新摄入,
- 任何暴露 PyCapsule 接口的对象。

```python
def drop_small(batch):
    df = polars.DataFrame(batch)
    return df.filter(df["v"] >= 5)   # Polars DataFrame 可导出 Arrow capsule

flow = (
    arkflow.Pipeline()
    .from_iter([{"v": i} for i in range(10)])
    .map_batches(drop_small)
    .to_stdout()
)
```

规则与边界:

- 抛异常的 UDF 会以 `ExecutionError` 暴露,并附带 traceback;解释器不会死。
- `map_batches` 返回 `None` 会把该批次从输出丢弃。
- 逐行 Python UDF 对应 YAML 中的 `python` processor;`map_batches` 是嵌入式
  等价物,不需要插件特性。

## 元数据列

source 元数据以 `__meta_` 前缀列传输(`__meta_source`、`__meta_partition`、
`__meta_offset`、`__meta_timestamp`……)。`iter_batches(include_meta=False)`
会把它们投影掉;连接器 pipeline 的 schema 中保留它们,SQL 中它们是普通列。

## 相关页面

- [Pipeline builder](/zh-Hans/docs/sdk/python/pipeline-builder)
- [执行生命周期](/zh-Hans/docs/sdk/python/execution-lifecycle)
- [元数据](/zh-Hans/docs/build/metadata)
