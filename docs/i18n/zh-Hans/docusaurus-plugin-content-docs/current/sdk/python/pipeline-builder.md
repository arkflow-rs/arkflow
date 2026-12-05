---
sidebar_position: 3
description: 用 Pipeline builder 链接 source、processor 与 sink。
---

# Pipeline builder

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

`arkflow.Pipeline` 是可链式调用的 builder:选择一个 source、按序添加
processor、选择一个 sink。结果会编译成与二进制相同的配置;关键字参数直接传给
组件 builder,因此校验错误会指明确切的键。

## Builder 方法

| 方法 | 角色 | 说明 |
| --- | --- | --- |
| `from_iter(iterable)` | Source | 任意可迭代对象:dicts、dict 列表或 Arrow PyCapsule 对象。内存态;重复执行时会重新 `__iter__` 容器。 |
| `from_kafka(**kwargs)` | Source | 键与 [Kafka 输入](/zh-Hans/docs/components/inputs/kafka)配置相同(需要对应特性)。 |
| `from_http(**kwargs)` | Source | HTTP 轮询;键与 HTTP 输入配置相同。 |
| `sql(query)` | Processor | DataFusion 方言;批次以表 `flow` 可见。 |
| `map_batches(callable)` | Processor | 向量化 Python UDF;接收批次,返回批次 / `None`(丢弃)/ dicts / PyCapsule。 |
| `embedding(**kwargs)` | Processor | AI 向量家族;键与 embedding processor 相同。 |
| `llm(**kwargs)` | Processor | AI 向量家族;键与 LLM processor 相同。 |
| `to_kafka(**kwargs)` | Sink | 键与 Kafka 输出配置相同。 |
| `to_qdrant(**kwargs)` | Sink | AI 向量家族;键与 Qdrant 输出相同。 |
| `to_stdout()` | Sink | 把批次编码为 JSON;适用于任意 schema。 |

每个方法返回共享同一 draft 的新 `Pipeline` 句柄,因此链式调用实际上是不可变
的——请保留返回值:

```python
flow = (
    arkflow.Pipeline(state_path="./state.db")
    .from_kafka(brokers=["b:9092"], topics=["events"], group_id="g")
    .sql("SELECT user, SUM(amount) AS total FROM flow GROUP BY user")
    .to_stdout()
)
```

## 顺序与校验

- 每个 pipeline 一个 source、一个 sink;再次调用会以最后一次为准替换前值。
- 缺 source 或缺 sink 的 pipeline 会在执行时快速失败(`ConfigError`)——
  builder 不强制方法调用顺序。
- 连接器关键字参数遵循组件的 YAML schema,平铺在顶层(没有嵌套的
  `config:` 映射)。

## 组合 SQL 与 UDF

processor 按声明顺序组合;每个看到上一个的输出:

```python
def enrich(batch):
    # batch 是 Arrow PyCapsule 对象;原样返回(或返回修改后的)。
    return batch

flow = (
    arkflow.Pipeline()
    .from_iter(ROWS)
    .sql("SELECT v, tag FROM flow WHERE v >= 5")
    .map_batches(enrich)
    .to_stdout()
)
batches = flow.take(1)
```

返回 `None` 的 UDF 会把该批次从输出中丢弃。

## 重复执行

`Pipeline` 对象可以运行多次:`from_iter` 会重新迭代容器,引擎按次执行重建。
基于连接器的 pipeline 从持久化状态恢复(参见
[状态](/zh-Hans/docs/sdk/python/state-and-recovery))。

## 查看 draft

`repr(flow)` 显示当前 source 类型、processor 数量、sink 类型与 `state_path`,
不会执行任何东西。

## 相关页面

- [执行生命周期](/zh-Hans/docs/sdk/python/execution-lifecycle)
- [UDF 与 Arrow](/zh-Hans/docs/sdk/python/udf-and-arrow)
- [升级到 server](/zh-Hans/docs/sdk/python/graduation-to-server)
