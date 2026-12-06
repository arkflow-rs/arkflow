---
sidebar_position: 4
description: run、take、collect、iter_batches、start_background——各原语的语义。
---

# 执行生命周期

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

构建好的 `Pipeline` 提供五个执行原语。它们有一个关键差异:**只有 `run()` 在
持久化契约下端到端消费 source**;其余都是有界采样,从不回退 offset 或状态。

| 原语 | 行为 | 语义 |
| --- | --- | --- |
| `run()` | 阻塞直到流结束或 SIGINT(优雅取消)。等待期间释放 GIL。 | **端到端投递。** 唯一在持久化契约下消费 sink 的原语。 |
| `take(n)` | 返回最多 `n` 个批次后取消。 | 采样。放弃不会回退 offset/状态。 |
| `collect(duration=seconds)` | 最多运行 `duration` 后取消。 | 采样。 |
| `iter_batches()` | 惰性迭代器;放弃即取消;预取有界。每次 `__next__` 响应 `KeyboardInterrupt`。 | 采样。 |
| `start_background()` | 非阻塞;返回带 `metrics()` 与幂等 `stop()` 的 `PipelineHandle`。 | Ctrl-C **不会**触达后台 pipeline——请调用 `stop()`。 |

## 如何选择原语

- **生产消费** —— `run()`。它传播背压,并且只在 sink 确认后才确认 source。
- **预览/测试** —— `take(n)` 或 `collect(duration)`。
- **循环中做流处理** —— `iter_batches()`;每次 `__next__` 释放 GIL。
- **与其他 Python 工作并行** —— `start_background()`;轮询
  `handle.metrics()`,退出前显式 `stop()`。

## 指标

`PipelineHandle.metrics()` 返回以流 id 为键的 dict,包含 `state`、
`input_batches`、`output_batches`、`errors`。最后一次快照在 `stop()` 之后仍
有效:

```python
handle = flow.start_background()
...
handle.stop()
print(handle.metrics())
```

## 取消与重入

- `run()` 期间的 SIGINT 触发优雅取消;调用正常返回,不会杀死进程。
- 在 UDF 内部重入引擎(在 pipeline 执行期间对它调用 `run`/`collect`/`take`)
  会抛出 `ExecutionError`。请另建一个独立的 pipeline。
- 同一个 `Pipeline` 对象可以重复执行;基于连接器的运行会从持久化状态恢复。

## 验证

```python
flow = arkflow.Pipeline().from_iter([{"v": i} for i in range(10)]).to_stdout()
batches = flow.take(3)
assert len(batches) == 3   # 有界采样
flow.run()                 # 端到端完整消费(重复执行没问题)
```

## 相关页面

- [Pipeline builder](/zh-Hans/docs/sdk/python/pipeline-builder)
- [状态与恢复](/zh-Hans/docs/sdk/python/state-and-recovery)
- [错误](/zh-Hans/docs/sdk/python/errors)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
