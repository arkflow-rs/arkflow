---
sidebar_position: 4
description: 教程——用嵌入式 Python SDK 构建、运行并导出流水线。
---

# 教程:你的第一个 Python SDK 流水线

在一个 Python 进程内构建流式流水线,用两种方式运行,并导出以便部署到
`arkflow-server`。约需 15 分钟。

**前置条件。** 虚拟环境中的 Python 3.9+;不需要集群或其他服务。

## 1. 安装 SDK

```bash
python3 -m venv .venv && source .venv/bin/activate
git clone https://github.com/arkflow-rs/arkflow.git
cd arkflow/crates/arkflow-py
maturin develop    # 从源码构建并安装(PyPI 上暂无该包)
cd ../..
```

首次导入会出现实验性告警——属预期行为。

## 2. 构建并采样流水线

创建 `pipeline.py`:

```python
import arkflow

ROWS = [
    {"user": "a", "amount": 10},
    {"user": "a", "amount": 32},
    {"user": "b", "amount": 25},
    {"user": "b", "amount": 7},
]

flow = (
    arkflow.Pipeline()
    .from_iter(ROWS)
    .sql("SELECT user, SUM(amount) AS total FROM flow GROUP BY user")
    .to_stdout()
)

# 有界采样:最多 3 个批次,然后取消。
for batch in flow.take(3):
    print("batch:", batch)
```

**预期结果:** 两个批次(每个聚合组一个),以 Arrow PyCapsule 对象打印。
`take` 是采样语义——不跟踪 offset。

## 3. 与 Polars 和 DuckDB 互操作

在脚本中加入:

```python
import polars, duckdb

for batch in flow.take(3):
    df = polars.DataFrame(batch)
    print(df)
    print(duckdb.sql("SELECT user, total FROM batch ORDER BY total DESC").fetchall())
```

**预期结果:** 每批次一个 Polars DataFrame,以及按 total 降序的 DuckDB 行
——全程无需安装 `pyarrow`。

## 4. 运行到流结束

把采样调用替换为:

```python
flow.run()   # 阻塞直到流结束;Ctrl-C 优雅取消
```

**预期结果:** stdout sink 打印每个组的 total。`run()` 是唯一具备端到端投递
语义的原语;重复运行没问题——每次执行都会重建流水线。

## 5. 观察错误

故意弄坏——去掉 sink 再运行:

```python
broken = arkflow.Pipeline().from_iter(ROWS)
try:
    broken.run()
except arkflow.ConfigError as error:
    print("config error:", error)
```

**预期结果:** `ConfigError` 指名缺失的 sink。引擎错误不会杀死解释器;UDF
traceback 会装在 `ExecutionError` 里。

## 6. 升级为可部署配置

把内存 source 换成连接器并导出:

```python
deployable = (
    arkflow.Pipeline()
    .from_kafka(brokers=["localhost:9092"], topics=["payments"], group_id="tut")
    .sql("SELECT user, SUM(amount) AS total FROM flow GROUP BY user")
    .to_stdout()
)
print(deployable.to_yaml())
```

**预期结果:** 一份可以独立校验和运行的 YAML 配置:

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
arkflow --config flow.yaml --validate
arkflow --config flow.yaml
```

`map_batches` 的可调用对象会导出为 `python` processor 占位符;在进程内用
`arkflow.run_yaml("flow.yaml", python_processors={"fn": fn})` 还原。

## 你学到了什么

- builder 会编译成与二进制相同的配置。
- `take`/`collect` 是采样;`run()` 才是持久化路径。
- 批次是 Arrow PyCapsule——无需 pyarrow 即可与 Polars/DuckDB 互操作。
- `to_yaml` 把连接器流水线升级为可部署配置。

## 下一步

- [Pipeline builder 参考](/zh-Hans/docs/sdk/python/pipeline-builder)
- [状态与恢复](/zh-Hans/docs/sdk/python/state-and-recovery)——让它扛得住崩溃
- [限制](/zh-Hans/docs/sdk/python/limitations)
- [分布式 Job 教程](/zh-Hans/docs/get-started/distributed-job)——舰队级部署
