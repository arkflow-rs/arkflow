---
sidebar_position: 9
description: 嵌入式 Python SDK 目前做不到的事。
---

# 限制

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

嵌入式 SDK 是引擎的一个子集,通过一个小 builder 暴露。选型前请了解这些边界:

| 领域 | 限制 | 变通方式 |
| --- | --- | --- |
| API 稳定性 | 可能在任何版本变更或破坏。 | 固定精确版本;升级前读 changelog。 |
| Source | Builder 方法只覆盖 `from_iter`、`from_kafka`、`from_http`。其他输入(MQTT、NATS、SQL、文件……)没有 builder 方法。 | 用 `run_yaml` 走 YAML 使用完整输入目录,或申请 builder 方法。 |
| Sink | Builder 方法只覆盖 `to_kafka`、`to_qdrant`、`to_stdout`。其他输出没有暴露。 | 同 source:用 `run_yaml` 跑完整 YAML 配置。 |
| 内存 source | `from_iter` pipeline 没有 offset;每次运行都重放容器,且无法用 `to_yaml` 导出。 | 需要恢复或导出时,改用连接器 source。 |
| 投递语义 | 只有 `run()` 在持久化契约下端到端;`take`/`collect`/`iter_batches` 是采样,从不回退。 | 必须崩溃安全时用 `run()`。 |
| 多 pipeline | 每个 `Pipeline` 是一条流;builder 不表达多流配置。 | 写含多条流的 YAML 配置,用 `run_yaml` 运行。 |
| Job DAG 特性 | 连接、分布式放置与 Job DAG 未在 builder 中暴露。 | 导出 YAML、补 job 段、部署到 server。 |
| 特性门控 | 连接器类型需要 wheel 上对应的 cargo feature;缺失时抛 `ConfigError`。 | 带所需特性构建,或使用完整二进制/server。 |
| 错误类型 | 错误消息是字符串;还没有结构化错误码 API。 | 按三个异常类匹配;参见[错误](/zh-Hans/docs/sdk/python/errors)。 |

## 明确支持的能力

- 进程内执行与有界背压(同样的 1024 批次通道)。
- 与 Polars/DuckDB/PyArrow 的 Arrow PyCapsule 交换——零拷贝,不依赖
  `pyarrow`。
- 通过 `state_path` 选择临时、本地持久与 S3 WAL 状态。
- `to_yaml` 升级导出,`python` processor 占位符可通过
  `run_yaml(..., python_processors=...)` 还原。

## 状态与稳定化

实验期间 SDK 跟随 workspace 版本(0.x)。稳定化会在发布说明中宣布;在此之前,
把每次升级都当作可能破坏兼容的处理。

## 相关页面

- [概览](/zh-Hans/docs/sdk/python/overview)
- [安装与 wheel](/zh-Hans/docs/sdk/python/install-and-wheels)
- [升级到 server](/zh-Hans/docs/sdk/python/graduation-to-server)
