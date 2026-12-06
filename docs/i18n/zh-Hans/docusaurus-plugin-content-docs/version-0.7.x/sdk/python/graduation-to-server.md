---
sidebar_position: 8
description: 把 pipeline 导出为 YAML,部署到 arkflow-server 或二进制。
---

# 升级到 server

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

用 Python 构建的 pipeline 可以导出部署级 YAML,无需重写配置即可迁移到独立
引擎或控制面。

## 导出

```python
flow = (
    arkflow.Pipeline()
    .from_kafka(brokers=["b:9092"], topics=["events"], group_id="g")
    .sql("SELECT user, SUM(amount) AS total FROM flow GROUP BY user")
    .to_kafka(brokers=["b:9092"], topic="out")
)
flow.to_yaml("./flow.yaml")     # 写入文件
yaml_text = flow.to_yaml()      # 或返回字符串
```

导出的 YAML 可以通过 `arkflow --config flow.yaml --validate` 校验,并像其他
配置一样部署——包括通过控制面部署
[`jobs`](/zh-Hans/docs/operate/control-plane/overview)。

## 导出限制

以下情况 `to_yaml` 抛出 `ConfigError`:

- pipeline 的 source 是内存 Python 数据(`from_iter`)——无法序列化;请先换成
  连接器 source(`from_kafka`/`from_http`/...);
- pipeline 没有 sink——请先添加(`to_stdout`/`to_kafka`/`to_qdrant`/...)。

## Python UDF 的往返

`map_batches` 的可调用对象会导出为以其名称为键的 `python` processor 占位符。
通过注入可调用对象在进程内运行回来:

```python
arkflow.run_yaml("./flow.yaml", python_processors={"enrich": enrich})
```

`run_yaml` 可以在本地运行任意标准 YAML 配置——路径或 YAML 字符串。注入的
可调用对象在不带 `connectors-python` 特性的 wheel 上也能工作;YAML 中非注入的
`python` 条目则需要该特性。

## 何时升级

出现以下任一需求时,从 SDK 迁移到 `arkflow-server`:

- 独立的进程生命周期(不随你的 Python 应用重启),
- 单进程多条流与共享的控制面操作,
- 舰队放置、rollout、审批与审计,
- 在 operations API 中可见的 checkpoint。

当 pipeline 只是你应用内的一个功能、且进程本地状态可接受时,保持嵌入。

## 验证

1. 导出并校验:`arkflow --config flow.yaml --validate`。
2. 用二进制运行,并与 SDK 运行结果对比输出。
3. 若存在 `python` 占位符,用
   `run_yaml(..., python_processors=...)` 运行,或在 server 部署前把该
   processor 替换为非 Python 实现。

## 相关页面

- [Pipeline builder](/zh-Hans/docs/sdk/python/pipeline-builder)
- [流式 Job](/zh-Hans/docs/build/jobs)
- [控制面概览](/zh-Hans/docs/operate/control-plane/overview)
- [限制](/zh-Hans/docs/sdk/python/limitations)
