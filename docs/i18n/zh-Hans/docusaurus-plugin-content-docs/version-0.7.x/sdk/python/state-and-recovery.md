---
sidebar_position: 6
description: 嵌入式 pipeline 的临时、本地持久与 S3 WAL 状态。
---

# 状态与恢复

:::warning 实验性 — 任何版本都可能出现破坏性变更

请固定版本,并在升级前阅读 changelog。

:::

`Pipeline(state_path=...)` 在构造时选择持久化方式。与二进制相同的持久化机制
——WAL 与嵌入式状态存储——支撑嵌入式 pipeline。

| `state_path` | 模式 | 行为 |
| --- | --- | --- |
| `None`(默认) | 临时 | 不创建状态文件;崩溃时不可重放 source 的在途消息丢失。 |
| `"./state.db"` | 本地持久 | 该路径被创建为状态根;本地 WAL + 嵌入式状态可在进程崩溃后幸存。 |
| `"s3://bucket/prefix"` | 对象存储 WAL | 段与 manifest 持久化到 S3 兼容存储;可跨节点存活。 |

```python
flow = arkflow.Pipeline(state_path="./state.db")           # 持久嵌入式状态
flow = arkflow.Pipeline(state_path="s3://bucket/prefix")   # S3 WAL
flow = arkflow.Pipeline()                                  # 临时(默认)
```

## 重启后什么能幸存

- **可 checkpoint 的 source**(如 Kafka)可以跨重启恢复:source 位置与算子
  状态在任何输入读取之前恢复。
- **`from_iter` pipeline 没有 offset 可持久化**——每次运行都重放容器。需要
  恢复语义时,请只为连接器 pipeline 持久化状态。
- 采样原语(`take`/`collect`/`iter_batches`)从不回退;采样后再次运行
  pipeline 会从持久化状态继续。

## 恢复行为

与二进制一致,恢复是 fail-fast 的:不可读或不支持的 WAL 会让 pipeline 在启动
时失败,而不是带着可能丢失的数据继续。WAL 机制(ack 门控游标、段保留、S3
manifest 协调)见 [WAL 持久化](/zh-Hans/docs/build/wal)——嵌入式 pipeline
使用相同的存储实现。

## 运维注意

- 本地 `state_path` 目录在 `Pipeline(...)` 构造时创建;无法创建的路径会立即
  以 `ConfigError` 失败。
- 多个 pipeline 可以共用一台机器,但不应共享同一个状态根。
- 状态根(或 S3 前缀)要与代码一起备份;格式版本内嵌在文件中,旧文件可能被
  更新的引擎拒绝。

## 相关页面

- [WAL 持久化与性能](/zh-Hans/docs/build/wal)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
- [执行生命周期](/zh-Hans/docs/sdk/python/execution-lifecycle)
- [升级到 server](/zh-Hans/docs/sdk/python/graduation-to-server)
