---
sidebar_position: 2
description: ArkFlow 的键控区间连接——语义、边界与恢复。
---

# 流连接

**流-流连接(stream-stream join)** 在有限时间区间内按 key 关联两条事件流。
ArkFlow 将其实现为 Job DAG 中的**键控区间连接**算子:两个输入、每侧一个
key、一个事件时间距离上界。

它不是 lookup 连接。两侧都是流;状态按 key 保留,且只保留区间与 TTL 所需的
时长,匹配在第二侧到达时立即发出。

## 算子形态

`join` 算子声明恰好两条入边,并用上游算子 id(`left_from` / `right_from`)
命名两侧,而不是依赖通道顺序。配置包含:

| 字段 | 含义 |
| --- | --- |
| `left_from`、`right_from` | 两侧的上游算子 id。 |
| `left_key`、`right_key` | 两侧的等值 key。 |
| `window_ms` | 两侧事件时间戳允许的最大差值。 |
| `left_timestamp`、`right_timestamp` | 时间戳列;默认 `__meta_timestamp`。 |
| `ttl_ms` | 行在区间到期后仍可连接的时长。 |
| `max_per_key` | 单个 key 每侧的行数上限(约束数据倾斜)。 |
| `join_type` | `inner`(默认)、`left_outer`、`right_outer`、`full_outer`。 |

```mermaid
flowchart LR
    L["orders<br/>(左)"] -->|"left_key / left_timestamp"| J["键控区间连接<br/>|ts_l - ts_r| ≤ window_ms"]
    R["profiles<br/>(右)"] -->|"right_key / right_timestamp"| J
    J --> O["l_* 列 + r_* 列<br/>+ join_key"]
    J -. 外连接未匹配侧<br/>水位线 + ttl 之后 .-> U["空值填充行"]
```

## 语义

- **匹配规则。** key 相等且事件时间戳差值不超过 `window_ms`。无论
  `join_type` 为何,匹配都立即发出。
- **事件时间边界。** 当整链水位线越过 `timestamp + window_ms + ttl_ms` 时,
  行被驱逐。整链水位线取两侧最小值,因此一侧无法越过另一侧未处理的历史。
- **输出形态。** 左列加 `l_` 前缀,右列加 `r_` 前缀,另有 `join_key` 列。
  外连接时,可能为空的未匹配侧在 schema 中变为可空。
- **外连接行。** 使用 `left_outer`、`right_outer` 或 `full_outer` 时,
  从未匹配的行在水位线越过 `timestamp + window_ms + ttl_ms` 后发出,对侧
  全为空。至少匹配过一次的行不会再作为未匹配发出。发出需要对侧 schema:
  在对侧产生批次前,被驱逐的行停放在有界队列(`max_per_key`,最旧优先丢弃),
  待 schema 到达后刷出。无水位线的处理时间 source 永远不会发出未匹配行。
- **有界状态。** 每个 key 每侧最多保留 `max_per_key` 行,最旧的先被驱逐。
  外连接下,容量驱逐也会把该行作为未匹配发出——没有水位线保证,因此后续匹配
  可能重复发出。容量驱逐会打印限流的 `warn` 日志,包含侧、key、缓冲深度与
  抑制计数。

## 重放与恢复

连接缓冲区不是单独的 snapshot。恢复时通过 checkpoint 重放重建缓冲区,
包括每行的匹配标志;source 位置在任何输入读取之前恢复,因此重放不会在
文档化迟到契约之外产生虚假的未匹配行。匹配是至少一次语义:下游必须容忍
恢复后的重复。

## 约束

- 两侧 schema 在流生命周期内必须稳定。
- 每侧的上游算子必须**单子任务**地向连接供数;多子任务侧会在图构建时报错,
  并提示把上游并行度设为 1。
- 连接与两条上游边保持**同节点协作(co-located)**。不支持跨节点 shuffle 连接。
- 不支持时间(lookup)连接、非等值连接和任意区间条件。数据库补全请使用
  `lookup` processor,批次内连接请使用 SQL `JOIN`。

## 配置方式

算子配置与完整可运行 YAML 见
[流-流连接](/zh-Hans/docs/build/distributed-jobs#stream-stream-join)。
决定外连接行何时发出的水位线机制见
[事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)。

## 相关页面

- [事件时间与水位线](/zh-Hans/docs/concepts/event-time-and-watermarks)
- [分布式 Job](/zh-Hans/docs/build/distributed-jobs)——放置与 checkpoint 恢复。
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)——连接输出的
  重放语义。
- [Lookup processor](/zh-Hans/docs/components/processors/lookup)——用补全代替
  时间连接。
