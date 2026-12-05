---
sidebar_position: 1
description: ArkFlow 中的事件时间、水位线、空闲分区与迟到事件处理。
---

# 事件时间与水位线

**事件时间(Event time)** 是事件在源头实际发生的时刻,携带在数据本身中。
**处理时间(Processing time)** 则是 ArkFlow 读取它的时刻。按事件时间聚合的流
必须判断「某个窗口的事件是否已经到齐」——**水位线(Watermark)** 就是这个判断,
表达为「预计不会再出现早于该时间戳的事件」。

水位线之所以重要,是因为窗口、连接和迟到事件策略都依赖它。没有水位线,窗口
无法确定性地关闭,外连接也永远无法发出未匹配行。

## ArkFlow 如何推进水位线

Job 在每个 source 上声明事件时间:时间戳字段与水位线策略。每个 source 分区
独立跟踪自己的水位线;整条链的水位线是**活跃分区之间的最小值**,因此一个慢
分区会让窗口保持打开,直到它追上或被判定为空闲。

```mermaid
flowchart LR
    P1["分区 0<br/>watermark = max ts - OOO"] --> MIN["整条链<br/>min(活跃分区)"]
    P2["分区 1<br/>watermark = max ts - OOO"] --> MIN
    IDLE["空闲分区<br/>(idle_timeout_ms)"] -. 不参与 .-> MIN
    MIN --> GATE["事件时间闸门"]
    GATE --> WIN["窗口"]
    GATE --> JOIN["区间连接"]
    GATE --> LATE{"迟到事件?"}
    LATE -->|在允许迟到范围内| WIN
    LATE -->|drop / route / update| POLICY["迟到策略"]
```

关键规则:

- **时间戳类型。** Int64(毫秒)以及以秒、毫秒、微秒、纳秒表示的 Arrow
  `Timestamp` 列都会归一化为毫秒。空时间戳不会被无限期保留:配置 `route`
  时它们随迟到事件进入旁路输出,否则被丢弃并确认。
- **先推进再分类。** 在一个批次内先推进水位线,再对行分类。包含
  `[2100, 100]` 的批次会立即把 `100` 视为迟到,而不是保留它。
- **有界乱序。** 水位线落后于观测到的最大事件时间 `out_of_orderness_ms`。
  值越大,容忍的乱序越多,窗口延迟也越长。
- **空闲分区。** 某分区连续 `idle_timeout_ms` 没有事件后,不再拖住整链水位线,
  因此安静的 Kafka 分区不会冻结 Job 的所有窗口。分区恢复后,其事件按当前
  水位线分类,可能被视为迟到。

## 迟到与非法事件

当行的时间戳低于当前水位线时,该行是**迟到**的。source 声明处理方式:

| 策略 | 行为 | 适用场景 |
| --- | --- | --- |
| `drop` | 丢弃并确认该行。 | 迟到数据没有业务价值,且不需要旁路输出。 |
| `route` | 将该行发到迟到事件旁路输出。 | 需要检查或归档迟到数据,又不污染主结果。 |
| `update` | 仍处于允许迟到期的窗口会被修正,并以 `__arkflow_window_update` 重新发出。 | 迟到修正必须修订已发出的聚合结果。 |

已触发的窗口会在允许迟到期内保留。期限结束后,缓冲区被清理;此后到达的
`update` 与其他迟到行一样遵循迟到策略。

## 在哪里配置

事件时间声明在 Job 的 source 上(`jobs[].sources[].time`),而不是 processor 上。
字段参考见
[`time`(source 事件时间声明)](/zh-Hans/docs/reference/configuration#time-source-event-time-declaration),
端到端演练见[流式 Job](/zh-Hans/docs/build/jobs)。分布式 Job 语义一致;
水位线聚合、checkpoint 恢复与 `max_buffered_keys` 驱逐边界见
[事件时间语义](/zh-Hans/docs/build/distributed-jobs#event-time-semantics)。

## 常见误解

- **「处理时间更简单,所以总是更安全。」** 处理时间窗口简单,但重放时不确定:
  相同输入可能落入不同窗口。恢复后结果必须可复现时,请使用事件时间。
- **「水位线是一个定时器。」** 它是由数据推导出的进度声明,不是墙上时钟调度。
  除非分区被声明为空闲,否则 source 停滞会拖住水位线。
- **「迟到数据是 bug。」** 在至少一次重放和移动/边缘数据源下,迟到是常态。
  应选择策略,而不是假设有序。

## 相关页面

- [流式 Job](/zh-Hans/docs/build/jobs)——source 声明、checkpoint 与 pause/resume。
- [分布式 Job](/zh-Hans/docs/build/distributed-jobs)——放置、恢复与分布式水位线。
- [流连接](/zh-Hans/docs/concepts/stream-joins)——区间连接如何使用事件时间。
- [迟到数据 cookbook](/zh-Hans/docs/sql/cookbook/late-data)——处理迟到与乱序行的
  SQL 模式。
