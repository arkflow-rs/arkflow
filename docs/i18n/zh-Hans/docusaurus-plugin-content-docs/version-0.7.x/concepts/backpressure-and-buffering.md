---
sidebar_position: 4
description: 有界通道、缓冲组件、窗口缓冲,以及如何诊断背压。
---

# 背压与缓冲

ArkFlow 读取 source 的速度永远不会超过流水线能吸收的速度。机制是 input 与
processor 之间的**有界通道**,以及有意保留批次的缓冲组件(窗口)。背压是
可见的结果:可重放 source 暂停拉取,内存保持有界。

## 1024 批次阈值

input worker 与 processor worker 之间的通道最多容纳 **1024 个在途批次**。
通道满时,input worker 阻塞,直到 processor 排空到阈值以下。在编译后的 Stream
中,memory 缓冲是直通——有界通道本身提供缓冲。

这一设计有三个后果:

- 持续过载时内存占用保持有界,而不会增长到进程被杀。
- 可重放 source 暂停拉取;broker 保留数据,因此背压的代价是延迟而不是数据。
- 无界扇入或过大的窗口会把背压变成停滞:通道满是因为下游无法发出,而不是
  source 太快。

## 缓冲组件

| 缓冲 | 行为 | 与背压的交互 |
| --- | --- | --- |
| [`memory`](/zh-Hans/docs/components/buffers/memory) | 编译后的流中直通;由有界通道承担缓冲。 | 除通道外无额外影响。 |
| [`tumbling_window`](/zh-Hans/docs/components/buffers/tumbling_window) | 保留批次直到固定的处理时间窗口关闭,然后发出一个聚合批次。 | 大窗口在整个窗口期压住输出;需按输入速率设置窗口大小。 |
| [`session_window`](/zh-Hans/docs/components/buffers/session_window) | 按 key 保留批次,直到处理时间不活跃间隔关闭会话。 | 永不安静的 key 会无限期保留数据;不活跃间隔是释放边界。 |
| [`sliding_window`](/zh-Hans/docs/components/buffers/sliding_window) | 旧式行数窗口;统一流编译器会拒绝并给出迁移提示。 | 迁移到 Job 窗口算子。 |

窗口缓冲会改变延迟曲线:输入会持续流入,直到窗口自身状态或 1024 批次通道
占满。如果窗口向慢 sink 发出大批次,通道排空缓慢,输入随之停滞——典型的
「窗口大小与 sink 吞吐不匹配」。

## 识别背压

症状:

- CPU 很低但 source lag 增长:进程因阻塞而空闲,不是没有工作。
- 吞吐停在某个固定值,延迟随输入速率线性上升。
- 窗口 flush 产生突发,随后 source 暂停直到 sink 追上。

诊断:

1. 判断瓶颈是否在 sink:比较 sink 延迟、错误率与 source lag。
2. 检查窗口大小或会话间隔是否大于 sink 可承受的批次时间。
3. 检查 `thread_num`:即使 source 很快,单个 processor 线程也可能是瓶颈。
4. 对 Job,检查 `max_buffered_keys` 驱逐告警与连接容量告警——它们表示状态
   边界,而不是通道边界。

如果 source 不可重放,背压仍然安全(source 会暂停),但崩溃可能丢在途消息;
若这不可接受,请增加 WAL。参见[投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)。

## 并行下的有序输出

`thread_num > 1` 时 processor 并行运行,批次完成顺序可能打乱。output worker
用序列号恢复输入顺序,并在写入前等待下一个预期批次。这就是为什么一个慢批次
会在 worker 空闲时仍挡住后续批次——另一种形式的队头背压。完整说明见
[背压与有序投递](/zh-Hans/docs/build/backpressure)。

## 相关页面

- [背压与有序投递](/zh-Hans/docs/build/backpressure)
- [缓冲组件](/zh-Hans/docs/components)
- [Tumbling window](/zh-Hans/docs/components/buffers/tumbling_window)
- [Session window](/zh-Hans/docs/components/buffers/session_window)
- [分布式执行](/zh-Hans/docs/concepts/distributed-execution)——远程边沿用相同的
  有界语义。
