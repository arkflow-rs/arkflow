## ADDED Requirements

### Requirement: DLQ 重试耗尽的数据丢失定性

DLQ 重试耗尽触发 fatal 熔断整个 Job 时，数据丢失边界 SHALL 诚实落盘：

- **at-least-once 源**（Kafka 等）：SHALL NOT 丢数据——熔断后重放语义按 input-durability 既有口径不变；
- **`NoopAck` 源**（如 `file` 一次性读取）：该批数据 SHALL 如实定性为**真实丢失**（无确认语义可回放）——spec 与文档 SHALL 明示该边界，SHALL NOT 以「DLQ 兜底」暗示零丢失；
- 系统 SHALL 暴露 `dlq_retry_exhausted` 指标（重试耗尽计数进 metrics 面），供运维识别曾发生耗尽的作业；
- 重试预算可配与重试计数由 structured-dlq 域（polish-cli-dx-dlq 提案）承担，本需求 SHALL NOT 重复定义预算语义。

#### Scenario: 耗尽边界与指标

- **WHEN** file 源作业 DLQ sink 重试耗尽触发熔断
- **THEN** 作业熔断、`dlq_retry_exhausted` 计数 +1 可查、文档/spec 的丢失定性声明与实际行为一致（该批丢失如实呈现）
