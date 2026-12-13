---
components: [output/kafka]
description: ArkFlow 文档页面。
---

# Kafka

Kafka 输出(Output)基于 librdkafka 向 Apache Kafka 主题(Topic)生产消息(Message)。它支持按键分区、压缩、可配置的确认机制,以及可选的精确一次(exactly-once)事务性生产。

## 什么时候用(以及什么时候别用)

Kafka 输出是 Kafka 输入的成对答案:处理完的数据回到总线上交给下游消费者,按键分区保持每 key 顺序,配上 `exactly_once` 还能用生产者事务关掉重复窗口。下游系统本来就说 Kafka 时用它;目的地是数据库用 [SQL 输出](/zh-Hans/docs/components/outputs/sql),是 webhook 式 API 用 [HTTP](/zh-Hans/docs/components/outputs/http)。

设计 key 之前先认清一条边界:`key` 表达式必须对**每一行都产出非空字符串**——任何一行 key 为 NULL 都会让整批失败。确定性 key(`COALESCE(expr, 'fallback')`)是标准姿势;反模式是用一个时有时无的字段做 key。

## 最小可跑

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "my-topic"
  key:
    type: "value"
    value: "my-key"
  compression: "snappy"
```

流运行时在另一个终端消费该 topic(`kafka-console-consumer.sh`),看处理后的行到达。

## 同一份数据的四个阶段

已支付订单流向按区域分的 topic:

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、到达 | 管道 | Arrow 批次:`order_id`、`region`、`amount` |
| 二、编码 | 编解码器 / `value_field` | 每行变成一条消息载荷(默认:批次按编解码器编码) |
| 三、路由 | `topic` / `key` 表达式 | 逐行:topic 取自 `region`,key 取自 `order_id`——分区由 key 派生 |
| 四、生产 | librdkafka | 消息发送;broker 按 `acks` 确认(未设置时走 librdkafka 默认);`exactly_once` 时在生产者事务内 |

阶段四是投递旋钮所在:`acks` 在延迟与持久性之间做交换,事务模式让"生产完成与上游确认之间崩溃"对下游不可见。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | 固定值 `"kafka"` |
| brokers | `array<string>` | yes | — | Kafka broker 地址列表。 |
| topic | object | yes | — | 目标主题(表达式;见下文)。 |
| key | object | no | — | 用于分区的消息键(表达式;见下文)。 |
| client_id | string | no | — | 客户端标识符。 |
| compression | string | no | — | `none`、`gzip`、`snappy`、`lz4` 之一。 |
| acks | string | no | — | 确认级别:`0`、`1` 或 `all`。 |
| value_field | string | no | — | 二进制或字符串列,其逐行值作为该条消息的载荷(null 值或缺失列会报错)。未配置时按 codec 编码整批。 |
| exactly_once | boolean | no | `false` | 启用精确一次事务性生产(L2)。 |
| transactional_id | string | no | — | 稳定的事务 ID;当 `exactly_once` 为 `true` 时必填。 |
| offset_commit_group | string | no | — | L3 精确一次:同进程配对 Kafka 输入(声明 `transactional_offsets: true`)的消费者组,其源位点在本输出的事务内提交。要求 `exactly_once`。 |
| security | object | no | — | SASL 认证与 TLS 设置;完全省略即为明文。见[安全配置](#安全配置)。 |

### 安全配置

`security` 块在 Kafka 输入与输出中形状完全相同。生效协议取显式声明的 `protocol`;未声明时按子块存在性推断:`sasl`+`tls` 皆有 → `sasl_ssl`,仅 `sasl` → `sasl_plaintext`,仅 `tls` → `ssl`,皆无 → `plaintext`。

| 字段 | 类型 | 描述 |
|-------|------|-------------|
| protocol | string | `plaintext` \| `ssl` \| `sasl_plaintext` \| `sasl_ssl`。显式声明优先于推断;与已提供的子块矛盾属于配置错误。 |
| sasl.mechanism | string | `plain` \| `scram-sha-256` \| `scram-sha-512` |
| sasl.username / sasl.password | string | 凭据;`plain`/`scram-*` 机制下必填且非空 |
| tls.ca | string | 校验 broker 的 CA 证书:文件路径**或内联 PEM 文本**(通过 `-----BEGIN` 标记自动识别) |
| tls.cert / tls.key | string | mTLS 客户端证书与私钥:文件路径或内联 PEM |
| tls.key_password | string | 客户端私钥的保护口令 |
| tls.insecure_skip_verify | boolean | `true` 时关闭 broker 证书校验——仅限开发/测试环境 |

:::warning
`sasl.username`、`sasl.password` 与 `tls.*` 的值以明文存储在配置中。请妥善保护配置文件与控制面的存储。
:::

配置不一致会在配置校验阶段(任何流启动之前)快速失败:`sasl_*` 协议缺少 `sasl` 块、SCRAM 凭据缺失、或显式 `plaintext` 协议与 `sasl`/`tls` 块并存,均会被拒绝。

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "broker1.example.com:9094"
  topic:
    type: "value"
    value: "events-out"
  security:
    protocol: sasl_ssl
    sasl:
      mechanism: scram-sha-512
      username: arkflow
      password: change-me
    tls:
      ca: /etc/arkflow/certs/ca.crt
      cert: /etc/arkflow/certs/client.crt
      key: /etc/arkflow/certs/client.key
```

### 表达式对象

`topic` 与 `key` 是 `Expr<String>` 对象,具有以下形态之一:

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| type | string | yes | `value`(静态)或 `expr`(SQL 表达式)。 |
| value | string | yes (`value`) | 静态字符串值。 |
| expr | string | yes (`expr`) | 对每条消息求值的 SQL 表达式。 |

表达式必须对每一行求出非 null 字符串:任意行为 NULL 时整批报错,错误信息指名表达式与行号(可用 `COALESCE(expr, 'fallback')` 规避,或在上游过滤这类行)。

## 示例

### 静态主题与键

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "my-topic"
  key:
    type: "value"
    value: "my-key"
  client_id: "my-client"
  compression: "snappy"
  acks: "1"
```

### 通过 SQL 表达式动态指定主题

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "expr"
    expr: "concat('1','x')"
  acks: "all"
  value_field: "message"
```

### 精确一次生产

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "events"
  exactly_once: true
  transactional_id: "arkflow-events-tx"
  acks: "all"
```

### 精确一次 + 事务内源位点提交(L3)

将 `offset_commit_group` 与同进程、在同一消费者组上声明了
`transactional_offsets: true` 的 Kafka 输入配对(见
[Kafka 输入](../0-inputs/kafka.md)):

```yaml validate=fragment wrap=output
output:
  type: "kafka"
  brokers:
    - "localhost:9092"
  topic:
    type: "value"
    value: "orders-copy"
  exactly_once: true
  transactional_id: "arkflow-orders-copy-0"
  offset_commit_group: "orders-copy-group"
  acks: "all"
```

## 三个 Kafka 输出事故与修复

**一、上量之后批次开始失败,报"expression ... NULL result"。**
`key`(或 `topic`)表达式对某一行求值为 NULL——每一行都必须产出非空字符串。把表达式包起来:

```diff
   key:
     type: expr
-    expr: customer_id
+    expr: "COALESCE(customer_id, 'unknown')"
```

**二、重新部署后,消费者明明开了 `exactly_once` 还是看到重发。**
事务身份断了:`transactional_id` 必须在**同一逻辑生产者的多次部署间保持稳定**——换了 id,broker 就把它当另一个生产者,旧 id 未提交事务的检测也会卡住。id 按 job 固定,不要按主机。

**三、输出端吞吐只有源速率的一个零头。**
输出端有意不暴露生产侧攒批旋钮——它给的杠杆是 `compression`(`none`/`gzip`/`snappy`/`lz4`)。未压缩的小消息最吃 broker 带宽;开 `snappy`(或 `lz4`),先对比源速率再考虑加 broker。

## 注意事项

- 当 `exactly_once: true` 时,`transactional_id` 必须为非空且跨重启保持稳定的值,以便 broker 能隔离(fence)过期的生产者 epoch(即僵尸隔离,zombie fencing)。否则,构建器将拒绝该配置。
- 启用精确一次后,每个已确认的消息批次(Batch)都在一个 Kafka 事务内生产(开始 → 发送 → 提交)。失败时事务中止,该批次被重放。
- 配置 `offset_commit_group` 后,从各批次 `__meta_partition`/`__meta_offset` 列推导的源位点会折入同一事务提交(`send_offsets_to_transaction`),关闭「事务已提交、进程随即崩溃」的残留重复窗口。逐分区提交**钳制到配对输入的连续确认前沿**(`min(批内最大偏移量 +1, 前沿 next)`,且不低于本生产者已发送过的值),图中其他分支仍在结算的记录因此**永远不会**被事务性跳过——任何时刻崩溃至少重放未结算部分,边界为至少一次、尾部至多一批重复(位点提交比写入滞后一批)。配对是进程内的且在启动期校验:`transactional_offsets` 输入的组未被任何输出认领时启动即失败(配置错误);被指名的组必须有同进程、声明 `transactional_offsets: true` 的活 Kafka 输入(否则写入失败)。多主题输入无法配对(会被拒绝);不含元数据的批次——`__meta_partition`/`__meta_offset` 列被重建型处理器丢弃的批次——只是不贡献位点:写入照常进行,但这些记录不在 L3 保证之内,重启后可能被重放(重复),因为事务性输入不再自行提交位点。携带位点元数据但来源 topic 不同的行(扇入图把第二个 Kafka 输入混进同一批次)会使整个 `write_batch` 以显式数据错误失败:把异源位点折入组的 topic 会事务性地跳过该组从未消费过的记录。
- 端到端投递语义契约参见[精确一次处理](/zh-Hans/docs/build/exactly-once)。
