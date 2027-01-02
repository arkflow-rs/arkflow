---
components: [input/nats]
sidebar_label: NATS
---

# NATS

NATS 输入（Input）连接到 NATS 服务器，支持两种模式：常规订阅（regular）与 JetStream 拉取消费者（jet_stream）。作为通道型输入，它遵循引擎的取消安全契约：取消一次未完成的 read 不会丢失已解码的消息（参见[输入投递语义](../../build/delivery-semantics.md)）。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | 常量值 `"nats"` |
| url | string | yes | — | 单个 NATS 服务器 URL，如 `nats://host:4222`。（不支持逗号分隔的集群列表：整个字符串会按单个 URL 解析，逗号串会直接失败。） |
| mode | object | yes | — | 运行模式，见下表（带标签的枚举，通过 `type` 字段区分） |
| auth | object | no | — | 认证配置，见下表 |

### mode (regular)

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| type | string | yes | `"regular"` |
| subject | string | yes | 要订阅的 NATS subject |
| queue_group | string | no | 队列组名称 |

### mode (jet_stream)

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| type | string | yes | `"jet_stream"` |
| stream | string | yes | 流（Stream）名称 |
| consumer_name | string | yes | 消费者名称 |
| durable_name | string | no | 持久消费者名称。设置时必须与 `consumer_name` 相同。 |

### auth

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| username | string | no | 用户名 |
| password | string | no | 密码（与 username 配合使用） |
| token | string | no | Token 认证。优先级：username 与 password 同时设置时**以它们为准**；仅在二者缺省时才使用 token。 |

## 示例

```yaml validate=fragment wrap=input
input:
  type: "nats"
  url: "nats://localhost:4222"
  mode:
    type: "regular"
    subject: "my.subject"
    queue_group: "my_group"
```

```yaml validate=fragment wrap=input
input:
  type: "nats"
  url: "nats://localhost:4222"
  mode:
    type: "jet_stream"
    stream: "my_stream"
    consumer_name: "my_consumer"
    durable_name: "my_consumer"
  auth:
    token: "my_token"
```

## TLS

使用 `tls://` URL scheme 以 TLS 连接（例如 `tls://nats.example.com:4422`）;
async-nats 对 `tls://` URL 原生协商 TLS，并要求服务端支持 TLS。


## 读取错误

常规订阅被关闭返回 `Disconnection`，引擎会重连——不会像数据已读完那样结束整个作业。JetStream 拉取使用有界 `expires` 长轮询，空闲主题不会被高频空转轮询。
