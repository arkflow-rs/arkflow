---
components: [output/mqtt]
description: ArkFlow 文档页面。
---

# MQTT

MQTT 输出（Output）将每条消息（Message）发布到 MQTT 代理（Broker）的主题（Topic）。它支持 QoS 0/1/2、干净会话、保活（keep-alive）、保留消息，以及可选的用户名/密码认证。

QoS 1 等待代理返回 `PUBACK`，QoS 2 等待 `PUBCOMP`，收到后才报告写入成功。QoS 0 只等待数据写入套接字，没有代理确认。如果确认报文丢失，重试可能重复投递代理已接收的消息；MQTT QoS 2 不等于 ArkFlow 管道端到端恰好一次。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | 固定值 `"mqtt"` |
| host | string | yes | — | MQTT 代理主机名。 |
| port | integer | yes | — | MQTT 代理端口。 |
| client_id | string | yes | — | 客户端标识符。 |
| username | string | no | — | 用于认证的用户名。 |
| password | string | no | — | 用于认证的密码。 |
| topic | object | yes | — | 目标主题（表达式；见下文）。 |
| qos | integer | no | `1` | 服务质量：`0`、`1` 或 `2`。 |
| clean_session | boolean | no | — | 是否使用干净会话。 |
| keep_alive | integer | no | — | 保活间隔（秒）。 |
| retain | boolean | no | — | 是否在代理上保留该消息。 |
| value_field | string | no | — | 二进制或字符串列，其逐行值作为该条消息的载荷（null 值或缺失列会报错）。未配置时按 codec 编码整批。 |

### topic

`topic` 是一个 `Expr<String>` 对象，具有以下形态之一：

| Field | Type | Required | 描述 |
|-------|------|----------|-------------|
| type | string | yes | `value`（静态）或 `expr`（SQL 表达式）。 |
| value | string | yes (`value`) | 静态主题名称。 |
| expr | string | yes (`expr`) | 对每条消息求值的 SQL 表达式。 |

表达式必须对每一行求出非 null 字符串：任意行为 NULL 时整批报错，错误信息指名表达式与行号（可用 `COALESCE(expr, 'fallback')` 规避，或在上游过滤这类行）。

按行目的地结果必须每条 payload 对应一个目的地：结果行数不足时整批报错，错误信息同时给出两个数量，而不是静默丢弃未匹配的行。


## TLS

设置 `tls` 块以通过 TLS 连接（MQTT 通常为端口 8883）:

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 8883
  client_id: "tls-publisher"
  topic:
    type: "value"
    value: "demo"
  tls:
    enabled: true
    ca: "/etc/arkflow/certs/ca.pem"
```

`enabled` 在块存在时默认为 true（可设 `enabled: false` 仅作文档说明）;`ca`
用于校验 broker 证书；`client_cert`/`client_key` 启用 mTLS 且必须成对配置。
`ca` 在 mTLS 下可省略：省略时 broker 证书由平台信任库校验（例如使用系统
签发证书的公共 broker)。只配 `client_cert` 不配 `client_key`（或反之）
属于配置错误。省略 `tls` 块则保持明文 TCP。`client_id` 对每个连接必须唯一。

## 示例

### 静态主题

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "my-client"
  username: "user"
  password: "pass"
  topic:
    type: "value"
    value: "my-topic"
  qos: 2
  clean_session: true
  keep_alive: 60
  retain: true
  value_field: "message"
```

### 通过 SQL 表达式动态指定主题

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "sensor-client"
  topic:
    type: "expr"
    expr: "concat('sensor/', id)"
  qos: 1
```
