---
components: [input/mqtt]
sidebar_label: MQTT
---

# MQTT

MQTT 输入连接 MQTT broker，订阅一个或多个主题，接收实时消息。它是 ArkFlow 朝向边缘的那扇门：已经在说 MQTT 的设备与网关，一个配置块就能接入。作为基于通道的输入，它遵守引擎的取消安全契约：取消一次挂起的读取不会丢失已解码的消息（见[输入投递语义](../../build/delivery-semantics.md#取消安全)）。

启动时会等待 MQTT 代理确认所有已配置的主题过滤器。如果代理拒绝某个过滤器，ArkFlow 会指出被拒绝的过滤器并停止启动，不会带着不完整的订阅运行。订阅握手超时为 10 秒。

## 什么时候用（以及什么时候别用）

生产者是受限设备，或者现场已经有 mosquito/EMQX broker 集群——遥测、状态主题、指令——就用 MQTT。它是边缘叙事的输入半边：一个轻量进程订阅 `sensors/+/temperature`，从一台设备到一万台，配置不用改。

别把它当持久化层。MQTT QoS 1 给的是 broker 与本消费者之间的 broker 侧至少一次，而以 QoS 0 发布的消息在 ArkFlow 看到之前就已经丢了。反模式：

```yaml validate=foreign reason="anti-pattern illustration — QoS 0 telemetry treated as durable ingestion"
input:
  type: mqtt
  host: broker.internal
  port: 1883
  client_id: edge-collector
  topics: [sensors/#]
  qos: 0        # fire-and-forget: loss happens upstream of ArkFlow,
                # no pipeline setting can recover it. Keep 1, fix the publisher.
```

不可重放、又不能丢的边缘载荷，把 MQTT 输入和流的 [WAL 持久化](/zh-Hans/docs/build/wal)配对——WAL 在输入边界持久化，不看源的脸色。

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | 固定值 `"mqtt"` |
| host | string | 是 | — | MQTT broker 地址 |
| port | integer | 是 | — | MQTT broker 端口 |
| client_id | string | 是 | — | 唯一的客户端标识 |
| topics | array&lt;string&gt; | 是 | — | 订阅的主题列表（支持通配符） |
| username | string | 否 | — | 认证用户名 |
| password | string | 否 | — | 认证密码 |
| qos | integer | 否 | `1` | QoS 等级（0、1、2）；未设置与越界值都回落到 QoS 1 |
| clean_session | boolean | 否 | — | 是否使用干净会话 |
| keep_alive | integer | 否 | — | 保活间隔（秒） |

## TLS

配置 `tls` 块即走 TLS 连接（MQTT over 8883 端口）：

```yaml validate=fragment wrap=input
input:
  type: "mqtt"
  host: "localhost"
  port: 8883
  client_id: "tls-client"
  topics: ["demo"]
  tls:
    enabled: true
    ca: "/etc/arkflow/certs/ca.pem"
```

块存在时 `enabled` 默认为 true（设 `enabled: false` 可保留块当文档）；`ca` 校验 broker 证书；`client_cert`/`client_key` 开启 mTLS，必须成对配置。mTLS 下 `ca` 可选：不给则按平台信任库校验 broker（如带系统签发证书的公共 broker）。`client_cert` 与 `client_key` 只给一个是配置错误。省略 `tls` 块保持明文 TCP。`client_id` 每条连接必须唯一。

## 最小可跑

```yaml validate=fragment wrap=input
input:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "my_client"
  username: "user"
  password: "pass"
  topics:
    - "sensors/temperature"
    - "sensors/humidity"
  qos: 1
  clean_session: true
  keep_alive: 60
```

```bash
mosquitto_pub -h localhost -t sensors/temperature \
  -m '{"sensor": "temp_1", "value": 21.5}'
```

## 同一份数据的四个阶段

一条遥测读数从设备到控制台：

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、发布 | 设备 → broker | 以 QoS 1 `PUBLISH sensors/temperature {"sensor":"temp_1","value":21.5}`——broker 向设备回 PUBACK |
| 二、接收 | broker → 输入 | broker 向我们的订阅转发；消息解码进入流 |
| 三、变换 | 管道 | 标准解码 → SQL 链（见 [json_to_arrow](/zh-Hans/docs/components/processors/json)） |
| 四、投递 | 输出 | 写入输出端；引擎侧这条消息是一次通道投递——交给管道之后，取消读取不会再丢它 |

MQTT 特有的边界在一到二段之间：QoS 1 给 broker 到消费者的重投，所以 broker 重启时，`clean_session: false` 的持久会话订阅不会丢在途消息。

## 生产配置

边缘形态的生产配置：broker 走 TLS、凭据走密钥引用、解码挂死信策略、WAL 保证设备已发布的消息不因崩溃丢失：

```yaml validate=full
streams:
  - id: edge-telemetry-prod
    input:
      type: mqtt
      host: broker.example.com
      port: 8883
      client_id: arkflow-edge-01
      username: "arkflow"
      password: "change-me"
      topics:
        - "sensors/+/telemetry"
      qos: 1
      clean_session: false
      keep_alive: 30
      tls:
        enabled: true
        ca: /etc/arkflow/certs/ca.pem
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value IS NOT NULL"
    output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.telemetry
    error_output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

`clean_session: false` 配稳定的 `client_id`，重启也能保住 broker 侧会话（和排队的 QoS 1 消息）；WAL 覆盖引擎侧。这就是边缘到云的级联：边缘预处理（这里的 SQL），云端聚合。

## 三个 MQTT 事故与修复

**一、连接每隔几分钟掉一次，循环往复。**
另一个进程（残留的部署、一台测试用的笔记本）用了同一个 `client_id`；id 冲突时 MQTT broker 会断开较旧的会话，两边互相重连——直到永远。client id 是每条连接的身份：

```diff
-  client_id: "arkflow-edge"
+  client_id: "arkflow-edge-01"
```

**二、设备在发布，仪表盘上却有缺口。**
QoS 0 的发布者在任何网络抖动上丢消息——发生在 ArkFlow 存在之前。把发布者的 QoS 提到 1（输入的 `qos` 只是自己订阅的等级），要持久会话就保持 `clean_session: false`，让 broker 侧排队桥接短暂断连。

**三、broker 重启之后什么也收不到，引擎日志却毫无报错。**
订阅随会话一起没了：`clean_session: true` 加 broker 重启，意味着 broker 忘了订阅而 ArkFlow 还以为握着它。用 `clean_session: false` 配稳定 client id，或在 broker 日志里核实重连后的重新订阅。

## 相关页面

- [MQTT 输出](/zh-Hans/docs/components/outputs/mqtt)——向 broker 回发。
- [WAL 持久化](/zh-Hans/docs/build/wal)——保护不可重放的源。
