---
components: [input/http]
sidebar_label: HTTP
---

# HTTP

HTTP 输入运行一个 Axum HTTP 服务，在 `address`+`path` 上接收 POST 请求。每个请求体成为流里的一条消息——这是一切能 POST JSON 的东西的 webhook 之门。可选支持 CORS 与 Basic/Bearer 认证。

## 什么时候用（以及什么时候别用）

生产方主动推：SaaS webhook、内部服务、脚本——就用 HTTP 输入。不要客户端库、不要 broker，`curl` 就是全部 SDK——这也是它成为端到端测试管道最快的数据源的原因。

认清两条边界。**边界一——推，不是拉。** 上游够不到你的网络（NAT、防火墙）时，用 broker 类输入让引擎去拉。**边界二——一请求一消息。** 没有请求合并：一阵 webhook 就是一波单消息批次，逐批的 SQL 一次只见一条。反模式是把 HTTP 输入当批量文件传输端点——大批量属于 Kafka 或 `file` 输入：

```yaml validate=foreign reason="anti-pattern illustration — using the push-based HTTP input as a bulk loader"
input:
  type: http
  address: "0.0.0.0:8080"
  path: "/bulk-load"     # one POST per row × 1M rows = one process hammering
                         # itself; bulk data belongs to the file input or Kafka
```

绑定失败同步暴露：监听地址绑不上（比如端口被占），`connect` 直接以明确错误失败而不是静默启动；监听器运行中挂掉，读取侧会报告断连以便引擎重绑。作为基于通道的输入，它遵守引擎的取消安全契约：取消一次挂起的读取不会丢失已解码的消息（见[输入投递语义](../../build/delivery-semantics.md#取消安全)）。

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | 固定值 `"http"` |
| address | string | 是 | — | 监听地址，如 `0.0.0.0:8080` |
| path | string | 是 | — | 接收消息的 URL 路径，如 `/data` |
| cors_enabled | boolean | 否 | `false` | 是否启用 CORS |
| auth | object | 否 | — | 认证配置，见下表 |

### auth

`auth` 是 tagged enum（由 `type` 字段区分），两种互斥形态：

| 字段 | 类型 | 必填 | 说明 |
|-------|------|----------|-------------|
| type | string | 是 | `"basic"` 或 `"bearer"` |
| username | string | basic 必填 | Basic 认证用户名 |
| password | string | basic 必填 | Basic 认证密码 |
| token | string | bearer 必填 | Bearer token |

## 最小可跑

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  cors_enabled: true
```

```bash
./target/release/arkflow --config http-demo.yaml &
curl -X POST -H 'Content-Type: application/json' \
  -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
```

认证变体：

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  auth:
    type: "bearer"
    token: "your-token"
```

```yaml validate=fragment wrap=input
input:
  type: "http"
  address: "0.0.0.0:8080"
  path: "/data"
  auth:
    type: "basic"
    username: "user"
    password: "pass"
```

## 同一份数据的四个阶段

快速上手的四次 POST，从输入侧看：

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、接受 | Axum handler | 带 `Content-Type: application/json` 的 `POST /data`；媒体类型不对 → 在 handler 之前被拒（`Expected request with Content-Type: application/json`）；解析不了的 body → 门口被拒（4xx）——畸形 JSON 永远不会变成流消息 |
| 二、解码 | body → 消息 | 解析后的 JSON 重新序列化为字节，作为一段二进制载荷交给流 |
| 三、变换 | 管道 | 照常 `json_to_arrow` → SQL（这里的载荷是字节，所以需要解码处理器） |
| 四、应答 | handler → 客户端 | 消息入队引擎后 `200 OK`——HTTP 层的成功，投递保证由下游的确认链负责 |

阶段一的门口行为是个特性：毒载荷在 HTTP 层就被拒掉、发给发送方一个看得见的状态码，而不是进入流再劳驾 DLQ 路由。这个输入的 DLQ 覆盖的是接受**之后**的失败（处理器变换、输出写入）。

## 生产配置

带认证、持久化、死信网的 webhook 收集——完整走法见[案例：持久化 webhook](/zh-Hans/docs/build/recipes/case-webhook-durable) 配方：

```yaml validate=full
streams:
  - id: webhook-prod
    input:
      type: http
      address: "0.0.0.0:8080"
      path: "/webhook"
      auth:
        type: bearer
        token: "${env:WEBHOOK_TOKEN}"
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: "SELECT * FROM flow"
    output:
      type: kafka
      brokers: [broker1.example.com:9094]
      topic:
        type: value
        value: webhooks.raw
    error_output:
      type: kafka
      brokers: [broker1.example.com:9094]
      topic:
        type: value
        value: webhooks.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

Webhook 是不可重放源的原型：你崩溃时发送方不会重发，所以 WAL 是接入抗崩溃的依靠。TLS 终结在你的入口（负载均衡/反向代理）；输入本身在信任边界内走明文。

## 三个 HTTP 输入事故与修复

**一、启动时报 `port is already in use`。**
别的进程占着地址——绑定失败就是同步且致命的，这是设计（半启动的监听器会悄悄丢 webhook）。

```bash
lsof -i :8080   # find the holder; stop it or move address to :8081
```

**二、发送方报 `415`/`Expected request with Content-Type: application/json`。**
媒体类型在 handler 之前强制；不带头的 `curl -d` 发的是 `application/x-www-form-urlencoded`。发送方必须声明 `Content-Type: application/json`——消息从未进入流，无需善后。

**三、浏览器客户端的 CORS 预检 `OPTIONS` 失败。**
CORS 默认关闭；浏览器对跨域 POST 会预检，输入把预检拒了。打开它：

```diff
   input:
     type: http
     address: "0.0.0.0:8080"
     path: "/data"
+    cors_enabled: true
```

## 相关页面

- [HTTP 输出](/zh-Hans/docs/components/outputs/http)——拉变推的镜像。
- [投递语义](/zh-Hans/docs/build/delivery-semantics)——确认链欠 webhook 发送方什么。
