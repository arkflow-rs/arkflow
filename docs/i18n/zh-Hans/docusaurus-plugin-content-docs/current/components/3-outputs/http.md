---
components: [output/http]
description: ArkFlow 文档页面。
---

# HTTP

HTTP 输出（Output）将每条消息（Message）作为 HTTP 请求发送到配置的 URL。它支持自定义请求头、对暂态失败（传输错误、`429`、`5xx`）的封顶指数退避重试——其他 `4xx` 响应首次尝试即失败——以及 Basic 或 Bearer 认证。

## 什么时候用（以及什么时候别用）

目的地是一个你改不动的 API——内部服务、SaaS 接入端点、告警 webhook——就用 HTTP 输出。它是 [HTTP 输入](/zh-Hans/docs/components/inputs/http)的推式镜像。

认清边界：一请求一消息。接受批量 ingestion 的 webhook 端点，或小消息组成的洪流，要为每一行付一次 HTTP 往返——这个量用 Kafka 或数据库输出，成本只是零头。反模式：

```yaml validate=fragment wrap=output
output:
  type: http
  url: "http://api.internal/ingest-one-row"   # one round trip per row at
  method: POST                                # stream volume — put a batch
  timeout_ms: 5000                            # API or Kafka here instead
```

## 最小可跑

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/post/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 3
  headers:
    Content-Type: "application/json"
```

URL 后面挂一个 `netcat`/`ncat -l 8080`，就能看到发出的每个请求原样——搭建链路时验证载荷形状最快的一招。

## 同一份数据的四个阶段

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、到达 | 管道 | 处理器产出的 Arrow 批次 |
| 二、编码 | 编解码器 / body_field | 逐行：载荷字节（编解码器编码，或 `body_field` 指名的列） |
| 三、请求 | 输出 worker | 每行一个 POST，按输入顺序；应用请求头；传输错误、`429`、`5xx` 按封顶退避（`100 × 2^(attempt-1)` 毫秒）重试 |
| 四、确认 | 响应 | `2xx` 结算该行在批次确认中的份额；重试耗尽后的最终 `4xx`（非暂态）让整次投递失败 |

阶段四的不对称就是运维契约：暂态失败被重试吸收，确定性拒绝（`4xx`）大声浮出而不是被悄悄咽下。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | 固定值 `"http"` |
| url | string | yes | — | 目标 URL。 |
| method | string | no | `POST` | HTTP 方法：`GET`、`POST`、`PUT`、`DELETE`、`PATCH`。默认为 `POST`。 |
| timeout_ms | integer | yes | — | 请求超时时间（毫秒）。 |
| retry_count | integer | no | `3` | 失败时的重试次数。仅暂态失败（传输错误、`429`、`5xx`）会被重试；其他 `4xx` 响应立即失败。 |
| headers | `map<string, string>` | no | — | 自定义 HTTP 请求头。 |
| body_field | string | no | — | 其值用作请求体的记录字段。 |
| auth | object | no | — | 认证配置（见下文）。 |

### auth

`auth` 是一个外部标签对象：键选择变体（`Basic` 或 `Bearer`），其值承载相应字段。

| Variant key | Fields | Required | 描述 |
|-------|------|----------|---------|-------------|
| `Basic` | username, password | yes | Basic 认证。 |
| `Bearer` | token | yes | Bearer 令牌认证。 |

## 示例

### 基础 HTTP 请求

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/post/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 3
  headers:
    Content-Type: "application/json"
```

### 使用 Basic 认证

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 1
  auth:
    Basic:
      username: "user"
      password: "pass"
```

### 使用 Bearer 令牌

```yaml validate=fragment wrap=output
output:
  type: "http"
  url: "http://example.com/api/data"
  method: "POST"
  timeout_ms: 5000
  retry_count: 1
  auth:
    Bearer:
      token: "your-token"
```

## 三个 HTTP 输出事故与修复

**一、目的地开始限流，突发之后投递失败。**
`429` 有封顶退避重试，但持续超过端点预算的速率会耗尽重试。给源端减速，或在输出端攒批——这个输出有意不做客户端限流；慢响应带来的背压才是它的边界。

**二、一条毒记录重试 3 次后让整次投递失败。**
`4xx` 是确定性的——那个载荷每次都会被拒。把它路由给 DLQ，别再重试：

```diff
   output:
     type: http
     url: "https://api.example/ingest"
     timeout_ms: 5000
+    on_error: dlq
```

**三、`timeout_ms` 缺失——配置校验被拒。**
没有默认超时；每个 HTTP 输出都必须写一个。按端点自己的 SLA 定（快的内部 API 要几百毫秒，慢的 SaaS 要几十秒）——超过管道容忍度的超时会变成整条流的队头阻塞。

## 注意事项

- 未在 `headers` 中设置时，会自动添加 `Content-Type: application/json`。
- 重试采用指数退避（`100 * 2^(attempt-1)` 毫秒），并要求请求体可克隆。
