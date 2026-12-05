---
sidebar_position: 1
---

# 顶层配置

一份 ArkFlow 配置描述整个引擎:日志、健康检查 / 控制平面服务器、要运行的流列表,以及由统一内核(unified kernel)执行的可选流式 `jobs`。文件格式由扩展名决定——`.yaml`/`.yml`、`.json` 或 `.toml` 均可接受。

```yaml validate=full
logging:
  level: info

health_check:
  enabled: true
  address: "127.0.0.1:8080"

streams:
  - id: orders
    input:
      type: memory        # any registered input — see the component pages
    pipeline:
      processors: []      # optional processors
    output:
      type: drop          # any registered output

jobs: []      # optional declarative streaming jobs, see "job" below
```

## 顶层字段

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `streams` | array&lt;[stream](#stream)&gt; | 是* | — | 要运行的流。 |
| `jobs` | array&lt;[job](#job)&gt; | 否 | `[]` | 由统一内核运行的声明式流作业(DAG + 时间 + 状态 + 检查点)。 |
| `job_failure_policy` | string 或 object | 否 | `fail_fast` | 上述 `jobs` 的失败隔离策略(见 [`job_failure_policy`](#job_failure_policy))。 |
| `logging` | object | 否 | 见下文 | 日志配置。 |
| `health_check` | object | 否 | 见下文 | 健康检查与控制平面服务器。 |

\* `streams` 与 `jobs` 都默认为空列表;仅包含作业的配置是合法的(声明 `streams: []` 或直接省略)。

## `logging`

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `level` | string | 否 | `info` | 日志级别:`trace`、`debug`、`info`、`warn`、`error`。 |
| `file_path` | string | 否 | — | 把日志写入该文件而不是 stdout。 |
| `format` | string | 否 | `plain` | 日志格式:`plain` 或 `json`。 |

## `health_check`

运行一个带有 `/health`、`/readiness` 与 `/liveness` 端点的 HTTP 服务器(对 Kubernetes 有用)。当设置了 `hub_urls` 时,同一服务器还承载可选的控制平面 API 与 Hub Agent(参见[控制平面](/zh-Hans/docs/operate/control-plane/overview))。

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | 否 | `true` | 启动健康检查 / 控制平面服务器。 |
| `address` | string | 否 | `127.0.0.1:8080` | 监听地址。 |
| `health_path` | string | 否 | `/health` | 整体健康端点路径。 |
| `readiness_path` | string | 否 | `/readiness` | 就绪端点路径。 |
| `liveness_path` | string | 否 | `/liveness` | 存活端点路径。 |
| `api_prefix` | string | 否 | `/api/v1` | 带版本的控制平面 API 前缀。 |
| `api_token` | string | 否 | — | 保护带版本控制平面 API 的可选 Bearer 令牌。设置后,`/api/v1` 下的所有端点(含读端点)在没有有效 `Authorization: Bearer` 请求头时一律返回 `401`。 |
| `insecure_local` | boolean | 否 | `false` | 显式允许独立控制 API 在不设 `api_token` 的情况下绑定非回环 `address`。默认拒绝该组合启动;设置后进程会启动并输出 error 级警告。切勿在共享网络中使用。 |
| `cors_origins` | array&lt;string&gt; | 否 | `[]` | 允许调用控制 API 的浏览器来源。为空则拒绝跨域调用。 |
| `approval_required` | boolean | 否 | `false` | 任何配置 rollout 创建前都需第二个身份审批:全部创建路由(批量创建、节点级 apply 与回滚)拒绝直接创建,发布改走 `/api/v1/config-approvals`(见[审批闸门](/zh-Hans/docs/operate/control-plane/reconciliation#配置审批闸门))。需要至少两个 operator 身份——单条凭据无法自批自提。 |
| `approval_ttl_ms` | integer | 否 | `86400000` | 待审批请求的可决策时长(毫秒),超时过期。 |
| `hub_urls` | array&lt;string&gt; | 否 | `[]` | 计算节点 Agent 模式使用的 Hub 地址列表,按序作为故障转移候选(参见 [Agent 多 Hub 故障转移](/zh-Hans/docs/operate/control-plane/deploy#agent-multi-hub-failover))。空列表即为独立(standalone)模式。**破坏性变更:** 取代原先单字符串的 `hub_url` 字段;仍声明 `hub_url` 的配置会在校验时报错并附迁移指引——把 `hub_url: "http://hub:8080"` 改写为 `hub_urls: ["http://hub:8080"]`。 |
| `node_id` | string | 否 | — | 本进程向其 Hub 上报的稳定身份。 |
| `node_token` | string | 否 | — | 共享的节点注册凭据。绝不会包含在报告中。 |
| `agent_lease_ttl_ms` | integer | 否 | `15000` | 计算节点向其 Hub 通告的租约时长(毫秒)。 |
| `agent_session_ttl_ms` | integer | 否 | `3600000` | Hub 签发的 Agent 会话凭据的硬性生命周期(毫秒);到期后 Agent 会透明地重新注册。 |
| `data_port` | integer | 否 | — | 用于跨节点 shuffle 的数据面监听端口。缺省时节点不运行网络数据面,也绝不会通告 `network_shuffle` 能力。参与 `split` 放置的每个节点都要把它与 `data_host` 一起设置。 |
| `data_host` | string | 否 | — | 对等端用于访问本节点数据面的可路由主机(例如局域网 IP)。`split` 放置要求它与 `data_port` 一同设置。 |
| `observability` | object | 否 | 见下文 | 进程级 Prometheus 指标与健康探针(参见[可观测性](/zh-Hans/docs/operate/observability))。 |
| `rate_limit` | object | 否 | 见下文 | 带版本控制平面 API 的按凭据限流(见 [`health_check.rate_limit`](#health_checkrate_limit))。 |

### `health_check.rate_limit`

带版本控制平面 API 的按凭据请求限流:每个凭据身份一个令牌桶(operator 凭据与浏览器会话共享 operator 桶;Agent 节点使用独立桶)。默认值比合法部署流量高出几个数量级——限流器防的是失控客户端,不是正常负载。被限流的请求返回 `429`(参见 [API 参考](./api.md))。

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | 否 | `true` | 总开关;`false` 精确恢复限流之前的行为。 |
| `principal_rps` | number | 否 | `100` | operator 凭据桶的每秒令牌补充速率。 |
| `principal_burst` | number | 否 | `200` | operator 凭据桶的突发容量。 |
| `node_rps` | number | 否 | `500` | Agent 节点桶的每秒令牌补充速率;必须覆盖单个节点的 register/heartbeat/report/commands/observations 节奏。 |
| `node_burst` | number | 否 | `1000` | Agent 节点桶的突发容量。 |

非正数或非有限值会回退到默认值并输出启动警告。

### `health_check.observability`

导出进程级可观测性端点。即使 `health_check.enabled` 为 `false`,它们依然可用——纯数据面部署(无控制平面 API、无 Hub)仍会暴露指标与探针。监听器默认绑定环回地址;生产环境请设置显式地址,或依赖主机/防火墙策略。这些端点在设计上不做认证——不要把该监听器暴露给不受信任的网络。启用控制平面服务器时,由其路由器提供相同端点,不会启动第二个监听器。

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `enabled` | boolean | 否 | `true` | 启动可观测性监听器(除非控制平面服务器已在提供这些端点)。 |
| `address` | string | 否 | `127.0.0.1:8081` | 监听地址。 |
| `metrics_path` | string | 否 | `/metrics` | Prometheus 暴露端点(格式 0.0.4)。 |
| `ready_path` | string | 否 | `/ready` | 就绪探针:引擎完成启动所配置的流与作业后即成功。 |
| `live_path` | string | 否 | `/live` | 存活探针:进程运行期间即成功。 |
| `tracing` | object | 否 | — | OTel 追踪导出(OTLP HTTP-JSON;默认关闭):`enabled`、`endpoint`、`service_name`。参见[追踪](/zh-Hans/docs/operate/observability#tracing)。 |

### 独立 Hub 的启动安全

独立的 `arkflow-server` 控制平面默认 fail-closed。在把 Hub 绑定到环回地址之外之前,请将 `ARKFLOW_HUB_STORAGE` 设为持久化的 SQLite 路径,为操作员 API 设置 `ARKFLOW_OPERATOR_TOKEN`,为 Agent 注册设置 `ARKFLOW_NODE_TOKEN`。仅限明确的本地开发场景:在保持 `ARKFLOW_HUB_ADDRESS` 为环回地址的同时设置 `ARKFLOW_HUB_INSECURE_LOCAL=1`,这才允许易失状态与省略凭据。Hub 在绑定监听器之前会先恢复持久化状态,因此恢复错误会让服务器不可用,而不是提供一份残缺视图。

独立的 `arkflow` 引擎对其本地控制 API 施加同样的边界:`health_check.address` 为非回环地址且未设置 `health_check.api_token` 时拒绝启动。请设置 token,或用 `health_check.insecure_local: true` 显式确认(引擎随后启动并输出 error 级警告)。配置了 token 后,`/api/v1` 下的所有端点——含读端点——都要求该 Bearer 令牌;健康探针与顶层 `/metrics` 保持开放,供探针与抓取器使用。

### Hub 身份环境变量

Hub 的托管用户目录与 OIDC 联邦通过环境变量配置,而不是引擎配置文件:

| 变量 | 默认 | 说明 |
|----------|---------|-------------|
| `ARKFLOW_OPERATOR_TOKEN` | — | 静态 operator 凭证与应急(break-glass)访问。接受原始 admin token 或结构化的 `principal\|role\|secret` 形式;以常量时间比较。 |
| `ARKFLOW_HUB_STORAGE` | — | 托管身份 API 所需的持久化存储。未设置时 Hub 为易失模式:`/api/v1/users*` 与 `/api/v1/credentials*` 返回 `503 identity_store_unavailable`,托管凭证也无法认证。 |
| `ARKFLOW_OIDC_ISSUER` / `ARKFLOW_OIDC_AUDIENCE` | — | 启用 OIDC JWT 联邦;参见[部署](../operate/control-plane/deploy.md#oidc-jwt-federation)。 |
| `ARKFLOW_OIDC_MANAGED_USERS_ONLY` | `false` | 要求每个联邦 subject 都绑定到托管用户(`oidc_subject`)。启用后未绑定的 subject 收到 `401`;默认值保留 claim 映射访问。 |

身份生命周期(签发一次性凭证、轮换与吊销、绑定 OIDC subject、吊销已签发 JWT)见
[用户与凭证](../operate/control-plane/users-and-credentials.md);完整的启动环境变量
清单见 [CLI 参考](./cli.md#startup-environment-variables)。

:::note
启用控制平面服务器时,`/ready` 与 `/live` 也会挂载在服务器地址上,与旧的 `/health`、`/readiness`、`/liveness` 端点并列(后者保持原有语义)。
:::

## Secret 引用 {#secret-references}

敏感值(密码、令牌、密钥材料)不必明文写进配置文件。任何**字符串值**都可以内嵌引用,在配置物化为 `EngineConfig` 时解析一次——文件配置(`--config`)、`--validate` 以及经控制平面下发的配置均是如此。存储/下发的配置内容保持引用原文;只有运行中的进程在内存里持有解析出的值。

| 语法 | 含义 |
|--------|---------|
| `${env:VAR}` | 环境变量 `VAR` 的值;未设置则报错。 |
| `${env:VAR:-default}` | `VAR` 的值;未设置**或为空**时使用 `default`(`${env:VAR:-}` 允许显式空值)。 |
| `${file:/path}` | 读取 `/path` 文件内容并剥离尾部换行(例如挂载的 Kubernetes Secret)。 |
| `${secret:NAME}` | 环境变量 `ARKFLOW_SECRET_<NAME>` 的值(名字逐字映射)——为凭据提供独立命名空间。支持 `:-` 默认值。在 Hub 分发部署中,Hub 会在 rollout 分发时预解析这些引用,Agent 无需持有密钥环境。 |
| `$${` | 字面 `${` 的转义。 |

规则与保证:

- 引用可以出现在字符串值的任意位置,包括嵌套 map/array(`host=${env:HOST};port=${env:PORT}` 可行)。
- 未知 scheme 的 `${...}` 原样保留(向前兼容);键名与非字符串值绝不会被改动。
- 解析结果不会被重扫:密钥值里若含 `${...}` 保持字面(防注入)。
- 解析错误只会指明配置路径与引用本身——绝不会包含密钥值。

```yaml validate=full
logging:
  level: info

health_check:
  api_token: "${env:ARKFLOW_API_TOKEN:-}"

streams: []
```

若 `ARKFLOW_API_TOKEN` 未设置,进程会在启动时失败,错误形如 `Failed to resolve secret reference at health_check.api_token: environment variable 'ARKFLOW_API_TOKEN' is not set (reference: ${env:ARKFLOW_API_TOKEN})`。

:::note
引用在所有配置物化处都是严格解析的。在 Hub–Agent 部署中,引用节点本地密钥的配置必须在密钥可解析的位置校验/应用(独立单进程部署不受影响)。中心化密钥存储将在后续 Hub 版本中提供。
:::

## stream

`streams` 中的每个条目都是一条独立的处理管道。流字段的深入文档见[组件](./component-inventory.md)一节;其结构为:

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `id` | string | 否 | `stream-<index>` | 稳定的流标识符(必须唯一;用于 WAL 身份与 Hub 上报)。 |
| `input` | object | 是 | — | [输入](./component-inventory.md)组件(数据源)。 |
| `pipeline` | object | 是 | — | 处理器管道。 |
| `output` | object | 是 | — | 输出组件(sink)。 |
| `error_output` | object | 否 | — | 接收处理器处理失败批次的输出。 |
| `dlq` | object | 否 | — | [死信队列设置](/zh-Hans/docs/build/dead-letter-queues)（`max_payload_bytes`、`max_consecutive_errors`）；需要 `error_output`。 |
| `buffer` | object | 否 | — | 输入与处理器之间的缓冲 / 窗口策略。 |
| `durability` | object | 否 | — | 流级 WAL 持久化(参见[投递语义](/zh-Hans/docs/build/delivery-semantics))。 |
| `state` | object | 否 | — | 旧式窗口的状态契约。不可恢复的窗口请声明 `durability: ephemeral`;需要持久状态则使用带检查点(checkpoint)的 `jobs` 条目。 |
| `temporary` | array&lt;object&gt; | 否 | — | 用于 join 的临时存储表。 |

### `pipeline`

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `thread_num` | integer | 否 | CPU 核数 | 处理器工作任务数量。 |
| `processors` | array&lt;object&gt; | 是 | — | 处理器组件的有序列表。 |

### `dlq`

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `max_payload_bytes` | integer | 否 | `65536` | 死信信封中 `__dlq_payload` 与 `__dlq_error_msg` 的最大字节长度。 |
| `max_consecutive_errors` | integer | 否 | *（不设置）* | 触发算子熔断器的连续处置记录数。省略即关闭熔断。 |

`on_error` 是处理器（`fail`/`dlq`/`drop`/`error_column`）、输出与输入 codec（`fail`/`dlq`/`drop`；接受 `skip` 作为 `drop` 的别名）上的引擎级键。见[死信队列](/zh-Hans/docs/build/dead-letter-queues)。

## job

`jobs` 中的每个条目都是一个声明式流作业:带有显式事件时间、状态、检查点与恢复设置的算子 DAG。作业在本地与流一样通过统一内核运行;Hub 向计算节点分发的也是同样的作业结构(参见[分布式作业](/zh-Hans/docs/build/distributed-jobs))。

```yaml validate=full
jobs:
  - id: local-job
    version: 1
    parallelism: 1
    max_parallelism: 128
    operators:
      - { id: source, kind: source }
      - { id: sink, kind: sink }
    edges:
      - { id: e1, from: source, to: sink, partitioned: true }
    sources:
      - operator_id: source
        input_type: generate
        config: { type: generate, context: '{"value": 1}', interval: 1s, batch_size: 10 }
        time:
          mode: processing_time
    sinks:
      - operator_id: sink
        output_type: stdout
    recovery: latest_checkpoint
```

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `id` | string | 是 | — | 稳定的作业标识符;在 `jobs` 中必须唯一。 |
| `version` | integer | 是 | — | 作业版本;恢复时的状态格式兼容性依据它评估。 |
| `parallelism` | integer | 否 | `1` | 默认任务并行度。 |
| `max_parallelism` | integer | 否 | `128` | 用于键组(key-group)分区的上限。 |
| `operators` | array&lt;object&gt; | 是 | — | DAG 节点:`id`、`kind`(`source`、`map`、`filter`、`aggregate`、`window`、`join`、`sink`、`udf`);`join` 算子要求恰好两条入边(参见[双流 join](/zh-Hans/docs/build/distributed-jobs#双流-join))。 |
| `edges` | array&lt;object&gt; | 否 | `[]` | DAG 边:`id`、`from`、`to`、`partitioned`(按键组路由,而非同子任务)。 |
| `sources` | array&lt;object&gt; | 否 | `[]` | 把组件输入附加到 `source` 算子:`operator_id`、`input_type`、`config`、`time`。 |
| `sinks` | array&lt;object&gt; | 否 | `[]` | 把组件输出附加到 `sink` 算子:`operator_id`、`output_type`、`config`。 |
| `state` | object | 否 | — | `backend`(例如 `embedded_kv`)、`durability`(默认 `durable`,或显式 `ephemeral`)、可选的稳定 `root`(或 `ARKFLOW_STATE_ROOT`)、`namespace`、`ttl_ms`、`format_version`、`max_pending_transactions`(正数;默认 4096;当窗口看到非常高的每窗口键基数时应调大,因为每个打开的窗口组或未确认的输出都会占用一个事务)、`max_staged_bytes`(正数;默认 64MB;当很少触发的高基数窗口暂存的未提交状态超过默认预算时应调大,因为暂存字节会随活动窗口状态增长,直到触发输出的确认提交)、可选的正数 `max_bytes` 活动状态预算。有状态算子必需;持久状态还要求 `checkpoint`。 |
| `checkpoint` | object | 否 | — | `interval_ms`、`retention`、`object_store_uri`(例如 `file://...` 或 `s3://...`)。 |
| `recovery` | string | 否 | `latest_checkpoint` | `latest_checkpoint`、`latest_savepoint` 或 `fail`。 |
| `rescale` | boolean | 否 | `false` | 显式开启扩缩容恢复:恢复工件在不同并行度下写入时,键控状态按键组归属重分布到新任务集,而不是直接失败(参见[分布式作业](/zh-Hans/docs/build/distributed-jobs))。 |
| `placement` | string | 否 | `colocated` | 跨计算节点的任务放置:`colocated`(默认)或 `split`(跨节点边经由 shuffle 数据面)。 |
| `rebalance` | object | 否 | — | 显式开启的压力再均衡:节点持续上报资源压力时,Hub 会把作业迁走。缺省等同于 `off`。 |
| `resources` | object | 否 | — | 可选的每任务资源请求(`cpu_millicores`、`memory_bytes`);声明后参与放置核算与 Agent 运行时尺寸计算。 |

### `time`(source 的事件时间声明)

| 字段 | 类型 | 必填 | 默认值 | 描述 |
|-------|------|----------|---------|-------------|
| `mode` | string | 是 | — | `event_time` 或 `processing_time`。 |
| `timestamp_field` | string | 否 | — | 当 `mode: event_time` 时作为事件时间戳读取的字段。 |
| `watermark` | object | `event_time` 源必填;`processing_time` 源禁止设置 | — | `strategy`(`bounded_out_of_orderness`(默认)或 `monotonous`)、`out_of_orderness_ms`、`idle_timeout_ms`。校验会拒绝缺少 watermark 的事件时间源,也会拒绝在处理时间源上设置 watermark。 |
| `allowed_lateness_ms` | integer | 否 | `0` | 超过水印(Watermark)多久的迟到事件仍被接受。 |
| `late_event_policy` | string | 否 | `drop` | 迟到事件的处理方式:`drop`、`route` 或 `update`。 |
| `late_event_route` | string | 否 | — | 当策略为 `route` 时接收被路由迟到事件的算子。 |

:::note
中间算子类别(`map`、`filter`、`aggregate`、`window`、`join`、`udf`)目前主要由流式 SQL 编译器与控制台 DAG 编排器生成。部署前务必运行 `--validate`:它执行与启动时相同的深度构建检查,并显式拒绝不受支持的算子或状态后端。`./target/release/arkflow schema` 会输出 JSON Schema 供编辑器补全使用。
:::

:::caution

当前版本中,输出的 JSON Schema 的 **jobs 片段**存在已知不准确之处:算子 `kind` 枚举缺 `filter` 与 `udf`;`edges`/`sources`/`sinks` 被标为必填但实际默认 `[]`;`recovery` 的默认值标为 `fail` 而实际是 `latest_checkpoint`;`max_parallelism` 的默认值标为 `1` 而实际是 `128`;`placement` 类型标为自由 object 而实际是 `colocated|split` 枚举。在 schema 重新生成之前,`jobs` 字段请以**本页**为准。

:::

## job_failure_policy

控制本地声明的作业在启动失败(连接器无法连接)或运行期失败时的行为。该策略仅作用于 standalone 进程的顶层 `jobs:` 声明——经 Hub 部署的分布式作业保留其自身的协调(reconciliation)生命周期,`streams:` 也保持其独立的监管行为。

| 策略 | 行为 |
|--------|----------|
| `fail_fast`(默认) | 任一作业启动或运行失败都会中止同进程全部兄弟作业与流,并以错误退出引擎。这是 v1.0 默认值:单容器单作业场景由外部编排器(systemd、Kubernetes)负责重启。 |
| `isolate` | 失败的作业被标记为终态 `Failed`(记录错误日志、导出计数器),引擎继续运行:兄弟作业与流不受影响。 |
| `restart` | 失败的作业由其独立的监管循环按有界指数退避自动重启,兄弟作业不会被阻塞或中止。 |

`restart` 支持字符串简写(默认参数),也支持对象形式调参:

```yaml validate=fragment wrap=engine
job_failure_policy:
  mode: restart
  max_restarts: 5          # consecutive restart attempts before the job is terminally Failed
  initial_backoff_ms: 1000 # first restart delay; doubled per consecutive failure
  max_backoff_ms: 30000    # backoff ceiling; also the healthy-run window that resets the backoff step
```

退避时序:`initial_backoff_ms`、`2 × initial_backoff_ms`、`4 × …`,封顶于 `max_backoff_ms`。当某次重启尝试通过启动阶段并健康运行满 `max_backoff_ms`,视为上一次故障已恢复:退避步长与连续失败计数重置。正常完成(有限源到达流末尾)与引擎关停绝不触发重启;退避等待期间收到引擎取消信号会立即退出。连续失败达到 `max_restarts` 后,该作业转为终态 `Failed` 并被隔离——与 `isolate` 的终态一致。

静态校验在所有模式下都先于启动执行:语法错误、重复作业 ID、未知组件以及非法策略参数(`max_restarts: 0`、零退避、`max_backoff_ms < initial_backoff_ms`、或在 `fail_fast`/`isolate` 下携带重启参数)都会在启动前被拒绝。

就绪说明:若配置声明了作业但没有流,且所有作业在 `isolate` 下启动即失败,`/ready` 保持未就绪,同时进程保持存活以便排障。

:::note
省略 `job_failure_policy` 等价于 `fail_fast`——既有配置的行为与之前完全一致。多作业单进程部署建议显式选择 `restart`(自愈)或 `isolate`(无法按作业外部编排、且不希望单个坏作业拖垮健康作业)。
:::

## 运行前先校验

务必先校验配置:

```bash
./target/release/arkflow --config config.yaml --validate
```

或者输出完整的 JSON Schema 并让编辑器指向它,以获得字段级补全:

```bash
./target/release/arkflow schema > arkflow.schema.json
```

文档附带一份预生成的 schema:[`/config-schema.json`](/config-schema.json);编辑器配置参见 [IDE 自动补全](./ide-schema.md)。
