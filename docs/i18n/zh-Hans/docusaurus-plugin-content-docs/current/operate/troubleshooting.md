---
sidebar_position: 7
description: 按症状诊断 ArkFlow——启动、WAL、checkpoint、连接器、控制面与 SDK。
---

# 故障排查

本页按**症状**而不是组件组织。每节列出日志特征或可观察行为、缩小范围的命令、
修复方式，以及延伸阅读。先看你观察到的症状，需要完整机制时再点链接。

:::tip 动手之前

先跑深度校验——大多数配置错误无需启动任何连接器就能发现：

```bash
arkflow --config pipeline.yaml --validate
```

对控制面进程，用部署时相同的文件做启动校验，并检查退出码（用法/配置错误
退出 `2`)。

:::

## 启动与配置

### 配置解析或未知键失败

**症状。** 进程在任何流启动前退出；stderr 出现 `YAML parsing error`、
`TOML parsing error`、`Configuration parsing error`、`Unknown configuration
keys` 或 `Unknown input type: …`。

**诊断。**

1. 重跑 `arkflow --config <file> --validate`，看第一个错误；后续错误往往是
   连锁反应。
2. 检查文件扩展名（`.yaml`、`.yml`、`.json`、`.toml`）。Secret 引用在反序列化
   之前解析，因此缺少变量会表现为 `Failed to resolve secret references`。
3. 对 `arkflow-server`，未知顶层键会被拒绝；`adress:` 这类拼写错误会在启动时
   指名报错。

**修复。** 改正键或值。若错误指明 feature
(`requires the 'connectors-kafka' feature`)，请带该特性重建或使用完整二进制，
参见[特性门控构建](/zh-Hans/docs/build/feature-gating)。

**相关。**[配置参考](/zh-Hans/docs/reference/configuration)、
[CLI 参考](/zh-Hans/docs/reference/cli)。

### 绑定或权限失败

**症状。** `Address already in use`、`Permission denied`，或进程启动但健康探针
失败。

**诊断。** 检查配置的 `health_check.address`，以及端口是否被其他进程占用
(`lsof -i :8080`)。低于 1024 的端口需要特权或容器 capability。

**修复。** 更换地址或停止冲突进程。Kubernetes 上确认容器端口与探针端口一致。

### 部署边界导致启动被拒

**症状。** `secure Hub startup requires durable storage`、
`requires both operator and node credentials`，或
`insecure_local is only allowed when the Hub binds a loopback address`。

**修复。** 这是有意的 fail-closed 启动。设置 `ARKFLOW_HUB_STORAGE`、
`ARKFLOW_OPERATOR_TOKEN`、`ARKFLOW_NODE_TOKEN`，或在回环地址上显式启用
`insecure_local` 用于开发。参见
[控制面部署](/zh-Hans/docs/operate/control-plane/deploy)。

## WAL 故障

### 本地 WAL 无法打开或重放

**症状。** 流启动失败并出现 `WAL store task failed`、`WAL meta read failed`、
`opening a corrupted WAL must surface an error` 或重放失败。引擎是 fail-fast
的：不会带着可能丢失的数据继续。

**诊断。**

1. 确认 `durability.path` 目录存在、进程用户可写、文件系统有空闲空间
   (`df -h`)。
2. 检查是否有写了一半或旧格式的 redb 文件。不支持的格式会在打开时被拒绝，
   而不是迁移。
3. 如果在磁盘写满后发生，先释放空间再重试；文件损坏时，从备份恢复，或在
   接受未确认区间的数据丢失边界后重置 WAL。

**修复。** 恢复权限/空间；只有在确认 source 能重投受影响区间后才删除损坏
WAL。流运行期间绝不要删除其 WAL。

**相关。**[WAL 持久化与性能](/zh-Hans/docs/build/wal)、
[投递与持久化](/zh-Hans/docs/build/delivery-semantics)。

### S3 WAL 上传或封装失败

**症状。** `S3 WAL seal failed (retry on the next flush tick)`、
`S3 WAL segment delete failed`、`AccessDenied`、`RequestTimeout`，或 manifest
落后于游标。

**诊断。**

1. 验证凭据与桶策略：`PutObject`、`GetObject`、`DeleteObject`、`ListBucket`,
   以及条件 `PutObject`(`If-Match` / `If-None-Match`)。不支持条件 PUT 的后端
   只在单写者下安全。
2. 检查 endpoint、region、path-style 设置与时钟偏差(S3 会拒绝签名时间漂移的
   请求）。
3. 确认 manifest 存在且可读：
   `aws s3 cp s3://<bucket>/<prefix>/manifest.json -`。

**修复。** 修正策略或 endpoint。瞬时封装错误会在下一个 flush tick 重试；失败的
段删除留在 `pending_deletes` 队列中重试。不要手工删除段——保留策略会回收它们。

**相关。**[WAL 对象存储后端](/zh-Hans/docs/build/wal)、
[恢复 runbook](/zh-Hans/docs/operate/recovery)。

## Checkpoint 与恢复故障

### Checkpoint 任务集不匹配

**症状。** `checkpoint '<id>' task set does not match the planned assignment
(missing: …, extra: …)`，或并行度变更后 Job 无法启动。

**诊断。** 编译后的计划与 checkpoint 记录的任务不再一致——通常是 `parallelism`
变了、增加/删除了有状态算子，或放置目标集不同。

**修复。** 恢复原并行度；若只是并行度变更且所有有状态算子仍在，可设置
`rescale: true`。删除有状态算子不可 rescale；请从新的 checkpoint/savepoint
重新开始。

**相关。**[恢复时的重新缩放](/zh-Hans/docs/build/distributed-jobs)。

### 不完整或缺失的 checkpoint

**症状。** checkpoint 一直 `incomplete`、无法封装，或恢复回到了更旧的切面。
某个节点在 barrier 期间离线。

**诊断。** 只有**每个**计划任务都在切面内，Hub 才封装 manifest。检查节点健康、
操作状态，以及是否有任务被满通道或慢 sink 阻塞。

**修复。** 恢复节点或让 Job 重新放置故障槽位；不要强行使用部分 manifest。
如果 Job 因背压卡住，先解决 sink。

**相关。**[已确认切面](/zh-Hans/docs/build/distributed-jobs)、
[背压与缓冲](/zh-Hans/docs/build/backpressure)。

:::warning 不要用删除状态来「修复」恢复

删除 checkpoint 或状态目录会绕开确认契约，可能重复或跳过数据。只有在明确
决定受影响区间后，才通过新的 checkpoint/savepoint 重置状态。

:::

## 背压与延迟

**症状。** CPU 低但 source lag 增长；吞吐平台化；窗口 flush 先突发后暂停；
`max_buffered_keys` 或连接容量驱逐告警。

**诊断。**

1. 比较 sink 延迟/错误与 source lag，定位瓶颈。
2. 检查 `thread_num`，以及单个 processor 线程是否饱和。
3. 查找过大的 tumbling/session 窗口，或永不关闭的会话间隔。
4. 对连接，持续的容量驱逐告警说明 `max_per_key`（或窗口/TTL）对 key 倾斜
   太小。

**修复。** 提高 processor 并行度、减小窗口、增加 sink 容量，或提高连接上界。
在可重放 source 上，背压是安全的——它暂停拉取而不是丢数据。

:::note
当水位线停滞或处理时间触发器尚未到期、缓冲窗口已满且受未完成确认保护时，窗口
算子拒绝新键批次并显示 `Window capacity exhausted`，而不是驱逐未确认状态或无界
增长。若该批次携带足以关闭旧窗口的水位线，或触发已到期的非旧版处理时间窗口，
则仍可正常处理；否则批次失败，不会被死信路由或确认，可重放源能在重启后重试。
根据实际情况，在 Job 规范的 `kind: window` 算子中调大 `config.max_buffered_keys`，
推进水位线，或缩短处理时间触发间隔 `config.trigger_interval_ms`。
:::

**相关。**[背压与缓冲](/zh-Hans/docs/build/backpressure)、
[背压与有序投递](/zh-Hans/docs/build/backpressure)。

## 连接器认证与 TLS

### Kafka SASL 或 TLS 失败

**症状。** `sasl_ssl` 握手错误、`authentication failed`、
`broker transport failure` 或元数据超时。

**诊断。**

1. 确认进程能访问 `brokers`(`nc -vz host 9092`)。
2. 检查 `security_protocol`、SASL 机制、用户名/密码（或 secret 引用）以及
   CA/truststore 路径。
3. 验证 broker 证书 SAN 与广告主机名一致。
4. 通过更新 secret 引用来轮换凭据；不要提交明文密钥。

**修复。** 修正协议/机制或证书路径。常见错误是把 `sasl_plaintext` 与仅 TLS
监听器混用（或相反）。

**相关。**[Kafka 输入](/zh-Hans/docs/components/inputs/kafka)、
[Secret 引用](/zh-Hans/docs/reference/configuration)。

### MQTT TLS 失败

**症状。** `tls` 握手错误、`certificate verify failed`，或 CONNACK 之前连接重置。

**诊断。** 检查 broker 端口（TLS 通常 8883）、CA 路径、客户端证书与私钥配对，
以及 broker 是否要求特定 TLS 版本。只有证书没有私钥（或相反）会被忽略并告警
——请成对提供。

**修复。** 同时提供证书与私钥，把 CA 指向 broker 的签发者，并确认 broker
证书主机名。

**相关。**[MQTT 输入](/zh-Hans/docs/components/inputs/mqtt)。

### SQL `ssl_mode` 失败

**症状。** `unknown ssl mode`、`mysql ssl_mode '…' must parse`，或服务器因
TLS 要求拒绝连接。

**诊断。** SQL 输出的 MySQL 和 PostgreSQL 配置在结构化字段 `output.output_type.ssl.ssl_mode` 中接受 `disable`、`prefer`、`require`、`verify_ca`、`verify_full`。不要把 SQL 输入或数据库驱动连接 URI 的拼写（例如 MySQL 输入的 `verify_identity`）复制到该字段。

**修复。** 生产环境中若需校验证书和主机名，请用 `verify_full`（MySQL 输出将它映射为驱动的 VerifyIdentity）。指定 `root_cert` 时，确认引擎进程能读取该路径；双向 TLS 还需配置可读的 `client_cert` 与 `client_key`。`prefer` 允许回退到明文，不适合作为强制 TLS 的设置。配置校验通过后再用目标数据库验证连接。

**相关。**[SQL 输出](/zh-Hans/docs/components/outputs/sql)、
[SQL 输入](/zh-Hans/docs/components/inputs/sql)。

## 控制面连接

### Hub 不可达或处于 standby

**症状。** `503 hub_standby` 带 `leader_url` 提示、`connection refused`、
TLS 错误，或 Agent 在多个 Hub 地址间循环。

**诊断。**

1. 对每个 Hub 请求 `GET /health`、`/readiness`、`/liveness`。standby 会响应
   健康探针，但对 operator/agent 路由返回 `503 hub_standby`。
2. 检查 Agent 的 `hub_urls`；单元素列表等价于旧的单地址配置。
3. 验证 TLS:Hub 证书、Agent CA(`ARKFLOW_AGENT_TLS_CA`)，以及启用严格绑定
   时的节点 SAN(`URI:urn:arkflow:node:<id>`)。
4. 查看 Hub 日志中的租约续期失败，以及 `/api/v1/system` 的
   `ha.role`/`ha.epoch`。

**修复。** 让 Agent 指向 leader（或依赖 `leader_url` 提示），修正 CA/SAN,
让重连循环重新注册。`stale_leader` 表示写入与接管竞争——请对选出的 leader
重试。

**相关。**[Hub 高可用](/zh-Hans/docs/operate/control-plane/deploy)、
[HA 与故障切换 runbook](/zh-Hans/docs/operate/control-plane/ha-and-failover)。

### 控制 API 返回 401/403

**症状。** `401 unauthorized`、`403 forbidden`，或控制台弹出令牌输入框。

**诊断。** 确认 `Authorization: Bearer <token>` 头、令牌角色与 scope。托管凭据
形如 `ark_<credential_id>_<secret>`；被吊销/过期/未知的托管令牌是硬 `401`,
绝不会再按 JWT 重试。`403` 表示角色缺少该操作（例如 `/audit` 需要
`ReadAudit`)。

**修复。** 签发新凭据、授予角色/scope，或使用静态 break-glass operator 令牌
恢复。审计该变更。

**相关。**[用户与凭据](/zh-Hans/docs/operate/control-plane/users-and-credentials)、
[密钥与审批](/zh-Hans/docs/operate/control-plane/secrets-and-approvals)。

## Python SDK

### 导入失败

**症状。** `ModuleNotFoundError: No module named 'arkflow'`、wheel 标签不匹配，
或导入错误指明缺少共享库。

**诊断。**

1. 确认解释器与平台匹配 wheel:
   `python -c "import sys; print(sys.platform, sys.version)"` 与
   `pip debug --verbose`。
2. 按[安装与 wheel](/zh-Hans/docs/sdk/python/install-and-wheels)构建或安装匹配的 wheel，并固定构建产物；SDK 是实验性的，版本
   之间可能破坏兼容。
3. 在 venv 中确认 `pip` 与 `python` 指向同一环境。

**修复。** 安装兼容 wheel，或在 `crates/arkflow-py` 中用 `maturin develop`
从源码构建。未编译某连接器特性的 wheel 无法运行使用该连接器的 YAML，除非
注入可调用对象。

**相关。**[Python SDK 安装](/zh-Hans/docs/sdk/python/install-and-wheels)。

### 运行时错误或 panic

**症状。** `ExecutionError` 带 Rust panic 消息或 Python traceback，或流水线在
`run()` 上挂起。

**诊断。** `ExecutionError` 会包含捕获的 panic 或 UDF traceback——解释器不会
死。检查可调用对象的返回类型：`map_batches` 必须返回批次、`None`（丢弃）、
dicts 或 Arrow PyCapsule。挂起通常意味着 `run()` 在等待一个永不到达 EOS 的
source；用 `collect(duration=…)` 或 `start_background()` 设界。

**修复。** 修正 UDF，或改用有界执行原语。只有 `run()` 提供端到端投递语义；
`take`/`collect`/`iter_batches` 是采样，不会回退 offset。

**相关。**[Python SDK 错误](/zh-Hans/docs/sdk/python/errors)、
[执行生命周期](/zh-Hans/docs/sdk/python/execution-lifecycle)。

## 仍未解决？

- [FAQ](/zh-Hans/docs/operate/faq)
- [恢复 runbook](/zh-Hans/docs/operate/recovery)
- [可观测性](/zh-Hans/docs/operate/observability)
- [错误码参考](/zh-Hans/docs/reference/error-codes)
- 搜索文档站；若症状未覆盖，请带日志特征与 `arkflow --version` 提 issue。
