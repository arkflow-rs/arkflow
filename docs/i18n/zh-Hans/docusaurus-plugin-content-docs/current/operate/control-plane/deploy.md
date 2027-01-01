---
sidebar_position: 2
---

# 控制平面部署

Kubernetes 安装推荐使用 [Helm Chart](../helm.md) 的 `control-plane` 模式——它渲染 Hub、Console 与可选的 chart 内 agent，并生成共享节点凭据。无集群时，再以 `cargo run -p arkflow-server --bin arkflow-server` 运行 Hub，并用 `health_check.hub_urls`、`node_id` 与
`node_token` 启动每个计算节点。然后用 `cd console && npm ci && npm run build` 构建控制台，
并通过受保护的反向代理提供 `console/dist`。开发用 Vite 服务器把 `/api` 与 `/metrics` 代理到
`127.0.0.1:8080`；生产环境应保持同源路径，仅在 API 前缀不同时才设置 `VITE_API_BASE`。
`VITE_API_TOKEN` 只是控制台的构建期默认值：API 返回 `401` 且未配置 OIDC 登录流时，
控制台会索要 Bearer 凭证并保存在 `sessionStorage`（绝不使用 `localStorage`），因此
生产构建不必把 token 打进 bundle。仅当 ArkFlow 监听器配置了运维凭据时，才在受控的
构建环境中设置 `VITE_API_TOKEN`。
兼容凭据可以是原始令牌（admin），也可以是 `principal|role|secret`，例如
`readonly|viewer|viewer-secret`;viewer 凭据可以读取资源与审计历史，但不能变更 Stream、节点或灰度发布。包含 `|` 但解析失败的值（未知角色、空字段、字段数错误）会在启动期以脱敏报错拒绝，而不会静默降级为 admin 凭据。

### 启动配置文件

除环境变量外，`arkflow-server` 接受 `--config <FILE>`——一个 YAML、JSON 或 TOML 文件，承载完整启动配置，包括环境变量无法设置的项（`api_prefix`、health 路径、`cors_origins`、`session_ttl_ms`、日志、追踪）。优先级规则：**显式设置的环境变量覆盖文件值**，其余回落到文件值再回落到内置默认，既有纯 env 部署（包括无需改动的 Helm chart）行为完全不变。secret 引用（`${env:VAR}`、`${file:PATH}`、`${secret:NAME}`）在文件加载时解析；未知顶层键会启动失败并指名键。完整字段参考、示例文件与退出码契约见 [CLI 参考](../../reference/cli.md#arkflow-server)。

env-only 与文件配置可以自由混用：把部署特定的小值（token）经 secret 引用留在环境变量里，把部署拓扑（地址、TLS 路径、存储、追踪端点）放进挂载文件。

### 存储后端

Hub 默认把控制面状态（节点、作业、intents、操作、审计历史）持久化在 SQLite。`ARKFLOW_HUB_STORAGE` 按 scheme 选择后端：

- 文件系统路径（或不设置）打开 SQLite 存储——WAL 日志、`synchronous=NORMAL`、`busy_timeout=5s`——无需额外配置。
- 以 `postgres://` 或 `postgresql://` 开头的 URL 打开 PostgreSQL 后端：sqlx 连接池（8 连接、5s 获取超时），启动时探测连通性并应用幂等 `cp_*` DDL，空库首次启动即收敛出全部表结构。数据库不可达时 Hub 启动直接失败，而不是等到第一条命令才暴露。

两个后端在同一 FIFO actor 之后实现同一存储契约，reconciliation、rollout 与 outbox 的顺序语义与后端无关。PostgreSQL 也是下文 Hub HA 租约选主的前提。

要把既有 SQLite 部署迁移到 PostgreSQL：先停止 Hub（迁移要求源库静止），然后运行：

```bash
arkflow-server migrate --from sqlite:/var/lib/arkflow/hub.sqlite \
                       --to postgres://user:pass@db/hub
```

该工具按外键序以 1000 行事务逐表拷贝 `cp_*` 表，把 identity 序列重置到已迁移最大 id 之上，任何行数不一致都会非零退出。迁移成功后再把 `ARKFLOW_HUB_STORAGE` 指向 PostgreSQL URL 并重启 Hub。全新的 PostgreSQL 部署不需要该工具——启动 DDL 会创建 schema。

### 备份与恢复

`arkflow-server backup` 把控制面存储生成一份一致性快照（单个 SQLite 数据库文件）;`arkflow-server restore` 把快照导入空库。两者都是离线 CLI 子命令——从不与运行中的 Hub 通信。

```bash
arkflow-server backup --from /var/lib/arkflow/hub.sqlite --to /backups/hub-2026-10-31.sqlite
arkflow-server backup --from postgres://user:pass@db/hub --to /backups/hub-2026-10-31.sqlite
arkflow-server restore --from /backups/hub-2026-10-31.sqlite --to /var/lib/arkflow/hub.sqlite
arkflow-server restore --from /backups/hub-2026-10-31.sqlite --to postgres://user:pass@db/hub-restored
```

存储参数沿用 `ARKFLOW_HUB_STORAGE` 的 scheme 分派（`postgres://` URL 或 SQLite 路径），因此源与目标后端任意组合均可用：无论源后端是什么，快照恒为 SQLite 数据库文件。

一致性语义：

- **SQLite 源**：快照经 storage actor 串行化连接执行 `VACUUM INTO` 产生——捕获的行数与文件拷贝共享同一锁窗口。若 Hub 在另一个进程中持续写同一存储文件，备份期间落进来的写会使行数校验失败；此时在写入静止后重试或先停 Hub。失败的尝试不会留下半成品快照文件。
- **PostgreSQL 源**：所有表都在单个 `REPEATABLE READ` 事务内读取，快照反映跨表同一时间点。长读会持有 MVCC 快照；建议低峰备份。目标数据库必须已存在——该工具建表，不建库。
- 每张表的行数在命令报告成功前逐表校验；任何不一致都会以指明问题表的方式失败。

快照属性：

- 租约表（`cp_hub_lease`）永不进快照：恢复后的 Hub 经既有比较交换路径重建租约，陈旧的 fencing epoch 不会随恢复存活。
- 托管身份表 `cp_users` 与 `cp_credentials` 会随快照/迁移/恢复拷贝——用户、角色、scope、OIDC 绑定、吊销阈值与凭证哈希都能在灾难恢复后保留。浏览器会话（`cp_sessions`）则有意排除：会话 id 是活跃的 Bearer secret，灾难恢复后让旧登录复活是安全反模式。
- 快照携带源库当时的 schema 版本。比运行中二进制更新的快照在恢复时被拒绝；更旧的快照在拷贝前经正常的打开时迁移路径升级。

恢复要求：

- 目标必须为空。`restore` 先检查所有业务表，任一已含行都会拒绝——逐个列出非空表——并且不写任何数据。
- 先停止针对目标数据库的每一个 Hub 实例——空闲的 Hub 不持任何锁、不会被检出，这条规则仍由运维承担。恢复确实强制的部分：SQLite 侧以单个 immediate 事务执行，PostgreSQL 侧在其单个事务内对每张业务表加 `ACCESS EXCLUSIVE ... NOWAIT` 锁——此刻有活动事务的 Hub 会让恢复立刻以 busy 错误失败，恢复期间没有写入者能插进来，且任何失败都会整体回滚，重试总是从干净空库开始。
- identity 序列重置到已恢复最大 id 之上，恢复出的存储立即可接受新事件与 outbox 行；未处理的 reconciliation intents 在 Hub 于恢复库上启动后经既有恢复路径重放。
- SQLite 目标必须已经是控制面数据库（或全新路径）——该命令拒绝往无关的 SQLite 文件里建 `cp_*` 表。

调度：该工具只做单次一致性快照；定时备份、轮换与保留策略属于调度层（cron、Kubernetes CronJob）。

**快照密级**：快照包含存储里的一切，包括配置版本 payload 原文与托管身份表（用户元数据、审计历史，以及凭证**哈希**——绝不含明文 token）。secret 引用（`secret:`/`env:`/`file:`）保持未解析形态，但 operator 写入配置的**字面**凭据会明文进入快照。请按数据库同等的密级保管快照文件（文件系统权限、加密存储）。

### TLS

**控制面。**同时设置 `ARKFLOW_HUB_TLS_CERT` 与 `ARKFLOW_HUB_TLS_KEY`（PEM 文件路径）,Hub 即以 TLS 承载全部请求——路由、认证与 readiness 语义不变。只配置其一会拒绝启动。要启用 **mTLS**，可同时配置 `ARKFLOW_HUB_TLS_CA`（受信任 CA 证书链）与可选的 `ARKFLOW_HUB_TLS_CLIENT_AUTH`:

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ARKFLOW_HUB_TLS_CA` | 未设置 | 用于校验 Hub 监听器客户端证书的 PEM CA 证书包。 |
| `ARKFLOW_HUB_TLS_CLIENT_AUTH` | 配置了 CA 时为 `agent_required` | `agent_required` 仅在 `/api/v1/agent/*` 上强制校验客户端证书，保留 `/health`、`/readiness`、`/liveness` 与操作员/Console 路由在 TLS 上可达；`required` 对所有端点强制客户端证书；`none` 关闭客户端证书校验。未配置 `ARKFLOW_HUB_TLS_CA` 或服务端证书时设置非 `none` 模式会在启动期 fail-closed 失败。 |

Agent 侧可设置 `ARKFLOW_AGENT_TLS_CA`（或 `health_check.tls_ca`）信任 Hub CA，并成对设置 `ARKFLOW_AGENT_TLS_CERT` + `ARKFLOW_AGENT_TLS_KEY`（只设置其一会拒绝启动）在调用 `/api/v1/agent/*` 时出示客户端证书。若对等证书携带 `URI:urn:arkflow:node:<node_id>` SAN,Hub 会把 `/api/v1/agent/*` 请求严格绑定到 `<node_id>`（不匹配返回 `401`）；未携带 `urn:arkflow:node:` SAN 的证书仍可通过 CA 校验 + 节点凭据认证。

**数据面（跨节点 shuffle）。**同时设置 `ARKFLOW_DATA_PLANE_TLS_CERT`、`ARKFLOW_DATA_PLANE_TLS_KEY`、`ARKFLOW_DATA_PLANE_TLS_CA`（节点证书、私钥、舰队 CA）后，所有跨节点连接运行 mTLS：任何帧（包括 HMAC 会话握手）交换之前，双方都必须出示锚定舰队 CA 的证书。节点证书须含 SAN `DNS:arkflow-data-plane`，并可附加 `URI:urn:arkflow:node:<node_id>` 将传输层证书绑定到预期源/目标节点 ID（未带 `urn:arkflow:node:` SAN 时保持兼容）。部分配置会被忽略并告警。生成舰队 CA、Hub 与节点证书的 openssl 示例：

```bash
# 舰队 CA
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem \
  -subj "/CN=arkflow-fleet-ca" -days 3650
# Hub 服务端证书
openssl req -newkey rsa:2048 -nodes -keyout hub.key -out hub.csr \
  -subj "/CN=arkflow-hub"
openssl x509 -req -in hub.csr -CA ca.pem -CAkey ca.key -out hub.pem \
  -days 365 -extfile <(echo "subjectAltName=DNS:arkflow-hub,DNS:localhost,IP:127.0.0.1")
# 每节点(逐计算节点重复;如需严格 SAN 身份绑定请附加 URI:urn:arkflow:node:<node_id>)
openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr \
  -subj "/CN=arkflow-node"
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -out node.pem \
  -days 365 -extfile <(echo "subjectAltName=DNS:arkflow-data-plane,URI:urn:arkflow:node:node-a")
```

请在全部计算节点上启用 TLS 后再依赖 split 放置：滚动启用期间明文与 TLS 节点互连失败（连接 fail-closed）。证书轮换意味着重启进程（自动续期不在范围内）。

### 节点身份与逐节点凭据

在持久化 Hub（SQLite 或 PostgreSQL,schema v7 `cp_node_credentials`）上，每个计算节点使用**逐节点不透明凭据**（`arkn_<credential_id>_<secret>`）认证，存储层仅保存 `SHA-256(credential_id ‖ 0x00 ‖ secret)` 哈希并采用常量时间比较。每条逐节点凭据严格绑定到单个 `node_id`——拿 node-a 的凭据以 `node-b` 注册会被 `401` 拒绝，并在 `"node"` 分类下写入 `node_identity_mismatch` 审计事件。

支持两种准入路径：

1. **Bootstrap 准入（默认零接触接入）:**尚无活跃逐节点凭据的节点首次持共享 `node_token` 注册时，Hub 签发一条 `"bootstrap"` 凭据并通过 `RegisterResponse.node_credential` 仅返回一次。Agent 在内存中保留该凭据用于后续重连，若设置了 `ARKFLOW_NODE_CREDENTIAL_FILE`（或 `health_check.node_credential_file`）还会以 `0600` 原子写入磁盘跨重启保留。一旦某个 `node_id` 已持有活跃的逐节点凭据，继续持共享 `node_token` 注册该 `node_id` 会被拒绝（`401`，审计原因 `bootstrap_blocked_enrolled_node`）。
2. **预置与全生命周期管理（零 bootstrap 模式）:**拥有 `ManageNodes` 权限的操作员可通过 `POST /api/v1/nodes/{node_id}/credentials` 预签发逐节点凭据、通过 `POST /api/v1/node-credentials/{credential_id}/rotate` 轮换，并通过 `DELETE /api/v1/node-credentials/{credential_id}` 吊销（吊销与轮换会立即令对应活跃会话失效）。单节点最多 8 条活跃凭据。

Hub 控制面 bootstrap/应急开关：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ARKFLOW_HUB_NODE_BOOTSTRAP_DISABLED` | `false` | 设为 `true` 完全禁止共享 `node_token` bootstrap 准入；所有节点必须出示预签发的 `arkn_*` 凭据。 |
| `ARKFLOW_ALLOW_SHARED_NODE_TOKEN_BREAK_GLASS` | `false` | 应急恢复开关：允许已接入节点临时继续使用共享 `node_token` 重新注册（会落审计）。日常运维请保持 `false`。 |

### 数据面认证与秘密

跨节点 shuffle 帧在应用层独立于 TLS 认证（线协议 v2）：会话握手双向交换新鲜 nonce，并派生每连接、每方向的会话密钥；此后每一帧（数据、信号、回执）都携带截断 HMAC tag，覆盖其帧头、负载与连接级单调序号，并在任何负载解析之前验证。伪造、篡改或重放的帧一律以确定性协议错误 fail-closed。

**Hub 下发逐边秘密与 mTLS。**对 `split` 作业，Hub 按有向节点对 `(src_node, dst_node)` 与 `(job_id, generation)` 缓存 32 字节随机秘密，并在 `job_start.payload.edge_secrets` 中**只向每个节点下发与其相连的边秘密**（作业停止或代数递增时立即驱逐）。入站握手在消耗重放 nonce 前先以匹配的逐边秘密验签 MAC，避免同一作业内无关节点伪造边流量。启用了数据面 mTLS（`ARKFLOW_DATA_PLANE_TLS_*`）的 Agent 会自动进入 `hub_provisioned` 模式，无需再配置全舰队共享 `ARKFLOW_DATA_PLANE_SECRET`（既无 mTLS 也无 `ARKFLOW_DATA_PLANE_SECRET` 的节点保持仅 colocated 降级并打启动告警）。`ARKFLOW_DATA_PLANE_SECRET` 仍作为静态共享密钥的兼容回退保留（注意：仅依赖该共享密钥时所有参与节点持有相同密钥材料）；其值**按字面使用**，不解析 `${secret:...}` / `${env:...}` 引用。

**升级窗口。**v2 线格式与 v1 不互通：混合版本舰队的数据面握手 fail-closed。请先停止分布式 Job，同窗口升级 Hub 与全部 Agent 后再重启。

**可选调优**——全部变量可选；缺省即默认值：

| 变量 | 默认 | 说明 |
|------|------|------|
| `ARKFLOW_DATA_PLANE_MAX_CONNECTIONS` | `256` | 每节点入站连接上限；溢出计数并节流告警。 |
| `ARKFLOW_DATA_PLANE_RECONNECT_ATTEMPTS` | `5` | 每条失败边的透明重连次数；`0` = 立即 fail-closed。 |
| `ARKFLOW_DATA_PLANE_RECONNECT_GRACE_MS` | `10000` | 下游边丢失后等待重注册再报失败的窗口。 |
| `ARKFLOW_DATA_PLANE_REGISTRATION_GRACE_MS` | `10000` | 每条已认证入站连接的路由注册预算。 |
| `ARKFLOW_DATA_PLANE_MAX_FRAME_LEN_BYTES` | `268435456` | 单帧负载上限（256 MiB），发送与接收两侧同时强制。须落在 `1024..=268435456`——协议握手需要数百字节，更小的上限无法承载任何流量。 |

这些变量仅在配置了数据端口且存在显式秘密时被读取（该路径才会构造 manager）。畸形值（非整数，或超过 `u32` 帧上限天花板的整数如 `4294967296`）使 Agent 启动失败。可解析但未通过 manager 校验的值（帧上限低于 `1024` 或高于 `268435456` 如 `268435457`，连接数超过 Tokio 许可上限）使节点降级为 colocated-only 并告警。

### 限速

两个控制面都对版本化 API 按凭证限速（健康探针、`/metrics`、OIDC 登录流豁免）。桶是以哈希凭证为键的令牌桶：每个 operator 凭证或浏览器会话一桶，每个 agent 节点一桶。桶表容量有界——呈现超过上限的不同凭证数的流量共享一个慢速 catch-all 桶，伪造凭证洪泛无法撑大内存。超限请求收到带 `Retry-After` 头的 `429`，并计入 `arkflow_control_plane_rate_limit_rejections_total` 指标。

Hub 环境变量：

| 变量 | 默认 | 说明 |
|------|------|------|
| `ARKFLOW_RATE_LIMIT_ENABLED` | `true` | 总开关；`false` 精确恢复不限速处理。 |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_RPS` | `100` | 每个 operator 凭证/浏览器会话的每秒令牌补充速率。 |
| `ARKFLOW_RATE_LIMIT_PRINCIPAL_BURST` | `200` | principal 桶的突发容量。 |
| `ARKFLOW_RATE_LIMIT_NODE_RPS` | `500` | 每个 agent 节点的每秒令牌补充速率；须覆盖 register/heartbeat/report/commands/observations 的节奏。 |
| `ARKFLOW_RATE_LIMIT_NODE_BURST` | `1000` | node 桶的突发容量。 |

standalone（本地）节点在 `health_check.rate_limit` 下配置同一组参数（control_api 节已 flatten 并入 `health_check`）:

```yaml validate=full
health_check:
  rate_limit:
      enabled: true
      principal_rps: 100
      principal_burst: 200
      node_rps: 500
      node_burst: 1000
```

默认值比合法流量（含默认 1s agent 轮询节奏）高出两个数量级；配置出非正数或非有限值时回退默认值并记录启动告警。

### Hub 高可用（租约选主）

多个 Hub 进程可以共享同一个 PostgreSQL 数据库；单例租约行（`cp_hub_lease`）通过带单调围栏 epoch 的 CAS 选出唯一 leader。在指向同一数据库的每个 Hub 实例上用环境变量开启：

| 变量 | 必填 | 说明 |
|----------|----------|-------------|
| `ARKFLOW_HUB_HA_ENABLED` | 是 | 设为 `true` 加入选主。默认关闭；关闭的 Hub 就是普通单实例。 |
| `ARKFLOW_HUB_STORAGE` | 是 | 多实例 HA 必须是 PostgreSQL URL（SQLite 仅用于开发与测试，会记录警告）。 |
| `ARKFLOW_HUB_HA_LEASE_TTL_MS` | 否 | 租约时长，默认 `15000`。续约周期为 TTL/3；故障接管窗口以 TTL 加一个探测周期为界。最小 1000。 |
| `ARKFLOW_HUB_HA_ADVERTISE_URL` | 否 | leader 向 Agent 广播的 API 基址（例如 `http://hub-a:8080`）。随租约行持久化，standby 的 503 会以 `leader_url` 提示回显，Agent 可直达当选 leader。必须是带主机的绝对 `http(s)://` URL。请在每个可能当选的实例上设置。 |
| `ARKFLOW_HUB_HA_HOLDER_ID` | 否 | 显式持有者标识；缺省为 `host:pid:boot-ms`。必须每个 Hub 进程唯一：两个 Hub 共用同一 holder id 会互相续约、同时充当 leader——除非命名方案能保证唯一，否则保持未设置。 |

行为：

- **leader** 每 TTL/3 续约一次，并运行全部周期任务（节点扫描、reconciliation、保留清理）。优雅关停时立即释放租约，standby 无需等 TTL 过期即可接管。
- **standby** 只服务 `/health`、`/readiness`、`/liveness` 与 metrics 导出；其余 operator 与 agent 路由一律返回 `503 hub_standby`（leader 配置了广播地址时，响应携带 `leader_url` 提示）,readiness 报告未就绪并携带角色。为 operator 与 Console 流量前置负载均衡或 VIP 仍有意义；Agent 不需要——见下方「Agent 多 Hub 故障转移」。
- 接管时，晋升的 standby 在开始服务前**先从持久库重载控制面视图（作业、版本、checkpoint、操作、rollout）**并清空节点注册表；Agent 通过既有重连循环重新注册。leader 丢失租约（续约失败或存储不可达）时立即让位并停止派发。

运维假设：时钟需 NTP 对齐（TTL 应远大于偏移），故障接管窗口以租约 TTL 加一个探测周期为界（默认约 15s + 5s）。每次接管都可通过围栏 epoch 观测（`/api/v1/system` 报告 `ha.role` 与 `ha.epoch`;readiness 携带相同字段；转换以 `hub.leadership` 事件进入事件流）。

**存储级写围栏。** 每条控制面写都被包进一个围栏信封：携带持有者的租约 epoch，并在写入实际执行时对照租约行复查。接管推进 epoch 后，旧 leader 仍在途的写不会落库，而是以显式的 `stale leader` 错误被拒绝；operator/agent HTTP 路由把该拒绝呈现为 `503`、problem code 为 `stale_leader`——应向当选 leader 重试。HA 关闭（未设置 `ARKFLOW_HUB_HA_ENABLED`）时写入不加围栏，与单实例模式完全一致。

### Agent 多 Hub 故障转移 {#agent-multi-hub-failover}

Agent 自行发现并跟随当选 leader，无需负载均衡器。在 `hub_urls` 中配置全部候选 Hub 地址（列表；`health_check.hub_url` 在本版本已改名并列表化——仍声明旧键的配置会在校验时报错并附迁移指引）:

```yaml validate=full
health_check:
  hub_urls: ["http://hub-a:8080", "http://hub-b:8080"]
  node_id: node-a
  node_token: replace-with-node-token
```

故障转移语义：

- 候选按序尝试；最近一次接受注册的地址被固定（pin）为后续重连的首选。
- `503 hub_standby` 意味着「可达但非 leader」:Agent 立即轮换到下一候选，不消耗指数退避。只有全部候选完整失败一圈后才应用（带抖动的）指数退避。
- 每个 Hub 设置 `ARKFLOW_HUB_HA_ADVERTISE_URL` 后，standby 的 503 携带 `leader_url` 提示，Agent 一次探测直达当选 leader，而非整圈扫描。提示目标可信（来自已配置的 Hub）；若不可达，Agent 回落到配置列表。
- 切换不打扰数据面：本地 Stream/Job 与 shuffle 监听继续运行，Agent 以稳定 `boot_id` 重新注册，补投递暂存的作业观测并重放缓存的命令结果。
- 可观测性：每份报告携带所连 Hub（`connected_hub`）与累计 `hub_failovers` 指标；每次切换记录原因（`standby_advance` / 传输失败 / `leader_hint`）与 from→to 地址。

单条目的 `hub_urls` 与原先单地址配置行为完全一致——包括有界、带抖动的重连退避。

### OIDC JWT 联邦 {#oidc-jwt-federation}

除了（或配合）静态运维凭据，Hub 还接受由组织 OIDC 身份提供方签发的 bearer JWT。通过环境变量配置：

| 变量 | 必填 | 说明 |
|----------|----------|-------------|
| `ARKFLOW_OIDC_ISSUER` | 是 | 令牌签发方，必须与令牌的 `iss` claim 一致。 |
| `ARKFLOW_OIDC_AUDIENCE` | 是 | Hub 期望的 `aud` claim。 |
| `ARKFLOW_OIDC_JWKS_URL` | 否 | JWKS 端点；缺省为 `{issuer}/.well-known/jwks.json`。 |
| `ARKFLOW_OIDC_JWKS_REFRESH_MS` | 否 | JWKS 周期性整表刷新间隔（毫秒，默认 3600000，最小 1000）。刷新会吊销 IdP 已轮换移除的签名密钥；刷新失败时保留旧密钥集并记录告警。 |
| `ARKFLOW_OIDC_ROLE_CLAIM` | 否 | 携带角色的 claim；缺省为 `roles`。 |
| `ARKFLOW_OIDC_SCOPES_CLAIM` | 否 | 携带资源 scope 的 claim；缺省为 `scopes`。 |
| `ARKFLOW_OIDC_MANAGED_USERS_ONLY` | 否 | 设为 `true` 时要求每个联邦 subject 都绑定到 Hub 用户（`oidc_subject`）；未绑定的 subject 不再走 claim 映射，而是收到 `401`。默认 `false`。见 [用户与凭证](./users-and-credentials.md#oidc-binding-and-revocation)。 |
| `ARKFLOW_OIDC_CLIENT_ID` | 登录流 | 浏览器授权码流的 OAuth2 client id。 |
| `ARKFLOW_OIDC_CLIENT_SECRET` | 登录流 | OAuth2 client secret。 |
| `ARKFLOW_OIDC_REDIRECT_URI` | 登录流 | 已注册的重定向 URI，例如 `https://hub.example.com/api/v1/auth/oidc/callback`。 |

三个 client 变量齐备时，Hub 会在启动时通过 discovery 获取 IdP 的
授权/令牌端点，并提供浏览器登录流：

- `GET /api/v1/auth/oidc/login` —— 302 跳转到身份提供方，携带绑定
  HttpOnly cookie 的随机 `state`、PKCE S256 `code_challenge` 与 `nonce`。
  IdP 需支持 PKCE（RFC 7636,`S256`）并在 id_token 中回传 `nonce` claim。
- `GET /api/v1/auth/oidc/callback?code&state` —— 用 code（附带 PKCE
  verifier)换取 id_token，校验 `nonce` claim 后沿用与 bearer JWT 相同的
  验证管线，创建 8 小时服务端会话，并写入 HttpOnly 的 `arkflow_session`
  cookie(redirect URI 为 https 时附加 `Secure`)。
- `GET /api/v1/auth/oidc/logout` —— 删除服务端会话并清除 cookie。

浏览器会话与其他凭据走同一套 RBAC 模型：角色来自角色 claim，除非该 subject 已绑定到
托管用户——此时以目录的角色与 scope 为准（见
[用户与凭证](./users-and-credentials.md))。Console
会自动集成：它探测 `GET /api/v1/auth/oidc/status`（公开端点，报告
`login_enabled`、`authenticated` 与 principal)，遇到 401 时跳转到登录
流，并为已认证会话显示登出控件。`VITE_API_TOKEN` 部署保持不变——配置了
静态令牌时控制台不会重定向——控制台也可以在运行期输入 Bearer 凭证，而无需构建期注入。
Hub 具备持久化存储时会话落盘（`cp_sessions`,schema v6）：跨 Hub 重启存活，
登出即删除，用户被禁用、删除或调用 `POST /api/v1/users/{id}/revoke-tokens`
时立即失效。易失 Hub 保持旧的纯内存行为，重启即登出所有人。备份与恢复有意
排除 `cp_sessions`，因此灾难恢复绝不会让旧登录复活。未配置 client 变量时 Hub
保持仅 bearer 模式，登录路由不存在。

claims 映射到既有 RBAC 模型：`sub` 作为主 id；角色 claim 接受数组或单个字符串（`admin`、`operator`、`viewer`，取最高匹配角色）;scope claim（数组或逗号分隔）沿用与静态凭据相同的 `type=id` 文法，例如 `["node=node-a", "stream"]`。仅接受非对称算法（ES256/RS256）；签名、有效期、签发方与受众全部校验，JWKS 带缓存并在出现未知 key id 时按需刷新。绑定到托管用户（`oidc_subject`）的 subject 改由目录治理：角色与 scope 取自用户记录，已禁用用户被 `401` 拒绝，`iat` 早于用户 `tokens_valid_after_ms`（60 秒时钟偏斜容差）的 token 被拒绝，绑定用户缺少 `iat` 的 token 直接拒绝。设置 `ARKFLOW_OIDC_MANAGED_USERS_ONLY=true` 可要求每个联邦 subject 都必须绑定。建议在身份提供方侧签发短时令牌，并用托管目录的 `revoke-tokens` 对已签发 JWT 与会话做集中吊销。配置了静态凭据时它仍然生效，因此自动化用的应急令牌可以保留，人工访问则迁移到身份提供方。

自带的 `console/Dockerfile` 构建静态资源并通过 Nginx 提供服务。其 `/api/` 与 `/metrics`
位置代理到 `arkflow-hub:8080` 服务；请将其部署在带有 TLS 和认证层的私有网络上。
不要把 API 或携带令牌的控制台直接暴露在公共互联网上。ArkFlow 的默认绑定地址仅限本地。

向镜像构建传入令牌时，请显式使用构建参数——`docker build --build-arg
VITE_API_TOKEN=... .`——而不要依赖本地 `.env` 文件:`.dockerignore` 排除了
`.env*`（`.env.example` 除外），凭据文件因此无法进入构建上下文或镜像层。
由于 Vite 会把 `VITE_API_TOKEN` 内联进公开的 JavaScript bundle，任何能加载
控制台的人都能提取它；请仅在受信网络使用，生产环境优先采用 OIDC 认证
（不设置该令牌）。

### 在控制台核对连接

使用 Bearer 凭证的 Hub 会在当前标签页提示登录。不要把凭证放在 URL 或截图里。

<ControlPlaneScreenshot step="operator-sign-in" alt="运行期凭证输入框为空，下方是使用凭证按钮" />

打开「设置」核对连接的后端。这只能说明控制台连到了服务，不能说明 Agent 已注册。

<ControlPlaneScreenshot step="connection" alt="设置页显示 API 版本、后端版本和刷新间隔" />

## 从以健康检查为中心的控制台迁移

旧 UI 把后端当作健康与聚合流监控使用。面向资源的控制台使用 `/api/v1/system`、`/nodes`、`/streams`、
`/operations`、`/events`、`/components` 以及节点级 `/nodes/{node_id}/configuration`（机群级 `/api/v1/configuration`
端点只存在于独立节点平面，Hub 上没有）。生命周期请求是异步的，必须按操作 ID 轮询。
现有的 `/health`、`/readiness`、`/liveness`、`/metrics`、`/status` 与 `/config*`
路由作为兼容别名保留，但新的集成应使用资源端点。配置版本、操作、审计记录与有界事件历史在 Hub
模式下是持久的。灰度发布位于 `/api/v1/rollouts`；使用 action 端点来暂停、恢复、取消或创建回滚。
经过认证的 `/api/v1/events/stream` SSE 端点支持过滤与 `Last-Event-ID`；客户端在收到 `resync`
事件后必须重新加载 REST 快照。

对于反向代理，请不加缓冲地透传 `Authorization`、`X-Correlation-ID` 与 SSE 的 `text/event-stream`
响应。不要把凭据放在查询参数中。

## 升级混合机群

**跨 0.6/0.7 升级不是分布式作业的滚动升级。** 旧 Agent 仍可轮询，不代表 v1/v2 数据面互通。先停分布式作业、摘除旧 Hub 写入，并按[0.7.0 发布说明](/zh-Hans/docs/releases/0.7.0)保留可用旧版恢复的备份；Hub 与全部 Agent 升级就绪后再恢复作业。

**多个 Hub 副本共享数据库时。** 让新版 Hub 接管发布读写前，先将旧版副本从流量中摘除，
并确认它们不再写入共享数据库。升级会保留已有发布记录，并将这些记录的修订号初始化为 0。
旧版 Hub 写入时不会递增修订号，因此不能在新旧 Hub 同时写入时保证发布状态的顺序。
若回滚 Hub，等流量切回旧版后，请重新加载已打开的控制台页面；只点工具栏里的「刷新」不会清空缓存的修订号。

Agent 只在 `Authorization: Bearer` 头中出示会话凭据。Hub 仍接受旧版查询参数，以便旧版本的
Agent 在 Hub 升级后继续轮询；但升级后的 Agent 要求 Hub 是相同或更高版本：滚动升级时，先升级
Hub，再升级任何 Agent。Agent 重连使用随机化退避，因此 Hub 重启不会引发同步的重注册风暴。
Hub 会话 TTL（`health_check.agent_session_ttl_ms`，默认一小时）限制了泄露的会话凭据可认证的时长；
TTL 到期后 Agent 会透明地重新注册，因此请把它保持在最长预期命令（例如一次耗时的检查点）之上并留有余量，
以避免结果重复提交。

旧 Agent 可以注册和轮询，但不一定能参与**配置发布**。Agent 必须在注册时提供非空的进程
`boot_id`，并在上报时递增 `report_seq`。如果目标是已知不兼容的 Agent，Hub 会拒绝创建发布；
如果目标稍后接入且不兼容，Hub 会暂停发布，不会向其下发这次配置。重启已注册的 Agent 前，先确认重启后仍能读取该节点的凭据，例如检查 `ARKFLOW_NODE_CREDENTIAL_FILE` 指定的文件。
如果未保存凭据，请按[节点身份与逐节点凭据](#节点身份与逐节点凭据)重新签发；共享引导令牌不能代替逐节点凭据。等升级后的 Agent 重新注册并上报后，再恢复原来的发布。
