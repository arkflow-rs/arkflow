---
description: 检查 Helm Chart 访问权限，预览 Kubernetes 清单并了解 ArkFlow Chart 配置。
---

# Helm Chart

官方 Chart 使用发布到 ghcr.io 的镜像渲染 ArkFlow 的 Kubernetes 资源。底层资源见
[Kubernetes](./kubernetes.md) 指南。Chart 默认使用单副本和 `Recreate` 更新策略。

## 检查 Chart 访问权限

如需使用已发布的 OCI Chart，先检查仓库是否提供计划使用的 **Chart 版本**。
以下命令检查 0.1.0；Chart 版本与引擎镜像标签是两回事。

```bash
helm show chart oci://ghcr.io/arkflow-rs/charts/arkflow --version 0.1.0
```

能读取 Chart 不代表能启动。安装前，请结合自己的配置，确认选定的 Chart
与镜像能够一起启动，并通过存活和就绪探针。

### 无需访问 OCI 仓库，预览 v0.6.0 清单

如果无法读取 OCI Chart，仍可从 v0.6.0 源码标签渲染清单。该标签中的 Chart
默认引用较旧的引擎镜像，因此要显式指定 `image.tag` 来预览 v0.6.0。

```bash
git clone --depth 1 --branch v0.6.0 --filter=blob:none --sparse https://github.com/arkflow-rs/arkflow.git arkflow-v0.6.0
git -C arkflow-v0.6.0 sparse-checkout set deploy/charts/arkflow
chart=./arkflow-v0.6.0/deploy/charts/arkflow
helm template my-arkflow "$chart" --set-string image.tag=v0.6.0
```

此步骤**只渲染清单，不是替代安装方式**。渲染不会连接集群，也不会启动镜像。
不要照着渲染结果直接安装这组 Chart 和镜像：Chart 覆盖了镜像的启动参数，
却未指定可执行文件。镜像需要以 `/app/arkflow` 为启动命令。该标签的 Chart
还会将健康检查监听地址设为 `0.0.0.0:8080` 而不提供令牌；v0.6.0 引擎默认
要求此地址配置凭据。[密钥](#密钥)一节给出注入令牌的示例，但它不会修复
缺少启动命令的问题，也不能证明安装后服务可用。

以下各节（包括模式、控制面和 TLS 指引）描述的是当前源码中的 Chart，而非上述
v0.6.0 标签预览；使用前请按实际选用的 Chart 和引擎版本核对这些配置。

## 模式

| `mode` | 渲染内容 | 适用场景 |
|---|---|---|
| `standalone`（默认） | 单副本 Deployment(`Recreate`)、ClusterIP Service(HTTP) | 自包含流水线 |
| `agent` | 相同工作负载 + 数据面端口、headless Service | 接入控制面 Hub |
| `control-plane` | Hub + Console + 共享凭据（+ 可选的 chart 内 agent） | 一个 release 装下分布式运行时 |

## 透传式配置

完整的引擎配置文档通过 `config` 值提供，逐字节渲染进挂载于
`/app/etc/config.yaml` 的 ConfigMap。引擎 schema 演进不需要改动 chart;
`arkflow --validate` 始终是配置合法性的判定权威。

```yaml validate=foreign reason="Helm values file"
mode: standalone

config: |
  health_check:
    address: "0.0.0.0:8080"
  streams:
    # ... full engine configuration document
```

:::warning 验证探针可达性和启动前提

kubelet 无法访问引擎默认的回环监听地址。配置的监听地址既要让探针能够访问，
也要满足所选版本的启动和访问控制要求。只修改绑定地址并不能证明这两点，
请在启动后验证。

:::

## 密钥

Chart 永远不接收密钥值。在 `config` 中用引擎的 `${env:VAR}` 展开引用，
变量值由 Kubernetes Secret 注入：

```yaml validate=foreign reason="Helm values file"
config: |
  health_check:
    address: "0.0.0.0:8080"
    api_token: "${env:ARKFLOW_HEALTH_API_TOKEN}"

env:
  - name: ARKFLOW_HEALTH_API_TOKEN
    valueFrom:
      secretKeyRef:
        name: my-release-secrets
        key: api-token
```

## 单副本语义

standalone 模式严格运行一个副本，更新采用 `Recreate` 策略：引擎是有状态的，
两个实例会重复消费同一批数据源。因此 `helm upgrade` 不会让新旧 Pod 同时
运行。横向扩展是控制面的职责，不是 standalone 发布的职责。存在
`unsafe.allowMultipleReplicas` 显式开关，供确认数据源已做分区分配的运维者
使用；对分区不感知的数据源不受支持。

## Agent 模式

`mode: agent` 让引擎接入控制面 Hub:

```yaml validate=foreign reason="Helm values file"
mode: agent

agent:
  dataPort: 9090
  tls:
    existingSecret: arkflow-agent-tls

persistence:
  enabled: true

config: |
  health_check:
    address: "0.0.0.0:8080"
    hub_urls: ["https://arkflow-hub:8080"]
    # node_id omitted: defaults to the pod name (ARKFLOW_NODE_ID)

env:
  - name: ARKFLOW_NODE_TOKEN
    valueFrom:
      secretKeyRef:
        name: arkflow-fleet
        key: node_token
```

- 未设置配置中的 `node_id` 且 `agent.nodeId` 为空时，节点身份默认通过 downward
  API 取 Pod 名称；也可通过 `agent.nodeId` 固定 `ARKFLOW_NODE_ID`。
- 通过 Secret 注入 bootstrap 注册凭据 `ARKFLOW_NODE_TOKEN`；开启
  `persistence.enabled: true` 后，Chart 自动挂载 `ARKFLOW_NODE_CREDENTIAL_FILE`
  (`/app/data/node_credential`)，使 Hub 签发的 `arkn_` 逐节点凭据跨重启保留。
  由于 `arkn_` 凭据严格绑定首次注册时的 `node_id`，若在 Deployment Pod 替换后
  `metadata.name` 发生变化并继续复用旧 `node_credential`,Hub 会拒绝
  (`node_identity_mismatch`)——请固定 `agent.nodeId`（单节点）、改用
  `StatefulSet` 保持稳定 Pod 名称，或在允许 bootstrap 时清理旧的 `node_credential`
  文件再以新 `node_id` 启动。
- 设置 `agent.tls.existingSecret`（`ca.crt`、`tls.crt`、`tls.key`）挂载用于
  Hub mTLS（`ARKFLOW_AGENT_TLS_*`）与跨节点 shuffle(`ARKFLOW_DATA_PLANE_TLS_*`)
  的证书材料。未配置 TLS 或数据面秘密时引擎会拒绝 split shuffle——参见
  [TLS 矩阵](./tls-matrix.md)。

## 控制面模式

`mode: control-plane` 在一个 release 中渲染完整的分布式运行时：Hub
（`arkflow-server` 镜像）、Console（同源 nginx 反代后的静态 UI）、bootstrap
节点凭据 Secret、Fleet CA + Hub/Agent mTLS 证书，以及可选的接入 chart 内 Hub
的 agent。

```yaml validate=foreign reason="Helm values file"
mode: control-plane

controlPlane:
  # nodeToken unset => the chart generates and KEEPS a Secret across
  # upgrades and uninstalls (delete it manually when certain).
  # tls.enabled defaults to true (mTLS for Hub, Agent, and data plane).
  hub:
    storage:
      # Default: SQLite on the persistence PVC. A postgres:// URL switches
      # the Hub to Postgres (HA prerequisite) and skips the PVC.
      sqlitePath: /var/lib/arkflow/hub.sqlite
  console:
    service:
      type: ClusterIP
  agent:
    enabled: true
    replicas: 1

config: |
  health_check:
    address: "0.0.0.0:8080"
    hub_urls: ["https://<release-name>-hub:8080"]
```

存储、mTLS 与可用性契约：

- **默认存储**:SQLite 位于 `controlPlane.hub.storage.sqlitePath`，落在持久化
  PVC 上；Hub Deployment 单副本、`Recreate` 更新（绝不让两个 Hub 同时面对
  一个存储）。
- **Postgres**：设置 `controlPlane.hub.storage.postgresURL`（允许 env
  `${env:...}` 引用）即跳过 PVC;Hub HA 租约选举还需要
  `controlPlane.hub.ha.enabled` 与 Postgres 存储。
- **后端之间的迁移**保持为手动的 `arkflow-server migrate` 操作（先停 Hub）
  ——见[控制面部署](./control-plane/deploy.md)。
- **默认开启 mTLS(`controlPlane.tls.enabled: true`)**：首次安装时 Chart 在
  `<release>-tls` 中生成并保留（`helm.sh/resource-policy: keep`）Fleet CA（10 年）、
  Hub 服务端证书及 Agent 客户端/数据面证书（叶证书有效期 365 天，只要 Secret 存在
  就会在升级时复用；生产环境建议通过 `controlPlane.tls.existingSecret` 接入
  `cert-manager` 等自动轮换证书，或在 365 天到期前先删除 `<release>-tls` Secret、执行
  `helm upgrade` 重新渲染生成 Secret（证书在 Helm 渲染阶段生成而非 Pod 启动时生成）,
  再重启 Hub、Console 与 Agent Pod)，为 Hub
  配置 `ARKFLOW_HUB_TLS_{CA,CERT,KEY}`、`ARKFLOW_HUB_TLS_CLIENT_AUTH=agent_required`
  与 `HTTPS` 探针（注意：Chart 会在渲染期拒绝 `clientAuth=required`，因为 kubelet
  探针与 Console 反代不携带客户端证书），将 Console 的 `ARKFLOW_HUB_UPSTREAM` 设为
  `https://` 并通过挂载的 Fleet CA 开启 `proxy_ssl_verify on`，同时仅为 chart 内
  Agent 挂载 CA 与 Agent 证书私钥（不挂载 `hub.key`）。设置
  `controlPlane.tls.enabled=false`（并把 `hub_urls` 改回 `http://`）可显式退回明文 HTTP。

共享 bootstrap 凭据同时供给 Hub 与 chart 内 agent 的 `ARKFLOW_NODE_TOKEN`；默认由
chart 在首次安装时生成进 Secret(`helm.sh/resource-policy: keep`)，除非
`controlPlane.nodeToken.existingSecret` 指向你自己的 Secret。

Console 在容器启动时从 `ARKFLOW_HUB_UPSTREAM` 解析反代目标——启用 mTLS 时
chart 将其设为 `https://<release>-hub:8080`（并通过 `ARKFLOW_HUB_PROXY_SSL` 开启
CA 校验），关闭时为 `http://`；镜像默认值(`http://arkflow-hub:8080` 与空的
`ARKFLOW_HUB_PROXY_SSL`)保持 chart 之外独立运行 Console 的行为不变。

## values 参考

每个键及其类型与默认值。引擎字段**不会**被拆分成 values——它们放在透传的
`config` 文档中。

### Chart 级

| 键 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `mode` | string | `standalone` | 安装模式：`standalone`、`agent` 或 `control-plane`。 |
| `image.repository` | string | `ghcr.io/arkflow-rs/arkflow` | 引擎镜像。 |
| `image.pullPolicy` | string | `IfNotPresent` | 镜像拉取策略。 |
| `image.tag` | string | chart `appVersion` | 引擎镜像 tag。 |
| `imagePullSecrets` | list | `[]` | 私有仓库拉取密钥。 |
| `nameOverride` / `fullnameOverride` | string | `""` | 发布名覆盖。 |
| `config` | string（YAML 文档） | 最小健康监听 | 完整引擎配置，逐字节渲染进挂载在 `/app/etc/config.yaml` 的 ConfigMap。绝不内联 secret——用 `${env:VAR}` + `env`。 |
| `env` | list | `[]` | 工作负载额外环境变量；`secretKeyRef` 条目为 `${env:...}` 引用供值。agent 模式下 `ARKFLOW_NODE_ID`/`ARKFLOW_NODE_TOKEN` 由 chart 管理。 |
| `service.type` | string | `ClusterIP` | 可观测性 Service 类型。 |
| `service.port` | number | `8080` | HTTP 端口；与 `health_check.address` 保持一致。 |
| `probes.liveness.path` / `probes.readiness.path` | string | `/health` / `/readiness` | 健康监听器上的探针路径。 |
| `resources` | object | `{}` | Pod 资源 requests/limits。 |
| `podAnnotations`、`podSecurityContext`、`securityContext`、`nodeSelector`、`tolerations`、`affinity` | object | `{}` / `[]` | 标准 Pod 调度/安全旋钮。 |
| `serviceAccount.create` / `.annotations` / `.name` | bool/list/string | `true` / `{}` / `""` | ServiceAccount 创建。 |

### unsafe 与持久化

| 键 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `unsafe.allowMultipleReplicas` | bool | `false` | 确认接受重复消费；对分区无感知的 source **不受支持**。 |
| `unsafe.replicas` | number | `1` | 仅在 `allowMultipleReplicas` 为 true 时生效。 |
| `persistence.enabled` | bool | `false`(standalone/agent);Hub 无 Postgres 时为 `true` | 供 WAL/状态（引擎）或 Hub SQLite 存储的 PVC。 |
| `persistence.storageClass` / `.accessModes` / `.size` | string/list/size | `""` / `ReadWriteOnce` / `1Gi` | PVC 属性。 |
| `persistence.mountPath` | string | `/app/data` | 挂载路径（Hub 始终用 `/var/lib/arkflow`）。 |

### Agent 模式（`agent.*`）

| 键 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `agent.nodeId` | string | `""`（pod 名） | 固定 `ARKFLOW_NODE_ID`；持久化已注册的 `arkn_` 凭据时保持稳定。 |
| `agent.dataPort` | number | `9090` | 跨节点 shuffle 的数据面监听端口。 |
| `agent.tls.existingSecret` | string | `""` | 含 `ca.crt`/`tls.crt`/`tls.key` 的 Secret，用于 Hub mTLS + 数据面 mTLS。 |
| `agent.tls.caKey` / `.certKey` / `.keyKey` | string | `ca.crt` / `tls.crt` / `tls.key` | TLS Secret 内的键名。 |

### 控制面模式（`controlPlane.*`）

| 键 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `controlPlane.nodeToken.existingSecret` / `.existingSecretKey` | string | `""` / `node_token` | 共享节点令牌的既有 Secret；未设置时 chart 生成并保留一个。 |
| `controlPlane.tls.enabled` | bool | `true` | Fleet CA + Hub/Agent mTLS;`false` 退回明文 HTTP。 |
| `controlPlane.tls.existingSecret` | string | `""` | 自备 TLS Secret（如 cert-manager）。 |
| `controlPlane.tls.caKey` / `.hubCertKey` / `.hubKeyKey` / `.agentCertKey` / `.agentKeyKey` | string | `ca.crt` / `hub.crt` / `hub.key` / `agent.crt` / `agent.key` | TLS Secret 内的键名。 |
| `controlPlane.tls.clientAuth` | string | `agent_required` | Hub 客户端校验（`agent_required` 或 `none`;`required` 在渲染期被拒绝——探针/控制台不携带客户端证书）。 |
| `controlPlane.hub.image.*` | object | `arkflow-server` 镜像 | Hub 镜像仓库/策略/tag。 |
| `controlPlane.hub.storage.postgresURL` | string | `""` | Postgres URL（允许 `${env:...}`）；关闭 Hub PVC，是 HA 的前置条件。 |
| `controlPlane.hub.storage.sqlitePath` | string | `/var/lib/arkflow/hub.sqlite` | Hub PVC 上的 SQLite 路径。 |
| `controlPlane.hub.storage.persistenceEnabled` | bool | `true` | Hub PVC 开关；`postgresURL` 设置后强制关闭。 |
| `controlPlane.hub.operatorToken.existingSecret` / `.existingSecretKey` | string | `""` / `operator_token` | operator 令牌 Secret——**实践中必填**：启动守卫拒绝无认证的非回环绑定。 |
| `controlPlane.hub.ha.enabled` | bool | `false` | 租约选举（需 Postgres 存储）。 |
| `controlPlane.hub.resources` | object | `{}` | Hub Pod 资源。 |
| `controlPlane.console.image.*` | object | `arkflow-console` 镜像 | 控制台镜像。 |
| `controlPlane.console.replicaCount` | number | `1` | 控制台副本数。 |
| `controlPlane.console.service.type` / `.port` | string/number | `ClusterIP` / `80` | 控制台 Service。 |
| `controlPlane.console.resources` | object | `{}` | 控制台 Pod 资源。 |
| `controlPlane.agent.enabled` | bool | `false` | 加入 chart 内 Hub 的 chart 内 agent。 |
| `controlPlane.agent.replicas` | number | `1` | 多副本是合法的（每个 pod 是独立节点）;`config` 中不要放本地 `streams:`，或固定为 1。 |
| `controlPlane.agent.persistence.*` | object | 关闭 | 固定 `agent.nodeId` 时存放 `ARKFLOW_NODE_CREDENTIAL_FILE`（副本数须为 1）。 |

## 路线图

本 Chart 是 Kubernetes 的交付面：standalone/agent 引擎安装，以及上文的控制面
伞形安装。CRD/operator 被明确推迟，直到出现真实的 GitOps 需求信号——并且即使
构建，它也只做 CR 到 Hub API 的翻译，永不做调度决策。
