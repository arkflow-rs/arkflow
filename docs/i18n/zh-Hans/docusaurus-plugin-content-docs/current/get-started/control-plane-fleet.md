---
title: 管理节点集群
sidebar_position: 5
description: 教程——搭建 Hub、注册 Agent，并按标签向舰队发布。
---

# 教程：用控制面运营舰队

搭建一个 Hub、注册两个计算节点、按标签定向一次 rollout，并验证收敛。约需
20 分钟，全程只用回环进程。

**前置条件。** 构建好的 `arkflow` 与 `arkflow-server` 二进制
(`cargo build -p arkflow -p arkflow-server`)；无需外部数据库——教程在回环
地址上使用 SQLite 存储并显式设置凭据。

## 1. 启动 Hub

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
mkdir -p /tmp/arkflow-fleet
ARKFLOW_HUB_STORAGE=/tmp/arkflow-fleet/hub.sqlite \
ARKFLOW_HUB_ADDRESS=127.0.0.1:8080 \
ARKFLOW_HUB_INSECURE_LOCAL=true \
arkflow-server
```

`ARKFLOW_HUB_STORAGE` 加 `ARKFLOW_HUB_INSECURE_LOCAL`（仅限回环）让 Hub 既
持久又适合开发。生产 Hub 应去掉 insecure-local 标志并配置真实凭据——参见
[部署指南](/zh-Hans/docs/operate/control-plane/deploy)。

**预期结果：** 进程启动；`curl -s http://127.0.0.1:8080/api/v1/system` 返回
principal echo。

## 2. 注册 Agent 节点

创建 `node-a.yaml`:

```yaml validate=full
logging:
  level: info
health_check:
  enabled: false
  hub_urls: ["http://127.0.0.1:8080"]
  node_id: "node-a"
  node_token: "replace-with-node-token"
  api_prefix: "/api/v1"
streams:
  - id: demo-events
    input:
      type: generate
      context: '{"site": "a", "value": 1}'
      interval: 1s
      batch_size: 1
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: stdout
```

运行：

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
arkflow --config node-a.yaml
```

**预期结果：** 节点注册（Hub 事件日志出现 `agent.register`），流在本地运行。
已登记示例 `control-plane-node` 就是同样的形态。

## 3. 查看舰队

查询 API（insecure-local 模式接受未认证请求；生产 Hub 需要 Bearer 令牌）:

```bash validate=foreign reason="Control-plane API call, not an ArkFlow config"
curl -s http://127.0.0.1:8080/api/v1/nodes | jq
```

**预期结果：** `node-a` 及其上报的资源与流状态。Web 控制台是独立的部署
（仓库中的 `console/`），对接这个 API——参见
[控制台演练](/zh-Hans/docs/operate/control-plane/console)。

启动 Agent 后，打开「总览」并展开 node-a，核对它上报的状态。节点不是在这个页面点按钮注册的。

<ControlPlaneScreenshot step="fleet-online" alt="总览中展开的 node-a 节点显示在线状态和标签" />

## 4. 打标签并定向 rollout

给节点打标签，然后创建以 `{"env":"dev"}` 为 selector 的 rollout:

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -X PUT -H 'Content-Type: application/json' \
  -d '{"labels":{"env":"dev"}}' http://127.0.0.1:8080/api/v1/nodes/node-a/labels
curl -s -H 'Content-Type: application/json' \
  -d '{"selector":{"env":"dev"},"version":<version-id>}' \
  http://127.0.0.1:8080/api/v1/rollouts
```

**预期结果：** rollout 固定解析出的节点集（现在是一个节点）；之后带着标签
加入的节点需要新建 rollout——selector 只解析一次。参见
[节点标签与定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)。

打完标签后，将目标方式切换为「标签选择器」。创建前核对实际匹配的节点，不在结果中的节点不会随这次发布更新。

<ControlPlaneScreenshot step="rollout-targets" alt="发布表单使用 staging、edge 标签选择器，并预览匹配节点" />

## 5. 观察收敛与审计链

- `GET /api/v1/rollouts/{id}` 直到每个解析节点都上报目标。
- `GET /api/v1/events` 显示 `agent.register`、标签替换与 rollout 记录及
  actor。
- 控制台（`/docs/operate/control-plane/console`）呈现同样的视图。

在「发布」中打开对应发布记录，把顶部的配置版本和目标行上报的版本逐字核对；不一致就不能算成功。

<ControlPlaneScreenshot step="rollout-ack" alt="发布详情显示已收敛，node-a 成功且列出观测到的配置版本" />

## 6. 清理

先停节点进程，再停 Hub。状态保存在 `/tmp/arkflow-fleet/hub.sqlite`——删除
该目录即可从头开始。

## 下一步

- [分布式 Job 教程](/zh-Hans/docs/get-started/distributed-job)——真正的 DAG job
- [Hub HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
- [舰队 rollout 案例](/zh-Hans/docs/build/recipes/case-fleet-rollout)
