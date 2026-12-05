---
sidebar_position: 16
description: 案例——跨 Hub 管理舰队的 selector 定向发布。
---

# 舰队 rollout 案例:Hub 管理的节点 + selector 定向发布。

端到端流程:启动 Hub、在每个计算节点上运行 Agent 配置、给节点打标签、创建
selector rollout、观察收敛、并核对审计链。以下演练使用已登记的示例
[`examples/case_fleet_rollout.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_fleet_rollout.yaml)
(manifest 名称 `case-fleet-rollout`)。

## 前置条件

- Hub 凭据:`ARKFLOW_HUB_STORAGE`、`ARKFLOW_OPERATOR_TOKEN`、
  `ARKFLOW_NODE_TOKEN`(参见
  [控制面部署](/zh-Hans/docs/operate/control-plane/deploy))。
- 每个节点上有 `arkflow-server` 与 `arkflow` 二进制。
- 约定好的标签规范(`env`、`tier`)。

## 步骤

1. **在 `hub-a` 启动 Hub**:

   ```bash validate=foreign reason="Shell commands, not an ArkFlow config"
   ARKFLOW_HUB_STORAGE=/var/lib/arkflow/hub.sqlite \
   ARKFLOW_OPERATOR_TOKEN=ark-op-... ARKFLOW_NODE_TOKEN=ark-node-... \
   arkflow-server
   ```

2. **在每个计算节点上运行 Agent 配置**:

   ```bash validate=foreign reason="Shell commands, not an ArkFlow config"
   ARKFLOW_NODE_TOKEN=ark-node-... arkflow --config examples/case_fleet_rollout.yaml
   ```

   节点会注册、上报,并针对 Hub 调和自己的流。

3. **给节点打标签**以便定向:

   ```bash validate=foreign reason="Control-plane API call, not an ArkFlow config"
   curl -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     -d '{"labels":{"env":"prod","tier":"edge"}}' \
     http://hub-a:8080/api/v1/nodes/edge-node-a/labels
   ```

4. **为 edge 层创建 selector rollout**(控制台:Fleet → Rollouts → 标签
   selector;API:带 selector 的 `POST /api/v1/rollouts`)。响应会固定解析出的
   节点集。
5. **在 rollout 详情页观察收敛**;只有每个解析节点都上报目标版本,徽标才会
   变绿。
6. **核对审计链**:标签替换与 rollout 创建都以 actor 归属记录出现。

## 预期结果

edge 舰队收敛到发布的配置;舰队概览显示带标签的节点;审计流包含标签与
rollout 记录。

## 验证与回滚

- 验证:`GET /api/v1/rollouts/{id}` 显示所有节点已收敛;在一个节点上执行一次
  测试命令(pause/resume)成功。
- 回滚:使用 rollout 动作(`rollback`)回到此前应用过的版本;改标签不会撤回
  在途 rollout。

## 相关页面

- [舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)
- [节点标签与 selector 定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)
- [Hub HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
