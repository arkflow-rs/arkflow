---
sidebar_position: 16
description: 案例——跨 Hub 管理舰队的 selector 定向发布。
---

# 舰队 rollout 案例：Hub 管理的节点 + selector 定向发布。

本例从已经注册的节点开始，按标签发布配置，并核对哪些节点实际应用了变更。
已登记的示例
[`examples/case_fleet_rollout.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_fleet_rollout.yaml)
（清单名称 `case-fleet-rollout`）只演示单机隔离环境中的一个临时 Agent，需要本地 Hub 和 Kafka。本操作不需要启动这份 YAML：单机教程已经提供注册好的节点和可选的配置版本。

## 前置条件

- 第一次在单机隔离环境中试用，请先看[舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)。
  不要把单机演示当作不同主机之间的连接方案。完成教程第 4 步后回到这里，保持控制台、Agent 和 Hub 运行。
  使用教程中记录的配置版本 A；做完本例再执行教程第 5 步（关闭演示环境）。
- 如果节点分布在多台主机上，请先按控制面部署指南配置
  [TLS](/zh-Hans/docs/operate/control-plane/deploy#tls) 和[逐节点凭据](/zh-Hans/docs/operate/control-plane/deploy#节点身份与逐节点凭据)。
  每个 Agent 的节点 ID 必须唯一。在控制台确认目标节点均已注册且正在上报，选用已在目标环境验证的配置版本。本文不包含网络配置或节点注册步骤。

## 步骤

1. **确认目标节点。** 在舰队概览中记下本次应接收配置的节点 ID，以及哪些节点应保持不变。
2. **核对节点标签。** 参考[节点标签指南](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)，
   给目标节点设置 `tier=edge`。在**总览 → 集群健康 → 全部**中逐页展开节点，确认所有带有 `tier=edge` 标签的节点 ID 与目标清单完全一致（单机教程中只有 `node-a`）。
3. 在**发布**中选定配置版本，选择**标签选择器**并填写 `tier=edge`。预览只显示**匹配数量**，不列出节点 ID。核对这个数是否等于刚才确认的节点数（单机教程中为 1）。如果数量不符或标签有变，先回到**总览**重新核对，再创建发布。
4. **核对实际目标和配置版本。** Hub 在创建发布时固定目标节点。在发布详情中，将列出的节点 ID 与目标清单逐一比对，再确认每个节点都已上报目标版本。
5. **核对审计链**：标签替换与 rollout 创建都以 actor 归属记录出现。

## 预期结果

edge 舰队收敛到发布的配置；舰队概览显示带标签的节点；审计流包含标签与
rollout 记录。

## 验证与回滚

- 验证：`GET /api/v1/rollouts/{id}` 显示所有节点已收敛；在一个节点上执行一次
  测试命令（pause/resume）成功。
- 回滚：使用 rollout 动作（`rollback`）回到此前应用过的版本；改标签不会撤回
  在途 rollout。

## 相关页面

- [舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)
- [节点标签与 selector 定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)
- [Hub HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
