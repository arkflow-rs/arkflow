---
sidebar_position: 16
description: 案例——跨 Hub 管理舰队的 selector 定向发布。
---

# 舰队 rollout 案例：Hub 管理的节点 + selector 定向发布。

本例在单机隔离环境演示按标签发布；已有舰队改用明确的节点 ID。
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

1. **确认目标节点。** 在舰队概览中记下本次应接收配置的节点 ID，以及哪些节点应保持不变。发布前，逐一记录每个目标的节点 ID 和**当前实际生效的配置版本 ID**。在流详情中看箭头右侧的上报版本，不要把左侧的期望版本当成现状；并确认该版本在此节点的 Hub 发布历史中。如果各流上报的版本不一致，或有节点查不到可恢复的已保存版本，先不要提交。
2. **选择定向方式。** 在**发布**中填入配置版本：
   - **新建的单机隔离环境，且只注册过 `node-a`：** 参考[节点标签指南](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)，给 `node-a` 设置 `tier=edge`。选择**标签选择器**并填写 `tier=edge`，预览应显示 1 个已注册节点，否则先停止。
   - **已有舰队或复用过 Hub 存储：** 选择**勾选节点**，只勾选目标清单中的 ID。如果找不到某个目标，先停止并检查其注册状态，不要改用标签选择器。
3. **提交前注意：** 总览和标签预览只显示当前已注册的节点；Hub 按持久化标签匹配，重启后尚未重新注册的节点也可能被选中。预览数量相符不代表目标 ID 相同。
   - 未启用审批：选择**创建发布**。
   - 需要审批：选择**提交审批**。此时只有待审批请求，还没有发布。在**审批 → 待审批**中，由另一位有审批权限的人员（非提交者）逐一比对请求中固定的节点 ID 和目标清单。不一致就不要批准；一致才点击**批准**并确认。发布创建成功后，在**全部**中找到已批准的请求，查看发布 ID。
4. **核对实际目标和配置版本。** 在发布详情中，将列出的节点 ID 与目标清单逐一比对，再确认每个节点都已上报目标版本。
5. **核对审计记录。** 检查发布创建记录；如果在演示中改过标签，也要检查标签替换记录。

## 预期结果

选定的节点上报目标配置版本。单节点演示的发布详情中只有 `node-a`。

## 验证与回滚

- 验证：`GET /api/v1/rollouts/{id}` 显示所有节点已收敛；在一个节点上执行一次
  测试命令（pause/resume）成功。
- 发布收敛后，详情页不再显示**回滚**按钮。按发布前记录的版本对原目标节点分组，每组新建一次发布：填入该组原版本，选择**勾选节点**，只勾选这一组的确切 ID。例如，A 原本运行 v1，B 运行 v2，就给 A 恢复 v1、给 B 恢复 v2，而不是两台都恢复 v1。不要重新按标签选取目标。
- 每组均按原审批策略提交。在该组的发布详情中，对照发布前记录，逐一核对节点 ID 和各节点上报的版本。

## 相关页面

- [舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)
- [节点标签与 selector 定向](/zh-Hans/docs/operate/control-plane/node-labels-and-targeting)
- [Hub HA 与故障切换](/zh-Hans/docs/operate/control-plane/ha-and-failover)
- [生产就绪](/zh-Hans/docs/operate/production-readiness)
