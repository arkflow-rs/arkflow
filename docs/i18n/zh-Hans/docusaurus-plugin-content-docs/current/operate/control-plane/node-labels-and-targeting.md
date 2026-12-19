---
sidebar_position: 14
description: 为节点打标签，并用 selector 定向 rollout。
---

# 节点标签与 selector 定向

节点携带可选的、由运维管理的标签 map。rollout 可以定向显式节点列表，也可以
使用**标签 selector**，用意图（"所有生产边缘节点"）代替维护节点 id。

**适用场景：** 需要向不断变化的节点子集滚动配置，或希望控制台与 API 按环境、
层级描述目标。

## 必须了解的语义

- 标签是**持久的 Hub 状态**，不是 Agent 本地配置。Agent 重新注册与 Hub 重启
  都不会改变它们。
- `PUT /api/v1/nodes/{node_id}/labels` 是**全量替换**，不是合并。每次都要发送
  完整 map。
- 最多 **16 个标签**，每个键/值 1–63 字符。
- 每次替换都会以标量元数据**审计**。
- selector 在**创建或提交审批时一次性解析**。之后获得标签的节点不会被纳入；
  需要新建 rollout。审批策略下，待审批请求会固定已解析的节点集，之后批准也
  无法替换目标。
- 匹配读取持久节点记录，而不是实时注册表：仍带标签的 drained 或陈旧节点仍会
  被选中，Hub 重启后尚未重新注册的节点也一样。
- 解析为空（`no_matching_nodes`）会直接拒绝请求。

## 前置条件

- 替换标签需要 `manage_nodes`；创建 rollout 需要 `manage_rollouts`。
- Hub 有持久存储（标签与 selector 解析都会持久化）。
- 与舰队约定的命名规范：例如 `env`(`prod`、`staging`)、`tier`(`edge`、
  `core`)、`region`、`pool`。

## 步骤

1. **查看节点当前标签**:

   ```bash
   curl -s -H "Authorization: Bearer $TOKEN" \
     http://hub:8080/api/v1/nodes | jq '.items[] | {node_id, labels}'
   ```

2. **替换节点标签**（全量 map）:

   ```bash
   curl -s -X PUT -H "Authorization: Bearer $TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"labels":{"env":"prod","tier":"edge"}}' \
     http://hub:8080/api/v1/nodes/node-a/labels
   ```

3. **用 selector 创建 rollout。** 在控制台选择「标签 selector」并输入键值对；
   通过 API 时用 selector 代替 `node_ids`。响应会显示解析后的节点集。
4. **应用前复核解析集合。** 空集合会被拒绝；比预期小的集合通常意味着拼写错误
   或节点尚未打标签。
5. 若开启 `approval_required`，提交审批；审批者会看到固定的节点集。

打完标签后，将目标方式切换为「标签选择器」。创建前核对实际匹配的节点，不在结果中的节点不会随这次发布更新。

<ControlPlaneScreenshot step="rollout-targets" alt="发布表单使用 staging、edge 标签选择器，并预览匹配节点" />

## 验证

- `GET /api/v1/rollouts/{id}` 列出解析后的节点及其收敛状态。
- 审计流包含标签替换记录（`node.labels` 或 rollout 的 actor 记录）。
- 先向单个已打标签节点做测试 rollout，收敛后再扩大 selector。

## 回滚

- **重新打标签并新建 rollout。** selector 在创建时求值，因此正在运行的 rollout
  会保持固定集合，即使标签已改。
- 要停止 rollout，请使用 rollout 动作（cancel/rollback），而不是改标签——改标签
  不会撤回在途批次。
- 移除标签就是发送剩余 map 的全量替换（`{}` 清空全部标签）；它影响未来的
  selector，不影响已有 rollout。

## 失败模式

| 症状 | 原因 | 修复 |
| --- | --- | --- |
| `no_matching_nodes` | selector 没有匹配任何持久节点 | 检查标签拼写，确认节点已打标签。 |
| 节点数少于预期 | 节点未打标签，或重新注册后标签缺失 | 打标签后新建 rollout。 |
| rollout 选中了 drained 节点 | 按设计匹配持久记录 | drain 状态不移除标签；改用显式列表或等待。 |
| 改标签对 rollout 无效 | selector 已提前解析 | 新建 rollout。 |

## 相关页面

- [Reconciliation：节点标签与 selector 定向](/zh-Hans/docs/operate/control-plane/reconciliation)
- [密钥与审批](/zh-Hans/docs/operate/control-plane/secrets-and-approvals)
- [控制面操作](/zh-Hans/docs/operate/control-plane/operations)
- [控制台演练](/zh-Hans/docs/operate/control-plane/console)
