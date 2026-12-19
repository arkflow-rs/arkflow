---
sidebar_position: 5
description: 通过控制平面 Hub 将流处理作业灰度发布到机群。
---

<TrackMark track="unattended-ops" />

# 操作指南：通过控制平面灰度发布作业

先在本地检查作业的真实输出，再用 Hub 管理计算节点上的作业。

**前提条件**

- 已[安装](/zh-Hans/docs/get-started/install) ArkFlow
- 了解[作业配置结构](/zh-Hans/docs/build/jobs)——从本地作业示例 `examples/jobs_local.yaml` 开始

<ScrollTutorial
  nodes={[
    {type: 'OPERATOR', name: 'you', desc: 'submit desired state'},
    {type: 'HUB', name: 'control plane', desc: 'store · lease · reconcile', accent: true},
    {type: 'AGENT', name: 'agent', desc: 'one per compute node'},
    {type: 'KERNEL', name: 'execution kernel', desc: 'execute assigned tasks'},
  ]}
>

```yaml validate=fragment wrap=engine title=jobs_local.yaml
jobs:
  - id: sensor-window-job
    version: 1
    parallelism: 1
    max_parallelism: 128

    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - id: e1
        from: source
        to: sink
        partitioned: true

    sources:
      - operator_id: source
        input_type: generate
        config:
          type: generate
          context: '{ "sensor": "temp_1", "value": 10, "ts": 1757000000000 }'
          interval: 100ms
          batch_size: 10
        codec:
          type: json
        time:
          mode: event_time
          timestamp_field: ts
          watermark:
            strategy: bounded_out_of_orderness
            out_of_orderness_ms: 2000
            idle_timeout_ms: 60000
          allowed_lateness_ms: 5000
          late_event_policy: update

    sinks:
      - operator_id: sink
        output_type: stdout
        config: {}
        codec:
          type: json

    state:
      backend: embedded_kv
      ttl_ms: 3600000
      format_version: 1
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "./data/checkpoints"
    recovery: latest_checkpoint
```

<TutorialStep title="在本地调试作业" focusLines={[1, 2, 3, 4]} litNodes={[0, 3]}>

本地应持续打印含 `sensor`、`value` 和 `ts` 的 JSON 行。校验成功不代表 Agent 能原样运行这份事件时间配置。

```bash title="terminal"
./target/release/arkflow --config examples/jobs_local.yaml --validate
./target/release/arkflow --config examples/jobs_local.yaml
```

</TutorialStep>

<TutorialStep title="启动 Hub 并注册 Agent" focusLines={[24, 25, 26, 27]} litNodes={[1, 2]}>

Hub 是独立的 `arkflow-server` 二进制。安全启动在没有持久化存储（`ARKFLOW_HUB_STORAGE`）与操作员/节点凭据（`ARKFLOW_OPERATOR_TOKEN`、`ARKFLOW_NODE_TOKEN`）时会拒绝绑定；节点令牌必须与各 Agent 的 `node_token` 一致（见[部署文档](./control-plane/deploy.md)）。

```bash title="terminal"
# 终端 1 —— Hub(安全启动:持久化存储 + 操作员/节点凭据)
ARKFLOW_HUB_ADDRESS=127.0.0.1:8080 \
ARKFLOW_HUB_STORAGE=./arkflow-hub.sqlite \
ARKFLOW_OPERATOR_TOKEN=replace-with-operator-token \
ARKFLOW_NODE_TOKEN=replace-with-node-token ./target/release/arkflow-server

# 终端 2+ —— 每个计算节点一个 Agent
./target/release/arkflow --config examples/control_plane_node.yaml
```

:::tip

纯本地开发回路可用 `ARKFLOW_HUB_INSECURE_LOCAL=1`（Hub 绑定回环地址）放宽守卫，允许易失状态与省略凭据——见
[Hub 启动安全](../reference/configuration.md#独立-hub-的启动安全)。

:::

预期结果：每个 Agent 以租约节点的形式出现在 Hub 的 fleet API（`/api/v1`）里。失联节点仍会出现在 fleet 中，但在租约刷新前不再接收新的分配。

</TutorialStep>

<TutorialStep title="提交作业并验证" focusLines={[5, 6, 7, 8]} litNodes={[1, 2, 3]}>

按[单机 Agent 教程](../get-started/distributed-job.md)生成处理时间版本，给请求加上操作员 Bearer 令牌。先确认节点在线，再校验、以停止态提交并启动。对照节点实际输出与 Hub 观测状态。多机恢复需要所有目标节点均能访问的检查点存储，不能用单机目录演练。

操作员细节——部署、定点投放节点、完整 HTTP API——见[控制面总览](./control-plane/overview.md)与[运维指南](./control-plane/operations.md)。

</TutorialStep>

</ScrollTutorial>

## 容量上限

- **Rollout 与审批请求的目标列表**上限为 256 个去重节点 id（`MAX_ROLLOUT_TARGETS`，与机群上限 `MAX_NODES` 一致）。超限请求在写任何存储之前即被拒绝，返回 HTTP 400 `invalid_rollout`（审批路径为 `invalid_approval_request`），错误信息同时给出实际数量与上限值。
- **Hub 作业总数**上限为 1024 个（`MAX_HUB_JOBS`）。仅在新建作业达到上限时被拒（HTTP 503 `capacity`）；对既有作业的更新、升级、暂停与停止永远不受该上限约束。

## 故障排查

- **作业一直处于 pending** —— 没有健康的 Agent 持有租约；检查 Agent 日志与机群列表。
- **更新时版本冲突** —— 作业版本是单调递增的；提交时请将 `version` 递增。
