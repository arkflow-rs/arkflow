---
title: 分布式作业
sidebar_position: 6
description: 教程——本地调试 Job，再提交到 Hub 舰队。
---

# 教程：你的第一个分布式 Job

先在本地检查事件时间作业的 JSON 输出，再用同一份传感器数据，在一台 Agent 上验证发布、暂停和恢复。约需 20 分钟。

**前置条件。** 按[舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)启动回环地址上的开发 Hub（SQLite 持久化，`node-a` 在线）。从仓库根目录运行，准备好 `arkflow`、Python 3、PyYAML、curl 和 jq。以下命令仅用于独立的本机测试环境；启用认证时，每次请求都要带操作员 Bearer 令牌。

## 1. 编写 Job

Job 是带事件时间、状态、checkpoint 与恢复策略的 DAG。使用维护中的示例
——[`examples/jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml)
(manifest 名称 `jobs-local`)：带事件时间与水位线的 generate source 连到
stdout sink，配置嵌入式 KV 状态、本地对象存储中的 30 秒 checkpoint，以及
`recovery: latest_checkpoint`。

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
arkflow --config examples/jobs_local.yaml --validate
arkflow --config examples/jobs_local.yaml
```

**预期结果：** 终端持续出现类似 `{"sensor":"temp_1","value":10,"ts":1757000000000}` 的行。输入用 JSON 解码得到时间列，stdout 用 JSON 编码输出。示例只有源和目标，没有窗口聚合。确认输出后按 Ctrl+C 停止。`--validate` 本身不会处理记录；退出摘要的 `processed` 只统计 Stream 输入，检查此作业请看实际输出行。

## 2. 理解将要提交的 spec

关键字段（完整参考：[配置 → job](/zh-Hans/docs/reference/configuration#job)）:

| 字段 | 含义 |
| --- | --- |
| `parallelism` / `max_parallelism` | 任务数与 key-group 空间；rescale 时保持 `max_parallelism` 不变。 |
| `edges[].partitioned` | 按 key-group 属主路由。 |
| `time` | 事件时间模式、时间戳字段、水位线、迟到策略。 |
| `state` / `checkpoint` / `recovery` | 嵌入式 KV 状态、checkpoint 节奏与保留、恢复策略。 |

**不要直接提交本地示例。** 当前 Agent 的作业适配器不会应用源和目标的 `codec`。即使校验通过，事件时间也可能找不到 `ts` 列。下面的对照作业按**处理时间**透传原始 JSON，保留 stdout 的 `config: {}`，用独立 ID 和目录避免与本地状态混用。它不验证事件时间语义。

## 3. 提交到 Hub

Agent 需要能写入的绝对检查点 URI。下面在当前机器生成 `file:///…`，不要使用 `file://./data/checkpoints`。多机部署需要所有目标节点都能访问同一份存储。

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
H=http://127.0.0.1:8080/api/v1
J=$H/jobs/sensor-hub-demo
BODY=$(python3 - <<'PY'
import json
from pathlib import Path
import yaml

spec = yaml.safe_load(Path("examples/jobs_local.yaml").read_text())["jobs"][0]
spec["id"] = "sensor-hub-demo"
spec["sources"][0].pop("codec")
spec["sources"][0]["time"] = {"mode": "processing_time"}
spec["sinks"][0].pop("codec")
store = Path("data/hub-checkpoints").resolve()
store.mkdir(parents=True, exist_ok=True)
spec["checkpoint"]["object_store_uri"] = store.as_uri()
print(json.dumps({"spec": spec, "node_ids": ["node-a"]}))
PY
)
curl -fsS -H 'Content-Type: application/json' -d "$BODY" "$H/jobs/validate" | jq
```

确认 `valid` 为 `true`，且 `nodes` 里有 `compatible: true` 的 `node-a`。空节点列表不算通过。在全新的开发 Hub 上以停止态创建，避免替换同名作业：

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -H 'Content-Type: application/json' \
  -d "$(printf '%s' "$BODY" | jq -c '.desired_state = "stopped"')" "$H/jobs" | jq
```

## 4. 查看 detail，然后启动

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS "$J/detail" | jq
curl -fsS -X POST "$J/actions/start" | jq
status() {
  curl -fsS "$J" | jq '{generation, desired_state, observed_state, convergence, pause_phase, last_error}'
}
status
```

重复执行 `status`，等 `observed_state` 为 `running`、`convergence` 为 `converged`，且 Agent 的 stdout 持续出现 `temp_1` 行，再继续。HTTP 200 或 202 只代表请求已受理。

## 5. Checkpoint、pause、resume

手动触发一次检查点，把返回的 ID 存入 `CP`，避免与自动检查点混淆。

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
CP=$(curl -fsS -X POST "$J/checkpoints" | jq -er '.checkpoint_id | strings | select(length > 0)')
```

如果 POST 报错或没有返回有效 ID，就停在这里。Hub 可能已经受理请求。不要再提交检查点。把作业 ID 和请求时间交给运维人员，跳过暂停和恢复，按第 6 步交接测试作业的收尾工作。

拿到 `CP` 后，用下面的只读命令查询这个检查点：

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS --max-time 5 "$J/checkpoints" | jq -e --arg id "$CP" '.[] | select(.checkpoint_id == $id) | {checkpoint_id, status}'
```

- `completed`：跳过诊断，继续执行暂停操作。
- `pending`：**只重复 GET**，每 2 秒一次，最多等 1 分钟。这是示例的等待上限，不代表操作已取消。每次 POST 都会发起新的检查点。
- 如果状态为 `failed`、1 分钟后仍为 `pending`，或 GET 失败或查不到相应记录，停止轮询。检查 Agent 和这个 ID 对应的操作：

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS "$J/detail" | jq --arg id "$CP" '{
  agent: [.nodes[] | select(.id == "node-a") | {id, state, last_seen_at_ms}],
  operations: [.operations[]
    | select(.checkpoint_id == $id and .node_id == "node-a")
    | select(.operation == "job_checkpoint" or .operation == "job_checkpoint_commit")
    | {id, node_id, generation, operation, state, error,
       active: (.state == "queued" or .state == "dispatched" or
                .state == "acknowledged" or .state == "running")}]
}'
status
```

**不要再提交一个检查点。** Hub 先把租约过期的命令标为 `timed_out`，之后才可能为同一个 `CP` 排入替代命令。等得更久、没有进行中的操作，或操作列表为空，都不能排除 Hub 稍后重新排队。

查看 `node-a` 上与 `CP` 匹配的所有操作。每条状态描述的是一条命令，不是检查点的最终结果。**只有 GET 查到原 `CP` 的状态为 `completed` 才能继续暂停。** 否则，停在这里。把作业 ID、`CP`、节点 ID、查到的操作 ID 和相关 Hub、Agent 日志交给运维人员排查。不要根据这些诊断信息手动重试。跳过暂停和恢复，按第 6 步交接测试作业的收尾工作。

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/pause" | jq
status
```

重复执行 `status`。等 `pause_phase` 为 `paused`、`observed_state` 为 `stopped`，且传感器输出停止后再恢复。如果回到 `running` 并出现 `pause_savepoint_failed`，说明暂停失败，先检查存储地址和 Agent 的写权限。

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/resume" | jq
status
```

确认代次增加，作业再次收敛到 `running`，传感器输出恢复。stdout 不是事务目标；重复生成的样本不能证明不重不漏。

## 6. 停止测试作业

退出教程不会停止作业。如果在第 5 步中途退出，由运维人员先确认目标是开发 Hub 上本次演示的 `sensor-hub-demo`，待可以安全停止时再执行下面的停止操作，并核实结果。不要对生产作业执行这项清理。

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/stop" | jq
status
```

等观测状态为 `stopped` 且 `convergence` 为 `converged`，再确认 Agent 不再打印 `temp_1`。其他流可能还在输出。

## 下一步

- [流式 Job](/zh-Hans/docs/build/jobs)——完整字段参考
- [分布式 Job](/zh-Hans/docs/build/distributed-jobs)——放置、连接、限制
- [流连接概念](/zh-Hans/docs/concepts/stream-joins)——加入第二条流
