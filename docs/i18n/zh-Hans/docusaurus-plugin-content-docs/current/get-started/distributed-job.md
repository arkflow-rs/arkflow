---
title: 分布式作业
sidebar_position: 6
description: 教程——本地调试 Job,再提交到 Hub 舰队。
---

# 教程:你的第一个分布式 Job

先在本地调试一个带状态、事件时间的 Job,再把**同一份 spec** 提交到 Hub,看着
它落到计算节点上。约需 20 分钟。

**前置条件。** 完成[舰队教程](/zh-Hans/docs/get-started/control-plane-fleet)
(Hub 运行中,一个 Agent 节点已注册);已构建 `arkflow`。

## 1. 编写 Job

Job 是带事件时间、状态、checkpoint 与恢复策略的 DAG。使用维护中的示例
——[`examples/jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml)
(manifest 名称 `jobs-local`):带事件时间与水位线的 generate source 连到
stdout sink,配置嵌入式 KV 状态、本地对象存储中的 30 秒 checkpoint,以及
`recovery: latest_checkpoint`。

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
arkflow --config examples/jobs_local.yaml --validate
arkflow --config examples/jobs_local.yaml
```

**预期结果:** 校验通过(与启动相同的深度构建),本地运行打印窗口聚合;迟到行
到达时会出现 `__arkflow_window_update` 重发(示例使用
`late_event_policy: update`)。

## 2. 理解将要提交的 spec

关键字段(完整参考:[配置 → job](/zh-Hans/docs/reference/configuration#job)):

| 字段 | 含义 |
| --- | --- |
| `parallelism` / `max_parallelism` | 任务数与 key-group 空间;rescale 时保持 `max_parallelism` 不变。 |
| `edges[].partitioned` | 按 key-group 属主路由。 |
| `time` | 事件时间模式、时间戳字段、水位线、迟到策略。 |
| `state` / `checkpoint` / `recovery` | 嵌入式 KV 状态、checkpoint 节奏与保留、恢复策略。 |

Hub 分发的就是同一 JobSpec 形态,本地与舰队执行之间除了放置没有任何差异。

## 3. 提交到 Hub

API 在请求体的 `spec` 字段里携带 Job spec 的 **JSON 对象**
(`{"spec": {...}, "desired_state": "..."}`)——先把 YAML 示例转换一次,然后
校验并以停止态创建:

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
SPEC=$(python3 -c "import json,yaml;print(json.dumps(yaml.safe_load(open('examples/jobs_local.yaml'))['jobs'][0]))")
curl -s -H 'Content-Type: application/json' \
  -d "{\"spec\": $SPEC}" \
  http://127.0.0.1:8080/api/v1/jobs/validate | jq
curl -s -H 'Content-Type: application/json' \
  -d "{\"spec\": $SPEC, \"desired_state\": \"stopped\"}" \
  http://127.0.0.1:8080/api/v1/jobs | jq
```

控制台的工作台做同样的事:**Jobs → New**,粘贴 spec、校验,然后提交。

**预期结果:** 校验返回编译后的计划与节点能力;创建返回 Job 记录。

## 4. 查看 detail,然后启动

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -s http://127.0.0.1:8080/api/v1/jobs/<job-id>/detail | jq
curl -s -X POST http://127.0.0.1:8080/api/v1/jobs/<job-id>/actions/start | jq
```

**预期结果:** `detail` 显示计划任务与放置;`start` 之后,job 详情显示节点上
观察到 `running` 的任务,节点的 stdout 打印聚合结果。

## 5. Checkpoint、pause、resume

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -s -X POST http://127.0.0.1:8080/api/v1/jobs/<job-id>/checkpoints | jq
curl -s -X POST http://127.0.0.1:8080/api/v1/jobs/<job-id>/actions/pause | jq
curl -s -X POST http://127.0.0.1:8080/api/v1/jobs/<job-id>/actions/resume | jq
```

pause 会在停止前捕获恢复产物;resume 会递增 generation 并从该产物恢复。
产物之后处理的事件会重放——事务 sink 为精确一次,否则至少一次。

## 6. Kill 一个节点(故障演练)

在运行中途停掉节点进程。**预期行为:** Job 报告 reconciling;节点重新加入时,
它从最新 checkpoint 恢复并继续(节点一直不回来则增量重放置)。观察
`GET /api/v1/jobs/<job-id>` 与事件流。

## 你学到了什么

- 同一份 JobSpec 既可以本地运行,也可以在舰队运行。
- 校验 → 以停止态提交 → 查看 detail → 启动,是安全顺序。
- pause/resume 基于恢复产物;节点故障无需人工干预即可收敛。

## 下一步

- [流式 Job](/zh-Hans/docs/build/jobs)——完整字段参考
- [分布式 Job](/zh-Hans/docs/build/distributed-jobs)——放置、连接、限制
- [流连接概念](/zh-Hans/docs/concepts/stream-joins)——加入第二条流
