---
sidebar_position: 3
description: Write and run streaming jobs — from a local YAML job to a Hub-managed distributed deployment.
---

# 流式作业

每一个 ArkFlow 工作负载都运行在同一个统一执行内核上——它提供带背压的流水线并行、异步屏障检查点、事件时间/水位线处理、keyed 状态和列式窗口算子。通往这个内核的配置入口有三层：

| 模式 | 声明位置 | 运行位置 | 适用场景 |
| --- | --- | --- | --- |
| 流（Stream） | `streams:` | 单进程 | 线性管道与存量配置；加 `durability` 即抗崩溃。 |
| 本地作业 | `jobs:` | 单进程 | 带显式时间、状态、检查点、恢复设置的有状态 DAG 作业。 |
| 分布式作业 | Hub API / 控制台 | 多计算节点 | 水平扩展、savepoint、集中式运维。 |

本地和 Hub 使用相同的 JobSpec 结构，但组件适配与存储路径可能不同。向 Hub 提交前，请参考[单机 Agent 示例](../get-started/distributed-job.md)。运行时契约见[分布式作业](./distributed-jobs.md)。

## 什么时候写作业（以及什么时候别写）

出现下面任何一种情况就写作业：两个源要按事件时间 join；聚合必须按**事件时间**配水位线关闭而不是墙上时钟；keyed 状态要靠检查点跨重启存活；拓扑有分叉。流表达不了这些——编译器会拒绝窗口 join 和旧式窗口缓冲，而不是瞎猜。

路径线性且无状态（或其"状态"只是 WAL）时，留在流里。要避免的反模式：流加一个 `durability` 块就能解决的事，非要用作业——作业背负着算子图、状态后端、检查点机器，无状态管道用不上却要付费：

```yaml validate=foreign reason="anti-pattern illustration — a stateless pass-through declared as a Job; a Stream with durability is the right shape"
jobs:
  - id: pointless-job
    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - {id: e1, from: source, to: sink, partitioned: true}
    sources:
      - operator_id: source
        input_type: generate
        config: {type: generate, context: 'x', interval: 1s}
    sinks:
      - operator_id: sink
        output_type: stdout
    state:
      backend: embedded_kv
      durability: durable
      root: ./data/arkflow-state
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "./data/checkpoints"
```

## 最小可跑：一个本地作业

作业是一张有向无环图：`operators` 由 `edges` 连接，组件 `sources` 和 `sinks` 挂在图的 `source` 与 `sink` 算子上：

```yaml validate=full
streams: []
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

这份示例维护在 [`examples/jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml)。逐字段参考：[顶层配置 → job](/zh-Hans/docs/reference/configuration#job)。

```bash
./target/release/arkflow --config examples/jobs_local.yaml --validate
./target/release/arkflow --config examples/jobs_local.yaml
```

`--validate` 能发现未知组件、不支持的状态后端和非法图边，但不会处理真实记录。运行时应持续看到含 `sensor`、`value` 和 `ts` 的 JSON 行。输入解码后才有 `ts` 列，输出也要配置 JSON 编码。示例没有窗口算子，不会打印聚合结果。`./target/release/arkflow schema` 可导出配置的 JSON Schema。

要点：

- `parallelism`（默认 `1`）设定任务并行度；`max_parallelism`（默认 `128`）限定 `partitioned` 边使用的 key-group 空间。
- `partitioned: true` 按 key-group 归属路由——同一个 key 无论由哪个源分区或上游子任务送达，都会到达同一个下游任务。
- 算子 `kind` 可以是 `source`、`map`、`filter`、`aggregate`、`window`、`join`、`sink` 或 `udf`。`join` 算子要求恰好两条入边，作为完整的 DAG join 算子运行——见[流与流的 join](./distributed-jobs.md#双流-join)。
- 事件时间源声明 `mode`、`timestamp_field`、水位线参数和迟到策略（`drop`、`route` 或 `update`）。
- 多输入顶点跨输入聚合水位线：一条输入超过 5 分钟未发出水位线即视为 idle 并被排除在聚合之外——一条沉默的输入（比如混进事件时间扇入里的处理时间源）无法把窗口触发和状态清理永远冻住。idle 输入恢复时若带着过期水位线，会被钳到单调的下游边界；其迟到行按配置的迟到策略处理。
- 喂给同一个窗口的源**按源链条独立跟踪**——即使两条链读的是同一个 topic/分区（比如同一个 Kafka topic 被两个消费组读进同一个窗口）。窗口按所有链条的最小值触发，快链无法关掉慢链还有事件的窗口。检查点按原始 `(topic, partition)` 形状持久化每个分区的水位线，后续图重组仍能把存好的进度恢复进每个门。
- 事件时间门在等窗口打开时最多持有 1,048,576 行/门。水位线停滞且超界时，最老的在途投递作为最后手段被中止以对抗无限增长，并以节流的告警报告累计驱逐。语义：中止会回滚整个扇出投递——仍滞留下游的兄弟确认可能在停滞解除后失败，任务失败重启（至少一次）；重启后重放的行落在恢复的水位线之后、按配置的迟到策略处理（`Drop` 策略直接丢弃）。
- `resources`（可选）声明每任务请求——`cpu_millicores` 和/或 `memory_bytes`。作业总请求 = 单任务值 × 计划任务数。显式声明的作业参与放置核算：候选节点按**有效**余量排序（上报的仪表值减去已放置的声明分配），只有 `(allocated + share)` 装得下的节点才算可行（CPU 在 `node_cpu_cores × 1000` 内；内存在其 `node_memory_total_bytes` 的 90% 内）——没有可行节点会显式报容量不足错误而不是硬堆。声明 `cpu_millicores` 还会让该作业跑在专属运行时上（`ceil(millicores/1000)` 个工作线程，至少 1），单个作业占不满 Agent 的共享工作线程。这是工作线程级隔离，不是 cgroup/容器硬限制：作业仍共享 Agent 进程。不声明（默认）的作业保持逐字节一致的行为。
- `rescale: true`（默认 `false`）启用改并行度恢复：`parallelism` 变化（或任务集变动但保留了所有有状态算子）的重启会按 key-group 归属重新分发 keyed 状态，而不是失败关闭。见[分布式作业 → 恢复时改并行度](./distributed-jobs.md#恢复期扩缩容)。

## 同一条事件的四个 DAG 阶段

一条传感器读数穿过上面作业图的全过程——以及每个阶段付出的检查点代价：

**阶段一——源接入。** `generate` 源吐出批次并按 `ts` 打事件时间；水位线推进到 `max(ts) − out_of_orderness_ms`。源位点随投递同行。

**阶段二——分区边。** `partitioned: true` 的边哈希出 key-group，把批次路由到拥有它的子任务——`parallelism: 1` 时显然只有唯一任务，但正是这套路由（及其检查点化的 key-group 映射）让之后的改并行度恢复变得安全。

**阶段三——事件时间门。** 行等待自己的窗口能触发。门最多持有 1,048,576 行/门；门的水位线取各源链条的最小值、剔除 idle 输入。晚于 `allowed_lateness_ms` 的行按 `late_event_policy` 处理——`update` 重发修正后的窗口，`route` 送进迟到旁路输出，`drop` 丢弃。

**阶段四——输出写入与屏障。** 输出写批次；确认要等下一道**检查点屏障**穿过了每个算子才算落定，所以写入与检查点之间崩溃会重放该投递；非事务输出可能产生重复写入。只有[受支持的 Kafka 输入与输出配对](./exactly-once.md)才会同时提交输出与源偏移量。检查点每 `interval_ms` 把状态写入 `object_store_uri`。

## 生产配置

上面的本地作业已经带着生产骨架——要调的是这些而不是新增：检查点间隔对重放窗口的容忍度、`state ttl_ms` 对 key 基数、`resources` 对放置公平性、`late_event_policy` 对业务语义。集群部署把提交机制换成 Hub API 调用：

```bash
ARKFLOW_NODE_TOKEN=replace-with-node-token ./target/release/arkflow-server  # the Hub
./target/release/arkflow --config examples/control_plane_node.yaml  # node-a; repeat with node-b
```

节点配置里设置 `health_check.hub_urls`（列表——HA 部署把每个 Hub 实例都列上，节点才能向当选 leader 故障转移）、`node_id`、`node_token` 和 `agent_lease_ttl_ms`；节点向 Hub 注册并上报心跳与观测状态。要参与 `split` 放置的节点（见[什么能扩展](#什么能扩展以及怎么扩展)）还要设 `health_check.data_port`（开启 shuffle 数据面监听）和 `health_check.data_host`（对端可达的地址），节点以此宣告 `network_shuffle` 能力。

### 提交流程

所有路由都走 Bearer 认证（Hub 上的 `health_check.api_token`）：

```bash
H=http://127.0.0.1:8080/api/v1
A="Authorization: Bearer operator-secret"
```

1. **先校验。** 校验会针对目标节点构建真实计划，在任何东西被创建之前拒绝不支持的算子或状态后端：

   ```bash
   curl -s -H "$A" -X POST $H/jobs/validate \
     -d '{"spec": <JobSpec>, "node_ids": ["node-a", "node-b"]}'
   ```

2. **以 stopped 提交、检查、再运行。** 创建是一次期望状态写入，返回 `202 Accepted`：

   ```bash
   curl -s -H "$A" -X POST $H/jobs \
     -d '{"spec": <JobSpec>, "desired_state": "stopped"}'

   curl -s -H "$A" $H/jobs/sensor-window-job/plan     # explain the physical plan
   curl -s -H "$A" $H/jobs/sensor-window-job/detail   # assignments and convergence

   curl -s -H "$A" -X PUT $H/jobs/sensor-window-job/desired-state \
     -d '{"state":"running"}'
   ```

   `PUT desired-state` 内部做代际 compare-and-swap：过期的代际会被拒绝而不是悄悄覆盖更新的意图。与流的期望状态路由不同，它不实现 `If-Match` / `Idempotency-Key` 头（见 [HTTP API v1](/zh-Hans/docs/reference/api)）。

3. **检查点与 savepoint。** 两者都把带校验和的恢复产物写进作业的 `object_store_uri`；检查点要求每个计划内任务参与同一个有效切割：

   ```bash
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/checkpoints -d '{}'
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/savepoints  -d '{}'
   ```

4. **升级与回滚。** 升级要求作业处于 stopped 且已收敛，并选择一个状态格式兼容的已完成 savepoint；回滚恢复上一个版本：

   ```bash
   curl -s -H "$A" -X POST $H/jobs/sensor-window-job/upgrades -d '{"spec": <v2>}'

   curl -s -H "$A" -X POST \
     $H/jobs/sensor-window-job/upgrades/<upgrade_id>/rollback
   ```

控制台的作业工作台以可视化方式驱动同一流程：在编排器里画 DAG、校验、diff 版本、发布，然后在 Runtime 页观察水位线滞后、检查点时长与恢复进度。

### 失败与恢复

Hub 用作业代际围栏任务尝试：失去可达性的节点上的任务被重新放置到其他节点，节点回归后收到的是停止命令而不是重复运行。重启时，作业按 `recovery` 策略（`latest_checkpoint`、`latest_savepoint` 或 `fail`）选定的恢复产物恢复状态、源位点与每分区水位线。当产物的状态格式与作业版本不兼容时，恢复会被预先拒绝——坏恢复无法污染状态。杀进程重启的恢复由 `crates/arkflow-server/tests/` 里的双节点冒烟测试端到端验证。

### 暂停与恢复 {#pause-and-resume}

停止再启动会从最后一个完成的恢复产物恢复，该产物之后处理的一切按源位点重放。**暂停**是面向运维的"冻结、稍后继续"：Hub 先在暂停代际捕获一份恢复产物，再停止作业，恢复时从该产物起步——运维不需要指名检查点。

```bash
# Pause: capture, then stop. Answers 202 with the Job record; the Job reports
# `reconciling` until every target node observed the stop.
curl -s -H "$A" -X POST $H/jobs/sensor-window-job/actions/pause

# Resume: bump the generation and restore from the pause artifact.
curl -s -H "$A" -X POST $H/jobs/sensor-window-job/actions/resume

# The desired-state resource accepts the third value as well.
curl -s -H "$A" -X PUT $H/jobs/sensor-window-job/desired-state \
  -d '{"state":"paused"}'
```

只有期望与观测状态都是 `running`、已收敛、没有进行中的升级编排、也没有暂停在途的作业才接受暂停。作业创建仍只接受 `running` 和 `stopped`；`paused` 是生命周期值，不是初始状态。

暂停序列及其边界：

| 边界 | 行为 |
| --- | --- |
| 捕获 | 产物类别跟随 `spec.recovery`：`latest_checkpoint` 捕获检查点（暂停期间豁免保留策略清理），`latest_savepoint` 捕获 savepoint。`recovery: fail` 没有可选产物，暂停以 `pause_requires_recovery_policy` 被拒。 |
| 顺序 | 捕获完成后才派发停止。未声明 `checkpoint` 配置的作业跳过捕获直接停止；其恢复就是普通冷启动。 |
| 收敛 | `desired_state = paused` 只有在 `pause_phase = paused` 且每个目标分配都被观测为 `stopped` 时才收敛——收敛由阶段定义，不是字符串相等。阶段处于 `capturing` 或 `stopping` 时作业报告 `reconciling`。 |
| 离线节点 | 停止无法送达离线节点，暂停保持 `reconciling`（意图是持久的），节点回归后继续派发。运维可以 `stop` 作业将其结算为 stopped 并清掉暂停簿记。 |
| 失败 | 捕获失败或五分钟捕获超时（跨 Hub 重启有有限的重派发轮次）会中止暂停：作业回到 `desired_state = running`，恢复指针还原到暂停前，`last_error` 记 `pause_savepoint_failed` 或 `pause_savepoint_timeout`。 |
| 恢复 | `resume` 只在 `paused` 阶段被接受。它抬升代际、把恢复指针留在暂停产物上、执行普通的恢复启动；暂停阶段在作业收敛到观测 `running` 后才清除。 |
| 重放窗口 | 暂停产物屏障之后、拆除完成之前处理的事件在恢复时重放：非事务输出可能重复；仅在[受支持的 Kafka 配对条件](./exactly-once.md)下，才会同时提交输出与源偏移量。没有检查点配置的作业没有产物，恢复即冷启动。 |
| 升级 | 暂停阶段存在时升级被拒（`job_paused`）；升级编排进行中时暂停被拒（`orchestration_in_progress`）。见[原子作业升级 → 暂停：编排 vs. 作业](/zh-Hans/docs/operate/control-plane/job-upgrades#pause-orchestration-vs-job)。 |

暂停与恢复要求 Hub 带持久化存储：易失性 Hub 会答 `503 pause_requires_durable_storage`。作业记录新增这些字段：`pause_phase`、`pause_artifact_id`、`pause_prev_checkpoint_id`、`pause_retry_count`、`paused_at_ms`、`paused_by`；阶段转换同时出现在 `GET /events/stream`，事件为 `job.pause_requested`、`job.paused`、`job.resume_requested`、`job.resumed`、`job.pause_failed`。作业暂停期间，`start` 与 `restart` 一律按 `resume` 处理，`stop` 将其结算为 stopped。路由与错误码参考：[HTTP API → 作业暂停与恢复](/zh-Hans/docs/reference/api#job-pause-and-resume)。

## 什么能扩展——以及怎么扩展

任务放置有两种模式，由作业的 `placement` 字段选择：

- **`colocated`（默认）**——分配永远不会把一条边拆到两个节点上；相邻算子待在同一个节点，算子的中间数据不出机器。这对源分区并行度（例如 20 分区的 Kafka topic 两个节点各消费一半）、独立子任务、以及每集群大量作业扩展良好。需要跨整条流 shuffle 的计算应该借道外部系统——例如按 key 重新分区写进中间 Kafka topic，再跑第二条作业消费它。
- **`split`（可选）**——Hub 按确定性的计划顺序把物理任务轮转分布到目标节点，端点落在不同节点上的边成为 shuffle 数据面上的远程网络边：分区边按 key-group 把记录路由到拥有它的子任务，走有界 TCP 通道，语义与本地边完全一致（FIFO/屏障/确认）。旁路边（错误输出与迟到路由）必须保持同节点；Hub 只会向宣告了 `network_shuffle` 能力的节点派发 `split` 放置（每个参与节点都要设 `health_check.data_port` 与 `health_check.data_host`）——否则校验或派发失败关闭。从不设置这些字段的部署保持 colocated 行为不变：没有数据面监听、没有该能力、放置完全一致。

无论哪种模式，运维模型都保持轻量：一个 Hub、N 个节点、只在选择加入的节点上开数据面。

## 三个作业事故与修复

**一、窗口永不触发；状态一直涨直到驱逐告警。**
水位线从未越过窗口终点。根因：某个源分区沉默了（或时间戳字段错了——比如毫秒被当成了秒），而链条水位线取活跃分区的最小值。修复：给沉默分区一个 `idle_timeout_ms`，并核实时间戳字段的单位。

```diff
         time:
           mode: event_time
           timestamp_field: ts
           watermark:
             strategy: bounded_out_of_orderness
             out_of_orderness_ms: 2000
-            idle_timeout_ms: 60000
+            idle_timeout_ms: 10000
```

**二、重启重放了几个小时的数据；输出端吃不下。**
恢复产物比预期旧。根因：检查点一直在失败（`arkflow_job_checkpoint_failures_total` 持续增长），最新的有效产物是几小时前的——作业从那里重放。先修检查点的病因（`object_store_uri` 可写、任务正常参与），并把 `retention` 保持得足够高，保证始终有一份有效产物。

**三、提交时报 `insufficient capacity`，节点看起来明明空闲。**
声明的 `resources` 请求乘以任务数后装不进任何节点的有效余量——其他作业的声明分配已经占掉了核算额度。这个错误是放置门在按设计工作；降低请求、加节点，或删掉声明（不声明的作业行为照旧）。

## 检查清单

- [ ] 配置通过 `--validate`。
- [ ] `parallelism`/`max_parallelism` 与源的真实并行度匹配（Kafka 即分区数）。
- [ ] 有状态算子声明了 `state` 后端；`checkpoint` 指向持久化的 `object_store_uri`。
- [ ] 分布式作业在首次提交前针对目标 `node_ids` 校验过。
- [ ] 演练过暂停/恢复：暂停产物类别与 `spec.recovery` 一致，且重放窗口（产物屏障 → 拆除）对非事务输出可接受。
- [ ] 升级路径测过：savepoint → 停止 → 升级 → 验证 →（回滚）。
