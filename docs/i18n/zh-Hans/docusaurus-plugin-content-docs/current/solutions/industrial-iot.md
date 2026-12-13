---
sidebar_position: 1
title: 工业 & IoT 边缘流处理
description: 边缘侧的 ArkFlow——资源约束下的单二进制部署、断网容忍、数据质量 DLQ，以及基于通用协议的边缘到云级联。
---

# 工业 & IoT 边缘流处理

边缘是通用流引擎通常止步的地方：没有集群、网络不稳、设备说着各自的协议、硬件带着内存预算。本页讲 ArkFlow 自身的能力如何适配这种环境——设备侧的叙事只用通用接口（MQTT、HTTP、文件）。

<TrackMark track="iot-windowing" />

## 什么时候 ArkFlow 适合边缘站点（以及什么时候不适合）

ArkFlow 的边缘叙事建立在四项能力上，每一项都对应一条真实约束：

| 边缘约束 | ArkFlow 能力 | 在哪里配置 |
| --- | --- | --- |
| 有内存/CPU 预算的硬件 | 单个静态二进制；`engine-minimal` 构建裁掉所有用不到的连接器家族 | [特性门禁](/zh-Hans/docs/build/feature-gating) |
| 无法保持 broker 连接的站点 | MQTT/HTTP/文件输入；WAL 让接入抗崩溃 | [WAL 持久化](/zh-Hans/docs/build/wal) |
| 脏遥测（单位错、缺口、畸形帧） | SQL 过滤 + 结构化 DLQ：坏记录被路由而不是丢失或致命 | [DLQ](/zh-Hans/docs/build/dead-letter-queues) |
| 云端聚合不想重算原始数据 | 边缘预处理（窗口/过滤/富化）→ 云端 topic → 云端聚合 | [配方：遥测窗口](/zh-Hans/docs/build/recipes/case-telemetry-windows) |

**什么时候不适合**：站点需要的协议中介超出 MQTT/HTTP/文件——现场总线变体（Modbus 是 ArkFlow 唯一内置输入的现场协议）、私有 PLC 驱动、亚毫秒控制回路——那是网关固件的地盘，不是流引擎的。ArkFlow 呆在网关后面，做流处理的部分。

要避免的反模式：往边缘盒子里塞全功能二进制，"因为比选特性省事"。默认构建链接了每个连接器家族——最小构建正是为此而生：

```bash
cargo build --release --no-default-features --features engine-minimal,connectors-mqtt
```

## 最小可跑：一条边缘管道

一个文件、一个进程、全程本地——MQTT 进，死信分侧，窗口聚合出到 stdout：

```yaml validate=full
logging:
  level: info

streams:
  - id: edge-telemetry
    input:
      type: mqtt
      host: localhost
      port: 1883
      client_id: arkflow-edge-01
      topics: ["sensors/+/telemetry"]
      qos: 1
      clean_session: false
    state:
      backend: embedded_kv
      durability: ephemeral
    buffer:
      type: tumbling_window
      interval: 10s
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: |
            SELECT
              sensor,
              count(*) AS samples,
              min(value) AS min_value,
              max(value) AS max_value,
              avg(value) AS avg_value
            FROM flow
            GROUP BY sensor
        - type: arrow_to_json
    output:
      type: stdout
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
```

```bash
./target/release/arkflow --config edge.yaml --validate
./target/release/arkflow --config edge.yaml
```

这是 [`examples/case_telemetry_windows.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_telemetry_windows.yaml)（源换成 MQTT）的可运行底座，由 CI 校验。

## 同一条读数的四个阶段：设备 → 云端

一条温度读数从传感器到云仓库的全程：

| 阶段 | 位置 | 发生什么 |
| --- | --- | --- |
| 一、发布 | 设备 → broker | 设备以 QoS 1 PUBLISH 到 `sensors/temp_1/telemetry`；broker 向设备回 ack |
| 二、接入 | broker → 边缘 ArkFlow | 边缘进程消费、解码（`json_to_arrow`）；畸形帧进 DLQ——遥测质量看得见，不是静默 |
| 三、预处理 | 边缘管道 | 10 秒窗口 → 每传感器聚合；广域网上流动的是摘要（5 行）而不是原始样本（几千条） |
| 四、聚合 | 云端流 | 云端流消费边缘 topic 做全站汇总——窗口套窗口，每层在必须有状态的地方有状态 |

级联的意义就在削载数学上：一个 500 传感器、1 Hz 采样的站点产生 500 条/秒；经过 10 秒窗口的预聚合，上行流量固定在每 10 秒约 50 行、与传感器数量无关。边缘处理首先是带宽决策，其次才是算力决策。

## 生产边缘配置

完整的边缘站点：broker 走 TLS、最小构建、WAL 抗断网、DLQ 保数据质量、上行到云端 topic——配 `clean_session: false` 让离线的边缘不丢排队消息：

```yaml validate=full
streams:
  - id: edge-site-prod
    input:
      type: mqtt
      host: broker.site.local
      port: 8883
      client_id: arkflow-edge-site-a
      username: "${env:MQTT_USER}"
      password: "${env:MQTT_PASSWORD}"
      topics:
        - "sensors/+/telemetry"
      qos: 1
      clean_session: false
      keep_alive: 30
      tls:
        enabled: true
        ca: /etc/arkflow/certs/ca.pem
    state:
      backend: embedded_kv
      durability: ephemeral
    buffer:
      type: tumbling_window
      interval: 10s
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: |
            SELECT sensor, count(*) AS samples, avg(value) AS avg_value
            FROM flow
            WHERE value IS NOT NULL
            GROUP BY sensor
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.site-a.telemetry
    error_output:
      type: stdout          # journald captures it; ship logs upstream
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

边缘特有的选择逐条说明：

- **WAL 配 `group_commit`**：站点的上行可能没了；恢复时未确认条目重放——断网窗口内的遥测不会悄悄丢。
- **`error_output: stdout`**：systemd 环境下 stdout 落进 journald——断连时它还在、还替你轮转；上行恰恰断掉的时候，远端 DLQ topic 是没用的。连通恢复后再搬运日志（或在本地重放 DLQ 消费）。
- **`clean_session: false` + 稳定 client id**：broker 为离线的边缘排队 QoS 1 消息，短时断连无缝桥接。

## 三个边缘事故与修复

**一、长时间断网恢复后，云端聚合看着完整，总量却少了。**
边缘重连时 Kafka 的 `start_from_latest: true`（或丢了队列的 `clean_session: true` MQTT 订阅）跳过了积压。边缘站点必须从离开的地方继续：

```diff
     input:
       type: mqtt
       ...
-      clean_session: true
+      clean_session: false
```

**二、边缘盒子每几天 OOM 一次。**
两个常见原因，都在配置里：(a) 该用 `engine-minimal` 的地方跑了全量二进制，RSS 差一个量级；(b) 窗口按云端而不是按盒子定尺寸——512 MB 设备上 1 小时的滚动窗口要在内存里攒一小时原始样本。窗口时长就是内存预算：在设备上定尺寸，别在仪表盘上定。

**三、设备发布垃圾（单位错、半截帧），仪表盘上的值"看着没问题"。**
没有 DLQ 时，畸形 JSON 要么打崩流，要么（更糟，`on_error: drop` 时）静默消失，聚合继续在幸存行上算。路由、计数、告警：

```diff
     pipeline:
       processors:
         - type: json_to_arrow
+          on_error: dlq
```

然后对 `arkflow_job_chain_dlq_routed_total` 告警——速率上升就是机群质量信号（最常见的原因是固件推送回归）。

## 相关页面

- [MQTT 输入](/zh-Hans/docs/components/inputs/mqtt)——面向设备的那扇门。
- [滚动窗口](/zh-Hans/docs/components/buffers/tumbling_window)——预聚合的原语。
- [WAL 持久化](/zh-Hans/docs/build/wal)——断网容忍。
- [DLQ](/zh-Hans/docs/build/dead-letter-queues)——遥测数据质量。
- [案例：IoT 遥测窗口](/zh-Hans/docs/build/recipes/case-telemetry-windows)——可运行底座。
