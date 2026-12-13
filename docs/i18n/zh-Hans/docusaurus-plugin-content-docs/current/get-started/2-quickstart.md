---
title: 快速上手
sidebar_position: 2
---

<TrackMark track="quickstart" />

# 快速上手

本指南把一条真实的管道从头跑到尾：数据以 JSON 到达，变成 Arrow 列，经 SQL 过滤，最后落到你的控制台。读完你会做过三件事：把配置穿过引擎内核校验、喂进多样的真实数据、亲眼看着每个阶段变换它。

**什么时候从这里开始**：你在评估 ArkFlow，或者要新建一条管道，想先把核心回路装进脑子再接真实数据源。**什么时候可以跳过**：你已经熟悉流处理、只关心部署侧——直接去[安装](./1-install.md)和[持久化管道教程](./3-durable-pipeline.md)。这不是生产加固指南——本文的每句话都会在[生产配置](#生产配置)一节里带着安全护栏重新讲一遍。

<ScrollTutorial
  tryInPlayground
  nodes={[
    {type: 'SOURCE', name: 'generate', desc: 'synthetic readings'},
    {type: 'PROCESSOR', name: 'json_to_arrow', desc: 'bytes → Arrow columns'},
    {type: 'PROCESSOR', name: 'sql', desc: 'value >= 10'},
    {type: 'SINK', name: 'stdout', desc: 'console', accent: true},
  ]}
>

```yaml validate=fragment wrap=engine title=config.yaml
logging:
  level: info

streams:
  - input:
      type: "generate"
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 10
      count: 10
    pipeline:
      thread_num: 4
      processors:
        - type: "json_to_arrow"
        - type: "sql"
          query: "SELECT sensor, value FROM flow WHERE value >= 10"
    output:
      type: "stdout"
      codec:
        type: json
    error_output:
      type: "stdout"
```

<TutorialStep title="Create a config" focusLines={[5, 6, 7, 8, 9, 10]} litNodes={[0]}>

把它存成 `config.yaml`，或点击 **Try in Playground**，在浏览器中直接运行这条单表 SQL。要对比过滤前后的数据，可在 [Playground](/zh-Hans/playground) 选择「SQL 过滤」。在「输入数据」中每行粘贴一条消息即可替换单一输入源，不用修改 YAML。分享链接会包含 YAML，不包含单独输入的数据；分享前请先移除密钥。

每一步在做什么：

- `generate` 生成 10 条 JSON 数据。删除 `count` 后可持续生成。
- `json_to_arrow` 把原始字节解析成 Arrow 列，SQL 才有列可查。
- `sql` 只保留 `value >= 10` 的行。
- `stdout` 把每个批次写到控制台；`error_output` 接住失败。

</TutorialStep>

<TutorialStep title="Validate" focusLines={[13, 14, 15, 16]} litNodes={[1, 2]}>

```bash
./target/release/arkflow --config config.yaml --validate
```

校验会把流穿过真实引擎内核编译——组件类型打错（`kafak`）、必填字段缺失，都会在这里失败并指名出错的流，此时还没有任何数据流动。成功时静默。

</TutorialStep>

<TutorialStep title="Run" focusLines={[17, 18, 19, 20, 21, 22]} litNodes={[3]}>

```bash
./target/release/arkflow --config config.yaml
```

过滤后的 JSON 出现在控制台。如果删除了 `count`，可以按 `Ctrl+C` 停止。管道不保存状态，重启后会从头运行。

</TutorialStep>

</ScrollTutorial>

## 同一份数据的四个阶段

`generate` 只会重复一行——讲机制够用，但行与行不同时过滤才有戏。把数据源换成内置的 HTTP 输入，亲手 POST 四条读数：

```yaml validate=fragment wrap=input title=feed-it-yourself.yaml
input:
  type: http
  address: "127.0.0.1:8080"
  path: "/data"
```

启动流，然后 POST 四条读数（两暖一冷一暖）：

```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000000000, "sensor": "temp_1", "value": 21.5}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000001000, "sensor": "temp_2", "value": 23.1}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000002000, "sensor": "temp_1", "value": 9.8}' \
  http://127.0.0.1:8080/data
curl -X POST -H 'Content-Type: application/json' \
  -d '{"timestamp": 1757000003000, "sensor": "temp_2", "value": 24.6}' \
  http://127.0.0.1:8080/data
```

四个阶段，以及数据在每个阶段的样子：

| 阶段 | 组件 | 数据的样子 |
| --- | --- | --- |
| 一、接入 | `http` | 四条 JSON 字符串到达；缺 `Content-Type: application/json` 的请求在门口就被拒 |
| 二、解码 | `json_to_arrow` | 字符串变成列：`sensor`（Utf8）、`value`（Float64）、`timestamp`（Int64） |
| 三、过滤 | `sql` | `WHERE value >= 10` 丢掉 9.8 那条；没有 `ORDER BY` 时不保证输出顺序 |
| 四、投递 | `stdout` | 每条幸存的行打一行 JSON |

阶段四打印的内容原样如下（来自真实运行）：

```text
{"sensor":"temp_1","value":21.5}
{"sensor":"temp_2","value":23.1}
{"sensor":"temp_2","value":24.6}
```

把查询改成 `SELECT sensor, avg(value) FROM flow GROUP BY sensor` 再 POST 一轮——你就可以按传感器计算每个输入批次内的平均值。这不会跨 HTTP 请求累计；跨批次聚合需使用有状态的窗口。[组件目录](/zh-Hans/docs/components)下每个组件页都用同样的四段式走一遍自己的数据。

## 生产配置

教程里的流不持状态、走明文。同一管道的生产形态要加三样：WAL（接入抗崩溃）、死信策略（毒消息取代死流）、网络链路 TLS。完整注解配置在[流 → 生产配置](/zh-Hans/docs/build/streams#生产配置)；一分钟版本的思路：

```yaml validate=fragment wrap=stream title=the-three-rails.yaml
durability:
  enabled: true
  path: "./data/wal"
  sync: "group_commit"
error_output:
  type: stdout
dlq:
  max_payload_bytes: 65536
```

配置了 `durability` 之后，消息先 fsync 进 WAL 再进流水线，输出确认后数据源才确认——崩溃即重放，不再丢失。完整搭建过程见[持久化管道教程](./3-durable-pipeline.md)（15 分钟，含 `kill -9`）。

## 第一天就会踩的三个坑与修复

**一、刚加查询就报 `SQL ... Invalid column reference`。**
SQL 处理器拿到的是原始 JSON 字节——查询跑在 Arrow 列上，而列只有过了 `json_to_arrow` 才存在。这条管道里阶段二存在的意义正在于此。

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT * FROM flow WHERE value >= 10"
```

**二、报 `Expected request with Content-Type: application/json`，POST 凭空消失。**
HTTP 输入在 handler 之前就强制媒体类型；不带头的 `curl -d` 发的是 `application/x-www-form-urlencoded`，在门口被拒。消息从未进入流——没有丢失也没有半截发送，但什么都没处理。

```diff
-curl -X POST -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
+curl -X POST -H 'Content-Type: application/json' \
+  -d '{"sensor": "temp_1", "value": 21.5}' http://127.0.0.1:8080/data
```

**三、中途 kill 掉引擎、重启后计数器跳了。**
没有闹鬼——这是至少一次投递的契约。崩溃时未确认的在途消息重启后会重放，下游可能看到重复。让输出幂等（按 key upsert），或用事务型 Kafka 输出拿精确一次——见[投递语义](/zh-Hans/docs/build/delivery-semantics)。

## 下一步去哪

- [持久化管道教程](./3-durable-pipeline.md)——同一条管道，加上抗崩溃。
- [流](/zh-Hans/docs/build/streams)——你刚跑过的每一步背后的解剖。
- [组件目录](/zh-Hans/docs/components)——全部 53 个注册组件。
