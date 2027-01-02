---
components: [vrl]
description: ArkFlow documentation page.
---

# VRL

VRL 处理器用 Vector Remap Language（VRL）变换批次——与 Vector 可观测性管道用的是同一门表达式语言。每个批次映射为 VRL 对象；语句的结果投影回列式批次。语法参考：[vector.dev/docs/reference/vrl](https://vector.dev/docs/reference/vrl/)。

## 什么时候用（以及什么时候别用）

VRL 是**逐行重塑**的利器：改名派生字段、类型转换、字符串解析、逐条条件逻辑——一段可读的程序搞定，不用堆处理器。已经在跑 Vector 的团队几乎可以原样复用 remap 程序；VRL 经验直接迁移。

在热路径上伸手之前认清边界：VRL 是逐行解释器；SQL 处理器按 schema 一次规划、列式执行。批次形状的变换（过滤、聚合、join）是 SQL 或作业算子的地盘——反模式是让 VRL 逐行干一条查询就能集合式干完的活：

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
    - type: vrl
      statement: |
        .v = to_int(.value) ?? 0
        if .v >= 20 {
          .high = true
        }
        .
      # Marking rows one-by-one to filter downstream is per-row VRL work;
      # filtering a batch is one set operation — see the sql processor.
      # VRL earns its keep on row-wise reshaping.
```

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | `vrl` |
| statement | string | 是 | — | 对每行运行的 VRL 程序；其结果即输出行 |
| timezone | string | 否 | — | 程序内解析/格式化时间用的时区（如 `UTC`、`Asia/Shanghai`） |

输入列到 VRL 值的映射用显式报错而不是静默丢失：超过 `i64::MAX` 的 `UInt64` 值让整批失败（VRL 整数是 i64——不静默回绕），支持集合之外的列类型（如 `List`/`Struct`）报错时带列名和类型。先删掉或拍平这类列（用 SQL 投影）。

## 最小可跑

```yaml validate=fragment wrap=processors
- type: "vrl"
  statement: ".v2, err = .value * 2; ."
```

装进流里：

```yaml validate=full
streams:
  - id: vrl-demo
    input:
      type: "generate"
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 1
      count: 1

    pipeline:
      thread_num: 4
      processors:
        - type: "json_to_arrow"
        - type: "vrl"
          statement: ".v2, err = .value * 2; ."
          timezone: "UTC"
        - type: "arrow_to_json"

    output:
      type: "stdout"
```

## 同一份数据的四个阶段

将上面的配置保存为 `vrl-demo.yaml`，用启用了 VRL 处理器的原生引擎运行。示例只生成一条读数；看到输出后按 Ctrl+C 退出。

```bash
./target/release/arkflow --config vrl-demo.yaml
```

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、接入 | `generate` | `{"timestamp":1625000000000,"value":10,"sensor":"temp_1"}` |
| 二、解码 | `json_to_arrow` | 列 `sensor`、`value`、`timestamp` |
| 三、变换 | `vrl` | 每行跑一遍程序；`.v2 = value * 2`；语句产出整个对象（`.`）作为输出行 |
| 四、投递 | `arrow_to_json` → `stdout` | 每行一个对象，字段按首次出现顺序 |

```text title="stdout — real output"
{"sensor":"temp_1","timestamp":1625000000000,"v2":20,"value":10}
```

注意字段顺序：输出 schema 是**整批产出字段的并集**、按首次出现排序。本例保留原字段，并新增 `v2`。

## 生产配置

生产流里的 VRL——解析、富化、规整，下面兜着死信网：

```yaml validate=full
streams:
  - id: logs-vrl-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [logs.raw]
      consumer_group: arkflow-logs
      codec:
        type: json
        on_error: dlq
      security:
        protocol: sasl_ssl
        sasl:
          mechanism: scram-sha-256
          username: "arkflow"
          password: "change-me"
        tls:
          ca: /etc/arkflow/certs/ca.crt
    pipeline:
      processors:
        - type: json_to_arrow
        - type: vrl
          timezone: "Asia/Shanghai"
          statement: |
            .level = downcase(string(.level) ?? "unknown")
            .ts, err = from_unix_timestamp(to_int(.timestamp) ?? 0, unit: "milliseconds")
            .ts_iso, err = format_timestamp(.ts, "%+")
            .env = "prod"
            .
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      topic:
        type: value
        value: logs.normalized
    error_output:
      type: kafka
      brokers: [sink-broker.example.com:9094]
      topic:
        type: value
        value: logs.dead
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

熔断器（`max_consecutive_errors`）对 VRL 尤其重要：一个对每行都失败的程序，否则会把整条流悄悄地全部送进死信。

写程序前值得知道的一个性质：**VRL 程序在配置校验期就被编译。** 未定义的函数、忘了处理的可失败参数，都会让 `--validate` 以 VRL 诊断（带出错区间）失败——语法错误到不了运行中的流。上面那条语句过校验后的真实输出：

```text title="stdout — real output"
{"env":"prod","level":"info","timestamp":1757000000000,"ts":"2025-09-04T15:33:20","ts_iso":"2025-09-04T15:33:20+00:00"}
```

## 三个 VRL 事故与修复

**一、批次失败，报错带字段名和两个类型。**
某行给 `.value` 一个整数，后面的行给了字符串——合并的输出批次只能容纳一种列类型，整批失败、两种类型都点名。在程序里规整：

```diff
         - type: vrl
-          statement: ".value, err = parse_json(.raw_value); ."
+          statement: |
+            .value = to_float(.value) ?? 0.0
+            .
```

**二、`UInt64` 列报范围错误让整批失败。**
VRL 整数是 i64；`UInt64` 列带着超过 `i64::MAX` 的值会大声失败而不是回绕。VRL 之前先删列或转型：

```diff
     processors:
       - type: json_to_arrow
+      - type: sql
+        query: "SELECT sensor, value FROM flow"
       - type: vrl
         statement: "."
```

**三、程序跑完行数出乎意料。**
程序逐行运行，但一个输入批次仍**最多**产出一个输出批次：结果是对象数组时会展开成连续多行（2 行输入、首行产出两个对象 → 一个 3 行批次）；每个结果必须是对象或对象数组。下游 SQL 聚合因此仍把整批当一个聚合看——为它设计，而不是假设行对行输出。
