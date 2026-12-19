---
components: [processor/sql]
description: ArkFlow documentation page.
---

# SQL

SQL 处理器对每个到达的批次运行一条 DataFusion 查询。批次注册为临时表（默认表名 `flow`），于是过滤、投影、对小维度表的 join、整批聚合，都只差一条 `query` 字符串。

## 什么时候用（以及什么时候别用）

SQL 是目录里杠杆最高的处理器：过滤、投影、join、聚合——声明式、带计划缓存、一路列式。变换能描述成"对当前批次的一条查询"时，就用它。

认清两条边界。**边界一——批次作用域。** 每条查询只看到一个批次，不多不少：`GROUP BY` 在批次内聚合，不跨流。反模式：

```yaml validate=fragment wrap=processors
pipeline:
  processors:
    - type: json_to_arrow
    - type: sql
      query: "SELECT count(*) AS running_total FROM flow"
      # NOT a running total — one count per batch, reset every batch.
      # Streaming accumulation needs a Job window/aggregate operator.
```

**边界二——计划稳定性。** 分析/优化后的计划按 schema 缓存，这也是下一节关于 `now()` 规则的由来。

## 配置

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | `sql` |
| query | string | 是 | — | 对到达批次执行的 SQL 查询 |
| table_name | string | 否 | `flow` | 查询里引用到达批次的表名 |
| temporary_list | array&lt;object&gt; | 否 | — | 查询可引用的额外临时数据源 |
| pool_size | integer | 否 | `4` | 池化 DataFusion 会话上下文数（历史硬编码值；调大可让更多批次并发查询） |
| memory_limit_bytes | integer | 否 | 不限制 | DataFusion 内存池上限，**按每个池化上下文生效**（所有池的预留总量上限为 `pool_size` × 该值，并非进程内存上限）。内存预留算子——CROSS JOIN 的缓冲侧、hash join、hash 聚合、排序——申请的预留内存超限时返回结构化 resources-exhausted 错误 |
| query_timeout_ms | integer | 否 | 无超时 | 单批次查询截止时间；超时查询被取消并以处理错误呈现，不会挂死 worker |

### 资源边界示例

```yaml validate=fragment wrap=processors
- type: "sql"
  query: "SELECT a.id, d.name FROM flow a JOIN dim d ON a.id = d.id"
  pool_size: 8
  memory_limit_bytes: 536870912   # 512 MiB per pooled context
  query_timeout_ms: 5000
```

:::note
内存上限覆盖的是 DataFusion 池内预留算子。巨大的查询**输出**由处理器流式
收集，在池外——请在源头控制批大小，并为 join/聚合/排序的暂存空间规划
`memory_limit_bytes`，而不是为结果集。CROSS JOIN 缓冲侧超限会立即以结构化
错误失败。即使缓冲侧未超限，庞大的结果集仍可能耗尽进程内存；除了限制输入批大小，还要限制连接结果的行数。
:::

### `temporary_list` 条目

每条登记一个外部源为具名表。

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| name | string | 是 | — | 注册进引擎的临时源名 |
| table_name | string | 是 | — | 该源在 SQL 查询里的表名 |
| key | object | 是 | — | 在临时源里查找数据用的 key |

### `key`

Tagged union（`type` 选变体）：

| 字段 | 类型 | 必填 | 默认 | 说明 |
|-------|------|----------|---------|-------------|
| type | string | 是 | — | `expr` \| `value` |
| expr | string | 否 | — | 对批次逐行求值的表达式（`type: expr`） |
| value | string | 否 | — | 静态字符串值（`type: value`） |

## 最小可跑

```yaml validate=fragment wrap=processors
- type: "sql"
  query: "SELECT id, name, age FROM flow WHERE age > 18"
  table_name: "flow"
```

装进流里（generate 源，离线可跑）：

```yaml validate=full
streams:
  - id: sql-demo
    input:
      type: generate
      context: '{ "id": 1, "name": "chen", "age": 21 }'
      interval: 1s
      batch_size: 2
      count: 2
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT id, name, age FROM flow WHERE age > 18"
        - type: arrow_to_json
    output:
      type: stdout
      append_newline: true
```

```bash
./target/release/arkflow --config sql-demo.yaml --validate && \
./target/release/arkflow --config sql-demo.yaml
```

```text title="stdout — real output"
{"id":1,"name":"chen","age":21}
{"id":1,"name":"chen","age":21}
```

## 同一份数据的四个阶段

四条传感器读数穿过一条 SQL 过滤+投影（HTTP 源，每次请求一条读数）：

| 阶段 | 位置 | 数据的状态 |
| --- | --- | --- |
| 一、接入 | `http` | 四条 JSON 字符串，每次 POST 一个批次 |
| 二、解码 | `json_to_arrow` | `sensor`（Utf8）、`value`（Float64）、`timestamp`（Int64） |
| 三、变换 | `sql` | `SELECT sensor, value FROM flow WHERE value >= 20 ORDER BY value`——19.8 那行被滤掉；排序在批次内生效 |
| 四、投递 | `arrow_to_json` → `stdout` | 排序、投影后的行 |

```text title="stdout — real output"
{"sensor":"temp_1","value":21.5}
{"sensor":"temp_2","value":23.1}
{"sensor":"temp_2","value":24.6}
```

聚合同理、按批生效——[滚动窗口](/zh-Hans/docs/components/buffers/tumbling_window)页用同一数据集演示了按触发的窗口聚合。

## 生产配置

生产流里的 SQL：解码、显式投影的查询（永远别 `SELECT *`——元数据列会跟着走）、死信策略、broker 走 TLS、WAL 兜崩溃窗口：

```yaml validate=full
streams:
  - id: orders-sql-prod
    input:
      type: kafka
      brokers: [broker1.example.com:9094]
      topics: [orders]
      consumer_group: arkflow-orders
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
        - type: sql
          query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
          on_error: dlq
        - type: arrow_to_json
    output:
      type: sql
      output_type:
        type: mysql
        uri: "mysql://orders@db.example:3306/arkflow?ssl-mode=VERIFY_IDENTITY"
      table_name: orders
    error_output:
      type: kafka
      brokers: [dlq-broker.example.com:9094]
      topic:
        type: value
        value: orders-dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

调参前值得知道的性能性质：语句按处理器固定，其分析/优化计划按 worker 上下文缓存、在批次 schema 不变时复用；含 `now()`、`current_date`、`current_time`、`current_timestamp` 的查询跳过优化计划缓存、逐批重新优化，每批看到的是它被处理时的时间。查询跑在小小的 DataFusion `SessionContext` 池上（四个），并发的流水线 worker 因此能并行执行；worker 等空闲上下文最多 10 秒，超时失败。

## 三个 SQL 事故与修复

**一、第一批就报 `Invalid column reference`（或 `not found column`）。**
查询引用了批次没有的列——通常是没过 `json_to_arrow` 的原始 JSON 字节，或只有部分消息携带的字段。

```diff
     processors:
+      - type: json_to_arrow
       - type: sql
         query: "SELECT order_id, amount FROM flow WHERE status = 'PAID'"
```

**二、聚合"每个批次清零"。**
按批作用域是语义不是缺陷。把累积挪进作业：DAG `window`/`aggregate` 算子跨批次持有 keyed 状态、有检查点。（配方：[窗口聚合](/zh-Hans/docs/build/recipes/windowed-aggregation)。）

**三、查询里加了 `now()` 之后，仪表盘的"每秒行数"变平了。**
时间函数让计划缓存失效——每批都重新优化。查询要的是处理时间戳时，从元数据列投影：

```diff
-        - type: sql
-          query: "SELECT value, now() AS processed_at FROM flow"
+        - type: sql
+          query: "SELECT value, __meta_ingest_time AS processed_at FROM flow"
```

## 相关页面

- [SQL 语言参考](/zh-Hans/docs/sql)——完整的 DataFusion 方言。
- [temporary_list join](#temporary_list-条目)——逐批维度查找。
