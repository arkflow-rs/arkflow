---
sidebar_position: 2
description: 把 Kafka Connect 流水线迁移到 ArkFlow——连接器映射、配置转换与验收。
---

# 从 Kafka Connect 迁移

Connect 流水线用逐记录转换在系统之间搬运记录。同样的形态可以映射到 ArkFlow:
连接器的 source 变成 ArkFlow 输入，sink 变成输出，SMT(Single Message
Transform)变成 processor。你额外获得的是状态（窗口、连接）、SQL，以及
引擎级的投递语义。

## 前置条件

- 清点每个 Connect 连接器：source/sink、topic、序列化(JSON/Avro/Protobuf +
  Schema Registry)，以及链上每个 SMT。
- 记录你依赖的投递行为：Connect source 连接器以自己的方式提交 offset;
  ArkFlow 给你的是至少一次，带 WAL/checkpoint 选项（参见
  [投递语义](/zh-Hans/docs/build/delivery-semantics))。

## 连接器 → 组件映射

| Kafka Connect | ArkFlow 组件 |
| --- | --- |
| `KafkaSourceConnector` / Kafka sink | [Kafka 输入](/zh-Hans/docs/components/inputs/kafka) / [Kafka 输出](/zh-Hans/docs/components/outputs/kafka) |
| JDBC source/sink | [SQL 输入](/zh-Hans/docs/components/inputs/sql) / [SQL 输出](/zh-Hans/docs/components/outputs/sql)（UPSERT） |
| Debezium source | Kafka 输入 + [debezium_json codec](/zh-Hans/docs/components/codecs/debezium)——见 [CDC 配方](/zh-Hans/docs/build/recipes/cdc-debezium) |
| S3 / file sink | 如要向 S3 兼容存储中的已有 Iceberg 表追加数据，使用 [Iceberg 输出](/zh-Hans/docs/components/outputs/iceberg)。没有可写入任意 S3 对象或本地文件的内置输出；[file 输入](/zh-Hans/docs/components/inputs/file) 只负责读取。 |
| Elasticsearch sink | 面向 ES REST API 的 [HTTP 输出](/zh-Hans/docs/components/outputs/http) |
| HTTP source/sink | [HTTP 输入](/zh-Hans/docs/components/inputs/http) / [HTTP 输出](/zh-Hans/docs/components/outputs/http) |
| MongoDB sink | [MongoDB 输出](/zh-Hans/docs/components/outputs/mongodb) |
| Redis sink | [Redis 输出](/zh-Hans/docs/components/outputs/redis) |

没有直接对应物的连接器是查看[组件目录](/zh-Hans/docs/components)或写一个小
插件的信号——不要强行映射。

## SMT → processor 映射

| SMT | ArkFlow processor |
| --- | --- |
| `LowerCaseFieldName` / rename | [SQL](/zh-Hans/docs/components/processors/sql)（`SELECT a AS b, ...`）或 [JSON](/zh-Hans/docs/components/processors/json) |
| `InsertField` / `TimestampConverter` | 带表达式的 [SQL](/zh-Hans/docs/components/processors/sql) |
| `Filter` / `MatchesField` | [SQL](/zh-Hans/docs/components/processors/sql) `WHERE` |
| `Flatten` | [SQL](/zh-Hans/docs/components/processors/sql)（struct 展开）或 [VRL](/zh-Hans/docs/components/processors/vrl) |
| `Cast` | [SQL](/zh-Hans/docs/components/processors/sql) `CAST` |
| 脚本/自定义逻辑 | [Python](/zh-Hans/docs/components/processors/python) 或 [VRL](/zh-Hans/docs/components/processors/vrl) |

## 序列化

- **JSON**:`json` codec——通常是默认；无需额外配置。
- **带 Schema Registry 的 Avro/Protobuf**:
  [schema-registry codec](/zh-Hans/docs/components/codecs/schema-registry)
  按 subject 解码；参见已登记的 `schema-registry` 示例。
- **Debezium 信封**:`debezium_json` codec 产出业务列加 `op`/`ts_ms` 元数据
  ——完整配置见 [CDC 配方](/zh-Hans/docs/build/recipes/cdc-debezium)。

## 转换后的配置

`postgres → Debezium → Kafka topic orders → JDBC sink` 的 Connect 流水线变成
两个 ArkFlow 配置（或一个 Hub job）:CDC 写入 Kafka 的生产侧（见 Debezium
配方），以及消费侧：

```yaml validate=fragment wrap=input
input:
  type: kafka
  brokers: ["localhost:9092"]
  topics: ["shop.users"]
  consumer_group: arkflow-cdc
  start_from_latest: false
  codec:
    type: debezium_json
```

```yaml validate=fragment wrap=output
output:
  type: sql
  output_type:
    type: postgres
    uri: "postgres://user:${secret:PG_PASSWORD:-}@db:5432/app"
  table_name: users
  upsert: true
  upsert_keys: ["id"]
```

`upsert_keys` 让 sink 幂等——这是 Connect offset 记账的至少一次对应物。

## 验收

1. 让两条流水线在重放窗口内并行运行；对比 sink 行数与若干 key 的校验和。
2. 在流中途 kill ArkFlow 进程，验证恢复后在 sink 处无缺口（至少一次的重复是
   预期的——确认 UPSERT 吸收了它们）。
3. 对比 `error_output`/DLQ 流量与 Connect 死信队列的行为。

## 不支持的场景

在迁移计划中明确说明：

- 带自有事务语义的 Connect 连接器无法 1:1 映射；ArkFlow 的保证是至少一次
  （外加事务型 Kafka 输出）。
- Debezium 式增量快照未内建；快照表请先用 SQL 输入批量装载，再接 CDC。
- Connect 的分布式 worker rebalance 没有对应物；ArkFlow 通过消费者组与 job
  放置扩展。

## 相关页面

- [对比](/zh-Hans/docs/about/comparison)
- [CDC 配方](/zh-Hans/docs/build/recipes/cdc-debezium)
- [重放与回填](/zh-Hans/docs/operate/replay-and-backfill)
- [投递与持久化](/zh-Hans/docs/build/delivery-semantics)
