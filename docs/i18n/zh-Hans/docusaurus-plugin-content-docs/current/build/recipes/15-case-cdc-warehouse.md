---
sidebar_position: 15
description: Case — CDC into an upserting warehouse table with Debezium and ArkFlow.
---

# 案例:CDC 进数仓——Debezium 变更写入 UPSERT 表

端到端流程:源库通过 Debezium 把变更事件写入 Kafka;ArkFlow 解码信封、过滤
真实变更,并把最新行镜像 UPSERT 进数仓表。sink 按键幂等,因此至少一次重放
会收敛。

## 前置条件

- Kafka 上有向 `shop.users` 发布的 Debezium 连接器(信封形状见
  [CDC 配方](/zh-Hans/docs/build/recipes/cdc-debezium))。
- ArkFlow 可达的 PostgreSQL 数仓;目标表以 `id` 为主键。

## 配置

完整配置:[`examples/case_cdc_warehouse.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_cdc_warehouse.yaml)
(manifest 名称 `case-cdc-warehouse`)。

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

```yaml validate=fragment wrap=processors
processors:
  - type: sql
    query: |
      SELECT op, ts_ms, id, name, email
      FROM flow
      WHERE op IN ('c', 'u')
```

```yaml validate=fragment wrap=output
output:
  type: sql
  output_type:
    type: postgres
    uri: "postgres://warehouse:${secret:WAREHOUSE_PASSWORD:-}@db:5432/analytics"
  table_name: users_current
  upsert: true
  upsert_keys: ["id"]
```

说明:

- `debezium_json` codec 会展开信封:业务列来自 `after`(删除时来自
  `before`),另附 `op`、`ts_ms`、`source_db`、`source_table`。
- `WHERE op IN ('c','u')` 只保留插入与更新;删除可以路由到第二条流做墓碑
  处理,或落一个删除标记列。
- `upsert: true` + `upsert_keys: ["id"]` 让表在重投下收敛——正是
  [重放指南](/zh-Hans/docs/operate/replay-and-backfill#downstream-idempotency)
  依赖的幂等性。

## 预期结果

对每条变更事件,数仓中该 `id` 的行反映最新 `after` 镜像;`op`/`ts_ms` 可一并
落表用于审计。对同一 topic 区间跑两遍,得到的表状态相同。

## 验证

1. 在源库插入/更新一行;确认数仓行在流水线延迟内更新。
2. 流中途 kill ArkFlow 并重启,确认数仓行不缺、不旧(重复被 UPSERT 吸收)。
3. 对重放的 offset 区间重跑并对比表校验和——必须一致。

## 相关页面

- [CDC 配方](/zh-Hans/docs/build/recipes/cdc-debezium)
- [重放与回填](/zh-Hans/docs/operate/replay-and-backfill)
- [SQL 输出](/zh-Hans/docs/components/outputs/sql)
- [投递与持久化](/zh-Hans/docs/concepts/delivery-and-durability)
