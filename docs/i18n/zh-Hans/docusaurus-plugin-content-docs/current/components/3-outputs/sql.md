---
components: [output/sql]
description: ArkFlow 文档页面。
---

# SQL

SQL 输出（Output）将记录批量插入 MySQL 或 PostgreSQL 数据库。每一行都从 Arrow 转换为带类型的 SQL 值，并通过单条参数化语句插入。可选的 upsert 模式将插入变为幂等（idempotent）写入（`ON DUPLICATE KEY UPDATE` / `ON CONFLICT DO UPDATE`）。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | 固定值 `"sql"` |
| output_type | object | yes | — | 数据库驱动与连接设置（见下文）。 |
| table_name | string | yes | — | 目标表。可带模式限定（`analytics.events`）；见「标识符引用」。 |
| upsert | boolean | no | `false` | 使用 upsert 而非普通插入。 |
| upsert_keys | string[] | yes (if `upsert`) | — | 用作 upsert 冲突目标的列。 |

### output_type

`output_type` 是一个带标签对象（由其 `type` 字段选择）。支持的驱动：`mysql` 与 `postgres`。

#### mysql

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `mysql`。 |
| uri | string | yes | — | MySQL 连接 URI（例如 `mysql://user:pass@host:3306/db`）。 |
| ssl | object | no | — | 可选的 SSL 配置（见下文）。 |

#### postgres

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `postgres`。 |
| uri | string | yes | — | PostgreSQL 连接 URI（例如 `postgres://user:pass@host:5432/db`）。 |
| ssl | object | no | — | 可选的 SSL 配置（见下文）。 |

### ssl

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| ssl_mode | string | yes | — | SSL 模式（`disable`、`prefer`、`require`、`verify_ca` 或 `verify_full`）。 |
| root_cert | string | no | — | 根 CA 证书路径。 |
| client_cert | string | no | — | 客户端证书路径。 |
| client_key | string | no | — | 客户端私钥路径。 |

## 标识符引用

输出会把列名、`upsert_keys` 与表名写入 SQL 文本，因此每一个都按目标方言加引号——MySQL 使用反引号，PostgreSQL 使用双引号——嵌入的引号字符翻倍转义。列名取自批次（Batch）模式，可能由数据推断而来：名为 `a"b` 或 ``a`b`` 的字段(或恰好含有 `); DROP TABLE …; --` 的字段）会作为该单独的（名字古怪的）列写入，绝不会改变语句结构。

`table_name` 可以带模式限定（`analytics.events`）；每个以点分隔的部分各自加引号：

- 未加引号的部分与其所替代的未加引号标识符行为一致：在 PostgreSQL 上折叠为小写（`Events` 指向表 `events`），在 MySQL 上保留大小写。
- 已用该方言引号字符写出的部分原样使用（PostgreSQL 上 `analytics."Events"` 指向名为 `Events` 的表）。

无法按此方式解读的 `table_name`——空段（`a..b`）、未闭合的引号、闭合引号之后的文本或 NUL 字节——会在输出构建时失败，错误信息指名 `table_name`（因此 `--validate` 会报告它）。含 NUL 字节的列名会使写入失败，错误信息指名该列。

## 示例

### MySQL

```yaml validate=fragment wrap=output
output:
  type: "sql"
  output_type:
    type: "mysql"
    uri: "mysql://user:password@mysql-server:3306/analytics"
  table_name: "events"
```

### PostgreSQL

```yaml validate=fragment wrap=output
output:
  type: "sql"
  output_type:
    type: "postgres"
    uri: "postgres://user:pass@localhost:5432/production"
  table_name: "metrics"
```

### 使用 SSL 的 PostgreSQL

```yaml validate=fragment wrap=output
output:
  type: "sql"
  output_type:
    type: "postgres"
    uri: "postgres://user:pass@postgres:5432/app"
    ssl:
      ssl_mode: "verify_full"
      root_cert: "/etc/ssl/certs/pg-root.crt"
      client_cert: "/etc/ssl/client.crt"
      client_key: "/etc/ssl/client.key"
  table_name: "daily_stats"
```

### PostgreSQL upsert

```yaml validate=fragment wrap=output
output:
  type: "sql"
  output_type:
    type: "postgres"
    uri: "postgres://user:pass@localhost:5432/production"
  table_name: "events"
  upsert: true
  upsert_keys: ["id"]
```

## Upsert 语义

设置 `upsert: true` 后，插入变为幂等写入：当某行的 `upsert_keys` 与现有行冲突时，更新非键列，而不是追加重复行。

- PostgreSQL: `INSERT ... ON CONFLICT ("id") DO UPDATE SET "col" = EXCLUDED."col", ...`
- MySQL: `INSERT ... ON DUPLICATE KEY UPDATE \`col\` = VALUES(\`col\`), ...`

冲突检测依赖目标表的主键/唯一索引与 `upsert_keys` 匹配。如果每一列都是 upsert 键，则这些键自身被赋值（即空更新），以保证语句有效。正是这种吸收重复行的行为，使 SQL 输出适合在恢复后重放的精确一次（exactly-once）风格的流水线（Pipeline）。

## 注意事项

- 支持的列类型：Utf8、Boolean;`Int8`/`Int16`/`Int32`/`Int64`（统一以 i64 绑定）;`UInt8`/`UInt16`/`UInt32`/`UInt64`（内部统一拓宽为 u64；各数据库的处理方式见下文）;`Float32`/`Float64`（统一以 f64 绑定）;`Date32`/`Date64`（ISO 日期字符串）与任意单位的 `Timestamp`（RFC3339 字符串）。其他 Arrow 类型会被拒绝，错误信息指明列名与类型。
- 配置 `codec` 会在构建期被拒绝：SQL 写入按类型化列绑定参数，无法消费编码后的字节。
- 无符号整数：MySQL 以 u64 绑定；PostgreSQL 对不超过 `i64::MAX` 的值以 i64 绑定，对更大的值生成精确的 `numeric` 字面量，不会回绕成负数。超过 `i64::MAX` 的值无法写入 PostgreSQL 的 `BIGINT` 列；应使用精度足够的 `NUMERIC` 列，例如可容纳整个 `UInt64` 范围的 `NUMERIC(20,0)`。
- `close()` 显式关闭数据库连接，而不是留给对象析构。
- 标识符引用遵循各自方言并转义嵌入的引号；见上文「标识符引用」。
- `upsert: true` 要求 `upsert_keys` 列表非空且无重复；违规会在配置加载时、流（Stream）启动之前被拒绝。
- `upsert_keys` 列必须存在于传入批次（Batch）模式中，否则写入失败并报错。
- 错误行为：写入失败会被分类——暂态传输失败（连接断开，SQLSTATE 类 `08`/`40`/`57`，连接数超限，MySQL 错误号 2006/2013）以 `Disconnection` 上报；确定性失败（语法、约束、类型错误）以 `Process` 上报。运行期连接失败上报 `Connection`；连接串本身非法仍上报 `Config`。
