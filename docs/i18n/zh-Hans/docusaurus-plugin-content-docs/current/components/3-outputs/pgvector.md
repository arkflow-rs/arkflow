---
components: [pgvector]
description: ArkFlow pgvector 输出组件。
---

<TrackMark track="ai-rag" />

# pgvector

`pgvector` 输出(Output)将每个批次(Batch)的行 UPSERT 到启用了 [pgvector](https://github.com/pgvector/pgvector) 扩展的 PostgreSQL 表中。它与 [embedding 处理器](/zh-Hans/docs/components/processors/embedding)配合使用,让现有的 Postgres 直接充当向量存储——无需单独部署向量数据库。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `pgvector` |
| url | string | yes | — | Postgres 连接字符串。支持 [secret 引用](/zh-Hans/docs/reference/configuration#secret-references)。 |
| table | string | yes | — | 目标表(必须已存在)。 |
| vector_field | string | no | `embedding` | 存放向量的列(Float32 组成的 `FixedSizeList`/`List`)。 |
| id_field | string | no | — | 用作 UPSERT 冲突键的列(整数或字符串)。省略时写入普通 INSERT。 |
| payload_field | string | no | `payload` | 接收其余所有列(按行打包为 JSON 对象)的 jsonb 列。设为 `""` 可禁用。 |
| max_connections | integer | no | `4` | 连接池(connection pool)大小。 |
| timeout_ms | integer | no | `30000` | 连接池获取/连接超时。 |

## 表与 SQL 形态

表结构由你自行管理。对于下面的示例:

```sql
CREATE TABLE documents (
  doc_id BIGINT PRIMARY KEY,
  embedding vector(768),
  payload jsonb
);
```

批次产生参数化 INSERT 语句并按块发送,保证每条语句不超过 Postgres 的 65,535 绑定上限;向量以文本形式绑定并显式 `::vector` 转换,payload 则以 `::jsonb` 转换:

```sql
INSERT INTO "documents" ("doc_id", "embedding", "payload")
VALUES ($1, $2::vector, $3::jsonb)
ON CONFLICT ("doc_id") DO UPDATE
SET "embedding" = EXCLUDED."embedding", "payload" = EXCLUDED."payload"
```

:::note
每次 `write_batch` 调用——即一次刷写——在**覆盖其全部消息的单个 Postgres 事务**内提交:其消息先做本地前置校验(任何一条消息的数据错误都会让该次刷写失败,且不执行任何 SQL),随后该次调用的所有分片都在**同一个事务**内执行。提交发出前的失败会整体回滚,数据库中零行可见。提交步骤本身出错(超时或连接中断)则结局未知:事务可能已经提交——请把刷写当作 at-least-once 处理。
设置了 `id_field` 时,目标列必须带有唯一/PK 约束——重放批次会覆盖同一批行(对至少一次 at-least-once 语义友好),同一刷写内的重复 id 只保留末行。未设置 `id_field` 时,刷写仍保证提交点之前无半批可见,但提交步骤出错(提交可能已生效)或提交后、源位点确认前崩溃引发的重放会追加重复行——普通 INSERT 没有可收敛的主键。流与表的 `vector(n)` 列之间维度不匹配会失败,并暴露 Postgres 的错误信息。
:::

### 批次原子性与幂等性 {#batch-atomicity-and-idempotency}

一次 `write_batch` 以**行级 `INSERT … ON CONFLICT` upsert,而非单个原子事务**
的方式执行:这些语句以普通 autocommit 语句运行(没有外层事务),中途失败时
更早的行已生效。该批次随后**不会确认**,因此 source 在恢复后重投整个批次。
幂等性以行 id 为单位,而不是以批次为单位:

- `id_field` 有唯一/PK 约束支撑时,重新应用批次会覆盖相同的行——最终结果
  收敛(对至少一次投递友好)。
- 未设置 `id_field` 时,每次重投都会追加新行——每次重试都会产生重复。
  流式摄入应始终设置 id 列。

本版本没有跨输出或批次级事务;需要 all-or-nothing 语义的消费者必须在下游按
行 id 去重(或在自己的事务装载器中包装该表)。

## 示例

```yaml validate=fragment wrap=output
output:
  type: "pgvector"
  url: "postgres://postgres:${env:PG_PASSWORD:-}@localhost:5432/vectors"
  table: "documents"
  vector_field: "embedding"
  id_field: "doc_id"
```

### 完整流水线示例

```yaml validate=full
logging:
  level: info

streams:
  - id: docs-to-postgres
    input:
      type: memory
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:OPENAI_API_KEY:-}"
          field: "text"
    output:
      type: pgvector
      url: "postgres://postgres:${env:PG_PASSWORD:-}@localhost:5432/vectors"
      table: "documents"
      vector_field: "embedding"
      id_field: "doc_id"
```

## 针对真实数据库测试

工作区测试套件中包含一个默认忽略(ignored)的集成测试,需要带有 pgvector 扩展的真实 Postgres:

```bash
docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg16
cargo test -p arkflow-plugin --lib output::pgvector -- --ignored
```

## 错误行为

写入失败与 SQL 输出遵循同一分类:暂态传输失败(连接断开,SQLSTATE 类 `08`/`40`/`57`,连接数超限)以 `Disconnection` 上报;确定性失败(语法、约束、向量/id 抽取)以 `Process` 上报。运行期连接失败上报 `Connection`。
