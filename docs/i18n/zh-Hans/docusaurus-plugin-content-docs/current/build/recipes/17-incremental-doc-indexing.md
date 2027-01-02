---
sidebar_position: 17
description: 用 text_chunk 切分 Kafka JSON 文档流，按并发与指定维度向量化，并幂等写入 Qdrant（附 Milvus / pgvector 变体）。
---

<TrackMark track="ai-rag" />

# 实战配方：实时文档增量索引

**目标。** 把 Kafka 持续流入的原始文档（`{doc_id, title, text}`）实时切分为带重叠的文本块，并发向量化并幂等写入向量库——支持重放收敛、单行异常 DLQ 隔离以及分块元数据入 payload。

**前置条件。**

- 持续写入 JSON 文档（含 `doc_id`、`title`、`text` 字段）的 Kafka topic。
- OpenAI 兼容的 embeddings 端点（`api_base` 与 `${env:EMBEDDING_API_KEY}`）。
- 可达的向量库（Qdrant `:6333`，或 Milvus / PostgreSQL + pgvector），且集合维度与模型配置 `dimensions` 一致（如 `1536`）。

## 管道结构

```text
Kafka (json codec -> Arrow 列, on_error: dlq)
  -> text_chunk (field: text, chunk_size: 800, chunk_overlap: 80, on_error: dlq)
  -> sql (chunk_id = arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8'))
  -> embedding (field: chunk, concurrency: 2, dimensions: 1536, rate_limit, circuit_breaker)
  -> qdrant (id_field: chunk_id, payload_fields: [doc_id, title, chunk_index, chunk_count, chunk])
```

核心原语要点：

- **Kafka `json` 编解码器**直接把 JSON 消息解码为 Arrow 列（`doc_id`、`title`、`text`）并支持行级解码隔离（`codec.on_error: dlq`），因此无需再加 `json_to_arrow`（仅当输入不含编解码器、直接输出二进制 `__value__` 列时才需要 `json_to_arrow`，如 `memory` 输入）。
- **`text_chunk`** 将每篇文档展开为 `1..=max_chunks_per_row` 个块行，原样保留 `doc_id`、`title` 与 `__meta_*` 列，并追加 `chunk`、`chunk_index`、`chunk_count`。空值行或超 `max_chunks_per_row` 行在 `on_error: dlq` 下按行隔离进入 `error_output`。
- **Qdrant 兼容的确定性 UUID `chunk_id`**：Qdrant 仅接受无符号 64 位整数或 UUID 字符串作为点 ID，且 `qdrant` 输出要求 ID 列为 `Utf8`/`LargeUtf8`。用 `md5(...)` 对 `(doc_id, chunk_index)` 做确定性哈希并显式 `arrow_cast(..., 'Utf8')`（从 DataFusion 默认返回的 `Utf8View` 转换）即可生成 Qdrant 合法的 32 位十六进制 UUID 字符串，保证 Kafka 重放或重启恢复时按主键覆盖同一点，不产生重复向量。
- **`embedding`** 开启单工作线程 `concurrency: 2` 保序并发、透传 `dimensions: 1536`（供可截断模型使用），并通过 `rate_limit` 与 `circuit_breaker` 保护上游配额与稳定性。

## 完整配置

完整可离线校验的配置文件位于
[`examples/recipe_17_incremental_doc_indexing.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/recipe_17_incremental_doc_indexing.yaml)
（清单注册名 `recipe-17-incremental-doc-indexing`）。

```yaml validate=full
logging:
  level: info

streams:
  - id: doc-incremental-index
    input:
      type: kafka
      brokers:
        - localhost:9092
      topics:
        - docs.articles
      consumer_group: arkflow-doc-indexer
      start_from_latest: false
      codec:
        type: json
        on_error: dlq
    pipeline:
      thread_num: 4
      processors:
        - type: text_chunk
          field: text
          chunk_field: chunk
          index_field: chunk_index
          count_field: chunk_count
          chunk_size: 800
          chunk_overlap: 80
          strategy: recursive
          trim: true
          max_chunks_per_row: 1024
          on_error: dlq
        - type: sql
          query: "SELECT *, arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8') AS chunk_id FROM flow"
        - type: embedding
          api_base: "http://localhost:9997/v1"
          model: "text-embedding-3-small"
          api_key: "${env:EMBEDDING_API_KEY:-}"
          field: chunk
          batch_size: 32
          concurrency: 2
          dimensions: 1536
          rate_limit:
            requests_per_minute: 300
            tokens_per_minute: 200000
            max_wait_ms: 30000
          circuit_breaker:
            failure_threshold: 5
            cooldown_ms: 30000
            half_open_max_calls: 1
    output:
      type: qdrant
      url: "http://localhost:6333"
      collection: doc_chunks
      vector_field: embedding
      id_field: chunk_id
      payload_fields:
        - doc_id
        - title
        - chunk_index
        - chunk_count
        - chunk
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
```

## 其他向量库变体

### Milvus 变体

将 `output` 替换为以下配置即可写入以 `chunk_id`（`VARCHAR`）为主键、向量字段为 `embedding`（`FLOAT_VECTOR(1536)`），且 schema 包含 JSON 类型 `payload` 字段（默认 `payload_field: payload`，或启用 Milvus 动态字段——参见 [Milvus 输出](/zh-Hans/docs/components/outputs/milvus)）的 Milvus 集合：

```yaml validate=fragment wrap=output
output:
  type: milvus
  url: "http://localhost:19530"
  collection: doc_chunks
  vector_field: embedding
  id_field: chunk_id
```

### pgvector 变体

将 `output` 替换为以下配置即可 upsert 到 PostgreSQL 表 `(chunk_id TEXT PRIMARY KEY, embedding vector(1536), payload JSONB)`：

```yaml validate=fragment wrap=output
output:
  type: pgvector
  url: "postgres://arkflow:${env:PGPASSWORD:-}@localhost:5432/rag"
  table: doc_chunks
  vector_field: embedding
  id_field: chunk_id
```

## 幂等重放、文档更新与规模建议

- **不可变文档 vs 缩减更新**：确定性主键 `chunk_id = arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8')` 仅对**只追加/不可变文档**（或分块数不变的覆盖更新）保证幂等收敛。由于 `qdrant`/`milvus`/`pgvector` 输出只执行 upsert，**若可变文档更新后从 3 块缩减为 1 块，旧的索引 1 和 2 仍会残留在向量库中**。处理可变缩减文档时，需在重索引前按 `doc_id` 过滤删除旧点位，或在哈希前缀中引入文档版本（如 `md5(concat(doc_version, '#', doc_id, '#', cast(chunk_index as varchar)))`）并异步清理旧版本。
- **展开规模控制**：在 `strategy: fixed` 下，文档会展开为 `ceil((chars - overlap) / (chunk_size - overlap))` 行；而在 `strategy: recursive` 下，按分隔符切分可能产生更短的块，因此实际行数可能多于该固定窗口估算值（受 `max_chunks_per_row` 封顶）。请据此合理设置 `max_chunks_per_row` 兜底，避免异常超大载荷打爆内存或预算。
- **Token 预算口径**：`tokens_per_minute` 优先按供应商返回的 `usage.total_tokens` 结算，缺失时按客户端近似 `ceil(chars / 4)` 估算；多工作线程与并发嵌入批次请求（每批最多含 `batch_size` 个分块）可能产生最多 `thread_num × concurrency × 单次批请求最大用量` 的瞬时超支。

## 验证步骤

1. 离线校验配置：
   ```bash
   ./target/release/arkflow --config examples/recipe_17_incremental_doc_indexing.yaml --validate
   ```
2. 向 `docs.articles` 发送包含多段落的 JSON 文档。
3. 检查 Qdrant 点位（或配合 [vector_search](/zh-Hans/docs/components/processors/vector-search) 检索），确认 payload 携带 `doc_id`、`title`、`chunk_index`、`chunk_count` 与 `chunk`。

## 相关页面

- [Text Chunk 处理器](/zh-Hans/docs/components/processors/text_chunk)
- [Embedding 处理器](/zh-Hans/docs/components/processors/embedding)
- [Qdrant 输出](/zh-Hans/docs/components/outputs/qdrant)
- [实战配方：向量 RAG 管道](./13-vector-rag-pipeline.md)
- [实战配方：带 Token 预算与熔断降级的在线 RAG 问答](./19-governed-rag-qa.md)
