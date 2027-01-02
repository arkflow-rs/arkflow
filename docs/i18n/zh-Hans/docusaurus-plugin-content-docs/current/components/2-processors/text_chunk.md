---
components: [text_chunk]
description: 将 UTF-8 文本列切分为带重叠的块，并把每行输入展开为多行输出。
---

# Text Chunk

`text_chunk` 处理器（processor）将输入批次（Batch）的 UTF-8（或 LargeUtf8）文本列按行切分为多个块，并展开为多行输出：对每一行输入产出 `chunk_count` 行，所有输入列（含 `__meta_*` 源元数据列）原样复制到每个块行，同时追加三列：`chunk`（`Utf8`，块文本）、`chunk_index`（`UInt32`，从 0 起）与 `chunk_count`（`UInt32`，该行总块数）。

它可直接与 [embedding 处理器](/zh-Hans/docs/components/processors/embedding)及 [Qdrant](/zh-Hans/docs/components/outputs/qdrant)、[Milvus](/zh-Hans/docs/components/outputs/milvus)、[pgvector](/zh-Hans/docs/components/outputs/pgvector) 等向量输出组合，无需离线预切分即可按可控粒度实时入库。

## 配置

| Field | Type | Required | Default | 描述 |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `text_chunk` |
| field | string | yes | — | 输入 UTF-8 / LargeUtf8 文本列名。 |
| chunk_field | string | no | `chunk` | 追加的块文本列名称（`Utf8`）。 |
| index_field | string | no | `chunk_index` | 追加的 0 起始块序号列名称（`UInt32`）。 |
| count_field | string | no | `chunk_count` | 追加的该行总块数列名称（`UInt32`）。 |
| chunk_size | integer | no | `1000` | 每块最大字符数（Unicode 标量值），域 `1..=100000`。 |
| chunk_overlap | integer | no | `100` | 相邻块重叠字符数；必须满足 `0 <= chunk_overlap < chunk_size`。 |
| strategy | string | no | `recursive` | 分块策略：`recursive`（按分隔符优先级递归）或 `fixed`（固定字符窗口）。 |
| separators | string[] | no | `["\n\n", "\n", "。", ". ", " "]` | `recursive` 策略的分隔符优先级列表。配置时不可为空数组，且不可含空字符串。 |
| trim | boolean | no | `true` | 裁剪每块首尾空白并丢弃裁剪后为空的块。 |
| max_chunks_per_row | integer | no | `1024` | 单行最多产出的块数上界（`1..=100000`）。超限触发行级错误，防止异常长文本放大批次。 |

## 分块策略

- **`recursive`（默认）**：按 `separators` 优先级切分（保留分隔符在前片段尾），在 `chunk_size` 内贪心合并相邻片段；单个片段仍超限时递归下一级分隔符；分隔符耗尽后按字符窗口硬切；最后应用 `chunk_overlap`（从上一块末尾回退至多 `chunk_overlap` 字符作为下一块前缀，并保证每块不超过 `chunk_size`）。
- **`fixed`**：按 Unicode 标量值（`char`）滑动固定字符窗口，每步前进 `chunk_size - chunk_overlap` 个字符（至少前进 1 字符）。

所有切分严格按 Unicode 标量值边界进行，绝不按字节切断中文字符或 emoji。注意：`text_chunk` 属于字符与分隔符级切分，不内置分词器，也不做跨行/跨批的语义会话切分。

## 行展开与错误语义

- **短文本**（字符数 ≤ `chunk_size`）：产出 1 行，`chunk_index = 0`、`chunk_count = 1`。
- **空串行**：空字符串（以及 `trim: true` 时的纯空白串）不产出任何行（等价过滤）。
- **null 行与超 `max_chunks_per_row` 行**：走结构化 DLQ 行级错误协议（`__arkflow_row_error`，由内核通过 `on_error` 注入）：
  - 在 `on_error: dlq`、`drop` 或 `error_column` 下，异常行不产出块，仅以单行标记 `__arkflow_row_error`（块列为 null），交由内核路由/丢弃/标注，其余行不受影响。
  - 未配置 `on_error` 或配置为 `fail` 时，返回包含行号与原因的 `Error::Process`，整批失败。
- **配置级错误**：`field` 列缺失或非 UTF-8 属于整批失败，任何策略下均返回 `Error::Process`。
- **无状态与背压**：纯批内转换，返回 `ProcessResult::Single`，沿用内核标准 ack 结算与背压通道。

## 示例

```yaml validate=fragment wrap=processors
- type: "text_chunk"
  field: "text"
  chunk_field: "chunk"
  index_field: "chunk_index"
  count_field: "chunk_count"
  chunk_size: 800
  chunk_overlap: 80
  strategy: "recursive"
  trim: true
  max_chunks_per_row: 1024
```

### 完整管道示例

```yaml validate=full
logging:
  level: info

streams:
  - id: text-chunk-demo
    input:
      type: memory
      messages:
        - |
          {"doc_id": "doc-1", "text": "ArkFlow is a high-performance Rust stream processing engine.\n\nIt supports AI-native primitives such as streaming text chunking, governed LLM/embedding calls, and structured output validation."}
          {"doc_id": "doc-2", "text": "Short documents pass through as a single chunk."}
    pipeline:
      thread_num: 2
      processors:
        - type: json_to_arrow
        - type: text_chunk
          field: text
          chunk_size: 80
          chunk_overlap: 16
          strategy: recursive
          on_error: dlq
    output:
      type: stdout
    error_output:
      type: stdout
```

完整可校验示例位于 [`examples/text_chunk_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/text_chunk_example.yaml)。

## 相关页面

- [实战配方：实时文档增量索引](/zh-Hans/docs/build/recipes/incremental-doc-indexing)
- [Embedding 处理器](/zh-Hans/docs/components/processors/embedding)
- [LLM 处理器](/zh-Hans/docs/components/processors/llm)
- [死信队列](/zh-Hans/docs/build/dead-letter-queues)
