---
components: [text_chunk]
description: Split a UTF-8 text column into overlapping chunks and expand each input row into one row per chunk.
---

# Text Chunk

The `text_chunk` processor splits a UTF-8 (or LargeUtf8) text column into chunks and expands each incoming row into one output row per chunk. All input columns — including source metadata columns (`__meta_*`) — are copied verbatim onto every emitted chunk row, and three columns are appended: `chunk` (`Utf8`), `chunk_index` (`UInt32`, 0-based), and `chunk_count` (`UInt32`, total chunks for that row).

It pairs directly with the [embedding processor](./embedding.md) and vector outputs such as [Qdrant](../3-outputs/qdrant.md), [Milvus](../3-outputs/milvus.md), or [pgvector](../3-outputs/pgvector.md) so long documents can be indexed at controllable retrieval granularity without an offline pre-chunking step.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | `text_chunk` |
| field | string | yes | — | Name of the input UTF-8 / LargeUtf8 column to split. |
| chunk_field | string | no | `chunk` | Name of the appended chunk text column (`Utf8`). |
| index_field | string | no | `chunk_index` | Name of the appended 0-based chunk index column (`UInt32`). |
| count_field | string | no | `chunk_count` | Name of the appended total chunk count column (`UInt32`). |
| chunk_size | integer | no | `1000` | Maximum characters (Unicode scalar values) per chunk, `1..=100000`. |
| chunk_overlap | integer | no | `100` | Overlapping character count between adjacent chunks; must satisfy `0 <= chunk_overlap < chunk_size`. |
| strategy | string | no | `recursive` | Splitting strategy: `recursive` (separator priority) or `fixed` (character window). |
| separators | string[] | no | `["\n\n", "\n", "。", ". ", " "]` | Ordered separator list for `recursive` splitting. Must be non-empty and contain no empty strings when set. |
| trim | boolean | no | `true` | Trim leading/trailing whitespace on chunks and discard chunks that become empty. |
| max_chunks_per_row | integer | no | `1024` | Upper bound on chunks emitted per input row (`1..=100000`). Exceeding this triggers a row-level error to prevent runaway expansion. |

## Splitting strategies

- **`recursive` (default)**: splits by `separators` in priority order (retaining each separator at the tail of its preceding segment), greedily merges adjacent pieces up to `chunk_size`, descends to the next separator whenever a single segment still exceeds `chunk_size`, falls back to a character window once separators are exhausted, and finally applies `chunk_overlap` from the preceding chunk's tail while guaranteeing every chunk stays within `chunk_size`.
- **`fixed`**: slides a character window of length `chunk_size` across the Unicode scalar values of the input, stepping forward by `chunk_size - chunk_overlap` characters each time (always advancing by at least 1 character).

All slicing operates on Unicode scalar values (`char`), never raw byte offsets — CJK text and multi-byte emoji are never split mid-codepoint. Note that `text_chunk` is character- and separator-based, not tokenizer- or semantic-boundary-based.

## Row expansion and error semantics

- **Short text** (`chars <= chunk_size`): emits 1 row with `chunk_index = 0`, `chunk_count = 1`.
- **Empty rows**: empty strings — and whitespace-only strings when `trim: true` — emit 0 rows (equivalent to filtering that row out).
- **Null rows and `max_chunks_per_row` overflow**: follow the structured-DLQ row-error protocol (`__arkflow_row_error`, injected by the kernel via `on_error`):
  - Under `on_error: dlq`, `drop`, or `error_column`, the offending input row emits no chunks and is marked once in `__arkflow_row_error` (with null chunk columns) so the kernel routes, drops, or annotates it while other rows continue unaffected.
  - Without `on_error` (or with `on_error: fail`), the batch fails immediately with `Error::Process` naming the row index and reason.
- **Configuration / schema errors**: a missing `field` column or non-UTF-8 column fails the entire batch under every policy.
- **Stateless & backpressure**: pure in-batch transformation returning `ProcessResult::Single`; carries no cross-batch state and settles source acknowledgements through the standard kernel path.

## Example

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

### Complete Pipeline Example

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

The runnable example lives in [`examples/text_chunk_example.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/text_chunk_example.yaml).

## Related pages

- [Recipe: incremental document indexing](/docs/build/recipes/incremental-doc-indexing)
- [Embedding processor](./embedding.md)
- [LLM processor](./llm.md)
- [Dead Letter Queues](/docs/build/dead-letter-queues)
