/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arkflow_core::codec::ROW_ERROR_COLUMN;
use arkflow_core::input::Ack;
use arkflow_core::processor::{Processor, ProcessorBuilder, ProcessorOnError};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, Int64Array, LargeStringArray, StringArray, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::json;

use super::{TextChunkProcessorBuilder, TextChunkStrategy};

fn test_resource() -> Resource {
    Resource {
        temporary: Default::default(),
        input_names: RefCell::new(Default::default()),
    }
}

fn build(config: serde_json::Value) -> Result<Arc<dyn Processor>, Error> {
    TextChunkProcessorBuilder.build(None, &Some(config), &test_resource())
}

fn text_batch(texts: Vec<Option<&str>>) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
    let array = Arc::new(StringArray::from(texts));
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![array]).unwrap(),
    ))
}

fn rich_batch(ids: Vec<i64>, texts: Vec<Option<&str>>, sources: Vec<&str>) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new("doc_id", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true),
        Field::new("__meta_source", DataType::Utf8, false),
    ]));
    let mut batch = MessageBatch::new_arrow(
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(texts)),
                Arc::new(StringArray::from(sources)),
            ],
        )
        .unwrap(),
    );
    batch.set_input_name(Some("docs-input".to_string()));
    Arc::new(batch)
}

struct FlagAck {
    acked: Arc<AtomicBool>,
}

#[async_trait]
impl Ack for FlagAck {
    async fn ack(&self) -> Result<(), Error> {
        self.acked.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn fixed_long_document_produces_exact_chunks_and_overlap() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 1000,
        "chunk_overlap": 100,
        "strategy": "fixed"
    }))
    .unwrap();

    // Distinct 2500-char ASCII string so every overlapping window can be verified.
    let alphabet: Vec<char> = (0..2500)
        .map(|i| char::from(b'a' + (i % 26) as u8))
        .collect();
    let text: String = alphabet.iter().collect();

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let result = rt
        .block_on(processor.process(text_batch(vec![Some(&text)])))
        .unwrap();
    let ProcessResult::Single(output) = result else {
        panic!("expected ProcessResult::Single");
    };
    assert_eq!(output.num_rows(), 3);

    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let indices = output
        .column_by_name("chunk_index")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let counts = output
        .column_by_name("chunk_count")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();

    for i in 0..3 {
        assert_eq!(indices.value(i), i as u32);
        assert_eq!(counts.value(i), 3);
        assert!(chunks.value(i).chars().count() <= 1000);
    }

    let expected: Vec<String> = vec![
        alphabet[0..1000].iter().collect(),
        alphabet[900..1900].iter().collect(),
        alphabet[1800..2500].iter().collect(),
    ];
    for (i, exp) in expected.iter().enumerate() {
        assert_eq!(chunks.value(i), exp);
    }
    // Explicit 100-char overlap between adjacent chunks.
    let c0: Vec<char> = chunks.value(0).chars().collect();
    let c1: Vec<char> = chunks.value(1).chars().collect();
    let c2: Vec<char> = chunks.value(2).chars().collect();
    assert_eq!(&c0[900..1000], &c1[0..100]);
    assert_eq!(&c1[900..1000], &c2[0..100]);
}

#[test]
fn recursive_prefers_paragraph_boundaries() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 30,
        "chunk_overlap": 0,
        "strategy": "recursive"
    }))
    .unwrap();

    let doc = "Paragraph alpha.\n\nParagraph beta.\n\nParagraph gamma.";
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ProcessResult::Single(output) = rt
        .block_on(processor.process(text_batch(vec![Some(doc)])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(output.num_rows(), 3);
    assert_eq!(chunks.value(0), "Paragraph alpha.");
    assert_eq!(chunks.value(1), "Paragraph beta.");
    assert_eq!(chunks.value(2), "Paragraph gamma.");
}

#[test]
fn recursive_applies_overlap_and_respects_chunk_size_bound() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 20,
        "chunk_overlap": 5,
        "strategy": "recursive"
    }))
    .unwrap();

    let doc = "Para one.\n\nPara two.\n\nPara three.\n\nPara four.";
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ProcessResult::Single(output) = rt
        .block_on(processor.process(text_batch(vec![Some(doc)])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(output.num_rows(), 4);
    for i in 0..4 {
        let len = chunks.value(i).chars().count();
        assert!(len > 0 && len <= 20, "chunk {i} len {len} out of range");
    }
    assert_eq!(chunks.value(0), "Para one.");
    // Second chunk starts with the 5-char overlap from the first chunk's tail.
    assert_eq!(chunks.value(1), " one.Para two.");
    assert_eq!(chunks.value(2), " two.Para three.");
    assert_eq!(chunks.value(3), "hree.Para four.");
}

#[test]
fn recursive_descends_to_hard_split_when_no_separator_matches() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 10,
        "chunk_overlap": 2,
        "strategy": "recursive"
    }))
    .unwrap();

    let doc = "abcdefghij0123456789KL";
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ProcessResult::Single(output) = rt
        .block_on(processor.process(text_batch(vec![Some(doc)])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let got: Vec<&str> = (0..output.num_rows()).map(|i| chunks.value(i)).collect();
    assert_eq!(got, vec!["abcdefghij", "ij01234567", "6789KL"]);
}

#[test]
fn multibyte_cjk_and_emoji_never_split_mid_codepoint() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 5,
        "chunk_overlap": 1,
        "strategy": "fixed"
    }))
    .unwrap();

    // Each CJK char is 3 bytes, each emoji is 4 bytes.
    let doc = "你好世界🦀🎉测试文本流水线";
    let chars: Vec<char> = doc.chars().collect();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ProcessResult::Single(output) = rt
        .block_on(processor.process(text_batch(vec![Some(doc)])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let mut reconstructed = String::new();
    let mut prev_tail: Option<char> = None;
    for i in 0..output.num_rows() {
        let chunk = chunks.value(i);
        let c: Vec<char> = chunk.chars().collect();
        assert!(!c.is_empty());
        assert!(c.len() <= 5);
        if let Some(tail) = prev_tail {
            assert_eq!(c[0], tail, "overlap char must match previous chunk tail");
            reconstructed.extend(&c[1..]);
        } else {
            reconstructed.extend(&c[..]);
        }
        prev_tail = c.last().copied();
    }
    assert_eq!(reconstructed, chars.iter().collect::<String>());

    // Also test recursive with CJK punctuation separator `。`.
    let rec = build(json!({
        "field": "text",
        "chunk_size": 12,
        "chunk_overlap": 2,
        "strategy": "recursive",
        "separators": ["。", " "]
    }))
    .unwrap();
    let zh = "第一句话在这里。第二句话带🦀表情。第三句话结束。";
    let ProcessResult::Single(output) = rt
        .block_on(rec.process(text_batch(vec![Some(zh)])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    let chunks = output
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(output.num_rows() >= 2);
    for i in 0..output.num_rows() {
        let c = chunks.value(i);
        assert!(!c.is_empty());
        assert!(c.chars().count() <= 12, "chunk too long: {c}");
    }
}

#[test]
fn short_text_single_chunk_and_edge_lengths() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    // Single character, chunk_size = 1, overlap = 0.
    let p1 = build(json!({
        "field": "text",
        "chunk_size": 1,
        "chunk_overlap": 0,
        "strategy": "fixed"
    }))
    .unwrap();
    let ProcessResult::Single(out) = rt
        .block_on(p1.process(text_batch(vec![Some("X")])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(out.num_rows(), 1);
    assert_eq!(
        out.column_by_name("chunk_index")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(0),
        0
    );
    assert_eq!(
        out.column_by_name("chunk_count")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(0),
        1
    );

    // Exact chunk_size boundary emits 1 chunk.
    let exact = build(json!({
        "field": "text",
        "chunk_size": 5,
        "chunk_overlap": 2,
        "strategy": "fixed"
    }))
    .unwrap();
    let ProcessResult::Single(out) = rt
        .block_on(exact.process(text_batch(vec![Some("12345")])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(out.num_rows(), 1);
    assert_eq!(
        out.column_by_name("chunk")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "12345"
    );
}

#[test]
fn consecutive_separators_and_empty_rows_are_handled() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let processor = build(json!({
        "field": "text",
        "chunk_size": 20,
        "chunk_overlap": 0,
        "strategy": "recursive",
        "trim": true
    }))
    .unwrap();

    let batch = text_batch(vec![
        Some(""),
        Some("   \t\n  "),
        Some("alpha\n\n\n\nbeta"),
        Some("gamma"),
    ]);
    let ProcessResult::Single(out) = rt.block_on(processor.process(batch)).unwrap() else {
        panic!("expected Single");
    };
    let texts = out
        .column_by_name("text")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let chunks = out
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(out.num_rows(), 2);
    assert_eq!(texts.value(0), "alpha\n\n\n\nbeta");
    assert_eq!(chunks.value(0), "alpha\n\n\n\nbeta");
    assert_eq!(texts.value(1), "gamma");
    assert_eq!(chunks.value(1), "gamma");

    // Batch where every row is empty still returns Single with 0 rows.
    let ProcessResult::Single(empty_out) = rt
        .block_on(processor.process(text_batch(vec![Some(""), Some("  ")])))
        .unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(empty_out.num_rows(), 0);
    assert!(empty_out.schema().column_with_name("chunk").is_some());

    // 0-row input returns ProcessResult::None.
    assert!(matches!(
        rt.block_on(processor.process(text_batch(vec![]))).unwrap(),
        ProcessResult::None
    ));
}

#[test]
fn preserves_all_columns_metadata_and_custom_output_names() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let processor = build(json!({
        "field": "text",
        "chunk_field": "seg",
        "index_field": "seg_idx",
        "count_field": "seg_cnt",
        "chunk_size": 5,
        "chunk_overlap": 0,
        "strategy": "fixed"
    }))
    .unwrap();

    let batch = rich_batch(
        vec![10, 20],
        vec![Some("aaaaabbbbb"), Some("cc")],
        vec!["kafka-0", "kafka-0"],
    );
    let ProcessResult::Single(out) = rt.block_on(processor.process(batch)).unwrap() else {
        panic!("expected Single");
    };
    assert_eq!(out.get_input_name().as_deref(), Some("docs-input"));
    assert_eq!(out.num_rows(), 3);

    let doc_ids = out
        .column_by_name("doc_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let sources = out
        .column_by_name("__meta_source")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let segs = out
        .column_by_name("seg")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let idxs = out
        .column_by_name("seg_idx")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let cnts = out
        .column_by_name("seg_cnt")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();

    assert_eq!(
        (
            doc_ids.value(0),
            sources.value(0),
            segs.value(0),
            idxs.value(0),
            cnts.value(0)
        ),
        (10, "kafka-0", "aaaaa", 0, 2)
    );
    assert_eq!(
        (
            doc_ids.value(1),
            sources.value(1),
            segs.value(1),
            idxs.value(1),
            cnts.value(1)
        ),
        (10, "kafka-0", "bbbbb", 1, 2)
    );
    assert_eq!(
        (
            doc_ids.value(2),
            sources.value(2),
            segs.value(2),
            idxs.value(2),
            cnts.value(2)
        ),
        (20, "kafka-0", "cc", 0, 1)
    );
}

#[tokio::test]
async fn null_rows_isolated_under_dlq_drop_and_error_column() {
    for policy in [
        ProcessorOnError::Dlq,
        ProcessorOnError::Drop,
        ProcessorOnError::ErrorColumn,
    ] {
        let processor = build(json!({
            "field": "text",
            "chunk_size": 4,
            "chunk_overlap": 0,
            "strategy": "fixed"
        }))
        .unwrap();
        processor.set_error_policy(policy).unwrap();

        let batch = rich_batch(
            vec![1, 2, 3],
            vec![Some("aaaa"), None, Some("bbbbcccc")],
            vec!["s", "s", "s"],
        );
        let ProcessResult::Single(out) = processor.process(batch).await.unwrap() else {
            panic!("expected Single");
        };
        // Row 0 -> 1 chunk, Row 1 (null) -> 1 error-marked row, Row 2 -> 2 chunks = 4 rows.
        assert_eq!(out.num_rows(), 4);

        let doc_ids = out
            .column_by_name("doc_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let chunks = out
            .column_by_name("chunk")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let indices = out
            .column_by_name("chunk_index")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let errs = out
            .column_by_name(ROW_ERROR_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(
            (doc_ids.value(0), chunks.value(0), indices.value(0)),
            (1, "aaaa", 0)
        );
        assert!(errs.is_null(0));

        assert_eq!(doc_ids.value(1), 2);
        assert!(chunks.is_null(1));
        assert!(indices.is_null(1));
        assert!(errs.value(1).contains("row 1"));

        assert_eq!(
            (doc_ids.value(2), chunks.value(2), indices.value(2)),
            (3, "bbbb", 0)
        );
        assert!(errs.is_null(2));
        assert_eq!(
            (doc_ids.value(3), chunks.value(3), indices.value(3)),
            (3, "cccc", 1)
        );
        assert!(errs.is_null(3));
    }
}

#[tokio::test]
async fn max_chunks_exceeded_triggers_row_error_or_fail() {
    // Fail policy (default): whole batch fails with row index & limit.
    let fail_proc = build(json!({
        "field": "text",
        "chunk_size": 4,
        "chunk_overlap": 0,
        "max_chunks_per_row": 2
    }))
    .unwrap();
    let err = fail_proc
        .process(text_batch(vec![Some("ok"), Some("123456789012")]))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("row 1") && err.contains("max_chunks_per_row"),
        "{err}"
    );

    // DLQ policy: offending row marked, valid row emitted.
    let dlq_proc = build(json!({
        "field": "text",
        "chunk_size": 4,
        "chunk_overlap": 0,
        "max_chunks_per_row": 2
    }))
    .unwrap();
    dlq_proc.set_error_policy(ProcessorOnError::Dlq).unwrap();
    let ProcessResult::Single(out) = dlq_proc
        .process(text_batch(vec![Some("ok"), Some("123456789012")]))
        .await
        .unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(out.num_rows(), 2);
    let chunks = out
        .column_by_name("chunk")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let errs = out
        .column_by_name(ROW_ERROR_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(chunks.value(0), "ok");
    assert!(errs.is_null(0));
    assert!(chunks.is_null(1));
    assert!(errs.value(1).contains("max_chunks_per_row"));
}

#[tokio::test]
async fn missing_or_non_utf8_field_fails_batch_even_under_dlq() {
    let processor = build(json!({"field": "text"})).unwrap();
    processor.set_error_policy(ProcessorOnError::Dlq).unwrap();
    let input = text_batch(vec![Some("hello")]);
    assert!(processor.standalone_row_errors(&input).unwrap());

    // Reserved marker collision rejected at build time.
    assert!(build(json!({"field": "text", "chunk_field": ROW_ERROR_COLUMN})).is_err());

    // Wrong column type fails batch under DLQ.
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Int64, true)]));
    let bad_type = Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap(),
    ));
    let err = processor.process(bad_type).await.unwrap_err().to_string();
    assert!(err.contains("must be Utf8"), "{err}");

    // Missing column fails batch under DLQ.
    let schema = Arc::new(Schema::new(vec![Field::new("other", DataType::Utf8, true)]));
    let missing = Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![Some("x")]))]).unwrap(),
    ));
    let err = processor.process(missing).await.unwrap_err().to_string();
    assert!(err.contains("not found"), "{err}");
}

#[test]
fn large_utf8_column_is_supported() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 5,
        "chunk_overlap": 0
    }))
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "text",
        DataType::LargeUtf8,
        true,
    )]));
    let array = Arc::new(LargeStringArray::from(vec![Some("hello world")]));
    let batch = Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![array]).unwrap(),
    ));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ProcessResult::Single(out) = rt.block_on(processor.process(batch)).unwrap() else {
        panic!("expected Single");
    };
    assert_eq!(out.num_rows(), 2);
}

#[test]
fn invalid_configs_rejected_at_build_time() {
    let bad_configs = [
        json!({}),
        json!({"field": "   "}),
        json!({"field": "text", "chunk_size": 0}),
        json!({"field": "text", "chunk_size": 100_001}),
        json!({"field": "text", "chunk_size": 100, "chunk_overlap": 100}),
        json!({"field": "text", "chunk_size": 100, "chunk_overlap": 120}),
        json!({"field": "text", "strategy": "semantic"}),
        json!({"field": "text", "max_chunks_per_row": 0}),
        json!({"field": "text", "max_chunks_per_row": 100_001}),
        json!({"field": "text", "separators": []}),
        json!({"field": "text", "separators": ["\n", ""]}),
        json!({"field": "text", "chunk_field": ""}),
        json!({"field": "text", "chunk_field": "same", "index_field": "same"}),
        json!({"field": "text", "chunk_size": -1}),
        json!({"field": "text", "chunk_overlap": -1}),
    ];
    for bad in bad_configs {
        assert!(
            build(bad.clone()).is_err(),
            "config must be rejected: {bad}"
        );
    }

    // Default strategy is Recursive.
    let default_cfg: super::TextChunkProcessorConfig =
        serde_json::from_value(json!({"field": "text"})).unwrap();
    assert_eq!(default_cfg.strategy, TextChunkStrategy::Recursive);
    assert_eq!(default_cfg.chunk_size, 1000);
    assert_eq!(default_cfg.chunk_overlap, 100);
    assert!(default_cfg.trim);
    assert_eq!(default_cfg.max_chunks_per_row, 1024);
}

#[tokio::test]
async fn process_with_ack_preserves_single_result_and_ack_settlement() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 4,
        "chunk_overlap": 0,
        "strategy": "fixed"
    }))
    .unwrap();
    let acked = Arc::new(AtomicBool::new(false));
    let ack: Arc<dyn Ack> = Arc::new(FlagAck {
        acked: acked.clone(),
    });
    let result = processor
        .process_with_ack(text_batch(vec![Some("abcdefgh")]), ack.clone())
        .await
        .unwrap();
    let ProcessResult::Single(out) = result else {
        panic!("expected ProcessResult::Single");
    };
    assert_eq!(out.num_rows(), 2);
    // Stateless processor delegates to `process` via default `process_with_ack`,
    // leaving ack settlement to the kernel when the Single result completes.
    assert!(!acked.load(Ordering::SeqCst));
    ack.ack().await.unwrap();
    assert!(acked.load(Ordering::SeqCst));
}

#[test]
fn recursive_enforces_chunk_budget_during_hard_split_without_oom() {
    // Pathological overlap: chunk_size=1000, chunk_overlap=999, max_chunks_per_row=2
    // over a 20_000-char separator-free string would materialize ~19_001 full-size
    // buffers if budget checking ran only after recursive_split completed.
    // Incremental enforcement aborts immediately at chunk 3.
    let huge = "a".repeat(20_000);
    let result = super::split_recursive(&huge, 1_000, 999, &[], true, 2);
    assert!(
        result.is_none(),
        "must abort early when recursive hard-split exceeds max_chunks_per_row"
    );

    // Valid row right at the boundary (1000 + (2 - 1) * 1 = 1001 chars) still succeeds.
    let ok = super::split_recursive(&"a".repeat(1_001), 1_000, 999, &[], true, 2);
    assert_eq!(ok.as_ref().map(Vec::len), Some(2));

    // Long discarded whitespace runs under trim=true must NOT trigger a false
    // max_chunks_per_row rejection or unbounded memory growth.
    let default_seps: Vec<Vec<char>> = ["\n\n", "\n", "。", ". ", " "]
        .iter()
        .map(|s| s.chars().collect())
        .collect();
    let spaced = format!("a{}b", " ".repeat(400));
    let chunks = super::split_recursive(&spaced, 4, 0, &default_seps, true, 2)
        .expect("discarded whitespace pieces must not trip max_chunks_per_row");
    assert_eq!(chunks, vec!["a", "b"]);
}

#[tokio::test]
async fn error_batches_carry_originating_row_index_after_expansion_and_filtering() {
    let processor = build(json!({
        "field": "text",
        "chunk_size": 4,
        "chunk_overlap": 0,
        "strategy": "fixed"
    }))
    .unwrap();
    processor.set_error_policy(ProcessorOnError::Dlq).unwrap();

    // Input rows:
    //   row 0: "" (filtered out -> 0 output rows)
    //   row 1: "aaaabbbb" (expands -> 2 output rows, originating index = 1)
    //   row 2: None (null -> 1 error row, originating index = 2)
    //   row 3: "cccc" (1 output row, originating index = 3)
    let batch = text_batch(vec![Some(""), Some("aaaabbbb"), None, Some("cccc")]);
    let ProcessResult::Single(out) = processor.process(batch).await.unwrap() else {
        panic!("expected Single");
    };
    let row_idx = out
        .column_by_name(arkflow_core::codec::ROW_INDEX_COLUMN)
        .expect("__arkflow_row_index must accompany __arkflow_row_error")
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let errs = out
        .column_by_name(ROW_ERROR_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(out.num_rows(), 4);
    assert_eq!(row_idx.value(0), 1);
    assert!(errs.is_null(0));
    assert_eq!(row_idx.value(1), 1);
    assert!(errs.is_null(1));
    assert_eq!(row_idx.value(2), 2);
    assert!(errs.value(2).contains("row 2"));
    assert_eq!(row_idx.value(3), 3);
    assert!(errs.is_null(3));

    // Reserved __arkflow_row_index column collision rejected.
    assert!(
        build(json!({"field": "text", "chunk_field": arkflow_core::codec::ROW_INDEX_COLUMN}))
            .is_err()
    );
}
