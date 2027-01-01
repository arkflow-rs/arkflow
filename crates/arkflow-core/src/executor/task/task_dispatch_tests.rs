use super::*;
use crate::event_time::WindowAction;
use crate::input::NoopAck;
use crate::processor::Processor;
use crate::ProcessResult;
use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

// ---------- doubles ----------

/// Acknowledgement recording every settlement kind, with optional
/// failure injection per kind.
#[derive(Default)]
struct ProbeAck {
    acks: AtomicUsize,
    aborts: AtomicUsize,
    fail_ack: std::sync::atomic::AtomicBool,
    fail_abort: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl crate::input::Ack for ProbeAck {
    async fn ack(&self) -> Result<(), Error> {
        if self.fail_ack.load(Ordering::SeqCst) {
            return Err(Error::Process("ack failed".into()));
        }
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn abort(&self) -> Result<(), Error> {
        if self.fail_abort.load(Ordering::SeqCst) {
            return Err(Error::Process("abort failed".into()));
        }
        self.aborts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A processor whose `process` and control hooks pop scripted results.
struct ScriptedProcessor {
    results: Mutex<VecDeque<ProcessResult>>,
    controls: Mutex<VecDeque<ProcessResult>>,
    control_error: Option<String>,
}

impl ScriptedProcessor {
    fn new(results: Vec<ProcessResult>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().collect()),
            controls: Mutex::new(VecDeque::new()),
            control_error: None,
        }
    }

    fn with_controls(results: Vec<ProcessResult>, controls: Vec<ProcessResult>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().collect()),
            controls: Mutex::new(controls.into_iter().collect()),
            control_error: None,
        }
    }

    fn failing_control(message: &str) -> Self {
        Self {
            results: Mutex::new(VecDeque::new()),
            controls: Mutex::new(VecDeque::new()),
            control_error: Some(message.to_string()),
        }
    }

    fn control_result(&self) -> Result<ProcessResult, Error> {
        match &self.control_error {
            Some(message) => Err(Error::Process(message.clone())),
            None => Ok(self
                .controls
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(ProcessResult::None)),
        }
    }
}

#[async_trait]
impl Processor for ScriptedProcessor {
    async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
        Ok(self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(ProcessResult::None))
    }
    async fn finish(&self) -> Result<ProcessResult, Error> {
        self.control_result()
    }
    async fn on_tick(&self) -> Result<ProcessResult, Error> {
        self.control_result()
    }
    async fn on_watermark(&self, _watermark_ms: i64) -> Result<ProcessResult, Error> {
        self.control_result()
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

fn empty_batch() -> crate::MessageBatchRef {
    Arc::new(crate::MessageBatch::new_arrow(RecordBatch::new_empty(
        Arc::new(Schema::empty()),
    )))
}

fn utf8_batch(rows: Vec<Option<&str>>) -> crate::MessageBatchRef {
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)])),
            vec![Arc::new(StringArray::from(rows)) as ArrayRef],
        )
        .unwrap(),
    ))
}

fn chain_with_processor(processor: Arc<dyn Processor>) -> Chain {
    let mut chain = Chain::for_pool_test(1, vec![processor]);
    chain.task_ids = vec!["m".into()];
    chain
}

fn hook() -> ChainHooks {
    ChainHooks::default()
}

// ---------- pure helpers ----------

#[test]
fn panic_payload_extracts_known_types() {
    assert_eq!(panic_payload(&"boom"), "boom");
    assert_eq!(panic_payload(&String::from("boom")), "boom");
    assert_eq!(panic_payload(&7u32), "unknown panic");
}

#[test]
fn tag_input_index_is_a_no_op_when_already_tagged() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            crate::executor::join::META_INPUT_INDEX,
            DataType::UInt32,
            false,
        )])),
        vec![Arc::new(UInt32Array::from(vec![1u32]))],
    )
    .unwrap();
    let tagged = tag_input_index(batch, 0).unwrap();
    assert_eq!(tagged.num_columns(), 1);
}

#[test]
fn tag_input_index_appends_the_marker() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1i64, 2i64]))],
    )
    .unwrap();
    let tagged = tag_input_index(batch, 3).unwrap();
    let column = tagged
        .column_by_name(crate::executor::join::META_INPUT_INDEX)
        .unwrap();
    let values = column.as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(values.values(), &[3u32, 3u32]);
}

#[test]
fn late_event_markers_preserve_batch_metadata() {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("id", DataType::Utf8, false)],
        [("dataset".to_string(), "orders".to_string())].into(),
    ));
    let values = Arc::new(StringArray::from(vec!["A", "B"]));
    let record = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
    let mut source = crate::MessageBatch::new_arrow(record);
    source.set_input_name(Some("orders-in".into()));
    let source = Arc::new(source);
    for marker in ["__arkflow_late_event_route", "__arkflow_late_event_update"] {
        let marked = mark_event_batch(source.clone(), marker).unwrap();
        assert_eq!(marked.schema().metadata(), schema.metadata(), "{marker}");
        assert!(Arc::ptr_eq(marked.column(0), source.column(0)));
        assert_eq!(marked.get_input_name(), source.get_input_name());
        let flags = marked
            .column_by_name(marker)
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(
            flags.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(true)]
        );
    }
}

#[test]
fn mark_event_batch_skips_an_existing_marker() {
    let batch = utf8_batch(vec![Some("a")]);
    let marked = mark_event_batch(batch.clone(), "__arkflow_late_event_route").unwrap();
    assert_eq!(marked.num_columns(), batch.num_columns() + 1);
    // Marking again is a no-op (the column already exists).
    let twice = mark_event_batch(marked.clone(), "__arkflow_late_event_route").unwrap();
    assert_eq!(twice.num_columns(), marked.num_columns());
}

#[tokio::test]
async fn a_scripted_processor_closes_cleanly() {
    let processor = ScriptedProcessor::new(vec![]);
    processor.close().await.expect("close must succeed");
}
#[test]
fn result_to_batches_maps_every_variant() {
    let batch = empty_batch();
    let ack: Arc<dyn Ack> = Arc::new(NoopAck);

    assert_eq!(result_to_batches(ProcessResult::Deferred).len(), 0);
    assert_eq!(result_to_batches(ProcessResult::None).len(), 0);
    assert_eq!(
        result_to_batches(ProcessResult::Single(batch.clone())).len(),
        1
    );
    assert_eq!(
        result_to_batches(ProcessResult::Multiple(vec![batch.clone(), batch.clone()])).len(),
        2
    );
    assert_eq!(
        result_to_batches(ProcessResult::SingleWithAck(batch.clone(), ack.clone())).len(),
        1
    );
    assert_eq!(
        result_to_batches(ProcessResult::MultipleWithAck(vec![
            (batch.clone(), ack.clone()),
            (batch, ack)
        ]))
        .len(),
        2
    );
}

#[test]
fn hash_column_supports_every_keyed_arrow_type() {
    let max_parallelism = 16u32;
    let group = |bytes: &[u8]| crate::job::key_group_for_key(bytes, max_parallelism).unwrap();
    // Integer-like keys hash the big-endian representation of their
    // native width; nulls hash a typed sentinel instead.
    let cases: Vec<(&str, ArrayRef, u32)> = vec![
        (
            "i8",
            Arc::new(Int8Array::from(vec![Some(1i8)])),
            group(&1i8.to_be_bytes()),
        ),
        (
            "i16",
            Arc::new(Int16Array::from(vec![Some(1i16)])),
            group(&1i16.to_be_bytes()),
        ),
        (
            "i32",
            Arc::new(Int32Array::from(vec![Some(1i32)])),
            group(&1i32.to_be_bytes()),
        ),
        (
            "i64",
            Arc::new(Int64Array::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "u8",
            Arc::new(UInt8Array::from(vec![Some(1u8)])),
            group(&1u8.to_be_bytes()),
        ),
        (
            "u16",
            Arc::new(UInt16Array::from(vec![Some(1u16)])),
            group(&1u16.to_be_bytes()),
        ),
        (
            "u32",
            Arc::new(UInt32Array::from(vec![Some(1u32)])),
            group(&1u32.to_be_bytes()),
        ),
        (
            "u64",
            Arc::new(UInt64Array::from(vec![Some(1u64)])),
            group(&1u64.to_be_bytes()),
        ),
        (
            "date32",
            Arc::new(Date32Array::from(vec![Some(1i32)])),
            group(&1i32.to_be_bytes()),
        ),
        (
            "date64",
            Arc::new(Date64Array::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "ts_s",
            Arc::new(TimestampSecondArray::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "ts_ms",
            Arc::new(TimestampMillisecondArray::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "ts_us",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "ts_ns",
            Arc::new(TimestampNanosecondArray::from(vec![Some(1i64)])),
            group(&1i64.to_be_bytes()),
        ),
        (
            "decimal128",
            Arc::new(Decimal128Array::from(vec![Some(1i128)])),
            group(&1i128.to_be_bytes()),
        ),
    ];
    for (tag, column, expected) in cases {
        let groups = hash_column(column.as_ref(), max_parallelism)
            .unwrap_or_else(|error| panic!("{tag}: {error}"));
        assert_eq!(groups, vec![Some(expected)], "{tag} hashes its raw value");
    }

    // Boolean and string/binary keys use their own sentinels.
    let booleans = hash_column(
        &BooleanArray::from(vec![Some(true), Some(false), None]),
        max_parallelism,
    )
    .unwrap();
    assert_eq!(booleans[0].unwrap(), group(b"bool:1"));
    assert_eq!(booleans[1].unwrap(), group(b"bool:0"));
    assert_eq!(booleans[2].unwrap(), group(b"null:bool"));

    let strings = hash_column(&StringArray::from(vec![Some("a"), None]), max_parallelism).unwrap();
    assert_eq!(strings[0].unwrap(), group(b"a"));
    assert_eq!(strings[1].unwrap(), group(b"null:utf8"));

    let binaries = hash_column(
        &datafusion::arrow::array::BinaryArray::from_iter_values([b"b"]),
        max_parallelism,
    )
    .unwrap();
    assert_eq!(binaries[0].unwrap(), group(b"b"));

    let unsupported = hash_column(&Float64Array::from(vec![1.0f64]), max_parallelism);
    assert!(unsupported.is_err());
}

#[test]
fn partition_batch_by_key_hash_validates_its_inputs() {
    let batch = utf8_batch(vec![Some("a"), Some("b")]);

    // An empty key field routes everything to the first subtask.
    let routed = partition_batch_by_key_hash(&batch, "", 2, &[], 16).unwrap();
    assert!(routed[0].is_some());
    assert!(routed[1].is_none());

    // Channel/range mismatch fails closed.
    let error = partition_batch_by_key_hash(
        &batch,
        "key",
        2,
        &[crate::job::KeyGroupRange { start: 0, end: 7 }],
        16,
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("2 channels but 1 key-group ranges"),
        "{error}"
    );

    // A missing key field fails closed.
    let error = partition_batch_by_key_hash(
        &batch,
        "absent",
        1,
        &[crate::job::KeyGroupRange { start: 0, end: 15 }],
        16,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("'absent' is missing from batch"),
        "{error}"
    );

    // Ranges that cover no key group produce an empty delivery per
    // subtask.
    let empty_ranges = vec![
        crate::job::KeyGroupRange { start: 1, end: 0 },
        crate::job::KeyGroupRange { start: 1, end: 0 },
    ];
    let routed = partition_batch_by_key_hash(&batch, "key", 2, &empty_ranges, 16).unwrap();
    assert!(routed.iter().all(Option::is_none));
}

// ---------- gate output dispatch ----------

fn ready_slice(action: WindowAction) -> (crate::MessageBatchRef, WindowAction) {
    (empty_batch(), action)
}

#[tokio::test]
async fn mismatched_gate_vectors_fail_and_abort_every_acknowledgement() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let probe = Arc::new(ProbeAck::default());
    let error = dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![ready_slice(WindowAction::Emit)],
        vec![Arc::new(ProbeAck::default()), Arc::new(ProbeAck::default())],
        vec![true],
        vec![probe.clone()],
        None,
        0,
        true,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("mismatched output vectors"),
        "{error}"
    );
    // The dropped acknowledgement is aborted alongside the ready ones.
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn watermark_at_the_ready_slice_fails_the_dispatch() {
    // The watermark envelope must leave before the current ready slice;
    // a closed downstream channel fails the whole dispatch and aborts
    // every acknowledgement it still owns.
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let probe = Arc::new(ProbeAck::default());
    let error = dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![ready_slice(WindowAction::Emit)],
        vec![probe.clone()],
        vec![false],
        vec![],
        Some(1_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn watermark_after_the_last_slice_is_forwarded() {
    // A drop-only decision still forwards the watermark after the ready
    // slices when `current_ready_start` points past them.
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (tx, rx) = flume::bounded::<Envelope>(4);
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(tx)],
    );
    dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![],
        vec![],
        vec![],
        vec![],
        Some(2_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Watermark(2_000))));

    // With the channel closed the same tail fails the dispatch.
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let error = dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![],
        vec![],
        vec![],
        vec![],
        Some(2_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
}

#[tokio::test]
async fn a_failed_dropped_acknowledgement_fails_the_dispatch() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    let error = dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![],
        vec![],
        vec![],
        vec![probe.clone()],
        None,
        0,
        false,
        None,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("ack failed"), "{error}");
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_forwarded_tail_watermark_fails_on_a_closed_channel() {
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let error = dispatch_gate_outputs(
        &chain,
        &hook(),
        vec![],
        vec![],
        vec![],
        vec![],
        Some(3_000),
        0,
        true,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
}

// ---------- gated (late-event) dispatch ----------

#[tokio::test]
async fn an_invalid_timestamp_routes_marked_to_the_late_edge() {
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (tx, rx) = flume::bounded::<Envelope>(2);
    chain.late_event_outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(tx)],
    );
    let probe = Arc::new(ProbeAck::default());
    dispatch_gated(
        &chain,
        &hook(),
        utf8_batch(vec![Some("late")]),
        WindowAction::Route,
        probe.clone(),
        true,
    )
    .await
    .unwrap();
    let Envelope::Data(batch, _) = rx.try_recv().unwrap() else {
        panic!("the invalid timestamp must reach the late edge");
    };
    assert!(batch
        .record_batch()
        .column_by_name("__arkflow_invalid_timestamp_route")
        .is_some());
    assert!(batch
        .record_batch()
        .column_by_name("__arkflow_late_event_route")
        .is_some());
}

#[tokio::test]
async fn an_invalid_timestamp_without_a_route_target_is_dropped() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let probe = Arc::new(ProbeAck::default());
    dispatch_gated(
        &chain,
        &hook(),
        utf8_batch(vec![Some("bad")]),
        WindowAction::Route,
        probe.clone(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_valid_late_row_without_a_route_target_stays_on_the_main_path() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![
        ProcessResult::Deferred,
    ])));
    let probe = Arc::new(ProbeAck::default());
    dispatch_gated(
        &chain,
        &hook(),
        utf8_batch(vec![Some("late")]),
        WindowAction::Route,
        probe.clone(),
        false,
    )
    .await
    .unwrap();
    // The main path re-marked the row as a late update and the chain's
    // processor retained the acknowledgement (Deferred).
    assert_eq!(probe.acks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_update_action_marks_the_batch() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let probe = Arc::new(ProbeAck::default());
    dispatch_gated(
        &chain,
        &hook(),
        utf8_batch(vec![Some("stale")]),
        WindowAction::Update,
        probe.clone(),
        false,
    )
    .await
    .unwrap();
    // The marked update flowed through the chain (no outputs: the data
    // acknowledgement settles immediately).
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failing_chain_processor_aborts_the_gated_acknowledgement() {
    struct FailingProcessor;
    #[async_trait]
    impl Processor for FailingProcessor {
        async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            Err(Error::Process("injected processor failure".into()))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let chain = chain_with_processor(Arc::new(FailingProcessor));
    let probe = Arc::new(ProbeAck::default());
    let error = dispatch_gated(
        &chain,
        &hook(),
        utf8_batch(vec![Some("row")]),
        WindowAction::Emit,
        probe.clone(),
        false,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("injected processor failure"),
        "{error}"
    );
    // The delivery is aborted by the dispatch error path and again by
    // the gate-output compensation pass.
    assert!(probe.aborts.load(Ordering::SeqCst) >= 1);
}

// ---------- output flushing ----------

#[tokio::test]
async fn late_routed_pool_output_leaves_through_the_late_edge() {
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (tx, rx) = flume::bounded::<Envelope>(2);
    chain.late_event_outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(tx)],
    );
    let batch =
        mark_event_batch(utf8_batch(vec![Some("late")]), "__arkflow_late_event_route").unwrap();
    flush_outputs(
        &chain,
        vec![ProcessedBatch {
            batch,
            ack: Arc::new(ProbeAck::default()),
        }],
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
}

#[tokio::test]
async fn a_failed_late_route_aborts_the_remaining_outputs() {
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    chain.late_event_outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let first = Arc::new(ProbeAck::default());
    let second = Arc::new(ProbeAck::default());
    let marked =
        mark_event_batch(utf8_batch(vec![Some("late")]), "__arkflow_late_event_route").unwrap();
    let error = flush_outputs(
        &chain,
        vec![
            ProcessedBatch {
                batch: marked,
                ack: first.clone(),
            },
            ProcessedBatch {
                batch: empty_batch(),
                ack: second.clone(),
            },
        ],
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
    // Both the failed delivery and the un-routed sibling settle. The
    // failed delivery's acknowledgement is aborted by both the failed
    // fan-out and the compensation pass, so "at least once" is the
    // contract that matters here.
    assert!(first.aborts.load(Ordering::SeqCst) >= 1);
    assert!(second.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn a_failed_flush_reports_a_failing_abort() {
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let probe = Arc::new(ProbeAck::default());
    probe.fail_abort.store(true, Ordering::SeqCst);
    let error = flush_outputs(
        &chain,
        vec![ProcessedBatch {
            batch: empty_batch(),
            ack: probe.clone(),
        }],
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("acknowledgement abort failed"),
        "{error}"
    );
}

// ---------- generated-batch processing ----------

fn processed(ack: Arc<dyn Ack>) -> Vec<ProcessedBatch> {
    vec![ProcessedBatch {
        batch: empty_batch(),
        ack,
    }]
}

#[tokio::test]
async fn generated_multiple_empty_output_settles_the_acknowledgement() {
    let processor: Arc<dyn Processor> =
        Arc::new(ScriptedProcessor::new(vec![ProcessResult::Multiple(
            vec![],
        )]));
    let probe = Arc::new(ProbeAck::default());
    process_generated_batches(&processor, processed(probe.clone()))
        .await
        .unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn generated_multiple_empty_output_fails_when_the_ack_fails() {
    let processor: Arc<dyn Processor> =
        Arc::new(ScriptedProcessor::new(vec![ProcessResult::Multiple(
            vec![],
        )]));
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    let Err(error) = process_generated_batches(&processor, processed(probe.clone())).await else {
        panic!("a failing acknowledgement must fail the stage");
    };
    assert!(error.to_string().contains("ack failed"), "{error}");
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn generated_multiple_output_fans_out_the_acknowledgement() {
    let processor: Arc<dyn Processor> = Arc::new(ScriptedProcessor::new(vec![
        ProcessResult::Multiple(vec![empty_batch(), empty_batch()]),
    ]));
    let probe = Arc::new(ProbeAck::default());
    let outputs = process_generated_batches(&processor, processed(probe.clone()))
        .await
        .unwrap();
    assert_eq!(outputs.len(), 2);
    // Settling one branch is not enough; both must ack.
    outputs[0].ack.ack().await.unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 0);
    outputs[1].ack.ack().await.unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn generated_with_ack_results_reuse_the_replacement() {
    let replacement = Arc::new(ProbeAck::default());
    let processor: Arc<dyn Processor> = Arc::new(ScriptedProcessor::new(vec![
        ProcessResult::SingleWithAck(empty_batch(), replacement.clone()),
        ProcessResult::MultipleWithAck(vec![
            (empty_batch(), Arc::new(ProbeAck::default())),
            (empty_batch(), Arc::new(ProbeAck::default())),
        ]),
    ]));
    let next = process_generated_batches(&processor, processed(Arc::new(ProbeAck::default())))
        .await
        .unwrap();
    // The first stage's replacement flows into the second stage's input.
    assert_eq!(next.len(), 1);
    let next = process_generated_batches(&processor, next).await.unwrap();
    assert_eq!(next.len(), 2);
    for output in &next {
        output.ack.ack().await.unwrap();
    }
    replacement.ack().await.unwrap();
    assert_eq!(replacement.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn generated_none_and_deferred_results() {
    let probe = Arc::new(ProbeAck::default());
    let processor: Arc<dyn Processor> = Arc::new(ScriptedProcessor::new(vec![ProcessResult::None]));
    process_generated_batches(&processor, processed(probe.clone()))
        .await
        .unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);

    let probe = Arc::new(ProbeAck::default());
    let processor: Arc<dyn Processor> =
        Arc::new(ScriptedProcessor::new(vec![ProcessResult::Deferred]));
    let retained = process_generated_batches(&processor, processed(probe.clone()))
        .await
        .unwrap();
    assert!(retained.is_empty());
    assert_eq!(probe.acks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn generated_none_output_fails_when_the_ack_fails() {
    let processor: Arc<dyn Processor> = Arc::new(ScriptedProcessor::new(vec![ProcessResult::None]));
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    let Err(error) = process_generated_batches(&processor, processed(probe.clone())).await else {
        panic!("a failing acknowledgement must fail the stage");
    };
    assert!(error.to_string().contains("ack failed"), "{error}");
}

#[tokio::test]
async fn generated_processing_failure_aborts_later_batches() {
    struct FailAfterFirst;
    #[async_trait]
    impl Processor for FailAfterFirst {
        async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            Err(Error::Process("second stage failed".into()))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let processor: Arc<dyn Processor> = Arc::new(FailAfterFirst);
    let probe = Arc::new(ProbeAck::default());
    let Err(error) = process_generated_batches(&processor, processed(probe.clone())).await else {
        panic!("a failing stage must fail the batch run");
    };
    assert!(error.to_string().contains("second stage failed"), "{error}");
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failing_abort_during_compensation_is_reported() {
    struct FailAfterFirst;
    #[async_trait]
    impl Processor for FailAfterFirst {
        async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            Err(Error::Process("stage failed".into()))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let processor: Arc<dyn Processor> = Arc::new(FailAfterFirst);
    let probe = Arc::new(ProbeAck::default());
    probe.fail_abort.store(true, Ordering::SeqCst);
    let Err(error) = process_generated_batches(&processor, processed(probe.clone())).await else {
        panic!("a failing stage must fail the batch run");
    };
    assert!(
        error.to_string().contains("acknowledgement abort failed"),
        "{error}"
    );
}

// ---------- control dispatch ----------

#[tokio::test]
async fn a_failing_control_hook_fails_the_dispatch() {
    let processor = Arc::new(ScriptedProcessor::failing_control("control failed"));
    let chain = chain_with_processor(processor);
    for control in [
        ProcessorControl::Finish,
        ProcessorControl::Tick,
        ProcessorControl::Watermark(500),
    ] {
        let error = dispatch_processor_control(&chain, control)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("control failed"), "{error}");
    }
}

#[tokio::test]
async fn tick_and_watermark_controls_flush_through_the_chain() {
    let (tx, rx) = flume::bounded::<Envelope>(4);
    let mut chain = chain_with_processor(Arc::new(ScriptedProcessor::with_controls(
        vec![],
        vec![
            ProcessResult::Single(empty_batch()),
            ProcessResult::Single(empty_batch()),
        ],
    )));
    chain.outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(tx)],
    );
    dispatch_processor_control(&chain, ProcessorControl::Tick)
        .await
        .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
    dispatch_processor_control(&chain, ProcessorControl::Watermark(500))
        .await
        .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
}

// ---------- failure routing ----------

fn processor_failure(ack: Arc<dyn Ack>) -> ProcessorFailure {
    ProcessorFailure {
        error: Error::Process("operator failed".into()),
        batch: empty_batch(),
        ack,
        siblings: Vec::new(),
        failed_task_id: "m".into(),
    }
}

#[tokio::test]
async fn a_failed_error_route_without_abort_failure_reports_both() {
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let probe = Arc::new(ProbeAck::default());
    let error = route_processor_failure(
        &vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
        processor_failure(probe.clone()),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("error output routing failed")
            && error.to_string().contains("operator failed")
            && error.to_string().contains("downstream channel closed"),
        "{error}"
    );
    // The failed fan-out aborts the delivery once and the route failure
    // compensation aborts it again.
    assert!(probe.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn a_failed_error_route_with_a_failing_abort_reports_the_triple() {
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let probe = Arc::new(ProbeAck::default());
    probe.fail_abort.store(true, Ordering::SeqCst);
    let error = route_processor_failure(
        &vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
        processor_failure(probe.clone()),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("acknowledgement abort failed"),
        "{error}"
    );
}

#[tokio::test]
async fn a_pooled_failure_without_error_targets_aborts() {
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let probe = Arc::new(ProbeAck::default());
    let error = flush_pool_result(
        &chain,
        PoolResult::ProcessorFailure(processor_failure(probe.clone())),
        &BTreeMap::new(),
        None,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("operator failed"), "{error}");
    assert_eq!(probe.aborts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_pooled_failure_routes_through_the_error_targets() {
    let (tx, rx) = flume::bounded::<Envelope>(2);
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let error_targets = BTreeMap::from([(
        "m".to_string(),
        vec![super::super::graph::EdgeTarget::Forward(tx)],
    )]);
    let probe = Arc::new(ProbeAck::default());
    flush_pool_result(
        &chain,
        PoolResult::ProcessorFailure(processor_failure(probe.clone())),
        &error_targets,
        None,
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
    assert_eq!(probe.acks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_failed_pooled_error_route_combines_the_errors() {
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let chain = chain_with_processor(Arc::new(ScriptedProcessor::new(vec![])));
    let error_targets = BTreeMap::from([(
        "m".to_string(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    )]);
    let error = flush_pool_result(
        &chain,
        PoolResult::ProcessorFailure(processor_failure(Arc::new(ProbeAck::default()))),
        &error_targets,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("error output routing failed"),
        "{error}"
    );
}

// ---------- data dispatch with a failing error route ----------

#[tokio::test]
async fn dispatch_data_reports_a_failing_error_route() {
    struct FailingProcessor;
    #[async_trait]
    impl Processor for FailingProcessor {
        async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            Err(Error::Process("operator failed".into()))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let mut chain = chain_with_processor(Arc::new(FailingProcessor));
    chain.error_outputs.insert(
        "m".into(),
        vec![super::super::graph::EdgeTarget::Forward(dead_tx)],
    );
    let error = dispatch_data(
        &chain,
        utf8_batch(vec![Some("row")]),
        Arc::new(ProbeAck::default()),
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("processor failed and error output routing failed"),
        "{error}"
    );
}

// ---------- edge routing ----------

#[tokio::test]
async fn partitioned_data_routing_spreads_rows_across_channels() {
    let batch = utf8_batch(vec![Some("alpha"), Some("beta"), Some("gamma")]);
    let (tx0, rx0) = flume::bounded::<Envelope>(4);
    let (tx1, rx1) = flume::bounded::<Envelope>(4);
    let probe = Arc::new(ProbeAck::default());
    send_to_targets(
        Some(&vec![super::super::graph::EdgeTarget::Partitioned {
            channels: vec![tx0, tx1],
            key_field: "key".into(),
            key_group_ranges: vec![
                crate::job::KeyGroupRange { start: 0, end: 7 },
                crate::job::KeyGroupRange { start: 8, end: 15 },
            ],
            max_parallelism: 16,
        }]),
        Envelope::Data(batch, probe.clone()),
        true,
    )
    .await
    .unwrap();
    let mut received = 0;
    while let Ok(Envelope::Data(batch, _)) = rx0.try_recv() {
        received += batch.len();
    }
    while let Ok(Envelope::Data(batch, _)) = rx1.try_recv() {
        received += batch.len();
    }
    assert_eq!(received, 3, "every row must arrive on one of the channels");
    assert_eq!(probe.acks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unroutable_partitioned_data_settles_its_acknowledgement() {
    let batch = utf8_batch(vec![Some("alpha")]);
    let (tx0, _rx0) = flume::bounded::<Envelope>(1);
    let (tx1, _rx1) = flume::bounded::<Envelope>(1);
    let probe = Arc::new(ProbeAck::default());
    send_to_targets(
        Some(&vec![super::super::graph::EdgeTarget::Partitioned {
            channels: vec![tx0, tx1],
            key_field: "key".into(),
            key_group_ranges: vec![
                crate::job::KeyGroupRange { start: 1, end: 0 },
                crate::job::KeyGroupRange { start: 1, end: 0 },
            ],
            max_parallelism: 16,
        }]),
        Envelope::Data(batch, probe.clone()),
        true,
    )
    .await
    .unwrap();
    assert_eq!(probe.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_closed_sibling_channel_aborts_the_whole_fanout() {
    let batch = utf8_batch(vec![Some("alpha")]);
    let (live_tx, _live_rx) = flume::bounded::<Envelope>(1);
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let probe = Arc::new(ProbeAck::default());
    let error = send_to_targets(
        Some(&vec![super::super::graph::EdgeTarget::Broadcast(vec![
            live_tx, dead_tx,
        ])]),
        Envelope::Data(batch, probe.clone()),
        true,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
}

#[tokio::test]
async fn control_envelopes_broadcast_to_every_partition_channel() {
    let (tx0, rx0) = flume::bounded::<Envelope>(1);
    let (tx1, rx1) = flume::bounded::<Envelope>(1);
    send_to_targets(
        Some(&vec![super::super::graph::EdgeTarget::Partitioned {
            channels: vec![tx0, tx1],
            key_field: "key".into(),
            key_group_ranges: vec![
                crate::job::KeyGroupRange { start: 0, end: 7 },
                crate::job::KeyGroupRange { start: 8, end: 15 },
            ],
            max_parallelism: 16,
        }]),
        Envelope::Eos,
        false,
    )
    .await
    .unwrap();
    assert!(matches!(rx0.try_recv(), Ok(Envelope::Eos)));
    assert!(matches!(rx1.try_recv(), Ok(Envelope::Eos)));
}

#[tokio::test]
async fn unrouted_error_data_returns_an_error() {
    // An error-only edge that routes to zero deliveries must fail rather
    // than silently dropping the failed delivery.
    let batch = utf8_batch(vec![Some("alpha")]);
    let (tx0, _rx0) = flume::bounded::<Envelope>(1);
    let (tx1, _rx1) = flume::bounded::<Envelope>(1);
    let error = send_to_targets(
        Some(&vec![super::super::graph::EdgeTarget::Partitioned {
            channels: vec![tx0, tx1],
            key_field: "key".into(),
            key_group_ranges: vec![
                crate::job::KeyGroupRange { start: 1, end: 0 },
                crate::job::KeyGroupRange { start: 1, end: 0 },
            ],
            max_parallelism: 16,
        }]),
        Envelope::Data(batch, Arc::new(NoopAck)),
        false,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("error output has no deliveries"),
        "{error}"
    );
}

/// A real window at its capacity must abort the rejected delivery even
/// when the caller configured an error path that ordinarily consumes bad
/// records. Its retained window remains held, never accidentally settled.
#[tokio::test]
async fn dispatch_window_capacity_never_routes_or_drops_rejected_delivery() {
    use crate::executor::dlq::{DlqContext, DlqSettings, OperatorDisposition};
    use crate::executor::window::{
        ColumnarWindowOperator, WindowKind, WindowOperatorConfig, WindowTrigger,
    };

    fn window_input(key: &str) -> crate::MessageBatchRef {
        let schema = Schema::new(vec![
            Field::new("ts", DataType::Int64, false),
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10i64])),
            Arc::new(StringArray::from(vec![key])),
            Arc::new(Int64Array::from(vec![1i64])),
        ];
        Arc::new(crate::MessageBatch::new_arrow(
            RecordBatch::try_new(Arc::new(schema), columns).unwrap(),
        ))
    }

    for (disposition, structured) in [
        (OperatorDisposition::Legacy, false),
        (OperatorDisposition::Legacy, true),
        (OperatorDisposition::Drop, false),
        (OperatorDisposition::Drop, true),
        (OperatorDisposition::Dlq, true),
        (OperatorDisposition::Fail, true),
    ] {
        let operator = Arc::new(ColumnarWindowOperator::with_late_event_policy(
            WindowOperatorConfig {
                kind: WindowKind::Tumbling { size_ms: 1_000 },
                timestamp_field: "ts".into(),
                key_field: "key".into(),
                value_fields: vec!["value".into()],
                trigger: WindowTrigger::Watermark,
                trigger_interval_ms: 1_000,
                watermark_field: "__watermark_ms".into(),
                allowed_lateness_ms: 0,
                legacy_payload: false,
                max_buffered_keys: 1,
            },
            Arc::new(crate::state::InMemoryStateBackend::new(1).unwrap()),
            "capacity-dispatch",
            crate::job::LateEventPolicy::Drop,
            false,
        ));
        let mut chain = chain_with_processor(operator);
        chain.error_dispositions.insert("m".into(), disposition);
        let (tx, rx) = flume::bounded::<Envelope>(2);
        // No error edge for standalone Drop; all other policies exercise
        // a present edge that must stay empty on capacity rejection.
        if disposition != OperatorDisposition::Drop || structured {
            chain.error_outputs.insert(
                "m".into(),
                vec![super::super::graph::EdgeTarget::Forward(tx)],
            );
        }
        if structured {
            chain.dlq = Some(Arc::new(DlqContext::new(
                "cap-test".into(),
                DlqSettings {
                    structured: true,
                    ..Default::default()
                },
                BTreeMap::new(),
            )));
        }
        let retained = Arc::new(ProbeAck::default());
        let rejected = Arc::new(ProbeAck::default());
        dispatch_data(&chain, window_input("a"), retained.clone(), None, None)
            .await
            .unwrap();
        let error = dispatch_data(&chain, window_input("b"), rejected.clone(), None, None)
            .await
            .expect_err("capacity rejection must fail the delivery");
        assert!(matches!(error, Error::WindowCapacity(_)), "{error:?}");
        assert_eq!(retained.acks.load(Ordering::SeqCst), 0);
        assert_eq!(retained.aborts.load(Ordering::SeqCst), 0);
        assert_eq!(rejected.acks.load(Ordering::SeqCst), 0);
        assert_eq!(rejected.aborts.load(Ordering::SeqCst), 1);
        assert!(rx.try_recv().is_err(), "capacity error must not be routed");
    }
}
