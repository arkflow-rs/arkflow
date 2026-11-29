//! End-to-end: a compiled StreamConfig (generate → json_to_arrow → sql →
//! recording sink) runs on the unified kernel through the real plugin
//! registry, and the OUTPUT values are checked (not just a clean exit).

use arkflow_core::config::EngineConfig;
use arkflow_core::executor::run_job;
use arkflow_core::executor::stream_adapter::StreamJobAdapter;
use arkflow_core::executor::stream_compiler::compile_stream;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder, OutputConfig};
use arkflow_core::{Error, MessageBatchRef, Resource};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Delivered batches, in write order.
static RECORDED: std::sync::Mutex<Vec<MessageBatchRef>> = std::sync::Mutex::new(Vec::new());

struct RecordingOutput;

#[async_trait::async_trait]
impl Output for RecordingOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        RECORDED.lock().expect("sink recording poisoned").push(msg);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct RecordingOutputBuilder;

impl OutputBuilder for RecordingOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(RecordingOutput))
    }
}

fn setup() {
    let _ = arkflow_plugin::input::init();
    let _ = arkflow_plugin::output::init();
    let _ = arkflow_plugin::processor::init();
    let _ = arkflow_plugin::buffer::init();
    let _ = arkflow_plugin::codec::init();
    let _ = register_output_builder("__kernel_e2e_sink", Arc::new(RecordingOutputBuilder));
}

#[tokio::test(flavor = "multi_thread")]
async fn compiled_stream_runs_on_unified_kernel() {
    setup();
    RECORDED.lock().expect("sink recording poisoned").clear();
    let yaml = r#"
streams:
  - id: kernel-e2e
    input:
      type: "generate"
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1ms
      batch_size: 1
      count: 10
    pipeline:
      thread_num: 1
      processors:
        - type: "json_to_arrow"
        - type: "sql"
          query: "SELECT sum(value) as total FROM flow"
    output:
      type: "drop"
"#;
    let mut config: EngineConfig = serde_yaml::from_str(yaml).unwrap();
    config.streams[0].output = OutputConfig {
        on_error: None,
        output_type: "__kernel_e2e_sink".into(),
        name: None,
        codec: None,
        config: None,
    };
    let spec = compile_stream(&config.streams[0], 0).unwrap();
    let adapter = StreamJobAdapter::new(config.streams[0].durability.as_ref()).unwrap();
    let mut resource = arkflow_core::Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    let cancellation = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        run_job(&spec, &adapter, &mut resource, cancellation),
    )
    .await
    .expect("kernel run must finish with the bounded source");
    result.expect("compiled stream should run cleanly");

    // The output contract: ten one-row input batches, each summed by SQL
    // into total=10. A dropped, duplicated, or unprocessed batch changes
    // the count or the values.
    let recorded = std::mem::take(&mut *RECORDED.lock().expect("sink recording poisoned"));
    let mut totals = Vec::new();
    for batch in &recorded {
        let totals_column = batch
            .record_batch()
            .column_by_name("total")
            .expect("the aggregate column must survive to the sink")
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("sum(Int64) must produce Int64");
        totals.extend(totals_column.values().iter().copied());
    }
    assert_eq!(
        totals,
        vec![10; 10],
        "every input batch must be summed exactly once"
    );
}

/// A second recording sink so main and error outputs are distinguishable.
static ERRORS: std::sync::Mutex<Vec<MessageBatchRef>> = std::sync::Mutex::new(Vec::new());

struct ErrorRecordingOutput;

#[async_trait::async_trait]
impl Output for ErrorRecordingOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        ERRORS
            .lock()
            .expect("error sink recording poisoned")
            .push(msg);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct ErrorRecordingOutputBuilder;

impl OutputBuilder for ErrorRecordingOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(ErrorRecordingOutput))
    }
}

/// Structured-DLQ end-to-end with the REAL `json` codec: the memory input
/// decodes each raw message through the registry-built codec
/// (`on_error: dlq`), the kernel splits the marker rows, and the malformed
/// message reaches the error sink as one `parse_error` envelope row while
/// the three valid messages reach the main sink clean.
#[tokio::test(flavor = "multi_thread")]
async fn json_codec_dlq_isolates_malformed_messages() {
    use arkflow_core::executor::dlq;
    use datafusion::arrow::array::{Array, BinaryArray, StringArray};

    setup();
    let _ = register_output_builder(
        "__kernel_e2e_err_sink",
        Arc::new(ErrorRecordingOutputBuilder),
    );
    RECORDED.lock().expect("sink recording poisoned").clear();
    ERRORS
        .lock()
        .expect("error sink recording poisoned")
        .clear();

    let yaml = r#"
streams:
  - id: codec-dlq-e2e
    input:
      type: "memory"
      messages:
        - '{"v":1}'
        - '{invalid'
        - '{"v":2}'
        - '{"v":3}'
      codec:
        type: "json"
        on_error: "dlq"
    pipeline:
      processors: []
    output:
      type: "__kernel_e2e_sink"
    error_output:
      type: "__kernel_e2e_err_sink"
"#;
    let config: EngineConfig = serde_yaml::from_str(yaml).unwrap();
    let spec = compile_stream(&config.streams[0], 0).unwrap();
    // The compiled Job carries the structured settings and the source error
    // edge (the same markers the compiler writes for on_error: dlq).
    let error_operator = spec
        .operators
        .iter()
        .find(|operator| operator.id == "error-sink")
        .expect("error-sink operator");
    assert_eq!(
        error_operator
            .config
            .pointer("/__arkflow_dlq/structured")
            .unwrap(),
        &serde_json::Value::Bool(true)
    );
    assert_eq!(
        error_operator
            .config
            .pointer("/__arkflow_dlq/codec_operator")
            .and_then(|value| value.as_str()),
        Some("codec:json")
    );
    assert!(spec
        .edges
        .iter()
        .any(|edge| edge.from == "source" && edge.to == "error-sink"));

    let adapter = StreamJobAdapter::new(config.streams[0].durability.as_ref()).unwrap();
    let mut resource = arkflow_core::Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    let cancellation = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        run_job(&spec, &adapter, &mut resource, cancellation),
    )
    .await
    .expect("kernel run must finish with the bounded source");
    result.expect("codec-dlq stream should run cleanly");

    // Main sink: the three valid rows, no marker columns.
    let recorded = std::mem::take(&mut *RECORDED.lock().expect("sink recording poisoned"));
    let total_rows: usize = recorded.iter().map(|batch| batch.len()).sum();
    assert_eq!(total_rows, 3, "three valid messages reach the main sink");
    for batch in &recorded {
        assert!(batch
            .record_batch()
            .column_by_name(arkflow_core::codec::ROW_PAYLOAD_COLUMN)
            .is_none());
    }

    // Error sink: one parse_error envelope row with the raw bytes.
    let error_written = std::mem::take(&mut *ERRORS.lock().expect("error sink poisoned"));
    assert_eq!(
        error_written.len(),
        1,
        "one malformed message dead-lettered"
    );
    let envelope = error_written[0].record_batch().clone();
    assert_eq!(envelope.num_rows(), 1);
    let kind = envelope
        .column_by_name(dlq::DLQ_ERROR_KIND_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(kind.value(0), "parse_error");
    let operator = envelope
        .column_by_name(dlq::DLQ_OPERATOR_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(operator.value(0), "codec:json");
    let payload = envelope
        .column_by_name(dlq::DLQ_PAYLOAD_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(payload.value(0), b"{invalid");
    assert_eq!(
        envelope
            .column_by_name(dlq::DLQ_JOB_ID_COLUMN)
            .unwrap()
            .null_count(),
        0
    );
}
