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

//! `arkflow test` — an in-memory trial run of one stream (design D4).
//!
//! The config is parsed, deep-validated and compiled by the ordinary paths;
//! the operator chain is built through [`StreamJobAdapter`] — the kernel's
//! own component builder — and source batches flow processor by processor
//! into the capture sink, preserving the engine's batch contract (a SQL
//! aggregate over a two-row delivery aggregates both rows, exactly like the
//! engine). Failed batches are bisected to the failing rows, which then
//! follow the operator's compiled `on_error` disposition — dead letter,
//! drop, or fail — the same policy table the kernel applies.
//!
//! Honesty rules: components that need external services are never faked.
//! They are listed as `test skipped` and simply do not run — a kafka source
//! is never connected, a kafka output never written. The executor never
//! opens sockets, files (beyond the config itself), or databases; the only
//! awaits are the kernel's await-free component futures polled with the
//! plain executor (the zero-dependency subset never parks). The trial runs
//! outside any tokio runtime context, so interval-paced sources deliver
//! immediately instead of sleeping out a `1h` cadence.

use crate::codec::{Codec, CodecConfig};
use crate::config::EngineConfig;
use crate::executor::dlq::{build_envelope_batch, dlq_error_kind, DlqStage, OperatorDisposition};
use crate::executor::stream_adapter::StreamJobAdapter;
use crate::executor::stream_compiler;
use crate::job::{JobComponentAdapter, JobSpec, OperatorKind, SinkSpec};
use crate::processor::Processor;
use crate::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};

use std::sync::Arc;

/// Drives one await-free component future. Inside a tokio runtime (the
/// binary's) the wait is handed to the runtime itself: DataFusion's query
/// execution spawns subtasks onto the reactor, and polling them under a
/// plain executor busy-loops. Outside any runtime (unit tests, embedders)
/// the plain executor takes over — the zero-dependency subset never parks.
fn wait<F: std::future::Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => tokio::task::block_in_place(|| handle.block_on(future)),
        Err(_) => futures::executor::block_on(future),
    }
}

/// Sources the executor may drive itself (no external service).
const LOCAL_INPUT_TYPES: &[&str] = &["generate", "memory"];
/// Processors executable in-memory.
const LOCAL_PROCESSOR_TYPES: &[&str] = &["json_to_arrow", "arrow_to_json", "sql"];
/// Sinks executable in-memory (`stdout` captures instead of printing).
const LOCAL_OUTPUT_TYPES: &[&str] = &["stdout", "drop"];
/// Hard execution bound for component sources without a natural end (a
/// `generate` without `count` never EOFs): the run reports source-truncated
/// and never processes rows past the budget.
const MAX_SOURCE_ROWS: usize = 10_000;

/// One dead-lettered row, projected from the kernel's real envelope.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct TestDlqEntry {
    pub stage: String,
    pub code: String,
    pub message: String,
    pub payload: String,
    pub truncated: bool,
}

/// One stream's trial-run report.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct StreamTestReport {
    pub stream_id: String,
    /// Rows that entered the flow (delivered by the source or the sample).
    pub rows_in: u64,
    /// Rows that reached the end of the flow.
    pub rows_out: u64,
    /// Captured output rows, capped at `max_rows`.
    pub outputs: Vec<String>,
    /// True when the capture cap cut rows from `outputs`.
    pub truncated: bool,
    /// True when the source-row budget (`MAX_SOURCE_ROWS`) cut delivered
    /// rows before processing — independent of the capture cap.
    pub source_truncated: bool,
    /// Rows discarded by a configured `on_error: drop`.
    pub dropped: u64,
    /// Rows that stopped at a skipped (not executed) stage.
    pub stopped: u64,
    /// True when live interval pacing was disabled for the trial.
    pub pacing_disabled: bool,
    pub dlq: Vec<TestDlqEntry>,
    /// Honest skips: components that were NOT executed.
    pub skipped: Vec<String>,
    /// A fatal execution failure (the report may carry partial results).
    pub error: Option<String>,
}

/// Runs one stream from `config` in memory. `input` is a JSONL sample that
/// replaces the config's own source; `None` drives a local source component
/// (`generate`/`memory`). `max_rows` caps the captured output rows.
pub fn run_test(
    config: &EngineConfig,
    input: Option<&str>,
    max_rows: usize,
) -> Result<Vec<StreamTestReport>, Error> {
    // Trial runs are unpaced: a `generate` source's live cadence (`1h`) must
    // not park an in-memory trial for an hour, so the interval compiles to
    // zero and the report says so. Same semantics as the L2 sandbox, which
    // delivers immediately.
    let mut config = config.clone();
    let mut pacing_disabled = false;
    for stream in &mut config.streams {
        if stream.input.input_type == "generate" {
            if let Some(cfg) = stream.input.config.as_mut() {
                if let Some(obj) = cfg.as_object_mut() {
                    obj.insert("interval".to_string(), serde_json::json!("0ns"));
                    pacing_disabled = true;
                }
            }
        }
    }
    let specs = stream_compiler::compile_engine_streams(&config)?;
    if specs.len() != 1 {
        return Err(Error::Config(format!(
            "arkflow test executes a single stream; this config declares {} streams",
            specs.len()
        )));
    }
    let mut report = run_spec(&specs[0], input, max_rows)?;
    report.pacing_disabled = pacing_disabled;
    Ok(vec![report])
}

/// One pipeline stage: the built processor plus its compiled error
/// disposition (the kernel's `on_error` policy table).
struct TrialStage {
    processor: Arc<dyn Processor>,
    label: String,
    disposition: OperatorDisposition,
    /// True for skipped / unsupported stages: rows reaching them stop here
    /// and are counted as `stopped` — never dead-lettered, never captured.
    halts: bool,
}

/// The execution plan distilled from the compiled spec: what can run locally
/// and what is honestly skipped.
struct TestPlan {
    source_codec: Option<CodecConfig>,
    stages: Vec<TrialStage>,
    /// `stdout` captures rows; `drop` only counts.
    sink_captures: bool,
    /// The output's encode codec, applied before capture like the real sink.
    sink_codec: Option<CodecConfig>,
    has_error_sink: bool,
    skipped: Vec<String>,
    dlq_max_payload_bytes: u64,
}

/// Walks the compiled spec's main flow (edges into `error-sink` are error
/// routing) and decides what executes. Anything outside the local subset is
/// listed as a skip and NOT executed.
fn preflight(spec: &JobSpec, input: Option<&str>) -> Result<TestPlan, Error> {
    let mut skipped = Vec::new();
    if spec.sources.len() != 1 {
        return Err(Error::Config(format!(
            "arkflow test executes exactly one source; this stream compiles {}",
            spec.sources.len()
        )));
    }
    let source = &spec.sources[0];
    let source_local = LOCAL_INPUT_TYPES.contains(&source.input_type.as_str());
    if input.is_none() && !source_local {
        // Without a sample there is nothing to feed the flow: the whole run
        // cannot execute (and will not pretend to).
        skipped.push(format!(
            "test skipped: requires external service ({}, source)",
            source.input_type
        ));
    } else if input.is_some() && !source_local {
        skipped.push(format!(
            "test skipped: requires external service ({}, source); driven by the --input sample \
             instead",
            source.input_type
        ));
    }

    let error_sink = spec
        .sinks
        .iter()
        .find(|sink| sink.operator_id == "error-sink");
    if let Some(error_sink) = error_sink {
        if !LOCAL_OUTPUT_TYPES.contains(&error_sink.output_type.as_str()) {
            skipped.push(format!(
                "test skipped: requires external service ({}, error_output)",
                error_sink.output_type
            ));
        }
    }
    let main_sinks: Vec<&SinkSpec> = spec
        .sinks
        .iter()
        .filter(|sink| sink.operator_id != "error-sink")
        .collect();
    if main_sinks.len() != 1 {
        return Err(Error::Config(format!(
            "arkflow test executes exactly one output; this stream compiles {}",
            main_sinks.len()
        )));
    }
    let sink = main_sinks[0];
    let sink_captures = sink.output_type == "stdout";
    if !LOCAL_OUTPUT_TYPES.contains(&sink.output_type.as_str()) {
        skipped.push(format!(
            "test skipped: requires external service ({}, output)",
            sink.output_type
        ));
    }

    let adapter = StreamJobAdapter::new(None)?;
    let resource = sandbox_resource();
    let mut stages = Vec::new();
    let mut current = source.operator_id.clone();
    loop {
        let next: Vec<&str> = spec
            .edges
            .iter()
            .filter(|edge| edge.from == current && edge.to != "error-sink")
            .map(|edge| edge.to.as_str())
            .collect();
        match next.as_slice() {
            [] => {
                return Err(Error::Config(
                    "the compiled stream does not reach its output (broken main flow)".into(),
                ));
            }
            [next] => {
                let operator =
                    spec.operators
                        .iter()
                        .find(|op| op.id == *next)
                        .ok_or_else(|| {
                            Error::Config(format!(
                                "compiled operator '{next}' is missing from the spec"
                            ))
                        })?;
                match operator.kind {
                    OperatorKind::Sink => {
                        return Ok(TestPlan {
                            source_codec: source.codec.clone(),
                            stages,
                            sink_captures,
                            sink_codec: sink.codec.clone(),
                            has_error_sink: error_sink.is_some(),
                            skipped,
                            dlq_max_payload_bytes: error_sink
                                .and_then(|sink| {
                                    sink.config.get("__arkflow_dlq").and_then(|dlq| {
                                        dlq.get("max_payload_bytes").and_then(|v| v.as_u64())
                                    })
                                })
                                .unwrap_or(65_536),
                        });
                    }
                    OperatorKind::Map | OperatorKind::Filter => {
                        let processor_type = operator
                            .config
                            .get("type")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| {
                                Error::Config(format!(
                                    "processor '{next}' has no component type in the compiled \
                                     config"
                                ))
                            })?;
                        if LOCAL_PROCESSOR_TYPES.contains(&processor_type) {
                            let processor = adapter.build_processor(operator, &resource)?;
                            stages.push(TrialStage {
                                processor,
                                label: format!("processor:{processor_type}"),
                                disposition: OperatorDisposition::parse(
                                    operator
                                        .config
                                        .get("__arkflow_on_error")
                                        .and_then(|v| serde_json::Value::as_str(v)),
                                ),
                                halts: false,
                            });
                        } else {
                            skipped.push(format!(
                                "test skipped: requires external service or unsupported locally \
                                 ({processor_type}, processor)"
                            ));
                            // A skipped stage breaks the configured pipeline:
                            // rows must NOT continue past it and masquerade
                            // as final outputs. The plan stops the data path
                            // here; the report names the skip.
                            stages.push(TrialStage {
                                processor: Arc::new(StopStage),
                                label: format!("processor:{processor_type}"),
                                disposition: OperatorDisposition::Legacy,
                                halts: true,
                            });
                        }
                        current = next.to_string();
                    }
                    other => {
                        skipped.push(format!(
                            "test skipped: unsupported locally ({} compiles to a {other:?} stage)",
                            operator.id
                        ));
                        stages.push(TrialStage {
                            processor: Arc::new(StopStage),
                            label: format!("operator:{}", operator.id),
                            disposition: OperatorDisposition::Legacy,
                            halts: true,
                        });
                        current = next.to_string();
                    }
                }
            }
            _ => {
                return Err(Error::Config(format!(
                    "operator '{current}' fans out to {} main-flow branches; arkflow test \
                     executes linear pipelines only",
                    next.len()
                )));
            }
        }
    }
}

/// A stage that halts the trial data path: rows reaching a skipped /
/// unsupported operator stop here (honest skips never fabricate downstream
/// results).
struct StopStage;

#[async_trait::async_trait]
impl Processor for StopStage {
    async fn process(&self, _batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        Err(Error::Process(
            "stage skipped by arkflow test (requires external service or unsupported locally); \
             the pipeline stops here"
                .into(),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

fn sandbox_resource() -> Resource {
    Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    }
}

/// The DLQ collector: dead-letters rows through the kernel's real envelope
/// builder and projects the envelope row onto the report entry.
struct DlqCollector {
    job_id: String,
    max_payload_bytes: u64,
    entries: Vec<TestDlqEntry>,
}

impl DlqCollector {
    fn new(job_id: &str, max_payload_bytes: u64) -> Self {
        Self {
            job_id: job_id.to_string(),
            max_payload_bytes,
            entries: Vec::new(),
        }
    }

    fn record(
        &mut self,
        stage: DlqStage,
        label: &str,
        error: &Error,
        failed_row: Option<&MessageBatch>,
        raw_payload: Option<&[u8]>,
    ) -> Result<(), Error> {
        let kind = dlq_error_kind(stage, error, false);
        let msgs = [error.to_string()];
        let failed_rows = failed_row.map(|batch| batch.record_batch().clone());
        let raws = raw_payload.map(|payload| vec![payload.to_vec()]);
        let envelope = build_envelope_batch(
            &self.job_id,
            label,
            kind,
            &msgs,
            failed_rows.as_ref(),
            raws.as_deref(),
            self.max_payload_bytes,
        )?;
        let column_string = |name: &str| -> String {
            envelope
                .column_by_name(name)
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::StringArray>()
                })
                .map(|array| array.value(0).to_string())
                .unwrap_or_default()
        };
        let payload = envelope
            .column_by_name(crate::executor::dlq::DLQ_PAYLOAD_COLUMN)
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::BinaryArray>()
            })
            .map(|array| String::from_utf8_lossy(array.value(0)).to_string())
            .unwrap_or_default();
        let truncated = envelope
            .column_by_name(crate::executor::dlq::DLQ_TRUNCATED_COLUMN)
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            })
            .map(|array| array.value(0))
            .unwrap_or(false);
        self.entries.push(TestDlqEntry {
            stage: column_string(crate::executor::dlq::DLQ_OPERATOR_COLUMN),
            code: column_string(crate::executor::dlq::DLQ_ERROR_KIND_COLUMN),
            message: column_string(crate::executor::dlq::DLQ_ERROR_MSG_COLUMN),
            payload,
            truncated,
        });
        Ok(())
    }
}

/// The capture sink (the L2 contract's `__capture_*` semantics): counts
/// every delivered row, keeps the first `max_rows` as JSON lines. A
/// configured output codec encodes the batch exactly like the real sink —
/// its encoding failure is an output-stage failure, not a silently
/// different shape.
struct CaptureSink {
    captures: bool,
    codec: Option<Arc<dyn Codec>>,
    rows: u64,
    outputs: Vec<String>,
    max_rows: usize,
}

impl CaptureSink {
    fn new(captures: bool, codec: Option<Arc<dyn Codec>>, max_rows: usize) -> Self {
        Self {
            captures,
            codec,
            rows: 0,
            outputs: Vec::new(),
            max_rows,
        }
    }

    fn write(&mut self, batch: &MessageBatch) -> Result<(), Error> {
        self.rows += batch.len() as u64;
        if !self.captures {
            return Ok(());
        }
        if let Some(codec) = &self.codec {
            for payload in wait(codec.encode(batch.clone()))? {
                if self.outputs.len() >= self.max_rows {
                    return Ok(());
                }
                self.outputs
                    .push(String::from_utf8_lossy(&payload).to_string());
            }
            return Ok(());
        }
        if let Ok(payloads) = batch.to_binary(crate::DEFAULT_BINARY_VALUE_FIELD) {
            for payload in payloads {
                if self.outputs.len() >= self.max_rows {
                    return Ok(());
                }
                self.outputs
                    .push(String::from_utf8_lossy(payload).to_string());
            }
            return Ok(());
        }
        for index in 0..batch.len() {
            if self.outputs.len() >= self.max_rows {
                return Ok(());
            }
            self.outputs
                .push(row_json_string(batch.record_batch(), index)?);
        }
        Ok(())
    }
}

/// One RecordBatch row as a JSON object string (arrow-json, explicit nulls —
/// the same serializer the DLQ payload uses).
fn row_json_string(
    batch: &datafusion::arrow::record_batch::RecordBatch,
    row: usize,
) -> Result<String, Error> {
    let single = datafusion::arrow::compute::take_record_batch(
        batch,
        &datafusion::arrow::array::UInt32Array::from(vec![row as u32]),
    )
    .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    let mut buf = Vec::new();
    let mut writer: arrow_json::Writer<&mut Vec<u8>, arrow_json::writer::LineDelimited> =
        arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build(&mut buf);
    writer
        .write(&single)
        .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    writer
        .finish()
        .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    Ok(String::from_utf8_lossy(&buf).trim_end().to_string())
}

/// Runs one compiled spec. `input` (JSONL) replaces the source when present.
fn run_spec(
    spec: &JobSpec,
    input: Option<&str>,
    max_rows: usize,
) -> Result<StreamTestReport, Error> {
    let plan = preflight(spec, input)?;
    let adapter = StreamJobAdapter::new(None)?;
    let resource = sandbox_resource();
    let mut report = StreamTestReport {
        stream_id: spec.id.as_str().to_string(),
        skipped: plan.skipped.clone(),
        ..Default::default()
    };

    // A source that needs an external service and no sample: nothing can
    // run — report the skips honestly without pretending.
    let source_local = LOCAL_INPUT_TYPES.contains(&spec.sources[0].input_type.as_str());
    if input.is_none() && !source_local {
        return Ok(report);
    }

    let sink_codec = plan
        .sink_codec
        .as_ref()
        .map(|config| config.build(&resource))
        .transpose()?;
    let mut capture = CaptureSink::new(plan.sink_captures, sink_codec, max_rows);
    let mut dlq = DlqCollector::new(spec.id.as_str(), plan.dlq_max_payload_bytes);

    let outcome = match input {
        Some(sample) => run_jsonl_source(
            &plan,
            sample,
            &resource,
            &mut capture,
            &mut dlq,
            &mut report,
        ),
        None => run_component_source(
            spec,
            &plan,
            &adapter,
            &resource,
            &mut capture,
            &mut dlq,
            &mut report,
        ),
    };
    if let Err(error) = outcome {
        report.error = Some(error.to_string());
    }
    report.rows_out = capture.rows;
    report.outputs = capture.outputs;
    report.truncated = plan.sink_captures && report.rows_out > report.outputs.len() as u64;
    report.dlq = dlq.entries;
    report.skipped = plan.skipped;
    Ok(report)
}

/// Feeds every JSONL line through the source codec (when configured) and the
/// processor chain. Codec decode failures follow the codec's on_error policy
/// (fail → fatal, dlq → dead letter, drop → silently skipped).
fn run_jsonl_source(
    plan: &TestPlan,
    input: &str,
    resource: &Resource,
    capture: &mut CaptureSink,
    dlq: &mut DlqCollector,
    report: &mut StreamTestReport,
) -> Result<(), Error> {
    let codec = match &plan.source_codec {
        Some(config) => Some(config.build(resource)?),
        None => None,
    };
    let policy = plan
        .source_codec
        .as_ref()
        .and_then(|config| config.on_error);
    // A non-fail codec policy wraps the codec in the engine's isolating
    // decoder, whose marker rows (ROW_ERROR / ROW_PAYLOAD columns) must be
    // split off before the chain — same as the native source loop.
    let codec_isolating = matches!(
        policy,
        Some(crate::codec::CodecOnError::Drop) | Some(crate::codec::CodecOnError::Dlq)
    );
    let codec_label = format!(
        "codec:{}",
        plan.source_codec
            .as_ref()
            .map(|config| config.name.as_deref().unwrap_or(config.codec_type.as_str()))
            .unwrap_or("unknown")
    );

    for line in input.lines().filter(|line| !line.is_empty()) {
        let raw = line.as_bytes().to_vec();
        let batch = match &codec {
            Some(codec) => match wait(codec.decode(vec![raw])) {
                Ok(batch) => batch,
                Err(error) => match policy {
                    Some(crate::codec::CodecOnError::Dlq) => {
                        dlq.record(
                            DlqStage::Codec,
                            &codec_label,
                            &error,
                            None,
                            Some(line.as_bytes()),
                        )?;
                        continue;
                    }
                    Some(crate::codec::CodecOnError::Drop) => continue,
                    _ => return Err(error),
                },
            },
            None => MessageBatch::new_binary(vec![raw])?,
        };
        if codec_isolating {
            // Marker rows (bad decodes) dead-letter or drop individually;
            // survivors continue as a batch.
            let rows = split_rows(&batch)?;
            let mut survivors = Vec::new();
            for row in rows {
                report.rows_in += 1;
                if let Some(marker) = row_error_marker(&row)? {
                    if policy == Some(crate::codec::CodecOnError::Dlq) {
                        let (reason, payload) = marker;
                        dlq.record(
                            DlqStage::Codec,
                            &codec_label,
                            &Error::Process(reason),
                            None,
                            Some(&payload),
                        )?;
                    }
                    continue;
                }
                survivors.push(row.record_batch().clone());
            }
            if survivors.is_empty() {
                continue;
            }
            let schema = survivors[0].schema();
            let mut batch = MessageBatch::new_arrow(
                datafusion::arrow::compute::concat_batches(&schema, &survivors)
                    .map_err(|error| Error::Process(format!("row re-batch failed: {error}")))?,
            );
            batch.set_input_name(batch.get_input_name());
            run_batch_through_chain(batch, plan, capture, dlq, report)?;
        } else {
            report.rows_in += batch.len() as u64;
            run_batch_through_chain(batch, plan, capture, dlq, report)?;
        }
    }
    Ok(())
}

/// Drives a local source component (`generate`/`memory`) to its natural end
/// (or the hard row bound for unbounded sources). Deliveries keep their
/// batch boundaries — a two-row delivery is processed as one batch, the same
/// contract the kernel gives the processor chain.
fn run_component_source(
    spec: &JobSpec,
    plan: &TestPlan,
    adapter: &StreamJobAdapter,
    resource: &Resource,
    capture: &mut CaptureSink,
    dlq: &mut DlqCollector,
    report: &mut StreamTestReport,
) -> Result<(), Error> {
    let source = &spec.sources[0];
    let input = adapter.build_input(source, resource)?;
    wait(input.connect())?;
    // The input component applies the source codec internally; an isolating
    // decoder emits marker rows beside the survivors, split here like the
    // native source loop does.
    let codec_policy = plan
        .source_codec
        .as_ref()
        .and_then(|config| config.on_error);
    let codec_isolating = matches!(
        codec_policy,
        Some(crate::codec::CodecOnError::Drop) | Some(crate::codec::CodecOnError::Dlq)
    );
    let codec_label = format!(
        "codec:{}",
        plan.source_codec
            .as_ref()
            .map(|config| config.name.as_deref().unwrap_or(config.codec_type.as_str()))
            .unwrap_or("unknown")
    );

    loop {
        match wait(input.read()) {
            Ok((batch, _ack)) => {
                // Apply the remaining source-row budget BEFORE processing:
                // excess rows are cut, counted honestly, never executed.
                let remaining = (MAX_SOURCE_ROWS as u64).saturating_sub(report.rows_in);
                let batch = if (batch.len() as u64) > remaining {
                    let keep = usize::try_from(remaining).unwrap_or(0);
                    let sliced = datafusion::arrow::compute::take_record_batch(
                        batch.record_batch(),
                        &datafusion::arrow::array::UInt32Array::from(
                            (0..keep).map(|index| index as u32).collect::<Vec<_>>(),
                        ),
                    )
                    .map_err(|error| Error::Process(format!("row slice failed: {error}")))?;
                    let mut sliced = MessageBatch::new_arrow(sliced);
                    sliced.set_input_name(batch.get_input_name());
                    report.source_truncated = true;
                    sliced
                } else {
                    (*batch).clone()
                };
                let delivery_rows = batch.len() as u64;
                if codec_isolating {
                    // Marker rows (bad decodes) dead-letter or drop
                    // individually; survivors re-batch and continue.
                    let rows = split_rows(&batch)?;
                    let mut survivors = Vec::new();
                    for row in rows {
                        report.rows_in += 1;
                        if let Some(marker) = row_error_marker(&row)? {
                            if codec_policy == Some(crate::codec::CodecOnError::Dlq) {
                                let (reason, payload) = marker;
                                dlq.record(
                                    DlqStage::Codec,
                                    &codec_label,
                                    &Error::Process(reason),
                                    None,
                                    Some(&payload),
                                )?;
                            }
                            continue;
                        }
                        survivors.push(row.record_batch().clone());
                    }
                    if survivors.is_empty() {
                        if report.rows_in >= MAX_SOURCE_ROWS as u64 {
                            return Ok(());
                        }
                        continue;
                    }
                    let schema = survivors[0].schema();
                    let batch = MessageBatch::new_arrow(
                        datafusion::arrow::compute::concat_batches(&schema, &survivors).map_err(
                            |error| Error::Process(format!("row re-batch failed: {error}")),
                        )?,
                    );
                    run_batch_through_chain(batch, plan, capture, dlq, report)?;
                } else {
                    report.rows_in += delivery_rows;
                    run_batch_through_chain(batch, plan, capture, dlq, report)?;
                }
                if report.rows_in >= MAX_SOURCE_ROWS as u64 {
                    return Ok(());
                }
            }
            Err(Error::EOF) => return Ok(()),
            Err(error) => {
                return Err(Error::Process(format!(
                    "source '{}' failed: {error}",
                    source.input_type
                )));
            }
        }
    }
}

/// Feeds one source batch through the processor chain, preserving the
/// engine's batch contract. A stage that rejects the batch bisects it to
/// individual rows; each rejected row then follows the stage's compiled
/// `on_error` disposition — dead letter, drop, or fail — exactly the policy
/// table the kernel applies. A skipped (StopStage) stage halts the data
/// path: its rows are neither captured nor dead-lettered (the report lists
/// the skip).
fn run_batch_through_chain(
    batch: MessageBatch,
    plan: &TestPlan,
    capture: &mut CaptureSink,
    dlq: &mut DlqCollector,
    report: &mut StreamTestReport,
) -> Result<(), Error> {
    run_through_stages(
        batch,
        &plan.stages,
        plan.has_error_sink,
        capture,
        dlq,
        report,
    )
}

fn run_through_stages(
    batch: MessageBatch,
    stages: &[TrialStage],
    has_error_sink: bool,
    capture: &mut CaptureSink,
    dlq: &mut DlqCollector,
    report: &mut StreamTestReport,
) -> Result<(), Error> {
    let mut current = batch;
    for (index, stage) in stages.iter().enumerate() {
        let next = match wait(stage.processor.process(Arc::new(current.clone()))) {
            Ok(ProcessResult::Single(next)) => (*next).clone(),
            Ok(ProcessResult::Multiple(mut batches)) if batches.len() == 1 => {
                (*batches.remove(0)).clone()
            }
            Ok(_) => {
                return Err(Error::Process(
                    "a processor produced a fan-out result; arkflow test executes linear \
                     pipelines only"
                        .into(),
                ));
            }
            Err(error) => {
                if stage.halts {
                    // A skipped stage stops rows honestly: neither captured
                    // nor dead-lettered — the skip note explains why.
                    report.stopped += current.len() as u64;
                    return Ok(());
                }
                match disposition_failure(&stage.disposition, has_error_sink, &stage.label, &error)
                {
                    DispositionOutcome::Fatal(message) => return Err(Error::Process(message)),
                    DispositionOutcome::DropBatch => {
                        report.dropped += current.len() as u64;
                        return Ok(());
                    }
                    DispositionOutcome::Isolate => {
                        // Bisect: retry each row through this stage. Rows
                        // that still fail follow the disposition; survivors
                        // continue through the remaining stages.
                        let rows = split_rows(&current)?;
                        for row in rows {
                            match wait(stage.processor.process(Arc::new(row.clone()))) {
                                Ok(ProcessResult::Single(next)) => {
                                    run_through_stages(
                                        (*next).clone(),
                                        &stages[index + 1..],
                                        has_error_sink,
                                        capture,
                                        dlq,
                                        report,
                                    )?;
                                }
                                Ok(ProcessResult::Multiple(mut batches)) if batches.len() == 1 => {
                                    run_through_stages(
                                        (*batches.remove(0)).clone(),
                                        &stages[index + 1..],
                                        has_error_sink,
                                        capture,
                                        dlq,
                                        report,
                                    )?;
                                }
                                Ok(_) => {
                                    return Err(Error::Process(
                                        "a processor produced a fan-out result; arkflow test \
                                         executes linear pipelines only"
                                            .into(),
                                    ));
                                }
                                Err(row_error) => match disposition_failure(
                                    &stage.disposition,
                                    has_error_sink,
                                    &stage.label,
                                    &row_error,
                                ) {
                                    DispositionOutcome::Fatal(message) => {
                                        return Err(Error::Process(message));
                                    }
                                    DispositionOutcome::DropBatch => {
                                        report.dropped += 1;
                                    }
                                    DispositionOutcome::Isolate => {
                                        dlq.record(
                                            DlqStage::Processor,
                                            &stage.label,
                                            &row_error,
                                            Some(&row),
                                            None,
                                        )?;
                                    }
                                },
                            }
                        }
                        return Ok(());
                    }
                }
            }
        };
        current = next;
    }
    capture.write(&current)
}

/// The kernel's disposition table for one failed delivery: `fail` fails the
/// run, `drop` discards silently, and `dlq` / legacy routing dead-letters
/// (legacy fails when no error output is configured — the same rule the
/// kernel applies).
fn disposition_failure(
    disposition: &OperatorDisposition,
    has_error_sink: bool,
    label: &str,
    error: &Error,
) -> DispositionOutcome {
    match disposition {
        OperatorDisposition::Fail => DispositionOutcome::Fatal(format!(
            "processor '{label}' failed with on_error: fail: {error}"
        )),
        OperatorDisposition::Drop => DispositionOutcome::DropBatch,
        // Legacy routes to the error output only when one is configured;
        // otherwise the failure is fatal, like the kernel's chain.
        OperatorDisposition::Legacy | OperatorDisposition::ErrorColumn if has_error_sink => {
            DispositionOutcome::Isolate
        }
        OperatorDisposition::Legacy | OperatorDisposition::ErrorColumn => {
            DispositionOutcome::Fatal(format!(
                "processor '{label}' failed and no error_output is configured: {error}"
            ))
        }
        OperatorDisposition::Dlq => DispositionOutcome::Isolate,
    }
}

enum DispositionOutcome {
    Fatal(String),
    DropBatch,
    Isolate,
}

/// A codec-isolation marker row: `Some((reason, raw payload))` when the
/// decoded row carries the engine's `__arkflow_row_error` /
/// `__arkflow_row_payload` columns, `None` for a normal row.
fn row_error_marker(row: &MessageBatch) -> Result<Option<(String, Vec<u8>)>, Error> {
    use crate::codec::{ROW_ERROR_COLUMN, ROW_PAYLOAD_COLUMN};
    use datafusion::arrow::array::Array;

    let record = row.record_batch();
    let Some(error_column) = record.column_by_name(ROW_ERROR_COLUMN) else {
        return Ok(None);
    };
    let errors = error_column
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .ok_or_else(|| Error::Process("codec marker row has a malformed error column".into()))?;
    if errors.is_null(0) {
        return Ok(None);
    }
    let reason = errors.value(0).to_string();
    let payload = match record.column_by_name(ROW_PAYLOAD_COLUMN) {
        Some(column) => {
            let payloads = column
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                .ok_or_else(|| {
                    Error::Process("codec marker row has a malformed payload column".into())
                })?;
            payloads.value(0).to_vec()
        }
        None => Vec::new(),
    };
    Ok(Some((reason, payload)))
}

/// Splits one delivered batch into one-row batches so a single bad row can
/// be dead-lettered without losing its neighbours.
fn split_rows(batch: &MessageBatch) -> Result<Vec<MessageBatch>, Error> {
    let rows = batch.len();
    let mut out = Vec::with_capacity(rows);
    for index in 0..rows {
        let one = datafusion::arrow::compute::take_record_batch(
            batch.record_batch(),
            &datafusion::arrow::array::UInt32Array::from(vec![index as u32]),
        )
        .map_err(|error| Error::Process(format!("row split failed: {error}")))?;
        let mut row = MessageBatch::new_arrow(one);
        row.set_input_name(batch.get_input_name());
        out.push(row);
    }
    Ok(out)
}
