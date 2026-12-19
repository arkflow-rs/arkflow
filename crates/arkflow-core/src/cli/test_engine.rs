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
//! own component builder — and rows flow processor by processor into the
//! capture sink. Local inputs keep the batch boundaries delivered by their
//! own reads; a JSONL sample deliberately uses a row-at-a-time feed.
//! DLQ rows use the kernel's real envelope
//! builder (`build_envelope_batch`), the same seven-column contract the
//! engine and the WASM L2 sandbox share (`__capture_*`/DLQ envelope).
//!
//! Honesty rules: components that need external services are never faked.
//! They are listed as `test skipped` and simply do not run — a kafka source
//! is never connected, a kafka output never written. The executor never
//! opens sockets, files (beyond the config itself), or databases; the only
//! awaits are the kernel's await-free component futures polled with the
//! plain executor (the zero-dependency subset never parks).

use crate::codec::CodecConfig;
use crate::config::EngineConfig;
use crate::executor::dlq::{build_envelope_batch, dlq_error_kind, DlqStage, OperatorDisposition};
use crate::executor::stream_adapter::StreamJobAdapter;
use crate::executor::stream_compiler;
use crate::job::{JobComponentAdapter, JobSpec, OperatorKind, SinkSpec};
use crate::processor::Processor;
use crate::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};

use futures::executor::block_on;
use std::sync::Arc;

/// Sources the executor may drive itself (no external service).
const LOCAL_INPUT_TYPES: &[&str] = &["generate", "memory"];
/// Processors executable in-memory.
const LOCAL_PROCESSOR_TYPES: &[&str] = &["json_to_arrow", "arrow_to_json", "sql"];
/// Sinks executable in-memory (`stdout` captures instead of printing).
const LOCAL_OUTPUT_TYPES: &[&str] = &["stdout", "drop"];
/// Bound local-source work even if a generator never reaches EOF or returns
/// empty batches. Never clip a delivery: partial batches change SQL results.
const MAX_SOURCE_ROWS: u64 = 10_000;
const MAX_SOURCE_READS: usize = 10_000;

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
    let specs = stream_compiler::compile_engine_streams(config)?;
    if specs.len() != 1 {
        return Err(Error::Config(format!(
            "arkflow test executes a single stream; this config declares {} streams",
            specs.len()
        )));
    }
    let report = run_spec(&specs[0], input, max_rows)?;
    Ok(vec![report])
}

/// The execution plan distilled from the compiled spec: what can run locally
/// and what is honestly skipped.
struct TestPlan {
    source_codec: Option<CodecConfig>,
    stages: Vec<TestStage>,
    /// `stdout` captures rows; `drop` only counts.
    sink_captures: bool,
    skipped: Vec<String>,
    dlq_max_payload_bytes: u64,
}

struct TestStage {
    processor: Arc<dyn Processor>,
    label: String,
    disposition: OperatorDisposition,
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
                            let policy = operator
                                .config
                                .get("__arkflow_on_error")
                                .and_then(serde_json::Value::as_str);
                            // An omitted policy has a legacy error route only
                            // if the live job actually has an error output.
                            let disposition = match OperatorDisposition::parse(policy) {
                                OperatorDisposition::Legacy if error_sink.is_none() => {
                                    OperatorDisposition::Fail
                                }
                                other => other,
                            };
                            stages.push(TestStage {
                                processor,
                                label: format!("processor:{processor_type}"),
                                disposition,
                            });
                        } else {
                            skipped.push(format!(
                                "test skipped: requires external service or unsupported locally \
                                 ({processor_type}, processor)"
                            ));
                        }
                        current = next.to_string();
                    }
                    other => {
                        skipped.push(format!(
                            "test skipped: unsupported locally ({} compiles to a {other:?} stage)",
                            operator.id
                        ));
                        // A window/join stage cannot be executed; follow its
                        // main-flow edge so the rest of the plan still walks.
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
    legacy_errors: u64,
}

impl DlqCollector {
    fn new(job_id: &str, max_payload_bytes: u64) -> Self {
        Self {
            job_id: job_id.to_string(),
            max_payload_bytes,
            entries: Vec::new(),
            legacy_errors: 0,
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
/// every delivered row, keeps the first `max_rows` as JSON lines.
struct CaptureSink {
    captures: bool,
    rows: u64,
    outputs: Vec<String>,
    max_rows: usize,
}

impl CaptureSink {
    fn new(captures: bool, max_rows: usize) -> Self {
        Self {
            captures,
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
    if input.is_some() {
        report.skipped.push(
            "test skipped: production batch boundaries (--input runs one row at a time)".into(),
        );
    }

    let mut capture = CaptureSink::new(plan.sink_captures, max_rows);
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
    if dlq.legacy_errors != 0 {
        report.skipped.push(format!(
            "test skipped: legacy error_output forwarding ({} rejected row(s), no DLQ envelope)",
            dlq.legacy_errors
        ));
    }
    Ok(report)
}

// Preserve physical line numbers, including blank lines. A decoder's
// own line/column is local to the individual JSON record.
fn jsonl_error(line: usize, error: Error) -> Error {
    let detail = match error {
        Error::Process(message) => message,
        other => other.to_string(),
    };
    Error::Process(format!("JSONL line {line}: {detail}"))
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
    // split off before the chain — same as the native source loop and the
    // component-source path below.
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

    for (index, line) in input.lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        let raw = line.as_bytes().to_vec();
        let batch = match &codec {
            Some(codec) => match block_on(codec.decode(vec![raw])) {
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
                    _ => return Err(jsonl_error(index + 1, error)),
                },
            },
            None => MessageBatch::new_binary(vec![raw])?,
        };
        let rows = split_rows(&batch).map_err(|error| jsonl_error(index + 1, error))?;
        for row in rows {
            report.rows_in += 1;
            if codec_isolating {
                if let Some(marker) =
                    row_error_marker(&row).map_err(|error| jsonl_error(index + 1, error))?
                {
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
            }
            process_delivery(Arc::new(row), plan, capture, dlq)
                .map_err(|error| jsonl_error(index + 1, error))?;
        }
    }
    Ok(())
}

/// Drives a local source component (`generate`/`memory`) to its natural end
/// (or the hard row bound for unbounded sources).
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
    block_on(input.connect())?;
    // The input component applies its codec internally. Only a DLQ decoder
    // can deliver explicit marker rows beside the good rows.
    let split_codec_dlq = plan
        .source_codec
        .as_ref()
        .and_then(|config| config.on_error)
        == Some(crate::codec::CodecOnError::Dlq);
    let codec_label = format!(
        "codec:{}",
        plan.source_codec
            .as_ref()
            .map(|config| config.name.as_deref().unwrap_or(config.codec_type.as_str()))
            .unwrap_or("unknown")
    );

    for _ in 0..MAX_SOURCE_READS {
        match block_on(input.read()) {
            Ok((batch, _ack)) => {
                let remaining = MAX_SOURCE_ROWS - report.rows_in;
                if batch.len() as u64 > remaining {
                    return Err(Error::Process(format!(
                        "source delivered {} row(s), but only {remaining} remain in the \
                         {MAX_SOURCE_ROWS}-row trial limit; the batch was not split or processed",
                        batch.len(),
                    )));
                }
                report.rows_in += batch.len() as u64;
                let batch = if split_codec_dlq {
                    retain_codec_survivors(batch, &codec_label, dlq)?
                } else {
                    Some(batch)
                };
                if let Some(batch) = batch {
                    process_delivery(batch, plan, capture, dlq)?;
                }
                if report.rows_in == MAX_SOURCE_ROWS {
                    break;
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
    report.skipped.push(format!(
        "test stopped: reached the local-source limit ({MAX_SOURCE_ROWS} rows or \
         {MAX_SOURCE_READS} reads); no further source deliveries were read"
    ));
    Ok(())
}

/// Record codec marker rows without breaking up the surviving Arrow batch.
fn retain_codec_survivors(
    batch: MessageBatchRef,
    label: &str,
    dlq: &mut DlqCollector,
) -> Result<Option<MessageBatchRef>, Error> {
    use crate::codec::{ROW_ERROR_COLUMN, ROW_PAYLOAD_COLUMN};
    use datafusion::arrow::array::{BooleanArray, StringArray};
    use datafusion::arrow::compute::filter_record_batch;

    let record = batch.record_batch();
    let Some(errors) = record.column_by_name(ROW_ERROR_COLUMN) else {
        return Ok(Some(batch));
    };
    let errors = errors
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| Error::Process("codec marker batch has a malformed error column".into()))?;
    let mut survivors = Vec::with_capacity(batch.len());
    for (index, error) in errors.iter().enumerate() {
        survivors.push(error.is_none());
        if let Some(reason) = error {
            dlq.record(
                DlqStage::Codec,
                label,
                &Error::Process(reason.to_string()),
                None,
                Some(&codec_marker_payload(&batch, index)?),
            )?;
        }
    }
    if survivors.iter().all(|&is_good| !is_good) {
        return Ok(None);
    }

    // Strip internal codec columns exactly once, even if all markers are
    // null. Preserve the input name and the delivery's surviving row order.
    let schema = record.schema();
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            ![ROW_ERROR_COLUMN, ROW_PAYLOAD_COLUMN].contains(&field.name().as_str())
        })
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let projected = record
        .project(&columns)
        .and_then(|batch| filter_record_batch(&batch, &BooleanArray::from(survivors)))
        .map_err(|error| Error::Process(format!("codec marker split: {error}")))?;
    let mut cleaned = MessageBatch::new_arrow(projected);
    cleaned.set_input_name(batch.get_input_name());
    Ok(Some(Arc::new(cleaned)))
}

/// Run one source delivery through the linear local stages. In particular,
/// a successful stage sees the entire batch (or the intact surviving part),
/// not one row at a time.
fn process_delivery(
    batch: MessageBatchRef,
    plan: &TestPlan,
    capture: &mut CaptureSink,
    dlq: &mut DlqCollector,
) -> Result<(), Error> {
    let mut batches = vec![batch];
    let mut next = Vec::new();
    for stage in &plan.stages {
        for batch in batches.drain(..) {
            process_stage(stage, batch, &mut next, dlq)?;
        }
        if next.is_empty() {
            return Ok(());
        }
        std::mem::swap(&mut batches, &mut next);
    }
    for output in batches {
        capture.write(&output)?;
    }
    Ok(())
}

/// Only retry the failing stage for isolation, not the whole pipeline.
/// Like the kernel, try halves only after failure; a successful half stays
/// intact for downstream processors.
fn process_stage(
    stage: &TestStage,
    batch: MessageBatchRef,
    next: &mut Vec<MessageBatchRef>,
    dlq: &mut DlqCollector,
) -> Result<(), Error> {
    match block_on(stage.processor.process(batch.clone())) {
        Ok(ProcessResult::None) => {}
        Ok(ProcessResult::Single(output)) => next.push(output),
        Ok(ProcessResult::Multiple(outputs)) if outputs.len() <= 1 => next.extend(outputs),
        Ok(_) => {
            return Err(Error::Process(
                "a processor produced an unsupported result; arkflow test executes linear \
                 pipelines only"
                    .into(),
            ));
        }
        Err(error) => match stage.disposition {
            OperatorDisposition::Fail | OperatorDisposition::ErrorColumn => return Err(error),
            OperatorDisposition::Legacy => dlq.legacy_errors += batch.len() as u64,
            OperatorDisposition::Dlq | OperatorDisposition::Drop if batch.len() > 1 => {
                let half = batch.len() / 2;
                let slice = |start, count| {
                    let mut part =
                        MessageBatch::new_arrow(batch.record_batch().slice(start, count));
                    part.set_input_name(batch.get_input_name());
                    Arc::new(part)
                };
                // Recurse left first so downstream still sees source order.
                process_stage(stage, slice(0, half), next, dlq)?;
                process_stage(stage, slice(half, batch.len() - half), next, dlq)?;
            }
            OperatorDisposition::Drop => {}
            OperatorDisposition::Dlq => {
                dlq.record(
                    DlqStage::Processor,
                    &stage.label,
                    &error,
                    Some(&batch),
                    None,
                )?;
            }
        },
    }
    Ok(())
}

/// A codec-isolation marker row: `Some((reason, raw payload))` when the
/// decoded row carries the engine's `__arkflow_row_error` /
/// `__arkflow_row_payload` columns, `None` for a normal row.
fn row_error_marker(row: &MessageBatch) -> Result<Option<(String, Vec<u8>)>, Error> {
    use crate::codec::ROW_ERROR_COLUMN;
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
    Ok(Some((
        errors.value(0).to_string(),
        codec_marker_payload(row, 0)?,
    )))
}

fn codec_marker_payload(batch: &MessageBatch, index: usize) -> Result<Vec<u8>, Error> {
    use crate::codec::ROW_PAYLOAD_COLUMN;
    use datafusion::arrow::array::Array;
    let Some(column) = batch.record_batch().column_by_name(ROW_PAYLOAD_COLUMN) else {
        return Ok(Vec::new());
    };
    let payloads = column
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BinaryArray>()
        .ok_or_else(|| Error::Process("codec marker row has a malformed payload column".into()))?;
    Ok(if payloads.is_null(index) {
        Vec::new()
    } else {
        payloads.value(index).to_vec()
    })
}

/// Keep the JSONL sample path row-oriented, including for codecs that
/// decode more than one row from a supplied line.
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
