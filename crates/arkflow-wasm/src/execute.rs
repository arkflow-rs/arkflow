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

//! L2 — the browser execute sandbox (`docs/l2-execute-contract.md`).
//!
//! `run_pipeline(config_yaml, input_jsonl)` replays a single-stream config
//! synchronously over real engine components: the config is parsed,
//! deep-validated and compiled by the same L1 path, the operator chain is
//! built through `StreamJobAdapter` (the kernel's own component builder),
//! and each input row flows processor by processor into the built-in
//! `__capture_*` sink. Rows a stage rejects are dead-lettered with the
//! kernel's own envelope builder — the main flow never stops on them.
//!
//! This is deliberately NOT the tokio kernel: `std` clocks panic on
//! wasm32-unknown-unknown. Component construction runs outside any async
//! runtime (the memory input's eager codec decode rejects one); the drive
//! itself runs on a fresh current-thread runtime — the real DataFusion SQL
//! engine's execution runtime (datafusion-common-runtime JoinSet) requires a
//! tokio context, and neither a time nor an io driver is enabled, so no
//! drive future can park. The executor enforces the six contract limits
//! itself (row/byte bounds before execution, timeout + linear-memory guards
//! per row, capture truncation at the sink).

// The `RunResponse` envelope doubles as this module's error variant: it is
// the structured payload the sandbox returns, not an exception path, so the
// large-Err lint is noise here (boxing it would not change any hot path).
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use wasm_bindgen::prelude::wasm_bindgen;

use arkflow_core::codec::{Codec, CodecConfig, CodecOnError};
use arkflow_core::config::EngineConfig;
use arkflow_core::executor::dlq::{build_envelope_batch, dlq_error_kind, DlqStage};
use arkflow_core::executor::stream_compiler;
use arkflow_core::executor::StreamJobAdapter;
use arkflow_core::input::{Input, InputConfig};
#[cfg(feature = "phase2")]
use arkflow_core::job::OperatorSpec;
use arkflow_core::job::{JobComponentAdapter, JobSpec, OperatorKind, SinkSpec, SourceSpec};
use arkflow_core::processor::Processor;
use arkflow_core::{configuration, Error, MessageBatch, ProcessResult, Resource};

use crate::registry::register_once;

// ---------------------------------------------------------------------------
// Contract limits (execute_caps + enforcement use the same constants)
// ---------------------------------------------------------------------------

/// Soft input-row bound: inputs above it still run (up to the hard bound)
/// but the response carries `input_truncated: true`.
pub const MAX_INPUT_ROWS: usize = 10_000;
/// Hard input-row bound: beyond it the run rejects with `INPUT_LIMIT`
/// before executing anything, and unbounded sources stop here.
pub const MAX_INPUT_ROWS_HARD: usize = 100_000;
/// Whole-input byte bound.
pub const MAX_PAYLOAD_BYTES: u64 = 8 * 1024 * 1024;
/// Execution time budget, enforced at every row boundary (a single row
/// transform is additionally bounded by its payload size).
pub const TIMEOUT_MS: u64 = 5_000;
/// WASM linear-memory budget: crossing it returns a structured `OOM`
/// error; the optimized module is additionally capped at build time
/// (build-wasm.sh) so a missed guard can only trap the Worker, never
/// the tab.
pub const WASM_LINEAR_MEMORY_BYTES: u64 = 256 * 1024 * 1024;
/// Rows captured per output stream before `truncated: true`.
pub const CAPTURE_ROWS: usize = 1_000;

/// The legacy flat list is derived from the typed capability table, so
/// two component kinds sharing a name cannot widen admission by accident.
pub fn execute_operators() -> Vec<&'static str> {
    let mut names = Vec::new();
    for entry in crate::registry::PLAYGROUND_COMPONENTS {
        if crate::registry::executable(entry.kind, entry.name) && !names.contains(&entry.name) {
            names.push(entry.name);
        }
    }
    names.extend(["__dlq_file", "__dlq_stream"]);
    names
}

// ---------------------------------------------------------------------------
// RunResponse envelope (contract §3; mirrors the frontend wasmClient types)
// ---------------------------------------------------------------------------

#[derive(Debug, serde::Serialize)]
pub struct RunError {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub col: Option<u64>,
}

#[derive(Debug, serde::Serialize)]
pub struct OutputSample {
    pub rows: usize,
    pub batches: usize,
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, serde::Serialize)]
pub struct DlqEntry {
    pub ts: i64,
    pub stage: String,
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_ref: Option<u64>,
}

#[derive(Debug, serde::Serialize)]
pub struct RunResponse {
    pub status: &'static str,
    pub input_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<BTreeMap<String, OutputSample>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dlq: Option<Vec<DlqEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RunError>,
}

impl RunResponse {
    /// A completed run. Dirty rows (non-empty `dlq`) do not change the
    /// status: the whole point of phase 1 is "dead letters flow beside the
    /// main pipeline".
    fn ok(
        stream_id: &str,
        input_truncated: bool,
        outputs: OutputSample,
        dlq: Vec<DlqEntry>,
    ) -> Self {
        Self {
            status: "ok",
            input_truncated,
            outputs: Some(BTreeMap::from([(stream_id.to_string(), outputs)])),
            dlq: (!dlq.is_empty()).then_some(dlq),
            error: None,
        }
    }

    fn fatal(code: &'static str, message: String) -> Self {
        Self {
            status: "error",
            input_truncated: false,
            outputs: None,
            dlq: None,
            error: Some(RunError {
                code,
                message,
                line: None,
                col: None,
            }),
        }
    }

    /// Mid-run failure: the partial result survives so the UI can show how
    /// far the flow got before the resource guard fired.
    fn fatal_with_partial(
        code: &'static str,
        message: String,
        stream_id: &str,
        input_truncated: bool,
        outputs: OutputSample,
        dlq: Vec<DlqEntry>,
    ) -> Self {
        Self {
            status: "error",
            input_truncated,
            outputs: Some(BTreeMap::from([(stream_id.to_string(), outputs)])),
            dlq: (!dlq.is_empty()).then_some(dlq),
            error: Some(RunError {
                code,
                message,
                line: None,
                col: None,
            }),
        }
    }
}

// ---------------------------------------------------------------------------
// Clock + memory guard
//
// std::time panics on wasm32-unknown-unknown (no clock syscall on that
// target), so the wasm build reads the host clock through js_sys::Date.
// ---------------------------------------------------------------------------

fn now_ms() -> u64 {
    #[cfg(target_arch = "wasm32")]
    {
        js_sys::Date::now() as u64
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Current linear-memory usage in bytes. Zero on native (no linear memory;
/// the guard is a wasm-only contract).
fn linear_memory_bytes() -> u64 {
    #[cfg(target_arch = "wasm32")]
    {
        // One page = 64 KiB.
        (core::arch::wasm32::memory_size::<0>() as u64) * 65_536
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        0
    }
}

/// Timeout budget, test-overridable: the host contract tests fire it at
/// 0 ms instead of waiting 5 s.
fn timeout_budget_ms() -> u64 {
    #[cfg(test)]
    {
        if let Some(ms) = crate::test_support::timeout_override_ms() {
            return ms;
        }
    }
    TIMEOUT_MS
}

/// Row-boundary guard: deadline first (cheap), then linear memory.
/// `Err((code, message))` terminates the run with a structured resource
/// error.
fn resource_guard(deadline_ms: u64) -> Result<(), (&'static str, String)> {
    if now_ms() >= deadline_ms {
        return Err((
            "TIMEOUT",
            format!(
                "execution exceeded the {} ms sandbox budget; aborted at a row boundary",
                timeout_budget_ms()
            ),
        ));
    }
    let used = linear_memory_bytes();
    if used > WASM_LINEAR_MEMORY_BYTES {
        return Err((
            "OOM",
            format!(
                "sandbox linear memory usage {} bytes exceeds the {} byte budget",
                used, WASM_LINEAR_MEMORY_BYTES
            ),
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Location extraction — same convention as the L1 ValidationError
// ---------------------------------------------------------------------------

/// Extract the trailing ` at line N column M` location that serde_yaml
/// embeds in its error display (same routine as the L1 surface).
fn extract_line_column(text: &str) -> Option<(u64, u64)> {
    const LINE_MARKER: &str = "at line ";
    const COLUMN_MARKER: &str = "column ";
    let position = text.rfind(LINE_MARKER)?;
    let tail = &text[position + LINE_MARKER.len()..];
    let line = tail
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()?;
    let column_position = tail.find(COLUMN_MARKER)?;
    let column = tail[column_position + COLUMN_MARKER.len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>()
        .parse()
        .ok()?;
    Some((line, column))
}

fn located_error(code: &'static str, error: &Error) -> RunResponse {
    let message = error.to_string();
    let (line, column) = extract_line_column(&message)
        .map(|(line, column)| (Some(line), Some(column)))
        .unwrap_or((None, None));
    RunResponse {
        status: "error",
        input_truncated: false,
        outputs: None,
        dlq: None,
        error: Some(RunError {
            code,
            message,
            line,
            col: column,
        }),
    }
}

// ---------------------------------------------------------------------------
// Preflight: map the compiled JobSpec onto the phase-1 linear plan
// ---------------------------------------------------------------------------

struct PlannedProcessor {
    label: String,
    buffers: bool,
    /// Event-time watermark field for phase-2 window stages: after each
    /// delivery accumulates, the replay advances the operator's watermark to
    /// the batch's latest event timestamp and forwards every fired window.
    /// `None` for stateless processors and the base build's processing-time
    /// window playback.
    event_time_field: Option<String>,
    processor: Arc<dyn Processor>,
}

struct RunPlan {
    source_codec: Option<CodecConfig>,
    sink_codec: Option<Arc<dyn Codec>>,
    processors: Vec<PlannedProcessor>,
    /// `stdout` captures sample rows; `drop` counts without capturing.
    sink_captures: bool,
    dlq_max_payload_bytes: u64,
    /// Built source input(s): the single component source, or the
    /// `multiple_inputs` children in declared order. Construction happens in
    /// preflight — OUTSIDE the execution runtime — because component build
    /// paths decode eagerly outside any runtime (the memory input's codec
    /// decode rejects a current-thread runtime context).
    source_inputs: SourceInputs,
}

/// The built source surface of a plan.
enum SourceInputs {
    Single(Arc<dyn arkflow_core::input::Input>),
    FanIn(Vec<Arc<dyn arkflow_core::input::Input>>),
}

fn unsupported(message: String) -> RunResponse {
    RunResponse::fatal("UNSUPPORTED_OPERATOR", message)
}

fn sandbox_resource() -> Resource {
    Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    }
}

/// Walk the compiled spec's main flow (edges into the `error-sink` operator
/// are error routing, not data flow) and reject anything outside the
/// executable shape: whitelisted sources, one main sink, whitelisted
/// processors, and (phase 2) the stream's window buffer as a Window
/// operator. Components are built here through the kernel's own adapter —
/// the same builders the native engine runs.
fn preflight(spec: &JobSpec) -> Result<RunPlan, RunResponse> {
    if spec.sources.len() != 1 {
        return Err(unsupported(format!(
            "the sandbox executes exactly one source; this stream compiles {}",
            spec.sources.len()
        )));
    }
    let source = &spec.sources[0];
    let main_sinks: Vec<&SinkSpec> = spec
        .sinks
        .iter()
        .filter(|sink| sink.operator_id != "error-sink")
        .collect();
    if main_sinks.len() != 1 {
        return Err(unsupported(format!(
            "the sandbox executes exactly one output; this stream compiles {}",
            main_sinks.len()
        )));
    }
    let sink = main_sinks[0];
    if !matches!(sink.output_type.as_str(), "stdout" | "drop") {
        return Err(unsupported(format!(
            "output type '{}' is not executable in the sandbox (supported: stdout, drop)",
            sink.output_type
        )));
    }
    let error_sink = spec
        .sinks
        .iter()
        .find(|sink| sink.operator_id == "error-sink");
    if let Some(error_sink) = error_sink {
        if !matches!(error_sink.output_type.as_str(), "stdout" | "drop") {
            return Err(unsupported(format!(
                "error_output type '{}' is not executable in the sandbox (supported: stdout, \
                 drop)",
                error_sink.output_type
            )));
        }
    }

    let adapter = StreamJobAdapter::new(None)
        .map_err(|error| RunResponse::fatal("INTERNAL", error.to_string()))?;
    let resource = sandbox_resource();

    let mut processors = Vec::new();
    let mut current = source.operator_id.clone();
    let mut visited = vec![current.clone()];
    loop {
        let next: Vec<&str> = spec
            .edges
            .iter()
            .filter(|edge| edge.from == current && edge.to != "error-sink")
            .map(|edge| edge.to.as_str())
            .collect();
        match next.as_slice() {
            [] => {
                return Err(unsupported(
                    "the compiled stream does not reach its output (broken main flow)".to_string(),
                ));
            }
            [next] => {
                if visited.iter().any(|visited_id| visited_id == next) {
                    return Err(unsupported(
                        "the compiled stream contains a cycle; the sandbox executes linear \
                         pipelines only"
                            .to_string(),
                    ));
                }
                let operator =
                    spec.operators
                        .iter()
                        .find(|op| op.id == *next)
                        .ok_or_else(|| {
                            unsupported(format!(
                                "compiled operator '{next}' is missing from the spec"
                            ))
                        })?;
                match operator.kind {
                    OperatorKind::Sink => {
                        // The source input(s) build here, outside the
                        // execution runtime. A fan-in source's children must
                        // themselves be executable — reject any other type
                        // here, where the rejection can name it.
                        let source_inputs = if source.input_type == "multiple_inputs" {
                            let children = fan_in_child_configs(source, &resource)?;
                            SourceInputs::FanIn(children)
                        } else {
                            SourceInputs::Single(adapter.build_input(source, &resource).map_err(
                                |error| RunResponse::fatal("INTERNAL", error.to_string()),
                            )?)
                        };
                        return Ok(RunPlan {
                            source_codec: source.codec.clone(),
                            sink_codec: sink
                                .codec
                                .as_ref()
                                .map(|codec| codec.build(&resource))
                                .transpose()
                                .map_err(|e| RunResponse::fatal("CONFIG_ERROR", e.to_string()))?,
                            processors,
                            sink_captures: sink.output_type == "stdout",
                            dlq_max_payload_bytes: error_sink
                                .and_then(|sink| {
                                    sink.config.get("__arkflow_dlq").and_then(|dlq| {
                                        dlq.get("max_payload_bytes").and_then(|v| v.as_u64())
                                    })
                                })
                                .unwrap_or(65_536),
                            source_inputs,
                        });
                    }
                    OperatorKind::Window => {
                        #[cfg(not(feature = "phase2"))]
                        {
                            // Base build: bounded, deterministic playback of
                            // a legacy processing-time Stream buffer (#1471's
                            // extend-playground-replay contract).
                            let processor = arkflow_core::executor::window::replay_window(
                                &operator.config,
                                spec.state.as_ref().map_or(1, |state| state.format_version),
                            )
                            .map_err(|e| RunResponse::fatal("CONFIG_ERROR", e.to_string()))?;
                            processors.push(PlannedProcessor {
                                label: format!(
                                    "buffer:{}_window",
                                    operator.config["kind"].as_str().unwrap_or("unknown")
                                ),
                                buffers: true,
                                event_time_field: None,
                                processor,
                            });
                        }
                        #[cfg(feature = "phase2")]
                        {
                            processors.push(build_window_processor(spec, operator)?);
                        }
                        visited.push(next.to_string());
                        current = next.to_string();
                    }
                    OperatorKind::Map | OperatorKind::Filter => {
                        let processor_type = operator
                            .config
                            .get("type")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| {
                                unsupported(format!(
                                    "processor '{next}' has no component type in the compiled \
                                     config"
                                ))
                            })?;
                        let processor = adapter
                            .build_processor(operator, &resource)
                            .map_err(|error| RunResponse::fatal("INTERNAL", error.to_string()))?;
                        processors.push(PlannedProcessor {
                            label: format!("processor:{processor_type}"),
                            buffers: processor_type == "batch",
                            event_time_field: None,
                            processor,
                        });
                        visited.push(next.to_string());
                        current = next.to_string();
                    }
                    other => {
                        return Err(unsupported(format!(
                            "operator '{next}' compiles to a {other:?} stage; the sandbox \
                             executes linear source → processor → output pipelines only"
                        )));
                    }
                }
            }
            _ => {
                return Err(unsupported(format!(
                    "operator '{current}' fans out to {} main-flow branches; the sandbox \
                     executes linear pipelines only",
                    next.len()
                )));
            }
        }
    }
}

/// The `multiple_inputs` children, BUILT from the compiled source config.
/// Only the executable built-in sources are accepted — a child the sandbox
/// cannot drive (kafka, file, another fan-in) is rejected here, where
/// validation can name it, instead of failing mid-run.
fn fan_in_child_configs(
    source: &SourceSpec,
    resource: &Resource,
) -> Result<Vec<Arc<dyn arkflow_core::input::Input>>, RunResponse> {
    let Some(children) = source
        .config
        .get("inputs")
        .and_then(|inputs| inputs.as_array())
    else {
        return Err(unsupported(
            "multiple_inputs compiled without an inputs array; the sandbox cannot drive this \
             source"
                .to_string(),
        ));
    };
    children
        .iter()
        .map(|child| {
            let child_type = child
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            if !matches!(child_type, "generate" | "memory") {
                return Err(unsupported(format!(
                    "multiple_inputs child '{child_type}' is not executable in the sandbox \
                     (supported: generate, memory)"
                )));
            }
            let config: arkflow_core::input::InputConfig = serde_json::from_value(child.clone())
                .map_err(|error| {
                    RunResponse::fatal(
                        "INTERNAL",
                        format!("multiple_inputs child config invalid: {error}"),
                    )
                })?;
            config.build(resource).map_err(|error| {
                RunResponse::fatal(
                    "INTERNAL",
                    format!("multiple_inputs child build failed: {error}"),
                )
            })
        })
        .collect()
}

/// Build the stream's window buffer as the kernel's own columnar window
/// operator (phase-2 heavy build). The compiled config triggers on the
/// processing-time cadence (the legacy buffer contract); the replay flips it
/// to the watermark trigger and advances the watermark from the rows' event
/// timestamps, so window assignment and firing are fully deterministic — the
/// same watermark-triggered behavior a Job DAG window runs, on the in-memory
/// state backend (the replay has no durable state surface).
#[cfg(feature = "phase2")]
fn build_window_processor(
    spec: &JobSpec,
    operator: &OperatorSpec,
) -> Result<PlannedProcessor, RunResponse> {
    let mut config = operator.config.clone();
    let object = config.as_object_mut().ok_or_else(|| {
        unsupported("window operator compiled without a config object".to_string())
    })?;
    // The legacy stream buffer triggers on a wall-clock cadence and re-emits
    // concatenated rows; the replay runs the kernel's event-time window
    // instead: the watermark (advanced from the rows' event timestamps)
    // fires aligned windows and the output is the window aggregate
    // (window_start/window_end/key/count/sum/min/max) — the same shape a
    // Job DAG window emits.
    object.insert("trigger".into(), serde_json::json!("watermark"));
    object.insert("legacy_payload".into(), serde_json::json!(false));

    let timestamp_field = object
        .get("timestamp_field")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("__meta_timestamp")
        .to_string();
    let label = match object.get("kind").and_then(serde_json::Value::as_str) {
        Some("session") => "buffer:session_window",
        _ => "buffer:tumbling_window",
    };
    // The replay keeps window state in memory only: a stream that demands
    // durable state would claim recovery guarantees the sandbox cannot
    // honor, so it is rejected instead of silently downgraded.
    if spec
        .state
        .as_ref()
        .is_some_and(|state| state.durability == arkflow_core::job::StateDurability::Durable)
    {
        return Err(unsupported(
            "the sandbox keeps window state in memory (ephemeral only); declare `state: \
             {backend: embedded_kv, durability: ephemeral}` or run this stream on a native host \
             for durable state"
                .to_string(),
        ));
    }

    let backend = Arc::new(
        arkflow_core::state::InMemoryStateBackend::new(1).map_err(|error| {
            RunResponse::fatal("INTERNAL", format!("sandbox state backend: {error}"))
        })?,
    );
    let window_operator = stream_compiler_window_operator(&config, backend, spec.id.as_str())
        .map_err(|error| RunResponse::fatal("INTERNAL", error.to_string()))?;

    Ok(PlannedProcessor {
        label: label.to_string(),
        buffers: true,
        event_time_field: Some(timestamp_field),
        processor: window_operator,
    })
}

/// The kernel's public replay-window constructor (executor::window): the
/// same parsing/validation the graph builder runs.
#[cfg(feature = "phase2")]
fn stream_compiler_window_operator(
    config: &serde_json::Value,
    backend: Arc<dyn arkflow_core::state::StateBackend>,
    stream_id: &str,
) -> Result<Arc<dyn Processor>, Error> {
    arkflow_core::executor::window::replay_window_operator(
        config.clone(),
        backend,
        format!("{stream_id}#window"),
    )
}

// ---------------------------------------------------------------------------
// Capture sink (the contract's built-in __capture_* semantics)
// ---------------------------------------------------------------------------

struct CaptureSink {
    captures: bool,
    batches: usize,
    rows: usize,
    sample: Vec<serde_json::Value>,
}

impl CaptureSink {
    fn new(captures: bool) -> Self {
        Self {
            captures,
            batches: 0,
            rows: 0,
            sample: Vec::new(),
        }
    }

    /// Capture one delivered batch. Binary payloads keep their original
    /// text; arrow batches serialize row by row through arrow-json (the
    /// same display serializer the DLQ envelope uses).
    async fn write(
        &mut self,
        batch: &MessageBatch,
        codec: Option<&Arc<dyn Codec>>,
    ) -> Result<(), Error> {
        let rows = batch.num_rows();
        self.batches += 1;
        self.rows += rows;
        if !self.captures {
            return Ok(());
        }
        if let Some(codec) = codec {
            for payload in wait(codec.encode(batch.clone())).await? {
                if self.sample.len() >= CAPTURE_ROWS {
                    break;
                }
                self.sample.push(sample_entry(&payload));
            }
            return Ok(());
        }
        match batch.to_binary(DEFAULT_BINARY_VALUE_FIELD) {
            Ok(payloads) => {
                for payload in payloads {
                    if self.sample.len() >= CAPTURE_ROWS {
                        break;
                    }
                    self.sample.push(sample_entry(payload));
                }
            }
            Err(_) => {
                for index in 0..rows {
                    if self.sample.len() >= CAPTURE_ROWS {
                        break;
                    }
                    self.sample
                        .push(row_json_value(batch.record_batch(), index)?);
                }
            }
        }
        Ok(())
    }

    fn finish(mut self) -> OutputSample {
        // JS JSON.parse rounds integers beyond ±(2^53 - 1). Only change
        // the display sample, never the Arrow data passed to another stage.
        self.sample.iter_mut().for_each(preserve_wide_integers);
        OutputSample {
            rows: self.rows,
            batches: self.batches,
            // Counting sinks never truncate; capture sinks truncate when
            // rows beyond the cap were dropped from the sample.
            truncated: self.captures && self.rows > self.sample.len(),
            sample: self.captures.then_some(self.sample),
        }
    }
}

fn preserve_wide_integers(value: &mut serde_json::Value) {
    use serde_json::Value;
    const MAX_SAFE: u64 = (1 << 53) - 1;
    match value {
        Value::Number(n)
            if n.as_i64().is_some_and(|v| v.unsigned_abs() > MAX_SAFE)
                || n.as_u64().is_some_and(|v| v > MAX_SAFE) =>
        {
            *value = Value::String(n.to_string());
        }
        Value::Array(rows) => rows.iter_mut().for_each(preserve_wide_integers),
        Value::Object(fields) => fields.values_mut().for_each(preserve_wide_integers),
        _ => {}
    }
}

use arkflow_core::DEFAULT_BINARY_VALUE_FIELD;

/// One sample row: a payload that parses as a JSON object stays an object
/// (the playground renders objects); anything else wraps as {"value": …}.
fn sample_entry(payload: &[u8]) -> serde_json::Value {
    let text = String::from_utf8_lossy(payload);
    match serde_json::from_str::<serde_json::Value>(&text) {
        Ok(value @ serde_json::Value::Object(_)) => value,
        _ => serde_json::json!({ "value": text }),
    }
}

/// Serialize one RecordBatch row as a JSON object (arrow-json's display
/// form, one row per line — the same shape the DLQ payload column uses).
fn row_json_value(
    batch: &datafusion::arrow::record_batch::RecordBatch,
    row: usize,
) -> Result<serde_json::Value, Error> {
    let single = datafusion::arrow::compute::take_record_batch(
        batch,
        &datafusion::arrow::array::UInt32Array::from(vec![row as u32]),
    )
    .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    let mut buf = Vec::new();
    let mut writer = datafusion::arrow::json::LineDelimitedWriter::new(&mut buf);
    writer
        .write(&single)
        .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    writer
        .finish()
        .map_err(|error| Error::Process(format!("capture serialization failed: {error}")))?;
    let text = String::from_utf8_lossy(&buf);
    serde_json::from_str::<serde_json::Value>(&text)
        .map_err(|error| Error::Process(format!("capture produced invalid JSON: {error}")))
}

// ---------------------------------------------------------------------------
// DLQ bookkeeping — the kernel's own envelope builder feeds the response
// ---------------------------------------------------------------------------

struct DlqCollector {
    job_id: String,
    max_payload_bytes: u64,
    entries: Vec<DlqEntry>,
}

impl DlqCollector {
    fn new(job_id: &str, max_payload_bytes: u64) -> Self {
        Self {
            job_id: job_id.to_string(),
            max_payload_bytes,
            entries: Vec::new(),
        }
    }

    /// Dead-letter one record through `build_envelope_batch` — the same
    /// seven-column schema, payload truncation and error-kind mapping the
    /// native engine routes to `error_output` — then project the envelope
    /// row onto the response's flat JSON entry. `row_ref` is the 1-based
    /// input row number; EOS-drain emissions carry no row reference.
    fn record(
        &mut self,
        stage: DlqStage,
        label: &str,
        error: &Error,
        row_ref: Option<u64>,
        failed_row: Option<&MessageBatch>,
        raw_payload: Option<&[u8]>,
    ) -> Result<(), Error> {
        let kind = dlq_error_kind(stage, error, false);
        let msgs = [error.to_string()];
        let failed_rows = failed_row.map(|batch| batch.record_batch().clone());
        let raw_payloads = raw_payload.map(|payload| payload.to_vec());
        let raws = raw_payloads
            .as_deref()
            .map(|payload| vec![payload.to_vec()]);
        let envelope = build_envelope_batch(
            &self.job_id,
            label,
            kind,
            &msgs,
            failed_rows.as_ref(),
            raws.as_deref(),
            self.max_payload_bytes,
        )?;
        debug_assert_eq!(envelope.num_rows(), 1);

        let column_string = |name: &str| -> Option<String> {
            envelope
                .column_by_name(name)
                .and_then(|column| {
                    column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::StringArray>()
                })
                .map(|array| array.value(0).to_string())
        };
        let ts = envelope
            .column_by_name(arkflow_core::executor::dlq::DLQ_TIMESTAMP_COLUMN)
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
            })
            .map(|array| array.value(0))
            .unwrap_or(0);
        self.entries.push(DlqEntry {
            ts,
            stage: column_string(arkflow_core::executor::dlq::DLQ_OPERATOR_COLUMN)
                .unwrap_or_else(|| label.to_string()),
            code: column_string(arkflow_core::executor::dlq::DLQ_ERROR_KIND_COLUMN)
                .unwrap_or_else(|| kind.to_string()),
            message: column_string(arkflow_core::executor::dlq::DLQ_ERROR_MSG_COLUMN)
                .unwrap_or_default(),
            row_ref,
        });
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Row transport
// ---------------------------------------------------------------------------

/// Await one component future on the drive's current-thread runtime. Every
/// base-build component completes without ever parking (await-free futures);
/// phase-2 components (the real DataFusion SQL processor) may spawn onto the
/// runtime, which the awaited context provides.
async fn wait<F: std::future::Future>(future: F) -> F::Output {
    future.await
}

/// A codec-isolation marker row: `Some((reason, raw payload))` when the
/// decoded row carries the engine's `__arkflow_row_error` /
/// `__arkflow_row_payload` columns (see `codec::dlq`), `None` for a normal
/// row.
fn row_error_marker(row: &MessageBatch) -> Result<Option<(String, Vec<u8>)>, Error> {
    use arkflow_core::codec::{ROW_ERROR_COLUMN, ROW_PAYLOAD_COLUMN};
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

/// Slice only the row about to be processed. Materializing a Vec of
/// 100,000 one-row RecordBatches up front would defeat the resource guard.
fn one_row(batch: &MessageBatch, index: usize) -> MessageBatch {
    let mut row = MessageBatch::new_arrow(batch.record_batch().slice(index, 1));
    row.set_input_name(batch.get_input_name());
    row
}

/// The batch's latest event-time in milliseconds, read from a phase-2 window
/// stage's `timestamp_field` column. Mirrors the window operator's own
/// coercion (Int64 / Arrow Timestamp / Int32 / UInt32 / Date32 / Date64) so
/// the replay's watermark advances on exactly the values the operator
/// assigns windows from; a multi-row delivery advances the watermark by its
/// maximum (the kernel's per-batch watermark contract).
fn row_event_time_ms(batch: &MessageBatch, field: &str) -> Result<Option<i64>, Error> {
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, TimeUnit};

    let Some(column) = batch.record_batch().column_by_name(field) else {
        return Err(Error::Process(format!(
            "window timestamp field '{field}' is missing"
        )));
    };
    let scale_ms = |unit: &TimeUnit, value: i64| -> Result<i64, Error> {
        match unit {
            TimeUnit::Second => value
                .checked_mul(1_000)
                .ok_or_else(|| Error::Process("window timestamp overflows milliseconds".into())),
            TimeUnit::Millisecond => Ok(value),
            TimeUnit::Microsecond => Ok(value.div_euclid(1_000)),
            TimeUnit::Nanosecond => Ok(value.div_euclid(1_000_000)),
        }
    };
    let max_of = |casted: std::sync::Arc<dyn Array>| -> Result<Option<i64>, Error> {
        let values = casted
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::Process("window timestamp cast failed".into()))?;
        Ok(values.iter().flatten().max())
    };
    match column.data_type() {
        DataType::Int64 => {
            let values = column
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| Error::Process("window timestamp cast failed".into()))?;
            Ok(values.iter().flatten().max())
        }
        DataType::Timestamp(unit, _) => {
            let casted = cast(column, &DataType::Int64)
                .map_err(|error| Error::Process(format!("window timestamp cast: {error}")))?;
            max_of(casted)?
                .map(|value| scale_ms(unit, value))
                .transpose()
        }
        DataType::Int32 | DataType::UInt32 | DataType::Date64 => {
            let casted = cast(column, &DataType::Int64)
                .map_err(|error| Error::Process(format!("window timestamp cast: {error}")))?;
            max_of(casted)
        }
        DataType::Date32 => {
            let casted = cast(column, &DataType::Int64)
                .map_err(|error| Error::Process(format!("window timestamp cast: {error}")))?;
            max_of(casted)?
                .map(|days| {
                    days.checked_mul(86_400_000).ok_or_else(|| {
                        Error::Process("window timestamp overflows milliseconds".into())
                    })
                })
                .transpose()
        }
        other => Err(Error::Process(format!(
            "window timestamp field '{field}' has unsupported type {other:?}"
        ))),
    }
}

fn run_pipeline_inner(content: &str, input_jsonl: &str) -> Result<RunResponse, RunResponse> {
    register_once();

    if content.len() as u64 > MAX_PAYLOAD_BYTES || input_jsonl.len() as u64 > MAX_PAYLOAD_BYTES {
        return Err(RunResponse::fatal(
            "INPUT_LIMIT",
            format!("config or input exceeds {MAX_PAYLOAD_BYTES} bytes"),
        ));
    }

    // 1. Parse + deep-validate + compile: the identical L1 path.
    let config = match EngineConfig::from_yaml_str(content) {
        Ok(config) => config,
        Err(error) => return Err(located_error("PARSE_ERROR", &error)),
    };
    let report = configuration::validate_config(&config);
    if !report.valid {
        let message = report
            .errors
            .first()
            .map(|issue| issue.message.clone())
            .unwrap_or_else(|| "config failed validation".to_string());
        let (line, column) = extract_line_column(&message)
            .map(|(line, column)| (Some(line), Some(column)))
            .unwrap_or((None, None));
        return Err(RunResponse {
            status: "error",
            input_truncated: false,
            outputs: None,
            dlq: None,
            error: Some(RunError {
                code: "CONFIG_ERROR",
                message,
                line,
                col: column,
            }),
        });
    }
    crate::support::check(&config).map_err(unsupported)?;
    let specs = match stream_compiler::compile_engine_streams(&config) {
        Ok(specs) => specs,
        Err(error) => return Err(located_error("CONFIG_ERROR", &error)),
    };
    let spec = &specs[0]; // support::check admitted exactly one Stream
    let plan = preflight(spec)?;
    // Everything above ran OUTSIDE any execution runtime on purpose:
    // component build paths decode eagerly (the memory input's codec decode
    // rejects a current-thread runtime context). DataFusion's execution
    // runtime (`datafusion-common-runtime::JoinSet`) requires a tokio
    // context, so the drive below runs on a fresh current-thread runtime.
    // The runtime carries neither a time nor an io driver: wasm32 has no
    // clock syscalls, the sandbox has no network, and no drive future parks
    // on either.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| RunResponse::fatal("INTERNAL", format!("execution runtime: {error}")))?;
    runtime.block_on(async {
        let mut replay = Replay::new(&plan, spec.id.as_str());
        let input = &config.streams[0].input;
        let mut result = if input_jsonl.is_empty() {
            replay.components(spec, input).await
        } else {
            replay.jsonl(input, input_jsonl).await
        };
        if result.is_ok() {
            result = replay.drain().await;
        }
        let id = spec.id.as_str();
        match result {
            Ok(()) => Ok(RunResponse::ok(
                id,
                replay.truncated,
                replay.capture.finish(),
                replay.dlq.entries,
            )),
            Err(response) => {
                if let Some(error) = response.error.as_ref() {
                    if matches!(error.code, "TIMEOUT" | "OOM") {
                        return Ok(RunResponse::fatal_with_partial(
                            error.code,
                            error.message.clone(),
                            id,
                            replay.truncated,
                            replay.capture.finish(),
                            replay.dlq.entries,
                        ));
                    }
                }
                Err(response)
            }
        }
    })
}

fn run_pipeline_impl(content: &str, input_jsonl: &str) -> RunResponse {
    run_pipeline_inner(content, input_jsonl).unwrap_or_else(|response| response)
}

mod replay;
use replay::Replay;

// ---------------------------------------------------------------------------
// wasm_bindgen export
// ---------------------------------------------------------------------------

/// Execute a single-stream config against `input_jsonl` (JSON Lines; an
/// empty string means the config's own generate/memory source provides the
/// data). Returns a JSON string `RunResponse`; the sandbox never throws
/// and never exceeds its six contract limits (l2-execute-contract.md).
#[wasm_bindgen]
pub fn run_pipeline(content: &str, input_jsonl: &str) -> String {
    crate::panic_hook();
    // DataFusion's execution runtime (`datafusion-common-runtime::JoinSet`)
    // requires a tokio context, so the sandbox drives every component future
    // on a fresh current-thread runtime. The runtime carries neither a time
    // nor an io driver: wasm32 has no clock syscalls, the sandbox has no
    // network, and no sandbox future parks on either.
    let response = run_pipeline_impl(content, input_jsonl);
    serde_json::to_string(&response).expect("run response serializes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::set_timeout_override_ms;

    /// The deadline guard terminates with a structured TIMEOUT error at a
    /// row boundary (test drives the budget to 0 ms; the wasm CI smoke
    /// re-runs the whole executor through real wasm32 where the same guard
    /// reads js_sys::Date).
    #[test]
    fn timeout_fires_as_a_structured_error_with_partial_state() {
        set_timeout_override_ms(Some(0));
        let response = run_pipeline_impl(
            "streams:\n  - id: hello\n    input:\n      type: generate\n      context: '{ \"v\": 1 }'\n      interval: 1s\n      count: 5\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n",
            "",
        );
        set_timeout_override_ms(None);
        assert_eq!(response.status, "error");
        let error = response.error.expect("structured error");
        assert_eq!(error.code, "TIMEOUT");
        assert!(!error.message.is_empty());
        // The guard fired at the first row boundary: outputs is a valid
        // (empty) envelope member, never a missing one.
        let outputs = response.outputs.expect("partial outputs kept");
        assert_eq!(outputs["hello"].rows, 0);
    }

    /// The OOM decision is a pure threshold check; on wasm32 the usage side
    /// is the linear-memory size (js-invisible here), and the optimized
    /// module is additionally capped at build time so a missed guard can
    /// only trap the Worker, never the tab.
    #[test]
    fn oom_threshold_is_a_pure_comparison() {
        assert_eq!(
            WASM_LINEAR_MEMORY_BYTES, 268_435_456,
            "contract: 256 MiB linear-memory budget"
        );
        // resource_guard on native never fires the memory arm (usage is 0);
        // assert the guard passes at the contract budget.
        resource_guard(u64::MAX).expect("no false resource failures");
    }

    /// Row splitting preserves row content and input-name metadata: the
    /// processor chain and the capture sink see exactly the delivered rows.
    #[test]
    fn split_rows_preserves_payloads() {
        let batch = MessageBatch::new_binary(vec![
            b"{\"v\": 1}".to_vec(),
            b"{\"v\": 2}".to_vec(),
            b"{\"v\": 3}".to_vec(),
        ])
        .unwrap();
        let mut batch = batch;
        batch.set_input_name(Some("src".to_string()));
        let rows: Vec<_> = (0..batch.num_rows()).map(|i| one_row(&batch, i)).collect();
        assert_eq!(rows.len(), 3);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row.num_rows(), 1);
            assert_eq!(row.get_input_name(), Some("src".to_string()));
            let payload = row.to_binary(DEFAULT_BINARY_VALUE_FIELD).unwrap();
            assert_eq!(payload[0], format!("{{\"v\": {}}}", index + 1).as_bytes());
        }
    }
}
