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

//! arkflow-wasm — browser WASM sandbox (L1 validation + L2 execute).
//!
//! Exposes the engine's browser surface to JavaScript over stable JSON
//! contracts: config parsing, deep validation with precise error locations,
//! JobSpec DAG export, and (L2) the synchronous execute sandbox
//! (`run_pipeline`, contract: `docs/l2-execute-contract.md`) — all by
//! calling the *same* functions the native binary uses
//! (`configuration::validate_config`, `stream_compiler::compile_engine_streams`,
//! the real plugin builders via `StreamJobAdapter`), so there is no second
//! logic copy that could drift.
//!
//! `capabilities()` truthfully declares what this build does; the L1
//! degraded shape (`execute:false` + `degrade_reason`) remains part of the
//! contract for builds without the execute chunk.
//!
//! Full feasibility findings: `docs/research/arkflow-wasm-spike.md`.

pub mod execute;
pub mod registry;
mod sql;
mod support;

use arkflow_core::config::EngineConfig;
use arkflow_core::executor::stream_compiler;
use arkflow_core::job::{JobSpec, OperatorKind};
use arkflow_core::{configuration, Error};
use serde::Serialize;
use wasm_bindgen::prelude::wasm_bindgen;

use execute::{
    CAPTURE_ROWS, MAX_INPUT_ROWS, MAX_INPUT_ROWS_HARD, MAX_PAYLOAD_BYTES, TIMEOUT_MS,
    WASM_LINEAR_MEMORY_BYTES,
};

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Mutex;

    static TIMEOUT_OVERRIDE_MS: Mutex<Option<u64>> = Mutex::new(None);

    pub(crate) fn timeout_override_ms() -> Option<u64> {
        *TIMEOUT_OVERRIDE_MS.lock().expect("timeout override lock")
    }

    pub(crate) fn set_timeout_override_ms(ms: Option<u64>) {
        *TIMEOUT_OVERRIDE_MS.lock().expect("timeout override lock") = ms;
    }
}

/// The shared panic hook for every exported entry point.
pub(crate) fn panic_hook() {
    console_error_panic_hook::set_once();
}

// ---------------------------------------------------------------------------
// JSON contract (UI SPEC v1.0.1 §4.1)
// ---------------------------------------------------------------------------

/// One validation issue. `line`/`column` are `null` when the engine cannot
/// locate the problem (semantic errors carry a config `path` instead);
/// they are precise (`serde_yaml` locations) for syntax errors.
#[derive(Debug, Serialize)]
pub struct ValidationError {
    pub message: String,
    pub line: Option<u64>,
    pub column: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl ValidationError {
    fn from_error(error: &Error) -> Self {
        let message = error.to_string();
        let (line, column) = extract_line_column(&message)
            .map(|(line, column)| (Some(line), Some(column)))
            .unwrap_or((None, None));
        Self {
            message,
            line,
            column,
            path: None,
        }
    }

    fn from_issue(issue: configuration::ConfigIssue) -> Self {
        let (line, column) = extract_line_column(&issue.message)
            .map(|(line, column)| (Some(line), Some(column)))
            .unwrap_or((None, None));
        Self {
            message: issue.message,
            line,
            column,
            path: Some(issue.path),
        }
    }
}

/// `parse_and_validate` response: `{ok, errors, summary?}`.
#[derive(Debug, Serialize)]
pub struct ValidationResponse {
    pub ok: bool,
    pub errors: Vec<ValidationError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<ValidationSummary>,
    /// A structural check is not permission to run a native-only connector.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_blocker: Option<String>,
}

/// What a validated document contains.
#[derive(Debug, Serialize)]
pub struct ValidationSummary {
    pub streams: usize,
    pub jobs: usize,
}

/// `export_dag` node: `{id, kind, component, label, meta}` — directly
/// renderable by the Playground topology view.
#[derive(Debug, Serialize)]
pub struct DagNode {
    pub id: String,
    pub kind: String,
    pub component: String,
    pub label: String,
    pub meta: serde_json::Value,
}

/// `export_dag` edge: `{from, to}`.
#[derive(Debug, Serialize)]
pub struct DagEdge {
    pub from: String,
    pub to: String,
}

/// `export_dag` payload for a single-stream document.
#[derive(Debug, Serialize)]
pub struct Dag {
    pub id: String,
    pub nodes: Vec<DagNode>,
    pub edges: Vec<DagEdge>,
}

/// `export_dag` response: `{ok, dag}` or `{ok:false, errors}`.
#[derive(Debug, Serialize)]
pub struct DagResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dag: Option<Dag>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errors: Option<Vec<ValidationError>>,
}

/// `capabilities` response shapes. An L2 build declares `execute: true` +
/// `execute_caps`; a degraded (L1-only) build declares `execute: false` +
/// `execute_caps: null` + a human-readable `degrade_reason` — there is
/// deliberately no third half-enabled state
/// (l2-execute-contract.md §1).
#[derive(Debug, Serialize)]
pub struct ExecuteLimits {
    pub max_input_rows: usize,
    pub max_input_rows_hard: usize,
    pub max_payload_bytes: u64,
    pub timeout_ms: u64,
    pub wasm_linear_memory_bytes: u64,
    pub capture_rows: usize,
}

#[derive(Debug, Serialize)]
pub struct ExecuteCaps {
    pub operators: Vec<&'static str>,
    pub limits: ExecuteLimits,
}

#[derive(Debug, Serialize)]
pub struct CapabilitiesResponse {
    pub execute: bool,
    pub validate: bool,
    pub dag: bool,
    pub version: &'static str,
    pub components: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execute_caps: Option<ExecuteCaps>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub degrade_reason: Option<&'static str>,
}

/// Extract the trailing ` at line N column M` location that serde_yaml
/// embeds in its error display. Returns the LAST match: the location of
/// the innermost problem, not of an outer context.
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

// ---------------------------------------------------------------------------
// Core operations (host-testable; `#[wasm_bindgen]` re-exports below)
// ---------------------------------------------------------------------------

fn parse_document(content: &str) -> Result<EngineConfig, Error> {
    // Same entry point the native engine uses for `--config -`; parse
    // errors keep their serde_yaml line/column locations.
    EngineConfig::from_yaml_str(content)
}

/// Parse + deep-validate a document: syntax, stream/job identity, spec +
/// graph checks, and component construction against the sandbox registry —
/// the identical `configuration::validate_config` the native `--validate`
/// command and the control plane run.
///
/// Returns a JSON string `ValidationResponse`; the sandbox never throws —
/// failures arrive as `{ok: false, errors: [...]}`.
#[wasm_bindgen]
pub fn parse_and_validate(content: &str) -> String {
    registry::register_once();
    panic_hook();

    let config = match parse_document(content) {
        Ok(config) => config,
        Err(error) => {
            return serde_json::to_string(&ValidationResponse {
                ok: false,
                errors: vec![ValidationError::from_error(&error)],
                summary: None,
                execution_blocker: None,
            })
            .expect("validation response serializes");
        }
    };
    let report = configuration::validate_config(&config);
    let summary = ValidationSummary {
        streams: config.streams.len(),
        jobs: config.jobs.len(),
    };
    let response = ValidationResponse {
        ok: report.valid,
        errors: report
            .errors
            .into_iter()
            .map(ValidationError::from_issue)
            .collect(),
        summary: Some(summary),
        execution_blocker: support::check(&config).err(),
    };
    serde_json::to_string(&response).expect("validation response serializes")
}

/// Compile the document's streams into JobSpecs and export the DAG as
/// `{id, nodes:[{id,kind,component,label,meta}], edges:[{from,to}]}` —
/// the same compiler the unified kernel executes. L1 requires a
/// single-stream document (the Playground surface); multi-stream
/// documents are rejected rather than merged. Returns a JSON string
/// `DagResponse`.
#[wasm_bindgen]
pub fn export_dag(content: &str) -> String {
    registry::register_once();
    panic_hook();

    let fail = |error: Error| {
        serde_json::to_string(&DagResponse {
            ok: false,
            dag: None,
            errors: Some(vec![ValidationError::from_error(&error)]),
        })
        .expect("dag response serializes")
    };
    let config = match parse_document(content) {
        Ok(config) => config,
        Err(error) => return fail(error),
    };
    let specs = match stream_compiler::compile_engine_streams(&config) {
        Ok(specs) => specs,
        Err(error) => return fail(error),
    };
    if specs.len() != 1 {
        return fail(Error::Config(format!(
            "export_dag expects a single-stream document; this document declares {} streams",
            specs.len()
        )));
    }
    let dag = dag_from_spec(&specs[0]);
    serde_json::to_string(&DagResponse {
        ok: true,
        dag: Some(dag),
        errors: None,
    })
    .expect("dag response serializes")
}

/// Map the compiled JobSpec onto the UI DAG contract. Node component:
/// source/sink resolve through the spec's source/sink declarations
/// (`input_type`/`output_type`); processors and window operators carry
/// `type` in their compiled config.
fn dag_from_spec(spec: &JobSpec) -> Dag {
    let source_type = |operator_id: &str| {
        spec.sources
            .iter()
            .find(|source| source.operator_id == operator_id)
            .map(|source| source.input_type.clone())
    };
    let sink_type = |operator_id: &str| {
        spec.sinks
            .iter()
            .find(|sink| sink.operator_id == operator_id)
            .map(|sink| sink.output_type.clone())
    };
    let nodes = spec
        .operators
        .iter()
        .map(|operator| {
            let kind = serde_json::to_value(operator.kind)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_else(|| format!("{:?}", operator.kind));
            let component = match operator.kind {
                OperatorKind::Source => source_type(&operator.id),
                OperatorKind::Sink => sink_type(&operator.id),
                OperatorKind::Window => operator
                    .config
                    .get("kind")
                    .and_then(serde_json::Value::as_str)
                    .map(|kind| format!("{kind}_window")),
                _ => operator
                    .config
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            }
            .unwrap_or_else(|| operator.id.clone());
            let label = operator
                .config
                .get("__arkflow_operator_label")
                .and_then(serde_json::Value::as_str)
                .or_else(|| {
                    operator
                        .config
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                })
                .map(str::to_owned)
                .unwrap_or_else(|| component.clone());
            let mut meta = serde_json::json!({ "stateful": operator.stateful });
            // The source's codec type rides the source node's meta: the
            // Playground's heavy-chunk routing keys on referenced component
            // names, and a source codec (debezium_json/protobuf/…) never
            // appears as a DAG node of its own.
            if operator.kind == OperatorKind::Source {
                if let Some(codec_type) = spec
                    .sources
                    .iter()
                    .find(|source| source.operator_id == operator.id)
                    .and_then(|source| source.codec.as_ref())
                    .map(|codec| {
                        codec
                            .name
                            .as_deref()
                            .unwrap_or(codec.codec_type.as_str())
                            .to_string()
                    })
                {
                    meta["codec"] = serde_json::json!(codec_type);
                }
            }
            if let Some(key_field) = &operator.key_field {
                meta["key_field"] = serde_json::json!(key_field);
            }
            if operator
                .config
                .get("__arkflow_error_sink")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                meta["error_sink"] = serde_json::json!(true);
            }
            DagNode {
                id: operator.id.clone(),
                kind,
                component,
                label,
                meta,
            }
        })
        .collect();
    let edges = spec
        .edges
        .iter()
        .map(|edge| DagEdge {
            from: edge.from.clone(),
            to: edge.to.clone(),
        })
        .collect();
    Dag {
        id: spec.id.as_str().to_string(),
        nodes,
        edges,
    }
}

/// Declare what this build can do. L2: validation + DAG export + the
/// synchronous execute sandbox over the whitelisted subset. Returns a JSON
/// string `CapabilitiesResponse`.
#[wasm_bindgen]
pub fn capabilities() -> String {
    panic_hook();
    let response = CapabilitiesResponse {
        execute: true,
        validate: true,
        dag: true,
        version: env!("CARGO_PKG_VERSION"),
        components: registry::advertised_components(),
        execute_caps: Some(ExecuteCaps {
            operators: execute::execute_operators(),
            limits: ExecuteLimits {
                max_input_rows: MAX_INPUT_ROWS,
                max_input_rows_hard: MAX_INPUT_ROWS_HARD,
                max_payload_bytes: MAX_PAYLOAD_BYTES,
                timeout_ms: TIMEOUT_MS,
                wasm_linear_memory_bytes: WASM_LINEAR_MEMORY_BYTES,
                capture_rows: CAPTURE_ROWS,
            },
        }),
        degrade_reason: None,
    };
    serde_json::to_string(&response).expect("capabilities response serializes")
}
