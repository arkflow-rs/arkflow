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

//! arkflow-wasm — browser WASM sandbox (L1).
//!
//! Exposes the engine's L1 surface to JavaScript over a stable JSON
//! contract (UI SPEC v1.0.1 §4.1): config parsing, deep validation with
//! precise error locations, and JobSpec DAG export — all by calling the
//! *same* functions the native binary uses (`configuration::validate_config`,
//! `stream_compiler::compile_engine_streams`), so there is no second logic
//! copy that could drift.
//!
//! L1 explicitly does NOT execute streams: `run_sample` always rejects, and
//! `capabilities()` declares `execute: false`. A false execution result is
//! never produced.
//!
//! Full feasibility findings: `docs/research/arkflow-wasm-spike.md`.

pub mod registry;

use arkflow_core::config::EngineConfig;
use arkflow_core::executor::stream_compiler;
use arkflow_core::job::{JobSpec, OperatorKind};
use arkflow_core::{configuration, Error};
use serde::Serialize;
use wasm_bindgen::prelude::wasm_bindgen;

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

/// `capabilities` / `run_sample` response shapes.
#[derive(Debug, Serialize)]
pub struct CapabilitiesResponse {
    pub execute: bool,
    pub validate: bool,
    pub dag: bool,
    pub version: &'static str,
    pub components: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub ok: bool,
    pub error: String,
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
    console_error_panic_hook::set_once();

    let config = match parse_document(content) {
        Ok(config) => config,
        Err(error) => {
            return serde_json::to_string(&ValidationResponse {
                ok: false,
                errors: vec![ValidationError::from_error(&error)],
                summary: None,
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
    console_error_panic_hook::set_once();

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

/// Declare what this build can do. L1: validation + DAG export, never
/// execution. Returns a JSON string `CapabilitiesResponse`.
#[wasm_bindgen]
pub fn capabilities() -> String {
    console_error_panic_hook::set_once();
    let response = CapabilitiesResponse {
        execute: false,
        validate: true,
        dag: true,
        version: env!("CARGO_PKG_VERSION"),
        components: registry::advertised_components(),
    };
    serde_json::to_string(&response).expect("capabilities response serializes")
}

/// L1 placeholder: the sandbox never executes streams. This always rejects
/// — a false execution result is never produced. The signature is frozen
/// so L2 (lazy-loaded execution chunk) can take it over. Returns a JSON
/// string `ErrorResponse`.
#[wasm_bindgen]
pub fn run_sample(_content: &str, _sample_json: &str) -> String {
    console_error_panic_hook::set_once();
    let response = ErrorResponse {
        ok: false,
        error: "execution is not available in this build (L1): run_sample will be served by the \
                L2 engine chunk"
            .to_string(),
    };
    serde_json::to_string(&response).expect("error response serializes")
}
