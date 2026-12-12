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

//! Host-side behavior check for the wasm spike API (the wasm smoke run in
//! the spike branch's `spike/smoke.mjs` exercises the same paths through a
//! real WASM runtime).

use arkflow_wasm::{dag_export_str, parse_config_str, validate_str};

const VALID: &str = r#"
logging:
  level: info
streams:
  - id: playground
    input:
      type: spike_in
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: spike_out
"#;

#[test]
fn parses_config_with_defaults() {
    let config = parse_config_str(VALID).expect("valid config must parse");
    assert_eq!(config.streams.len(), 1);
    assert_eq!(config.streams[0].id.as_deref(), Some("playground"));
}

#[test]
fn deep_validates_component_construction() {
    let report = validate_str(VALID).expect("valid config must parse for validation");
    assert!(
        report.valid,
        "expected no validation errors: {:?}",
        report.errors
    );
    assert!(report.errors.is_empty());
}

#[test]
fn exports_dag_operators_and_edges() {
    let dag = dag_export_str(VALID).expect("valid config must compile to a DAG");
    assert!(dag.contains("\"operators\""), "operators missing in: {dag}");
    let specs: Vec<serde_json::Value> =
        serde_json::from_str(&dag).expect("DAG export must be valid JSON");
    assert_eq!(specs.len(), 1);
    let operators = specs[0]["operators"].as_array().expect("operators array");
    let edges = specs[0]["edges"].as_array().expect("edges array");
    // Empty processor chain: fused into a bare source -> sink edge.
    assert_eq!(operators.len(), 2, "source + sink expected, got: {dag}");
    assert_eq!(edges.len(), 1, "one source->sink edge expected, got: {dag}");
    assert_eq!(edges[0]["from"], "source");
    assert_eq!(edges[0]["to"], "sink");
}

#[test]
fn parse_errors_carry_location() {
    // A tab in the indentation is illegal YAML; serde_yaml must report the
    // precise line/column.
    let broken = "streams:\n\t- id: broken\n";
    let error = parse_config_str(broken).expect_err("broken YAML must fail");
    let text = error.to_string();
    assert!(
        text.contains("line 2"),
        "expected line/column in the error, got: {text}"
    );
}

#[test]
fn unknown_component_surfaces_in_deep_validation() {
    let unknown = r#"
streams:
  - input:
      type: kafka_missing
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: spike_out
"#;
    let report = validate_str(unknown).expect("parse must succeed");
    assert!(!report.valid, "unknown component must fail validation");
    assert!(report
        .errors
        .iter()
        .any(|issue| issue.message.to_lowercase().contains("unknown input")));
}
