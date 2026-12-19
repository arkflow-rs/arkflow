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

//! Host-side behavior tests for the sandbox's JSON contract. These exercise
//! the same exported functions the browser loads (the `#[wasm_bindgen]`
//! macro keeps them as plain functions on native targets), and the CI wasm
//! job re-exercises the same five states through a real WASM runtime
//! (`crates/arkflow-wasm/ci/smoke.mjs`).

use arkflow_wasm::{capabilities, export_dag, parse_and_validate};
use serde_json::Value;

// L2 registers the REAL generate builder, so validation now enforces the
// component's actual schema (context + interval).
const GENERATE_SOURCE: &str =
    "    input:\n      type: generate\n      context: 'hello'\n      interval: 1s\n";

const VALID: &str = "logging:\n  level: info\nstreams:\n  - id: playground\n    input:\n      type: generate\n      context: 'hello'\n      interval: 1s\n    pipeline:\n      processors:\n        - type: json_to_arrow\n    output:\n      type: stdout\n";

const WINDOW: &str = "streams:\n  - id: win\n    input:\n      type: generate\n      context: 'hello'\n      interval: 1s\n    buffer:\n      type: tumbling_window\n      interval: 10s\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n    state:\n      backend: embedded_kv\n      durability: ephemeral\n";

fn parse(content: &str) -> Value {
    serde_json::from_str(&parse_and_validate(content)).expect("contract responses are valid JSON")
}

fn dag(content: &str) -> Value {
    serde_json::from_str(&export_dag(content)).expect("contract responses are valid JSON")
}

#[test]
fn window_admission_uses_only_parsed_buffer_fields() {
    let processing = WINDOW.replace("'hello'", "'aggregate_fields'") + "# time_field: ts";
    let validated = parse(&processing);
    assert_eq!(validated["ok"], true, "{validated}");
    assert!(validated["execution_blocker"].is_null(), "{validated}");

    for field in [
        "time_field: ts",
        "timestamp_field: ts",
        "aggregate_fields: [v]",
        "value_fields: [v]",
    ] {
        let event_time =
            processing.replace("interval: 10s", &format!("interval: 10s\n      {field}"));
        let validated = parse(&event_time);
        assert_eq!(validated["ok"], true, "{validated}");
        #[cfg(not(feature = "phase2"))]
        assert!(
            validated["execution_blocker"]
                .as_str()
                .is_some_and(|m| m.contains("heavy")),
            "{validated}"
        );
        #[cfg(feature = "phase2")]
        assert!(validated["execution_blocker"].is_null(), "{validated}");
    }
}

#[test]
fn capabilities_declare_the_l2_surface() {
    let caps: Value = serde_json::from_str(&capabilities()).unwrap();
    assert_eq!(caps["execute"], true, "L2 executes");
    assert_eq!(caps["validate"], true);
    assert_eq!(caps["dag"], true);
    assert!(caps["version"].is_string());
    // Contract §1: an execute:true build MUST carry execute_caps — the
    // frontend treats the pair as a drift signal otherwise.
    let caps_inner = &caps["execute_caps"];
    assert!(
        !caps_inner.is_null(),
        "execute:true without execute_caps is a contract drift"
    );
    let limits = &caps_inner["limits"];
    assert_eq!(limits["max_input_rows"], 10_000);
    assert_eq!(limits["max_input_rows_hard"], 100_000);
    assert_eq!(limits["max_payload_bytes"], 8 * 1024 * 1024);
    assert_eq!(limits["timeout_ms"], 5_000);
    assert_eq!(limits["wasm_linear_memory_bytes"], 256 * 1024 * 1024);
    assert_eq!(limits["capture_rows"], 1_000);
    let operators = caps_inner["operators"].as_array().expect("operators list");
    for expected in ["generate", "memory", "json_to_arrow", "arrow_to_json"] {
        assert!(
            operators.iter().any(|op| op == expected),
            "operators must advertise {expected}: {operators:?}"
        );
    }
    let components = caps["components"].as_array().expect("components list");
    assert!(
        components
            .iter()
            .any(|c| c["name"] == "sliding_window" && c["deprecated"] == true),
        "deprecated components must be advertised as such: {components:?}"
    );
    assert!(
        components
            .iter()
            .any(|c| c["name"] == "generate" && c["kind"] == "input"),
        "whitelist must cover a wasm-safe input"
    );
}

#[test]
fn valid_document_passes_with_summary() {
    let response = parse(VALID);
    assert_eq!(
        response["ok"], true,
        "expected a valid document: {response}"
    );
    assert_eq!(response["errors"], Value::Array(vec![]));
    assert_eq!(response["summary"]["streams"], 1);
    assert_eq!(response["summary"]["jobs"], 0);
}

#[test]
fn syntax_errors_carry_precise_locations() {
    // A tab in the indentation is illegal YAML; serde_yaml reports the
    // exact location and the contract extracts it for the editor gutter.
    let response = parse("streams:\n\t- id: broken\n");
    assert_eq!(response["ok"], false);
    let error = &response["errors"][0];
    assert_eq!(error["line"], 2, "expected line 2 in: {response}");
    assert_eq!(error["column"], 1, "expected column 1 in: {response}");
}

#[test]
fn unknown_component_surfaces_with_config_path() {
    let unknown = format!(
        "streams:\n  - id: s\n{GENERATE_SOURCE}    pipeline:\n      processors: []\n    output:\n      type: kafka_missing\n"
    );
    let response = parse(&unknown);
    assert_eq!(response["ok"], false);
    let error = &response["errors"][0];
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .to_lowercase()
            .contains("unknown output"),
        "expected an unknown-component message in: {response}"
    );
    assert_eq!(error["path"], "streams[0]");
    // The engine cannot locate semantic errors; the contract must not
    // invent a position.
    assert!(error["line"].is_null() && error["column"].is_null());
}

#[test]
fn deprecated_component_is_rejected() {
    let deprecated = "streams:\n  - id: s\n    input:\n      type: generate\n      context: 'hello'\n      interval: 1s\n    buffer:\n      type: sliding_window\n      window_size: 10\n      interval: 1s\n      slide_size: 5\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n";
    let response = parse(deprecated);
    assert_eq!(
        response["ok"], false,
        "sliding_window must be rejected: {response}"
    );
    let joined = response["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|error| error["message"].as_str().unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        joined.contains("sliding_window"),
        "expected the deprecation/migration message in: {joined}"
    );
}

#[test]
fn export_dag_matches_the_ui_contract() {
    let response = dag(VALID);
    assert_eq!(response["ok"], true, "expected a DAG: {response}");
    let dag = &response["dag"];
    assert_eq!(dag["id"], "playground");
    let nodes = dag["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 3, "source + one processor + sink: {response}");
    assert_eq!(nodes[0]["id"], "source");
    assert_eq!(nodes[0]["kind"], "source");
    assert_eq!(nodes[0]["component"], "generate");
    assert_eq!(nodes[0]["label"], "generate");
    assert_eq!(nodes[1]["kind"], "map");
    assert_eq!(nodes[1]["component"], "json_to_arrow");
    assert_eq!(nodes[2]["id"], "sink");
    assert_eq!(nodes[2]["component"], "stdout");
    for node in nodes {
        // Every node carries the full contract: {id, kind, component, label, meta}.
        for key in ["id", "kind", "component", "label", "meta"] {
            assert!(node.get(key).is_some(), "node missing '{key}': {node}");
        }
    }
    let edges = dag["edges"].as_array().unwrap();
    assert_eq!(edges.len(), 2, "{response}");
    assert_eq!(edges[0]["from"], "source");
    assert_eq!(edges[0]["to"], "p0-json_to_arrow");
    assert_eq!(edges[1]["from"], "p0-json_to_arrow");
    assert_eq!(edges[1]["to"], "sink");
}

#[test]
fn window_buffer_exports_a_window_operator() {
    let response = dag(WINDOW);
    assert_eq!(response["ok"], true, "expected a DAG: {response}");
    let nodes = response["dag"]["nodes"].as_array().unwrap();
    let window = nodes
        .iter()
        .find(|node| node["kind"] == "window")
        .expect("window operator exported");
    assert_eq!(window["meta"]["stateful"], true);
    assert!(window["meta"]["key_field"].is_string());
}

#[test]
fn export_dag_rejects_multi_stream_documents() {
    let two_streams = format!(
        "streams:\n  - id: a\n{GENERATE_SOURCE}    pipeline:\n      processors: []\n    output:\n      type: stdout\n  - id: b\n{GENERATE_SOURCE}    pipeline:\n      processors: []\n    output:\n      type: stdout\n"
    );
    let response = dag(&two_streams);
    assert_eq!(response["ok"], false);
    assert!(
        response["errors"][0]["message"]
            .as_str()
            .unwrap()
            .contains("single-stream"),
        "expected the single-stream restriction in: {response}"
    );
}

#[test]
fn validation_is_isomorphic_to_the_engine_validator() {
    // The sandbox must add no validation logic of its own: the exported
    // errors are a pure location-extraction pass over the very report the
    // native `--validate` path produces. Guard that with a direct
    // comparison against `configuration::validate_config`.
    let broken = "streams:\n  - id: s\n    input:\n      type: kafka_missing\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n";
    let config = arkflow_core::config::EngineConfig::from_yaml_str(broken)
        .expect("the document parses; the failure is semantic");
    let engine_report = arkflow_core::configuration::validate_config(&config);
    assert!(!engine_report.valid);

    let response = parse(broken);
    assert_eq!(response["ok"], false);
    let contract_errors = response["errors"].as_array().unwrap();
    assert_eq!(
        contract_errors.len(),
        engine_report.errors.len(),
        "error counts must match the engine report"
    );
    for (contract, engine) in contract_errors.iter().zip(&engine_report.errors) {
        assert_eq!(contract["message"], engine.message);
        assert_eq!(contract["path"], engine.path);
    }
}
