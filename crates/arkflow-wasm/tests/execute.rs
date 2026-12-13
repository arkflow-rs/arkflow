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

//! Host-side L2 execute-contract tests (`docs/l2-execute-contract.md`).
//! These exercise the same `run_pipeline` the browser loads: real plugin
//! components, the kernel's DLQ envelope, and the six hard limits. The CI
//! wasm job re-exercises the core states through a real WASM runtime
//! (`crates/arkflow-wasm/ci/smoke.mjs`).

use arkflow_wasm::execute::run_pipeline;
use serde_json::Value;

/// generate → stdout with no processors: every template row flows through.
const HELLO: &str = "logging:\n  level: info\nstreams:\n  - id: hello\n    input:\n      type: generate\n      context: '{ \"sensor\": \"temp_1\", \"value\": 21.5, \"ts\": 1757000000000 }'\n      interval: 1s\n      batch_size: 1\n      count: 5\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n";

/// memory input with one dirty row → json_to_arrow → stdout + error_output
/// (the DLQ preset shape).
const DLQ_SHAPE: &str = "streams:\n  - id: dlq-shape\n    input:\n      type: memory\n      messages:\n        - '{\"sensor\": \"temp_1\", \"value\": 21.5}'\n        - 'definitely-not-json'\n        - '{\"sensor\": \"temp_2\", \"value\": 22.0}'\n    pipeline:\n      processors:\n        - type: json_to_arrow\n    output:\n      type: stdout\n    error_output:\n      type: drop\n";

/// The columnar preset: raw JSON text → json_to_arrow → arrow_to_json.
const COLUMNAR: &str = "streams:\n  - id: columnar\n    input:\n      type: generate\n      context: '{ \"sensor\": \"temp_1\", \"value\": 21.5 }'\n      interval: 1s\n      batch_size: 3\n      count: 6\n    pipeline:\n      processors:\n        - type: json_to_arrow\n        - type: arrow_to_json\n    output:\n      type: stdout\n";

fn run(config: &str, input_jsonl: &str) -> Value {
    serde_json::from_str(&run_pipeline(config, input_jsonl)).expect("responses are valid JSON")
}

#[test]
fn hello_pipeline_runs_and_captures_rows() {
    let response = run(HELLO, "");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["input_truncated"], false);
    let outputs = &response["outputs"]["hello"];
    assert_eq!(outputs["rows"], 5, "{response}");
    assert_eq!(outputs["truncated"], false);
    let sample = outputs["sample"].as_array().expect("sample present");
    assert_eq!(sample.len(), 5);
    // Binary payloads keep their original text: the sample entry is the
    // original JSON object.
    assert_eq!(sample[0]["sensor"], "temp_1");
    assert_eq!(sample[4]["value"], 21.5);
    assert!(response["dlq"].is_null(), "no dirty rows: {response}");
    assert!(response["error"].is_null());
}

#[test]
fn jsonl_input_overrides_the_source_and_flows() {
    let response = run(HELLO, "{\"v\": 1}\n{\"v\": 2}\n{\"v\": 3}");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["outputs"]["hello"]["rows"], 3, "{response}");
    let sample = response["outputs"]["hello"]["sample"].as_array().unwrap();
    assert_eq!(sample[1]["v"], 2);
}

#[test]
fn dirty_rows_dead_letter_without_interrupting_the_flow() {
    let response = run(DLQ_SHAPE, "");
    assert_eq!(
        response["status"], "ok",
        "dlq rows must not fail the run: {response}"
    );
    // The two clean rows flowed; the dirty one is in the dlq array.
    assert_eq!(response["outputs"]["dlq-shape"]["rows"], 2, "{response}");
    let sample = response["outputs"]["dlq-shape"]["sample"]
        .as_array()
        .unwrap();
    assert_eq!(sample[0]["sensor"], "temp_1");
    assert_eq!(sample[1]["sensor"], "temp_2");

    let dlq = response["dlq"].as_array().expect("dlq present");
    assert_eq!(dlq.len(), 1, "{response}");
    let entry = &dlq[0];
    assert!(
        entry["stage"].as_str().unwrap().contains("json_to_arrow"),
        "stage names the failing processor: {entry}"
    );
    assert_eq!(entry["code"], "transform_error");
    assert!(
        !entry["message"].as_str().unwrap().is_empty(),
        "the error message survives the envelope"
    );
    assert_eq!(entry["row_ref"], 2, "the dirty row is the second input row");
    assert!(entry["ts"].as_i64().unwrap() > 0);
}

#[test]
fn columnar_round_trip_samples_real_arrow_rows() {
    let response = run(COLUMNAR, "");
    assert_eq!(response["status"], "ok", "{response}");
    // count=6 with batch_size=3: two batches of 3 → 6 rows total.
    assert_eq!(response["outputs"]["columnar"]["rows"], 6, "{response}");
    let sample = response["outputs"]["columnar"]["sample"]
        .as_array()
        .unwrap();
    assert_eq!(sample.len(), 6);
    // The chain ends in arrow_to_json, so the captured payload is the
    // original JSON again.
    assert_eq!(sample[0]["sensor"], "temp_1");
    assert_eq!(sample[5]["value"], 21.5);
}

#[test]
fn codec_dlq_policy_routes_bad_rows_and_keeps_good_rows() {
    // jsonl data through a config whose source codec decodes with the dlq
    // policy: the broken line dead-letters at the codec stage.
    let config = "streams:\n  - id: coded\n    input:\n      type: generate\n      context: '{ \"v\": 1 }'\n      interval: 1s\n      count: 1\n      codec:\n        type: json\n        on_error: dlq\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n    error_output:\n      type: drop\n";
    let input = "{\"v\": 10}\n{broken json\n{\"v\": 12}";
    let response = run(config, input);
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["outputs"]["coded"]["rows"], 2, "{response}");
    let dlq = response["dlq"].as_array().expect("dlq present");
    assert_eq!(dlq.len(), 1, "{response}");
    assert_eq!(
        dlq[0]["code"], "parse_error",
        "codec stage maps to parse_error"
    );
    assert!(
        dlq[0]["stage"].as_str().unwrap().starts_with("codec:"),
        "stage names the codec: {dlq:?}"
    );
    assert_eq!(dlq[0]["row_ref"], 2);
}

#[test]
fn own_source_codec_dlq_splits_marker_rows() {
    // The Playground's own-source shape (empty input_jsonl): the memory
    // component applies the source codec internally, its isolating
    // decoder emits marker rows, and the executor dead-letters them via
    // the codec stage instead of leaking them into the output
    // (l2-execute-contract.md §source-codec, v1.1).
    let config = "streams:\n  - id: coded\n    input:\n      type: memory\n      messages:\n        - '{\"v\": 1}'\n        - 'definitely-not-json'\n      codec:\n        type: json\n        on_error: dlq\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n    error_output:\n      type: drop\n";
    let response = run(config, "");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["outputs"]["coded"]["rows"], 1, "{response}");
    let sample = response["outputs"]["coded"]["sample"].as_array().unwrap();
    assert_eq!(sample[0]["v"], 1);
    assert!(
        !response["outputs"].to_string().contains("__arkflow_row_"),
        "marker rows must not leak into the output: {response}"
    );
    let dlq = response["dlq"].as_array().expect("dlq present");
    assert_eq!(dlq.len(), 1, "{response}");
    assert_eq!(dlq[0]["code"], "parse_error");
    assert!(
        dlq[0]["stage"].as_str().unwrap().starts_with("codec:"),
        "stage names the codec: {dlq:?}"
    );
    assert_eq!(dlq[0]["row_ref"], 2);
}

#[test]
fn json_to_arrow_without_codec_still_parses_rows() {
    // The hello preset without a codec: raw JSON text rows enter the
    // json_to_arrow processor; its arrow output is captured as JSON objects.
    let config = "streams:\n  - id: raw\n    input:\n      type: generate\n      context: '{ \"v\": 1 }'\n      interval: 1s\n      count: 2\n    pipeline:\n      processors:\n        - type: json_to_arrow\n    output:\n      type: stdout\n";
    let response = run(config, "");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["outputs"]["raw"]["rows"], 2, "{response}");
    let sample = response["outputs"]["raw"]["sample"].as_array().unwrap();
    assert_eq!(sample[0]["v"], 1);
}

#[test]
fn unsupported_operators_are_rejected_with_human_messages() {
    // Window buffers need a finite replay or an explicit JSONL override.
    let window = "streams:\n  - id: win\n    input:\n      type: generate\n      context: 'x'\n      interval: 1s\n    buffer:\n      type: tumbling_window\n      interval: 10s\n    state:\n      backend: embedded_kv\n      durability: ephemeral\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n";
    let response = run(window, "");
    assert_eq!(response["status"], "error", "{response}");
    assert_eq!(response["error"]["code"], "UNSUPPORTED_OPERATOR");
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("finite"),
        "{response}"
    );

    // Unsupported processor.
    let response = run("streams:\n  - id: s\n    input:\n      type: generate\n      context: 'x'\n      interval: 1s\n    pipeline:\n      processors:\n        - type: sql\n          query: 'SELECT * FROM data'\n    output:\n      type: stdout\n", "");
    assert_eq!(response["error"]["code"], "UNSUPPORTED_OPERATOR");

    // Native-only file input lacks the required input_type field.
    let response = run("streams:\n  - id: s\n    input:\n      type: file\n      path: '/tmp/data.json'\n      format: json\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n", "");
    assert_eq!(response["error"]["code"], "CONFIG_ERROR", "{response}");

    // Multi-stream document.
    let two = "streams:\n  - id: a\n    input:\n      type: generate\n      context: 'x'\n      interval: 1s\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n  - id: b\n    input:\n      type: generate\n      context: 'x'\n      interval: 1s\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n";
    let response = run(two, "");
    assert_eq!(response["error"]["code"], "UNSUPPORTED_OPERATOR");
}

#[test]
fn hard_input_limits_reject_before_execution() {
    // Rows beyond the hard bound → INPUT_LIMIT, nothing executed.
    let lines: Vec<String> = (0..100_001).map(|i| format!("{{\"v\": {i}}}")).collect();
    let input = lines.join("\n");
    let response = run(HELLO, &input);
    assert_eq!(response["status"], "error", "{response}");
    assert_eq!(response["error"]["code"], "INPUT_LIMIT");
    assert!(
        response["outputs"].is_null(),
        "nothing executed: {response}"
    );

    // Payload beyond 8 MiB → INPUT_LIMIT even with few rows.
    let fat = format!("{{\"pad\": \"{}\"}}", "x".repeat(9 * 1024 * 1024));
    let response = run(HELLO, &fat);
    assert_eq!(response["status"], "error", "{response}");
    assert_eq!(response["error"]["code"], "INPUT_LIMIT");
}

#[test]
fn soft_bound_truncates_with_the_flag_and_runs_to_the_hard_bound() {
    // 20k rows: above the soft bound (10k), below the hard bound → runs
    // everything, input_truncated: true.
    let lines: Vec<String> = (0..20_000).map(|i| format!("{{\"v\": {i}}}")).collect();
    let input = lines.join("\n");
    let response = run(HELLO, &input);
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["input_truncated"], true, "{response}");
    assert_eq!(response["outputs"]["hello"]["rows"], 20_000, "{response}");
    // Capture truncation: the sample keeps the first 1000 rows only.
    let outputs = &response["outputs"]["hello"];
    assert_eq!(outputs["truncated"], true);
    assert_eq!(outputs["sample"].as_array().unwrap().len(), 1_000);
}

#[test]
fn unbounded_generate_is_capped_at_the_hard_bound() {
    // No count → the generator would never stop; the executor caps it.
    let config = "streams:\n  - id: endless\n    input:\n      type: generate\n      context: '{ \"v\": 1 }'\n      interval: 1ms\n    pipeline:\n      processors: []\n    output:\n      type: drop\n";
    let response = run(config, "");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["input_truncated"], true, "{response}");
    assert_eq!(
        response["outputs"]["endless"]["rows"], 100_000,
        "{response}"
    );
    // drop counts without capturing.
    assert!(
        response["outputs"]["endless"]["sample"].is_null(),
        "{response}"
    );
    assert_eq!(response["outputs"]["endless"]["truncated"], false);
}

#[test]
fn yaml_and_config_errors_keep_the_l1_location_shape() {
    // Syntax error: line/column extracted like the L1 ValidationError.
    let response = run("streams:\n\t- id: broken\n", "");
    assert_eq!(response["status"], "error", "{response}");
    assert_eq!(response["error"]["code"], "PARSE_ERROR");
    assert_eq!(response["error"]["line"], 2);
    assert_eq!(response["error"]["col"], 1);

    // Semantic error: message surfaces, no invented position.
    let response = run("streams:\n  - id: s\n    input:\n      type: kafka_missing\n    pipeline:\n      processors: []\n    output:\n      type: stdout\n", "");
    assert_eq!(response["error"]["code"], "CONFIG_ERROR");
    assert!(
        response["error"]["message"]
            .as_str()
            .unwrap()
            .to_lowercase()
            .contains("unknown"),
        "{response}"
    );
}

#[test]
fn memory_input_reports_rows_for_a_dropping_sink() {
    // error_output drop counts dead letters; the main drop sink counts
    // without capturing.
    let config = "streams:\n  - id: dropped\n    input:\n      type: memory\n      messages:\n        - 'a'\n        - 'b'\n    pipeline:\n      processors: []\n    output:\n      type: drop\n";
    let response = run(config, "");
    assert_eq!(response["status"], "ok", "{response}");
    assert_eq!(response["outputs"]["dropped"]["rows"], 2, "{response}");
    assert!(response["outputs"]["dropped"]["sample"].is_null());
    assert_eq!(response["outputs"]["dropped"]["truncated"], false);
}

#[test]
fn drains_partial_batches_in_order_through_the_remaining_chain() {
    let yaml = r#"streams:
  - id: grouped
    input: {type: memory, messages: []}
    buffer: {type: memory, capacity: 10, timeout: 1s}
    pipeline:
      processors:
        - {type: batch, count: 2, timeout_ms: 1000}
        - {type: json_to_arrow}
        - {type: batch, count: 4, timeout_ms: 1000}
        - {type: arrow_to_json}
    output: {type: stdout}
"#;
    let response = run(
        yaml,
        "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n{\"n\":4}\n{\"n\":5}",
    );
    assert_eq!(response["status"], "ok", "{response}");
    let out = &response["outputs"]["grouped"];
    assert_eq!(out["rows"], 5, "{response}");
    assert_eq!(out["batches"], 2, "{response}");
    assert_eq!(out["sample"][4]["n"], 5);
    assert_eq!(
        run(&yaml.replace("count: 2", "count: bad"), "")["error"]["code"],
        "CONFIG_ERROR"
    );
}

#[test]
fn dirty_row_in_a_batch_does_not_drop_its_neighbors() {
    let yaml = DLQ_SHAPE.replace(
        "- type: json_to_arrow",
        "- {type: batch, count: 3, timeout_ms: 1000}\n        - type: json_to_arrow",
    );
    let response = run(&yaml, "");
    assert_eq!(response["outputs"]["dlq-shape"]["rows"], 2, "{response}");
    assert_eq!(response["dlq"][0]["row_ref"], 2, "{response}");
}

#[test]
fn kernel_windows_are_ephemeral_and_drain_at_eof() {
    for (kind, interval) in [("session_window", "gap"), ("tumbling_window", "interval")] {
        let yaml = format!(
            r#"streams:
  - id: win
    input:
      type: memory
      messages: ['{{"v":1}}','{{"v":2}}']
    buffer: {{type: {kind}, {interval}: 10s}}
    state: {{backend: embedded_kv, durability: ephemeral}}
    pipeline:
      processors:
        - type: json_to_arrow
    output: {{type: stdout}}
"#
        );
        for _ in 0..2 {
            let response = run(&yaml, "");
            let out = &response["outputs"]["win"];
            assert_eq!(out["rows"], 2, "{kind}: {response}");
            assert_eq!(out["batches"], 1);
            assert_eq!(out["sample"][1]["v"], 2);
        }
    }
}

#[test]
fn multiple_inputs_retire_individually_and_apply_child_codecs() {
    let yaml = r#"streams:
  - id: multi
    input:
      type: multiple_inputs
      inputs:
        - {type: memory, name: a, messages: ['{"id":1}'], codec: {type: json}}
        - type: memory
          name: b
          messages: ['{"op":"d","before":{"id":2},"after":null}', '{"op":"c","after":{"id":3}}']
          codec: {type: debezium_json}
    pipeline: {processors: []}
    output: {type: stdout, codec: {type: json}}
"#;
    let response = run(yaml, "");
    let out = &response["outputs"]["multi"];
    assert_eq!(out["rows"], 3, "{response}");
    assert_eq!(out["sample"][1]["op"], "d");
    assert_eq!(out["sample"][1]["id"], 2);
    assert_eq!(out["sample"][2]["id"], 3);
    assert_eq!(run(yaml, "test")["error"]["code"], "UNSUPPORTED_OPERATOR");
    assert_eq!(
        run(&yaml.replace("name: b", "name: a"), "")["error"]["code"],
        "CONFIG_ERROR"
    );
}

#[test]
fn native_stages_are_structural_only_and_never_treated_as_sources() {
    let yaml = r#"streams:
  - id: remote
    input:
      type: multiple_inputs
      inputs:
        - {type: memory, messages: []}
        - {type: kafka, brokers: ['localhost:9092'], topics: [orders], consumer_group: g}
    pipeline: {processors: []}
    output: {type: stdout}
"#;
    let check: Value = serde_json::from_str(&arkflow_wasm::parse_and_validate(yaml)).unwrap();
    assert_eq!(check["ok"], true, "{check}");
    assert!(check["execution_blocker"]
        .as_str()
        .unwrap()
        .contains("kafka"));
    assert_eq!(run(yaml, "")["error"]["code"], "UNSUPPORTED_OPERATOR");
    let with_codec = HELLO.replace(
        "type: stdout",
        "type: stdout\n      codec: {type: schema_registry, registry_url: 'http://localhost'}",
    );
    assert_eq!(
        run(&with_codec, "")["error"]["code"],
        "UNSUPPORTED_OPERATOR"
    );
    let oversized = HELLO
        .replace("batch_size: 1", "batch_size: 200000")
        .replace("count: 5", "count: 200000");
    assert_eq!(run(&oversized, "")["error"]["code"], "INPUT_LIMIT");
}

#[test]
fn sql_select_filters_projects_and_keeps_remainders_out_of_the_dlq() {
    let config = r#"streams:
  - id: selected
    input:
      type: memory
      codec: {type: json}
      messages: ['{"n":1,"device":"A"}','{"n":2,"device":"B"}','{"n":3,"device":"C"}']
    pipeline:
      processors:
        - {type: batch, count: 3, timeout_ms: 1000}
        - type: sql
          table_name: readings
          query: SELECT device AS name FROM readings WHERE n >= 2
    output: {type: stdout, codec: {type: json}}
"#;
    let result = run(config, "");
    assert_eq!(result["status"], "ok", "{result}");
    assert_eq!(
        result["outputs"]["selected"]["sample"],
        serde_json::json!([{"name":"B"},{"name":"C"}]),
        "{result}"
    );
    assert!(result.get("dlq").is_none(), "{result}");
    let bad_column = run(&config.replace("device AS name", "absent AS name"), "");
    assert_eq!(
        bad_column["error"]["code"], "PROCESSOR_ERROR",
        "{bad_column}"
    );
    let full_sql = config.replace("device AS name", "count(DISTINCT device)");
    let validation: Value =
        serde_json::from_str(&arkflow_wasm::parse_and_validate(&full_sql)).unwrap();
    assert_eq!(validation["ok"], true, "{validation}");
    assert!(validation["execution_blocker"]
        .as_str()
        .unwrap()
        .contains("sql"));
    let rejected = run(&full_sql, "");
    assert_eq!(rejected["error"]["code"], "UNSUPPORTED_OPERATOR");
    assert!(rejected.get("outputs").is_none());
}

#[test]
fn sql_aggregates_see_the_actual_source_batches_and_not_all_history() {
    let config = r#"streams:
  - id: totals
    input:
      type: generate
      count: 5
      batch_size: 2
      interval: 1s
      context: '{"n":4503599627370497}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: SELECT count(*) AS rows, sum(n) AS total FROM flow
    output: {type: stdout, codec: {type: json}}
"#;
    let result = run(config, "");
    assert_eq!(
        result["outputs"]["totals"]["sample"],
        serde_json::json!([
            {"rows":2,"total":"9007199254740994"},
            {"rows":2,"total":"9007199254740994"},
            {"rows":1,"total":4503599627370497_i64}
        ]),
        "{result}"
    );
}
