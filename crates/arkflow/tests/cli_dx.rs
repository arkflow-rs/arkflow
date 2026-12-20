//! CLI DX integration suite for the polish-cli-dx-dlq change: process
//! robustness (P0-1), error streams (P1-1), validate visibility (P1-2),
//! diagnostics, scaffolding, the in-memory test runner, completions, and
//! the dry-run summary.
//!
//! These tests drive the real `arkflow` binary ([`CARGO_BIN_EXE_`]) so the
//! stdout/stderr/exit-code contracts are asserted end to end, and use the
//! plugin registry (via `initialize()`) for the in-memory executor.

use std::process::{Command, Stdio};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_arkflow")
}

fn run(args: &[&str]) -> std::process::Output {
    Command::new(bin())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("spawn arkflow")
}

fn write_config(dir: &tempfile::TempDir, name: &str, body: &str) -> String {
    let path = dir.path().join(name);
    std::fs::write(&path, body).unwrap();
    path.to_str().unwrap().to_string()
}

const OK_CONFIG: &str = "logging:\n  level: info\nstreams: []\n";
const BAD_YAML_CONFIG: &str = "logging: [oops\nstreams: ]]";

/// The `memory`/`json_to_arrow`/`sql` subset needs no feature gates, so this
/// suite also runs under `--no-default-features` builds.
#[test]
fn validate_success_prints_ok_to_stdout() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_config(&dir, "ok.yaml", OK_CONFIG);
    let output = run(&["--config", &path, "--validate"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("OK: config is valid"), "{stdout}");
    // Success keeps stdout clean of log noise beyond the marker: the log
    // line goes through the subscriber, but the marker must be present.
}

#[test]
fn component_discovery_rejects_unknown_output_formats() {
    for args in [
        &["components", "list", "--format", "jsno"][..],
        &["components", "show", "input", "generate", "-f", "jsno"][..],
    ] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("jsno") && stderr.contains("json"),
            "{stderr}"
        );
    }
}

#[test]
fn failure_paths_write_stderr_and_keep_stdout_clean() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Missing file.
    let output = run(&["--config", "/nonexistent/arkflow/missing.yaml"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty(), "stdout must stay clean");
    assert!(!String::from_utf8_lossy(&output.stderr).is_empty());

    // 2. Bad YAML.
    let path = write_config(&dir, "bad.yaml", BAD_YAML_CONFIG);
    let output = run(&["--config", &path]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty(), "stdout must stay clean");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.is_empty(), "{stderr}");

    // 3. Semantic error (unknown component) — the rustc-style diagnostic.
    let path = write_config(&dir, "unknown.yaml", UNKNOWN_COMPONENT_CONFIG);
    let output = run(&["--config", &path, "--validate"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("error:"), "{stderr}");
    assert!(stderr.contains("^^^"), "caret line expected: {stderr}");

    // 4. Missing --config without a subcommand.
    let output = run(&[]);
    assert_eq!(output.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&output.stderr).is_empty());

    // 5. Unknown flag keeps clap's usage error and exit 2.
    let output = run(&["--definitely-not-a-flag"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&output.stderr).is_empty());
}

const UNKNOWN_COMPONENT_CONFIG: &str = "logging:\n  level: info\nstreams:\n  - id: s1\n    input:\n      type: definitely-not-an-input\n    output:\n      type: stdout\n";

#[test]
fn minimal_stream_without_pipeline_validates() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "streams:\n  - id: minimal\n    input:\n      type: generate\n      context: '{}'\n      interval: 1s\n      batch_size: 1\n      count: 1\n    output:\n      type: stdout\n";
    let path = write_config(&dir, "minimal.yaml", yaml);
    let output = run(&["--config", &path, "--validate"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("OK: config is valid"), "{stdout}");
}

#[test]
fn dry_run_prints_the_compiled_dag_summary() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "streams:\n  - id: dag\n    input:\n      type: generate\n      context: '{}'\n      interval: 1s\n      batch_size: 1\n      count: 1\n    pipeline:\n      processors:\n        - type: json_to_arrow\n    output:\n      type: stdout\n";
    let path = write_config(&dir, "dag.yaml", yaml);
    let output = run(&["--config", &path, "--dry-run"]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("dry-run: config compiles"), "{stdout}");
    assert!(stdout.contains("stream dag:"), "{stdout}");
    assert!(stdout.contains("json_to_arrow"), "{stdout}");
    assert!(stdout.contains("source -> "), "{stdout}");
}

#[test]
fn completions_generate_for_all_three_shells() {
    for shell in ["zsh", "bash", "fish"] {
        let output = run(&["completions", shell]);
        assert!(output.status.success(), "{shell}: {output:?}");
        let script = String::from_utf8_lossy(&output.stdout);
        assert!(
            !script.trim().is_empty(),
            "{shell} completion must be non-empty"
        );
        assert!(
            script.contains("arkflow"),
            "{shell} completion must mention arkflow"
        );
    }
    // An unknown shell is a usage error.
    let output = run(&["completions", "powershell"]);
    assert_ne!(output.status.code(), Some(0));
}

#[test]
fn init_scaffold_and_validate_the_quickstart_template() {
    let dir = tempfile::tempdir().unwrap();
    let dir_str = dir.path().to_str().unwrap();
    let output = run(&["init", "quickstart", "--dir", dir_str]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Created"), "{stdout}");
    let config_path = dir.path().join("quickstart.yaml");
    assert!(config_path.exists());
    // init 后 -c 即通: validate passes.
    let output = run(&["--config", config_path.to_str().unwrap(), "--validate"]);
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("OK: config is valid"),
        "{output:?}"
    );
    // An unknown template fails with the catalog.
    let output = run(&["init", "nope"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("available templates"),
        "{output:?}"
    );
}

#[test]
fn test_runs_a_local_pipeline_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "logging:\n  level: info\nstreams:\n  - id: trial\n    input:\n      type: memory\n    pipeline:\n      processors:\n        - type: json_to_arrow\n        - type: sql\n          query: \"SELECT value FROM flow WHERE value > 2\"\n        - type: arrow_to_json\n    output:\n      type: stdout\n";
    let path = write_config(&dir, "trial.yaml", yaml);
    let sample = dir.path().join("sample.jsonl");
    std::fs::write(&sample, "{\"value\":1}\n{\"value\":3}\n{\"value\":5}\n").unwrap();
    let output = run(&[
        "test",
        "-c",
        &path,
        "--input",
        sample.to_str().unwrap(),
        "--max-rows",
        "10",
    ]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("stream trial:"), "{stdout}");
    assert!(stdout.contains("3 row(s) in"), "{stdout}");
    assert!(stdout.contains("2 out"), "{stdout}");
    assert!(stdout.contains("\"value\":3"), "{stdout}");
    assert!(stdout.contains("\"value\":5"), "{stdout}");
}

#[test]
fn trial_json_reports_totals_not_just_sample_size() {
    use std::time::{Duration, Instant};

    fn run_bounded(args: &[&str]) -> std::process::Output {
        let stdout = tempfile::NamedTempFile::new().unwrap();
        let stderr = tempfile::NamedTempFile::new().unwrap();
        let mut child = Command::new(bin())
            .args(args)
            .stdin(Stdio::null())
            .stdout(stdout.reopen().unwrap())
            .stderr(stderr.reopen().unwrap())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("arkflow test exceeded 60s: {args:?}");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        std::process::Output {
            status,
            stdout: std::fs::read(stdout.path()).unwrap(),
            stderr: std::fs::read(stderr.path()).unwrap(),
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let config = r#"streams:
  - id: trial
    input: {type: memory}
    pipeline:
      processors:
        - {type: json_to_arrow}
        - {type: sql, query: "SELECT value FROM flow WHERE value > 0"}
        - {type: arrow_to_json}
    output: {type: stdout}
"#;
    let path = write_config(&dir, "trial.yaml", config);
    let input: String = (1..=25).map(|n| format!("{{\"value\":{n}}}\n")).collect();
    let sample = write_config(&dir, "sample.jsonl", &input);
    let args = ["test", "-c", &path, "--input", &sample, "--max-rows", "2"];
    let output = run_bounded(&args);
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("output sample: 2 of 25 rows (truncated)")
    );

    let mut args = args.to_vec();
    args.extend(["--format", "json"]);
    let output = run_bounded(&args);
    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["schema_version"], 1);
    assert_eq!(result["max_rows"], 2);
    let streams = result["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 1);
    let stream = &streams[0];
    assert_eq!(stream["stream_id"], "trial");
    assert_eq!(stream["rows_in"], 25);
    assert_eq!(stream["rows_out"], 25);
    assert_eq!(stream["sampled_rows"], 2);
    assert_eq!(stream["outputs"].as_array().unwrap().len(), 2);
    assert_eq!(stream["truncated"], true);
    assert_eq!(stream["partial"], false);
    assert!(stream["error"].is_null());
    assert!(stream["skipped"].as_array().unwrap().iter().any(|s| {
        s.as_str()
            .is_some_and(|s| s.contains("production batch boundaries"))
    }));

    std::fs::write(&sample, "{\"value\":0}\n").unwrap();
    let output = run_bounded(&args);
    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let stream = &result["streams"][0];
    assert_eq!(stream["rows_in"], 1);
    assert_eq!(stream["rows_out"], 0);
    assert_eq!(stream["sampled_rows"], 0);
    assert_eq!(stream["truncated"], false);
    assert_eq!(stream["partial"], false);
}

#[test]
fn test_fatal_decode_exits_one_and_preserves_partial_results() {
    let dir = tempfile::tempdir().unwrap();
    let config = r#"streams:
  - id: trial
    input:
      type: memory
      codec: {type: json, on_error: fail}
    output: {type: stdout}
"#;
    let path = write_config(&dir, "trial.yaml", config);
    let sample = write_config(
        &dir,
        "sample.jsonl",
        "{\"v\":1}\n\nnot-json{{{\n{\"v\":2}\n",
    );

    for cap in ["0", "20"] {
        let output = run(&["test", "-c", &path, "--input", &sample, "--max-rows", cap]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stdout.contains("1 out, 0 dead-lettered"), "{stdout}");
        assert_eq!(stdout.contains(r#""v":1"#), cap != "0", "{stdout}");
        assert!(!stdout.contains(r#""v":2"#), "{stdout}");
        assert!(!stdout.contains("error:"), "{stdout}");
        assert!(stderr.contains("error: stream trial:"), "{stderr}");
        assert!(stderr.contains("JSONL line 3:"), "{stderr}");
    }

    let output = run(&["test", "-c", &path, "--input", &sample, "--format", "json"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let stream = &result["streams"][0];
    assert_eq!(stream["partial"], true);
    assert_eq!(stream["rows_out"], 1);
    assert_eq!(stream["sampled_rows"], 1);
    assert!(stream["error"].as_str().unwrap().contains("JSONL line 3:"));
}

#[test]
fn test_malformed_codec_markers_report_the_physical_jsonl_line() {
    let dir = tempfile::tempdir().unwrap();
    for policy in ["drop", "dlq"] {
        let config = format!(
            "streams:\n  - id: trial\n    input:\n      type: memory\n      codec: {{type: json, on_error: {policy}}}\n    output: {{type: stdout}}\n    error_output: {{type: stdout}}\n"
        );
        let path = write_config(&dir, "trial.yaml", &config);
        for (row, column) in [
            (r#"{"__arkflow_row_error":7}"#, "error"),
            (
                r#"{"__arkflow_row_error":"bad","__arkflow_row_payload":7}"#,
                "payload",
            ),
        ] {
            let sample = write_config(&dir, "sample.jsonl", &format!("\n{row}\n"));
            let output = run(&["test", "-c", &path, "--input", &sample]);
            assert_eq!(output.status.code(), Some(1), "{policy}: {output:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            let expected =
                format!("JSONL line 2: codec marker row has a malformed {column} column");
            assert!(stderr.contains(&expected), "{policy}: {stderr}");
        }
    }
}

#[test]
fn test_codec_drop_is_not_a_fatal_error_or_a_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let config = r#"streams:
  - id: trial
    input:
      type: memory
      codec: {type: json, on_error: drop}
    output: {type: stdout}
"#;
    let path = write_config(&dir, "trial.yaml", config);
    let sample = write_config(&dir, "sample.jsonl", "not-json{{{\n{\"v\":2}\n");
    let output = run(&["test", "-c", &path, "--input", &sample]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("1 out, 0 dead-lettered"), "{stdout}");
    assert!(stdout.contains(r#""v":2"#), "{stdout}");
}

#[test]
fn test_processor_policy_does_not_turn_every_error_into_a_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let sample = write_config(
        &dir,
        "sample.jsonl",
        "{\"v\":1}\n\nnot-json{{{\n{\"v\":2}\n",
    );
    for (policy, error_sink, code, rows, dlq) in [
        ("fail", false, 1, 1, 0),
        ("fail", true, 1, 1, 0),
        ("drop", false, 0, 2, 0),
        ("drop", true, 0, 2, 0),
        ("dlq", true, 0, 2, 1),
        ("", false, 1, 1, 0),
        ("", true, 0, 2, 0),
    ] {
        let mut config = String::from(
            "streams:\n  - id: trial\n    input: {type: memory}\n    output: {type: stdout}\n",
        );
        if error_sink {
            config.push_str("    error_output: {type: stdout}\n");
        }
        config.push_str("    pipeline:\n      processors:\n        - type: json_to_arrow\n");
        if !policy.is_empty() {
            config.push_str(&format!("          on_error: {policy}\n"));
        }
        let path = write_config(&dir, "trial.yaml", &config);
        let output = run(&["test", "-c", &path, "--input", &sample]);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{config}\n{output:?}");
        assert!(
            stdout.contains(&format!("{rows} out, {dlq} dead-lettered")),
            "{config}\n{stdout}"
        );
        assert_eq!(stdout.contains(r#""v":2"#), code == 0, "{config}\n{stdout}");
        assert_eq!(stderr.contains("JSONL line 3:"), code != 0, "{stderr}");
        assert_eq!(
            stdout.contains("dlq: [transform_error]"),
            dlq == 1,
            "{stdout}"
        );
        assert_eq!(
            stdout.contains("test skipped: legacy error_output forwarding"),
            policy.is_empty() && error_sink,
            "{stdout}"
        );
    }
}

#[test]
fn test_filtered_rows_are_not_mistaken_for_fan_out() {
    let dir = tempfile::tempdir().unwrap();
    let config = r#"streams:
  - id: trial
    input: {type: memory, codec: {type: json}}
    pipeline:
      processors:
        - {type: sql, query: "SELECT v FROM flow WHERE v > 10"}
        - {type: sql, query: "SELECT v FROM flow"}
    output: {type: stdout}
"#;
    let path = write_config(&dir, "trial.yaml", config);
    let sample = write_config(&dir, "sample.jsonl", "{\"v\":1}\n{\"v\":2}\n");
    let output = run(&["test", "-c", &path, "--input", &sample]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(
        stdout.contains("2 row(s) in, 0 out, 0 dead-lettered"),
        "{stdout}"
    );
    assert!(!stdout.contains("error:"), "{stdout}");
}

#[test]
fn test_dead_letters_bad_rows_through_the_real_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "logging:\n  level: info\nstreams:\n  - id: dlq-trial\n    input:\n      type: memory\n      codec:\n        type: json\n        on_error: dlq\n    output:\n      type: stdout\n    error_output:\n      type: stdout\n";
    let path = write_config(&dir, "dlq-trial.yaml", yaml);
    let sample = dir.path().join("sample.jsonl");
    std::fs::write(&sample, "not-json{{{\n{\"value\":1}\n").unwrap();
    let output = run(&[
        "test",
        "-c",
        &path,
        "--input",
        sample.to_str().unwrap(),
        "--max-rows",
        "10",
    ]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("1 dead-lettered"), "{stdout}");
    assert!(stdout.contains("dlq: [parse_error]"), "{stdout}");
    assert!(stdout.contains("1 out"), "{stdout}");
}

fn count_pipeline(input: &str, error_output: bool, decode: bool) -> String {
    let mut yaml =
        format!("streams:\n  - id: trial\n    input:\n{input}\n    pipeline:\n      processors:\n");
    if decode {
        yaml.push_str("        - type: json_to_arrow\n");
    }
    yaml.push_str(
        "        - {type: sql, query: \"SELECT COUNT(*) AS n FROM flow\"}\n        - type: arrow_to_json\n    output: {type: stdout}\n",
    );
    if error_output {
        yaml.push_str("    error_output: {type: stdout}\n");
    }
    yaml
}

fn generate_input(count: usize, size: usize) -> String {
    format!("      type: generate\n      interval: 0ms\n      count: {count}\n      batch_size: {size}\n      context: '{{\"v\":1}}'")
}

fn capture_counts(stdout: &str) -> Vec<u64> {
    stdout
        .lines()
        .filter_map(|line| line.strip_prefix("  out: "))
        .map(|row| {
            row.strip_prefix(r#"{"n":"#)
                .and_then(|value| value.strip_suffix('}'))
                .and_then(|value| value.parse().ok())
                .unwrap_or_else(|| panic!("unexpected COUNT output: {row}"))
        })
        .collect()
}

#[test]
fn test_local_generate_preserves_read_batches_including_the_remainder() {
    let dir = tempfile::tempdir().unwrap();
    for (count, size, expected) in [
        (1, 2, vec![1]),
        (2, 2, vec![2]),
        (4, 2, vec![2, 2]),
        (5, 2, vec![2, 2, 1]),
    ] {
        let yaml = count_pipeline(&generate_input(count, size), false, true);
        let path = write_config(&dir, "trial.yaml", &yaml);
        let output = run(&["test", "-c", &path]);
        assert!(output.status.success(), "{yaml}\n{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(capture_counts(&stdout), expected, "{stdout}");
        assert!(stdout.contains(&format!("{count} row(s) in")), "{stdout}");
        assert!(!stdout.contains("production batch boundaries"), "{stdout}");
    }
}

#[test]
fn test_jsonl_override_keeps_rows_separate_and_warns_about_batch_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = count_pipeline(&generate_input(2, 2), false, true);
    let path = write_config(&dir, "trial.yaml", &yaml);
    let sample = write_config(&dir, "sample.jsonl", "{\"v\":1}\n{\"v\":2}\n");
    let output = run(&["test", "-c", &path, "--input", &sample]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(capture_counts(&stdout), [1, 1], "{stdout}");
    assert!(
        stdout.contains("test skipped: production batch boundaries"),
        "{stdout}"
    );
}

#[test]
fn test_local_memory_counts_codec_batches_and_excludes_markers() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = count_pipeline(
        r#"      type: memory
      codec: {type: json, on_error: dlq}
      messages:
        - |-
          {"v":1}
          {"v":2}
        - 'not-json{{{'
        - '{"v":3}'"#,
        true,
        false,
    );
    let path = write_config(&dir, "trial.yaml", &yaml);
    let output = run(&["test", "-c", &path]);
    assert!(output.status.success(), "{yaml}\n{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(capture_counts(&stdout), [2, 1], "{stdout}");
    assert!(
        stdout.contains("4 row(s) in, 2 out, 1 dead-lettered"),
        "{stdout}"
    );
    assert!(stdout.contains("dlq: [parse_error]"), "{stdout}");
    assert!(stdout.contains("not-json{{{"), "{stdout}");
}

#[test]
fn test_local_batch_fail_drop_and_dlq_remain_distinct() {
    let dir = tempfile::tempdir().unwrap();
    for (policy, status, dead) in [("fail", 1, 0), ("drop", 0, 0), ("dlq", 0, 2)] {
        let yaml = format!(
            "streams:\n  - id: trial\n    input:\n{}\n    pipeline:\n      processors:\n        - {{type: json_to_arrow, on_error: {policy}}}\n    output: {{type: stdout}}\n    error_output: {{type: stdout}}\n",
            generate_input(2, 2).replace("'{\"v\":1}'", "'not-json{{{'"),
        );
        let path = write_config(&dir, "trial.yaml", &yaml);
        let output = run(&["test", "-c", &path]);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(status), "{yaml}\n{output:?}");
        assert!(
            stdout.contains(&format!("2 row(s) in, 0 out, {dead} dead-lettered")),
            "{stdout}"
        );
        assert_eq!(stderr.contains("Not valid JSON"), status == 1, "{stderr}");
        assert!(!stderr.contains("JSONL line"), "{stderr}");
        assert_eq!(stdout.matches("dlq: [transform_error]").count(), dead);
    }
}

#[test]
fn test_local_processor_dlq_retains_successful_sub_batch_for_downstream_sql() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = r#"streams:
  - id: trial
    input:
      type: memory
      codec: {type: json}
      messages:
        - |-
          {"v":"1"}
          {"v":"2"}
          {"v":"bad"}
          {"v":"4"}
    pipeline:
      processors:
        - {type: sql, on_error: dlq, query: "SELECT CAST(v AS BIGINT) AS k FROM flow"}
        - {type: sql, query: "SELECT COUNT(*) AS n FROM flow"}
        - type: arrow_to_json
    output: {type: stdout}
    error_output: {type: stdout}
"#;
    let path = write_config(&dir, "trial.yaml", yaml);
    let output = run(&["test", "-c", &path]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(capture_counts(&stdout), [2, 1], "{stdout}");
    assert!(
        stdout.contains("4 row(s) in, 2 out, 1 dead-lettered"),
        "{stdout}"
    );
    assert!(stdout.contains(r#"payload {"v":"bad"}"#), "{stdout}");
}

#[test]
fn test_local_batch_over_trial_limit_is_not_clipped_or_partially_processed() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = count_pipeline(&generate_input(10_001, 9_999), false, true);
    let path = write_config(&dir, "trial.yaml", &yaml);
    let output = run(&["test", "-c", &path]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(capture_counts(&stdout), [9_999], "{stdout}");
    assert!(
        stdout.contains("9999 row(s) in, 1 out, 0 dead-lettered"),
        "{stdout}"
    );
    assert!(
        stderr.contains("batch was not split or processed"),
        "{stderr}"
    );
}

/// A kafka source with an --input sample must run honestly: the source is
/// skipped (named), the sample drives the flow, nothing fakes rows.
#[cfg(feature = "connectors-kafka")]
#[test]
fn test_honestly_skips_the_kafka_source_and_names_it() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "logging:\n  level: info\nstreams:\n  - id: kafka-trial\n    input:\n      type: kafka\n      brokers: [localhost:9092]\n      topics: [trial]\n      consumer_group: arkflow-trial\n    pipeline:\n      processors:\n        - type: json_to_arrow\n        - type: arrow_to_json\n    output:\n      type: stdout\n";
    let path = write_config(&dir, "kafka-trial.yaml", yaml);
    let sample = dir.path().join("sample.jsonl");
    std::fs::write(&sample, "{\"value\":1}\n").unwrap();
    let output = run(&[
        "test",
        "-c",
        &path,
        "--input",
        sample.to_str().unwrap(),
        "--max-rows",
        "10",
    ]);
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("test skipped: requires external service (kafka"),
        "{stdout}"
    );
    assert!(stdout.contains("1 row(s) in"), "{stdout}");
    let output = run(&[
        "test",
        "-c",
        &path,
        "--input",
        sample.to_str().unwrap(),
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let stream = &result["streams"][0];
    assert_eq!(stream["rows_out"], 1);
    assert!(stream["skipped"].as_array().unwrap().iter().any(|s| s
        .as_str()
        .is_some_and(|s| s.contains("external service (kafka"))));
}

/// P0-1 regression: piping into `head` must terminate quietly (exit 0/141)
/// with no panic text on stderr.
#[cfg(unix)]
#[test]
fn pipe_to_head_exits_quietly_without_panic() {
    for args in [
        vec!["schema"],
        vec!["components", "list"],
        vec!["components", "list", "--format", "json"],
    ] {
        let script = format!("'{}' {} | head -3; exit $?", bin(), args.join(" "));
        let output = Command::new("sh").arg("-c").arg(&script).output().unwrap();
        let code = output.status.code();
        assert!(
            code == Some(0) || code == Some(141),
            "expected 0/141, got {code:?} for {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("panicked at"), "panic leaked: {stderr}");
    }
}

/// Ctrl+C drives a graceful stop with the one-line summary of real counters.
/// The signal is only delivered once `/health` reports running: the engine
/// installs its SIGINT watcher during startup, so an early signal would be
/// a race of the test, not of the engine. (Startup itself is quiet — the
/// engine logs nothing on stdout until something noteworthy happens.)
#[cfg(unix)]
#[test]
fn ctrl_c_prints_the_shutdown_summary() {
    use std::io::{Read, Write};
    let dir = tempfile::tempdir().unwrap();
    let yaml = "logging:\n  level: info\nstreams:\n  - id: summary\n    input:\n      type: generate\n      context: '{\"v\":1}'\n      interval: 10ms\n      batch_size: 1\n    output:\n      type: drop\n";
    let path = write_config(&dir, "summary.yaml", yaml);
    let mut child = Command::new(bin())
        .args(["--config", &path])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Wait until the health endpoint reports running (stream startup is
    // complete and the signal watcher is installed).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut running = false;
    while std::time::Instant::now() < deadline {
        if let Ok(mut stream) = std::net::TcpStream::connect("127.0.0.1:8080") {
            let request = b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            if stream.write_all(request).is_ok() {
                let mut response = String::new();
                let _ = stream.read_to_string(&mut response);
                if response.contains("200") {
                    running = true;
                    break;
                }
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    if !running {
        // Never leave a live engine behind: kill hard so a failure here
        // cannot poison other tests (the engine would hold port 8080).
        let _ = Command::new("kill")
            .arg("-9")
            .arg(child.id().to_string())
            .output();
        let mut stderr = String::new();
        if let Some(mut handle) = child.stderr.take() {
            let _ = handle.read_to_string(&mut stderr);
        }
        panic!("engine did not report running within 60s; stderr: {stderr}");
    }
    // Graceful stop via SIGINT now that the signal watcher is installed.
    std::thread::sleep(std::time::Duration::from_millis(300));
    let kill = Command::new("kill")
        .arg("-INT")
        .arg(child.id().to_string())
        .output()
        .expect("send SIGINT");
    assert!(kill.status.success(), "SIGINT delivery failed");
    let status = child.wait().expect("wait for shutdown");
    let mut stdout = String::new();
    if let Some(mut handle) = child.stdout.take() {
        let _ = handle.read_to_string(&mut stdout);
    }
    assert!(status.success(), "graceful stop must exit 0: {status:?}");
    assert!(stdout.contains("summary: processed "), "{stdout}");
    assert!(stdout.contains("elapsed "), "{stdout}");
}

/// The DLQ sink retry budget is configurable and validates.
#[test]
fn dlq_retry_budget_config_validates() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "logging:\n  level: info\nstreams:\n  - id: budget\n    input:\n      type: memory\n    output:\n      type: stdout\n    error_output:\n      type: stdout\n    dlq:\n      sink_retry_max_attempts: 5\n      sink_retry_max_backoff_ms: 800\n";
    let path = write_config(&dir, "budget.yaml", yaml);
    let output = run(&["--config", &path, "--validate"]);
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("OK: config is valid"),
        "{output:?}"
    );
    // A zero budget is a configuration error.
    let yaml = yaml
        .replace("sink_retry_max_attempts: 5", "sink_retry_max_attempts: 0")
        .replace("      sink_retry_max_backoff_ms: 800\n", "");
    let path = write_config(&dir, "budget-bad.yaml", &yaml);
    let output = run(&["--config", &path, "--validate"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("sink_retry_max_attempts"),
        "{output:?}"
    );
}
