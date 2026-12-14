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
    let mut stderr = String::new();
    if let Some(mut handle) = child.stderr.take() {
        let _ = handle.read_to_string(&mut stderr);
    }
    assert!(status.success(), "graceful stop must exit 0: {status:?}");
    // The summary goes to stderr: a stdout sink writing JSONL keeps its
    // data stream parseable.
    assert!(stderr.contains("summary: processed "), "{stderr}");
    assert!(stderr.contains("elapsed "), "{stderr}");
    assert!(
        !stdout.contains("summary:"),
        "summary leaked to stdout: {stdout}"
    );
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
