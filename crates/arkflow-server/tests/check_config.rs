use std::path::Path;
use std::process::{Command, Output};

fn check_config(path: &Path, env: &[(&str, &str)]) -> Output {
    // No ambient deployment settings or credentials are part of this fixture.
    Command::new(env!("CARGO_BIN_EXE_arkflow-server"))
        .env_clear()
        .envs(env.iter().copied())
        .args(["check-config", "--config"])
        .arg(path)
        .output()
        .unwrap()
}

fn assert_error(output: &Output, expected: &str) {
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains(expected));
}

#[test]
fn valid_file_does_not_create_storage_or_initialize_file_logging() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("hub.json");
    let db = dir.path().join("untouched.sqlite");
    let log = dir.path().join("untouched.log");
    std::fs::write(
        &config_path,
        serde_json::json!({
            "address": "127.0.0.1:0",
            "hub_storage": db,
            "node_token": "sample-node",
            "hub": {"operator_token": "sample-operator"},
            "logging": {"level": "info", "file_path": log}
        })
        .to_string(),
    )
    .unwrap();
    let output = check_config(&config_path, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("offline check"));
    assert!(stdout.contains("connectivity were not tested"));
    assert!(!stdout.contains("sample-"));
    assert!(!db.exists() && !log.exists());
}

#[test]
fn unknown_field_reports_its_path_without_echoing_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.yaml");
    for (content, name) in [
        ("adress: example-value\n", "adress"),
        ("ha:\n  lease_tt_ms: example-value\n", "ha.lease_tt_ms"),
    ] {
        std::fs::write(&path, content).unwrap();
        let output = check_config(&path, &[]);
        assert_error(&output, name);
        assert!(!String::from_utf8_lossy(&output.stderr).contains("example-value"));
    }
}

#[test]
fn file_and_environment_apply_the_same_startup_guard() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.toml");
    std::fs::write(&path, "address='127.0.0.1:4321'\ninsecure_local=true").unwrap();
    assert!(check_config(&path, &[]).status.success());
    assert_error(
        &check_config(&path, &[("ARKFLOW_HUB_ADDRESS", "0.0.0.0:4321")]),
        "insecure_local",
    );
    assert_error(
        &check_config(&path, &[("ARKFLOW_HUB_HA_ENABLED", "true")]),
        "ARKFLOW_HUB_STORAGE",
    );
}

#[test]
fn bad_syntax_type_and_tls_never_echo_configuration_values() {
    let dir = tempfile::tempdir().unwrap();
    const SAMPLE: &str = "ordinary-fixture-value";
    for (name, text, diagnostic) in [
        (
            "syntax.toml",
            format!("node_token='{SAMPLE}' extra"),
            "TOML parsing error",
        ),
        (
            "type.yaml",
            format!("lease_ttl_ms: {SAMPLE}"),
            "Configuration parsing error",
        ),
        (
            "tls.yaml",
            format!("insecure_local: true\naddress: 127.0.0.1:0\ntls_key: {SAMPLE}"),
            "tls_key",
        ),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        let output = check_config(&path, &[("ARKFLOW_HUB_HA_ENABLED", SAMPLE)]);
        assert_error(&output, diagnostic);
        assert!(!String::from_utf8_lossy(&output.stderr).contains(SAMPLE));
    }
}

#[test]
fn referenced_operator_credential_is_required_but_never_printed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hub.yaml");
    std::fs::write(
        &path,
        "hub_storage: postgres://localhost:1/unused\nnode_token: sample-node\nhub:\n  operator_token: \"${env:ARKFLOW_TEST_OPERATOR_KEY}\"\n",
    )
    .unwrap();
    assert_error(
        &check_config(&path, &[]),
        "Failed to resolve secret references",
    );
    let output = check_config(&path, &[("ARKFLOW_TEST_OPERATOR_KEY", "sample-operator")]);
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("sample-"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("sample-"));
}

#[test]
fn config_flag_and_path_are_required() {
    for args in [
        vec!["check-config"],
        vec!["check-config", "--config"],
        vec!["check-config", "hub.yaml"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_arkflow-server"))
            .env_clear()
            .args(args)
            .output()
            .unwrap();
        assert_error(&output, "check-config --config <FILE>");
    }
}
