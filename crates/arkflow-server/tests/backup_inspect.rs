//! CLI coverage using artifacts produced by the existing offline backup path.

use arkflow_server::storage::{ControlPlaneStore, SCHEMA_VERSION};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_arkflow-server"))
        .args(args)
        .output()
        .unwrap()
}

fn inspect(path: &Path) -> Output {
    cli(&["backup", "inspect", "--from", path.to_str().unwrap()])
}

fn entries(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn inspect_reads_an_actual_backup_without_modifying_or_disclosing_its_data() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.sqlite");
    let output = dir.path().join("backup with % and #.sqlite");
    let store = ControlPlaneStore::open(source.to_str().unwrap())
        .await
        .unwrap();
    store.with_connection(|db| {
        db.execute(
            "INSERT INTO cp_users(user_id,role,created_at_ms,updated_at_ms) VALUES (?1,'reader',0,0)",
            ["private-fixture-value"],
        )?;
        Ok(())
    }).unwrap();
    drop(store);
    assert!(cli(&[
        "backup",
        "--from",
        source.to_str().unwrap(),
        "--to",
        output.to_str().unwrap()
    ])
    .status
    .success());
    let before = fs::read(&output).unwrap();
    let files = entries(dir.path());
    let result = inspect(&output);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let printed = String::from_utf8(result.stdout).unwrap();
    assert!(printed
        .lines()
        .any(|s| s == format!("format: SQLite; control-plane schema: {SCHEMA_VERSION}")));
    assert!(printed.lines().any(|s| s == "rows.cp_users: 1"));
    assert!(printed.lines().any(|s| s == "rows.cp_jobs: 0"));
    assert!(printed.contains("snapshot readable; restore not tested"));
    assert!(!printed.contains("private-fixture-value"));
    assert!(!printed.contains("cp_sessions"));
    assert_eq!(before, fs::read(&output).unwrap());
    assert_eq!(files, entries(dir.path()));

    let sidecar = dir.path().join("backup with % and #.sqlite-wal");
    fs::write(&sidecar, []).unwrap();
    let result = inspect(&output);
    assert_eq!(result.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&result.stderr).contains("sidecar"));
    assert!(result.stdout.is_empty());
    assert_eq!(before, fs::read(&output).unwrap());
    assert!(sidecar.exists());
}

#[test]
fn invalid_or_unsupported_files_have_no_success_report() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sample.sqlite");
    assert_eq!(inspect(&file).status.code(), Some(1));
    assert!(!file.exists());
    fs::write(&file, b"ordinary text file").unwrap();
    let non_sqlite = inspect(&file);
    assert_eq!(non_sqlite.status.code(), Some(1));
    assert!(non_sqlite.stdout.is_empty());
    fs::remove_file(&file).unwrap();
    let db = rusqlite::Connection::open(&file).unwrap();
    db.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
        .unwrap();
    drop(db);
    let future = inspect(&file);
    assert_eq!(future.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&future.stderr).contains("unsupported"));
    let db = rusqlite::Connection::open(&file).unwrap();
    db.pragma_update(None, "user_version", SCHEMA_VERSION)
        .unwrap();
    drop(db);
    let incomplete = inspect(&file);
    assert_eq!(incomplete.status.code(), Some(1));
    assert!(incomplete.stdout.is_empty());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("missing"));
}

#[test]
fn inspect_rejects_destinations_and_remote_urls() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("should-not-exist.sqlite");
    let destination = cli(&[
        "backup",
        "inspect",
        "--from",
        "snapshot",
        "--to",
        target.to_str().unwrap(),
    ]);
    assert_eq!(destination.status.code(), Some(2));
    assert!(!target.exists());
    let remote = cli(&[
        "backup",
        "inspect",
        "--from",
        "postgres://private-fixture-host/db",
    ]);
    assert_eq!(remote.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&remote.stderr).contains("private-fixture-host"));
}
