//! Testable wiring for the `arkflow-server` binary entry point.
//!
//! The binary keeps only the environment/argv plumbing; the migrate
//! subcommand and the hub bootstrap live here so they can be exercised
//! in-process by integration tests.

mod backup_inspect;
pub use backup_inspect::run_backup_inspect;

use crate::hub::{Hub, HubConfig, HubHaConfig};
use crate::oidc::OidcFederation;
use crate::storage::table_copier;
use crate::storage::{ControlPlaneStore, StorageActor, StorageBackend};
use crate::{serve_hub, ServerConfig};
use std::error::Error;
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;

/// Whether a storage value selects the PostgreSQL backend (the normal
/// scheme dispatch: `postgres://`/`postgresql://` URLs; everything else is
/// a SQLite file path).
fn is_postgres_url(value: &str) -> bool {
    value.starts_with("postgres://") || value.starts_with("postgresql://")
}

/// Parse repeated `--flag value` pairs. A value without a pending flag is
/// dropped (so a stray argument cannot silently become an endpoint).
fn take_flags(args: &[String], names: &[&str]) -> Vec<Option<String>> {
    let mut slots: Vec<Option<String>> = vec![None; names.len()];
    let mut current: Option<usize> = None;
    for arg in args {
        match names.iter().position(|name| *name == arg.as_str()) {
            Some(index) => current = Some(index),
            None => {
                if let Some(index) = current.take() {
                    slots[index] = Some(arg.clone());
                }
            }
        }
    }
    slots
}

/// `arkflow-server migrate --from sqlite:<path> --to postgres:<url>`:
/// one-shot offline storage migration (see the hub-ha deployment docs).
///
/// Returns the process exit code: `0` on success, `2` on a usage error.
pub async fn run_migrate(
    args: &[String],
    error_sink: &mut dyn FnMut(String),
) -> Result<i32, Box<dyn Error + Send + Sync>> {
    let flags = take_flags(args, &["--from", "--to"]);
    let (Some(from), Some(to)) = (flags[0].clone(), flags[1].clone()) else {
        error_sink("usage: arkflow-server migrate --from sqlite:<path> --to postgres:<url>".into());
        return Ok(2);
    };
    let Some(sqlite_path) = from.strip_prefix("sqlite:") else {
        error_sink(format!("--from must start with sqlite: (got {from})"));
        return Ok(2);
    };
    if !is_postgres_url(&to) {
        error_sink(format!(
            "--to must start with postgres:// or postgresql:// (got {to})"
        ));
        return Ok(2);
    }
    let postgres_url = to;
    let report =
        crate::storage::migrate_tool::migrate_sqlite_to_postgres(sqlite_path, &postgres_url)
            .await
            .map_err(|error| {
                error_sink(format!("migration failed: {error}"));
                error
            })?;
    for (table, rows) in &report.rows_per_table {
        error_sink(format!("{table}: {rows} rows"));
    }
    error_sink(format!(
        "migration complete: {} rows total",
        report.total_rows()
    ));
    Ok(0)
}

/// `arkflow-server backup --from <store> --to <snapshot-file>`: produce a
/// consistent SQLite-format snapshot of the control-plane store. The store
/// is selected by the normal scheme dispatch (`postgres://` URL or a SQLite
/// path); the snapshot file must not exist.
///
/// Returns the process exit code: `0` on success, `2` on a usage error.
pub async fn run_backup(
    args: &[String],
    error_sink: &mut dyn FnMut(String),
) -> Result<i32, Box<dyn Error + Send + Sync>> {
    let flags = take_flags(args, &["--from", "--to"]);
    let (Some(store), Some(to)) = (flags[0].clone(), flags[1].clone()) else {
        error_sink("usage: arkflow-server backup --from <store> --to <snapshot-file>".into());
        return Ok(2);
    };
    if std::path::Path::new(&to).exists() {
        error_sink(format!(
            "backup failed: snapshot file already exists (refusing to overwrite): {to}"
        ));
        return Ok(2);
    }
    let report = if is_postgres_url(&store) {
        let backend = match ControlPlaneStore::open(&store).await {
            Ok(ControlPlaneStore::Postgres(backend)) => backend,
            Ok(ControlPlaneStore::Sqlite(_)) => {
                error_sink(format!(
                    "backup failed: {store} selected the SQLite backend despite its scheme"
                ));
                return Ok(2);
            }
            Err(error) => {
                error_sink(format!("backup failed: {error}"));
                return Err(error.into());
            }
        };
        match table_copier::backup_postgres_to_sqlite(backend.pool(), &to).await {
            Ok(report) => report,
            Err(error) => {
                // Fail closed: a partial snapshot must not linger where a
                // retry would refuse to overwrite it.
                let _ = std::fs::remove_file(&to);
                error_sink(format!("backup failed: {error}"));
                return Err(error.into());
            }
        }
    } else {
        // Opening a nonexistent path would silently create an empty store
        // and "back it up" — refuse instead.
        if !std::path::Path::new(&store).exists() {
            error_sink(format!(
                "backup failed: source store file does not exist: {store}"
            ));
            return Ok(2);
        }
        if let Err(message) = sqlite_control_plane_store_guard(Path::new(&store)) {
            error_sink(format!("backup failed: {message}"));
            return Ok(2);
        }
        let store = match ControlPlaneStore::open(&store).await {
            Ok(store) => store,
            Err(error) => {
                error_sink(format!("backup failed: {error}"));
                return Err(error.into());
            }
        };
        let actor = StorageActor::start(store, 128);
        match actor.backup_sqlite(&to).await {
            Ok(report) => report,
            Err(error) => {
                error_sink(format!("backup failed: {error}"));
                return Err(error.into());
            }
        }
    };
    for (table, rows) in &report.rows_per_table {
        error_sink(format!("{table}: {rows} rows"));
    }
    error_sink(format!(
        "backup complete: {} rows total -> {to}",
        report.total_rows()
    ));
    Ok(0)
}

/// `arkflow-server restore --from <snapshot-file> --to <store>`: import a
/// backup snapshot into an EMPTY control-plane store (scheme-dispatched
/// like `--from` of `backup`). Every Hub instance against the target must
/// be stopped; the empty check refuses any store that already holds rows.
///
/// Returns the process exit code: `0` on success, `2` on a usage error.
pub async fn run_restore(
    args: &[String],
    error_sink: &mut dyn FnMut(String),
) -> Result<i32, Box<dyn Error + Send + Sync>> {
    let flags = take_flags(args, &["--from", "--to"]);
    let (Some(from), Some(to)) = (flags[0].clone(), flags[1].clone()) else {
        error_sink("usage: arkflow-server restore --from <snapshot-file> --to <store>".into());
        return Ok(2);
    };
    if is_postgres_url(&from) {
        error_sink(format!(
            "restore failed: --from must be a SQLite snapshot file (got {from})"
        ));
        return Ok(2);
    }
    let snapshot = match standalone_restore_source(Path::new(&from)) {
        Ok(path) => path,
        Err(message) => {
            error_sink(format!("restore failed: {message}"));
            return Ok(2);
        }
    };
    // Open a WORKING COPY of the snapshot, never the archive itself: the
    // normal backend open flips the file's journal mode and may run schema
    // migration, and the archived backup must stay byte-identical (this also
    // lets restore read a snapshot from read-only media). The copy is
    // removed when the restore finishes, success or failure.
    let (_work_dir, work_copy) = match stage_restore_snapshot(&snapshot) {
        Ok(staged) => staged,
        Err(error) => {
            error_sink(format!(
                "restore failed: could not stage a working copy of the snapshot: {error}"
            ));
            return Ok(2);
        }
    };
    // Check again in case a sidecar appeared while the archive was being
    // copied. A live store is not a supported restore source; use backup.
    if let Err(message) = require_no_sqlite_sidecars(&snapshot) {
        error_sink(format!("restore failed: {message}"));
        return Ok(2);
    }
    // Inspect the working copy rather than opening the original through SQLite.
    if let Err(message) = require_control_plane_tables(&work_copy, &snapshot) {
        error_sink(format!("restore failed: {message}"));
        return Ok(2);
    }
    run_restore_from_snapshot(work_copy.to_string_lossy().as_ref(), &to, error_sink).await
}

fn stage_restore_snapshot(from: &Path) -> std::io::Result<(tempfile::TempDir, PathBuf)> {
    #[cfg(unix)]
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    // Each restore owns its directory, even with concurrent calls in one process.
    let mut builder = tempfile::Builder::new();
    builder.prefix("arkflow-restore-");
    #[cfg(unix)]
    let dir_permissions = std::fs::Permissions::from_mode(0o700);
    #[cfg(unix)]
    builder.permissions(dir_permissions.clone());
    let work_dir = builder.tempdir()?;
    // A restrictive umask may mask owner write or search permissions. Set
    // the final mode on this private directory without changing the umask.
    #[cfg(unix)]
    std::fs::set_permissions(work_dir.path(), dir_permissions)?;
    let work_copy = work_dir.path().join("snapshot.sqlite");

    // Copy the bytes, not the archive's permissions: SQLite opens the working
    // copy for writes even when the archive itself is read-only.
    let mut archive = std::fs::File::open(from)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut copy = options.open(&work_copy)?;
    #[cfg(unix)]
    copy.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    std::io::copy(&mut archive, &mut copy)?;
    Ok((work_dir, work_copy))
}

/// Restore body after the snapshot has been staged as a writable working
/// copy: version check via the normal open path, scheme-dispatched target,
/// empty check, copy, verify, sequences.
async fn run_restore_from_snapshot(
    snapshot_path: &str,
    target: &str,
    error_sink: &mut dyn FnMut(String),
) -> Result<i32, Box<dyn Error + Send + Sync>> {
    let from = snapshot_path;
    let to = target;
    // Opening the snapshot runs the normal version check: a snapshot newer
    // than this binary fails here, before any target is touched; an older
    // one is upgraded through the existing open-time migration path.
    let snapshot = match ControlPlaneStore::open(from).await {
        Ok(ControlPlaneStore::Sqlite(backend)) => backend,
        Ok(ControlPlaneStore::Postgres(_)) => {
            error_sink(format!(
                "restore failed: {from} opened as PostgreSQL although it is not a postgres:// URL"
            ));
            return Ok(2);
        }
        Err(error) => {
            error_sink(format!("restore failed: {error}"));
            return Err(error.into());
        }
    };
    let report = if is_postgres_url(to) {
        let backend = match ControlPlaneStore::open(&to).await {
            Ok(ControlPlaneStore::Postgres(backend)) => backend,
            Ok(ControlPlaneStore::Sqlite(_)) => {
                error_sink(format!(
                    "restore failed: {to} selected the SQLite backend despite its scheme"
                ));
                return Ok(2);
            }
            Err(error) => {
                error_sink(format!("restore failed: {error}"));
                return Err(error.into());
            }
        };
        match table_copier::restore_postgres_target(&snapshot, backend.pool()).await {
            Ok(report) => report,
            Err(error) => {
                error_sink(format!("restore failed: {error}"));
                return Err(error.into());
            }
        }
    } else {
        if let Err(message) = sqlite_control_plane_store_guard(Path::new(to)) {
            error_sink(format!("restore failed: {message}"));
            return Ok(2);
        }
        match table_copier::restore_sqlite_target(&snapshot, to).await {
            Ok(report) => report,
            Err(error) => {
                error_sink(format!("restore failed: {error}"));
                return Err(error.into());
            }
        }
    };
    for (table, rows) in &report.rows_per_table {
        error_sink(format!("{table}: {rows} rows"));
    }
    error_sink(format!(
        "restore complete: {} rows total -> {to}",
        report.total_rows()
    ));
    Ok(0)
}

/// Restore only from a self-contained backup. The SQLite main file alone
/// does not contain committed transactions still held in a WAL, and a
/// rollback journal may be needed to read a consistent database.
fn standalone_restore_source(file: &Path) -> Result<PathBuf, String> {
    let path = file.canonicalize().map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            format!("snapshot file does not exist: {}", file.display())
        } else {
            format!("cannot open snapshot file {}: {error}", file.display())
        }
    })?;
    let metadata = path
        .metadata()
        .map_err(|error| format!("cannot inspect snapshot file {}: {error}", path.display()))?;
    if !metadata.is_file() {
        return Err(format!(
            "expected a regular snapshot file: {}",
            path.display()
        ));
    }
    if metadata.len() == 0 {
        return Err(format!(
            "snapshot file is empty: {}; use a file created by arkflow-server backup",
            path.display()
        ));
    }
    require_no_sqlite_sidecars(&path)?;
    Ok(path)
}

fn require_no_sqlite_sidecars(path: &Path) -> Result<(), String> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        match Path::new(&sidecar).symlink_metadata() {
            Ok(_) => {
                return Err(format!(
                    "expected a standalone snapshot; SQLite sidecar {suffix} is present for {}; use arkflow-server backup",
                    path.display()
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "cannot check SQLite sidecar {suffix} for {}: {error}",
                    path.display()
                ));
            }
        }
    }
    Ok(())
}

/// A new store path or zero-length placeholder can be initialized by SQLite.
/// An existing database must be recognizable before the normal open path
/// adds or migrates control-plane tables.
fn sqlite_control_plane_store_guard(path: &Path) -> Result<(), String> {
    match path.metadata() {
        Ok(metadata) if metadata.is_file() && metadata.len() == 0 => Ok(()),
        Ok(metadata) if metadata.is_file() => require_control_plane_tables(path, path),
        Ok(_) => Err(format!(
            "expected a regular SQLite store file: {}",
            path.display()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "cannot inspect SQLite store {}: {error}",
            path.display()
        )),
    }
}

fn require_control_plane_tables(path: &Path, label: &Path) -> Result<(), String> {
    let connection =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|error| format!("cannot read SQLite file {}: {error}", label.display()))?;
    // These two exact names are in the base schema, including older stores.
    // Leave schema version checks and migrations to the normal open path.
    let is_control_plane: bool = connection
        .query_row(
            "SELECT COUNT(*) = 2 FROM sqlite_master \
             WHERE type = 'table' AND name IN ('cp_nodes', 'cp_jobs')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("cannot read SQLite schema {}: {error}", label.display()))?;
    if !is_control_plane {
        return Err(format!(
            "refusing to use {}: it is not a control-plane database",
            label.display()
        ));
    }
    Ok(())
}

/// Validate the HA configuration against the selected storage backend.
///
/// HA requires external storage; a SQLite-backed HA deployment is allowed
/// but logs a development-only warning.
pub fn validate_ha_config(ha: &HubHaConfig, config: &ServerConfig) -> Result<(), String> {
    if !ha.enabled {
        return Ok(());
    }
    if ha.lease_ttl_ms < 1_000 {
        return Err(format!(
            "ha.lease_ttl_ms must be at least 1000 ms (got {})",
            ha.lease_ttl_ms
        ));
    }
    if let Some(url) = ha.advertise_url.as_deref() {
        let parsed = url::Url::parse(url).map_err(|error| {
            format!(
                "ha.advertise_url (ARKFLOW_HUB_HA_ADVERTISE_URL) is not a valid absolute http(s) URL: {error}"
            )
        })?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(
                "ha.advertise_url (ARKFLOW_HUB_HA_ADVERTISE_URL) must be an absolute http(s) URL with a host"
                    .to_string(),
            );
        }
    }
    if config.hub_storage.is_none() {
        return Err(
            "ARKFLOW_HUB_HA_ENABLED requires ARKFLOW_HUB_STORAGE (use a PostgreSQL URL for multi-instance HA)"
                .into(),
        );
    }
    let is_postgres = config.hub_storage.as_deref().is_some_and(|value| {
        value.starts_with("postgres://") || value.starts_with("postgresql://")
    });
    if !is_postgres {
        tracing::warn!(
            "HA election is enabled on a SQLite store: multi-instance HA requires the \
             PostgreSQL backend; this configuration is for development and testing only"
        );
    }
    Ok(())
}

/// Build the hub from explicit config and serve it until cancellation.
pub async fn serve_from_config(
    hub_config: HubConfig,
    config: ServerConfig,
    ha: HubHaConfig,
    cancellation: CancellationToken,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut hub = if let Some(path) = config.hub_storage.as_deref() {
        let store = ControlPlaneStore::open(path).await?;
        // Seed both id sequences above everything a previous process
        // persisted, BEFORE the Hub mints its first id: a reused durable
        // primary key either fails the insert or silently overwrites an
        // older record.
        crate::hub::seed_control_plane_floor(store.id_sequence_floor().await?);
        crate::storage::seed_intent_counter(store.intent_counter_floor().await?);
        Hub::with_storage(hub_config, StorageActor::start(store, 128)).with_ha(ha)
    } else {
        Hub::new(hub_config).with_ha(ha)
    };
    if let Some(oidc) = OidcFederation::from_env().await {
        hub = hub.with_oidc(oidc);
    }
    if config.node_bootstrap_disabled {
        hub = hub.with_node_bootstrap_disabled(true);
    }
    if config.allow_shared_node_token_break_glass {
        hub = hub.with_allow_shared_node_token_break_glass(true);
    }
    serve_hub(hub, config, cancellation).await
}

#[cfg(test)]
mod tests {
    #[test]
    fn restore_working_copies_have_independent_lifetimes() {
        let archives = tempfile::tempdir().unwrap();
        let first = archives.path().join("first");
        let second = archives.path().join("second");
        std::fs::write(&first, b"first archive").unwrap();
        std::fs::write(&second, b"second archive").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&first, std::fs::Permissions::from_mode(0o400)).unwrap();
        }

        let (first_dir, first_copy) = super::stage_restore_snapshot(&first).unwrap();
        let (_second_dir, second_copy) = super::stage_restore_snapshot(&second).unwrap();
        assert_ne!(first_copy.parent(), second_copy.parent());
        assert!(!first_copy.metadata().unwrap().permissions().readonly());
        assert_eq!(std::fs::read(&first_copy).unwrap(), b"first archive");
        std::fs::write(&first_copy, b"updated working copy").unwrap();
        drop(first_dir);

        assert!(!first_copy.exists());
        assert_eq!(std::fs::read(&second_copy).unwrap(), b"second archive");
        assert_eq!(std::fs::read(&first).unwrap(), b"first archive");
    }

    #[cfg(unix)]
    #[test]
    fn restore_staging_keeps_owner_permissions_under_restrictive_umask() {
        use std::os::unix::fs::PermissionsExt;

        const CHILD_ARCHIVE: &str = "ARKFLOW_TEST_PRIVATE_RESTORE_ARCHIVE";
        if let Some(archive) = std::env::var_os(CHILD_ARCHIVE) {
            // The test has its own process. Restore its inherited mask before
            // process-exit hooks (including LLVM's profile writer) run.
            use rustix::{fs::Mode, process::umask};
            struct PreviousUmask(Mode);
            impl Drop for PreviousUmask {
                fn drop(&mut self) {
                    umask(self.0);
                }
            }
            let _mask = PreviousUmask(umask(Mode::from_raw_mode(0o777)));
            let (dir, copy) =
                super::stage_restore_snapshot(std::path::Path::new(&archive)).unwrap();
            assert_eq!(
                dir.path().metadata().unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(copy.metadata().unwrap().permissions().mode() & 0o777, 0o600);

            let connection = rusqlite::Connection::open(&copy).unwrap();
            connection
                .pragma_update(None, "journal_mode", "WAL")
                .unwrap();
            connection
                .execute("INSERT INTO sample VALUES (1)", [])
                .unwrap();
            drop(connection);
            return;
        }

        let fixture = tempfile::tempdir().unwrap();
        let archive = fixture.path().join("archive.sqlite");
        let connection = rusqlite::Connection::open(&archive).unwrap();
        connection
            .execute("CREATE TABLE sample(value INTEGER)", [])
            .unwrap();
        drop(connection);
        let original = std::fs::read(&archive).unwrap();
        // Change the mask only in the child, not in this test binary where
        // other tests may be building their fixtures concurrently.
        let module = module_path!().split_once("::").unwrap().1;
        let test =
            format!("{module}::restore_staging_keeps_owner_permissions_under_restrictive_umask");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &test])
            .env(CHILD_ARCHIVE, &archive)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(std::fs::read(&archive).unwrap(), original);
    }
}
