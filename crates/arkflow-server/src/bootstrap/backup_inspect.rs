//! Read-only inspection of a standalone control-plane snapshot. Never open an
//! artifact through the storage backend: doing so can migrate it or enable WAL.

use crate::storage::{table_copier::TABLE_ORDER, SCHEMA_VERSION};
use rusqlite::{Connection, OpenFlags};
use std::path::{Path, PathBuf};

pub fn run_backup_inspect(
    args: &[String],
    stdout: &mut dyn FnMut(String),
    stderr: &mut dyn FnMut(String),
) -> i32 {
    let [flag, file] = args else {
        stderr("usage: arkflow-server backup inspect --from <snapshot-file>".into());
        return 2;
    };
    if flag != "--from" || file.is_empty() || file.starts_with("--") || file.contains("://") {
        stderr(
            "usage: arkflow-server backup inspect --from <snapshot-file> (local file only)".into(),
        );
        return 2;
    }
    match inspect(Path::new(file)) {
        Ok(counts) => {
            // Publish only after every check has succeeded. Names come from the
            // program's allowlist, never the snapshot, and no row values are read out.
            stdout(format!(
                "format: SQLite; control-plane schema: {SCHEMA_VERSION}"
            ));
            for (table, count) in counts {
                stdout(format!("rows.{table}: {count}"));
            }
            stdout("snapshot readable; restore not tested".into());
            0
        }
        Err(message) => {
            // Do not forward arbitrary database errors, schema text, or input paths.
            stderr(format!("backup inspect: {message}"));
            1
        }
    }
}

fn inspect(file: &Path) -> Result<Vec<(&'static str, i64)>, &'static str> {
    let path = file
        .canonicalize()
        .map_err(|_| "cannot open snapshot file")?;
    if !path.is_file() {
        return Err("expected a regular snapshot file");
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sibling = path.as_os_str().to_os_string();
        sibling.push(suffix);
        if PathBuf::from(sibling)
            .try_exists()
            .map_err(|_| "cannot check SQLite sidecar")?
        {
            return Err("expected a standalone backup; SQLite sidecar present");
        }
    }

    // immutable=1 also prevents creation of WAL shared-memory files when
    // inspecting a snapshot with a WAL-mode header. Never inspect a live store.
    let mut uri = url::Url::from_file_path(path).map_err(|_| "invalid local snapshot path")?;
    if uri.host().is_some() {
        return Err("expected a local snapshot file");
    }
    uri.set_query(Some("mode=ro&immutable=1"));
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI;
    let db =
        Connection::open_with_flags(uri.as_str(), flags).map_err(|_| "cannot read snapshot")?;
    db.pragma_update(None, "trusted_schema", false)
        .map_err(|_| "cannot read snapshot")?;
    let version: i64 = db
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(|_| "invalid SQLite snapshot")?;
    if version != i64::from(SCHEMA_VERSION) {
        return Err("unsupported snapshot schema for this inspector; use the matching Hub version");
    }
    let check: String = db
        .query_row("PRAGMA quick_check(1)", [], |r| r.get(0))
        .map_err(|_| "SQLite consistency check failed")?;
    if check != "ok" {
        return Err("SQLite consistency check failed");
    }

    let mut counts = Vec::with_capacity(TABLE_ORDER.len());
    for table in TABLE_ORDER {
        let present: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_list WHERE schema='main' AND type='table' AND name=?1)",
            [table],
            |r| r.get(0),
        ).map_err(|_| "cannot inspect snapshot schema")?;
        if !present {
            return Err("missing a required control-plane table");
        }
        // Identifiers are static constants from TABLE_ORDER, not data from the file.
        let count: i64 = db
            .query_row(&format!("SELECT COUNT(*) FROM main.{table}"), [], |r| {
                r.get(0)
            })
            .map_err(|_| "cannot count rows in a control-plane table")?;
        counts.push((table, count));
    }
    Ok(counts)
}
