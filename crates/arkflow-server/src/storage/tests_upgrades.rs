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

//! Regression tests for the per-job upgrade-exclusivity guard: the partial
//! unique index `cp_job_upgrades_active_job` is the authoritative
//! exclusivity mechanism, so two racing initiates that both slip past the
//! read check cannot both persist. Lives outside `tests.rs` because that
//! file is at its size budget.

use super::*;

fn upgrade_record(id: &str, job_id: &str, phase: &str, created_at_ms: u64) -> JobUpgradeRecord {
    JobUpgradeRecord {
        upgrade_id: id.into(),
        job_id: job_id.into(),
        from_version: 1,
        to_version: 2,
        phase: phase.into(),
        savepoint_id: None,
        target_spec_json: "{\"version\":[2]}".into(),
        phase_deadline_at_ms: 100,
        savepoint_retries: 0,
        verify_timeout_ms: 0,
        actor: Some("operator".into()),
        correlation_id: None,
        last_error: None,
        paused_from: None,
        created_at_ms,
        updated_at_ms: created_at_ms,
    }
}

/// A second non-terminal orchestration for the same Job is a HARD conflict
/// at the storage layer — the read check (recover_job_upgrades) races, the
/// index does not. Same-upgrade-id re-upserts stay idempotent.
#[tokio::test]
async fn second_active_upgrade_for_a_job_is_a_storage_conflict() {
    let store = ControlPlaneStore::contract("second_active_upgrade_conflict").await;
    store
        .upsert_job_upgrade(upgrade_record(
            "job-upgrade-1",
            "job-a",
            "saving_savepoint",
            10,
        ))
        .await
        .unwrap();
    // Idempotent re-upsert of the SAME orchestration passes.
    store
        .upsert_job_upgrade(upgrade_record("job-upgrade-1", "job-a", "verifying", 10))
        .await
        .unwrap();
    // A racing second initiate (different upgrade id, same job, still
    // non-terminal) hits the partial unique index.
    let error = store
        .upsert_job_upgrade(upgrade_record(
            "job-upgrade-2",
            "job-a",
            "saving_savepoint",
            20,
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::JobUpgradeActiveConflict { .. }),
        "{error:?}"
    );
    // The row count confirms no second orchestration persisted.
    let active = store.recover_job_upgrades().await.unwrap();
    assert_eq!(active.len(), 1, "only the first orchestration survives");
    // A DIFFERENT job is unaffected.
    store
        .upsert_job_upgrade(upgrade_record(
            "job-upgrade-3",
            "job-b",
            "saving_savepoint",
            30,
        ))
        .await
        .unwrap();
    // Once the first orchestration reaches a terminal phase, a new one is
    // accepted.
    let mut finished = upgrade_record("job-upgrade-1", "job-a", "succeeded", 10);
    finished.updated_at_ms = 40;
    store.upsert_job_upgrade(finished).await.unwrap();
    store
        .upsert_job_upgrade(upgrade_record(
            "job-upgrade-4",
            "job-a",
            "saving_savepoint",
            50,
        ))
        .await
        .unwrap();
}

/// Seed exactly what an older database (same schema version, no partial
/// index) could have persisted. Also cover equal creation times, terminal
/// history and other Jobs that must not be changed by this migration.
async fn seed_legacy_duplicates(store: &ControlPlaneStore) {
    for (id, job, phase, created) in [
        ("legacy-older", "job-legacy", "verifying", 5),
        ("legacy-a", "job-legacy", "paused", 6),
        ("legacy-b", "job-legacy", "saving_savepoint", 6),
        ("legacy-terminal", "job-legacy", "succeeded", 9),
        ("legacy-other", "job-other", "applying_commit", 3),
    ] {
        let mut record = upgrade_record(id, job, phase, created);
        if phase == "paused" {
            record.paused_from = Some("saving_savepoint".into());
            record.last_error = Some("existing diagnostic".into());
        }
        store.upsert_job_upgrade(record).await.unwrap();
    }
}

async fn assert_legacy_upgrade_migrated(store: &ControlPlaneStore) {
    let records = store.list_job_upgrades("job-legacy").await.unwrap();
    for id in ["legacy-older", "legacy-a"] {
        let record = records
            .iter()
            .find(|record| record.upgrade_id == id)
            .unwrap();
        assert_eq!(record.phase, "failed");
        assert_eq!(record.paused_from, None);
        let error = record.last_error.as_deref().unwrap();
        assert!(error.contains("duplicate active upgrade superseded"));
        if id == "legacy-a" {
            assert!(error.contains("existing diagnostic"));
        }
    }
    assert!(records
        .iter()
        .any(|record| { record.upgrade_id == "legacy-b" && record.phase == "saving_savepoint" }));
    assert!(records
        .iter()
        .any(|record| { record.upgrade_id == "legacy-terminal" && record.phase == "succeeded" }));
    let active = store.recover_job_upgrades().await.unwrap();
    assert_eq!(active.len(), 2);
    assert!(active.iter().any(|record| {
        record.upgrade_id == "legacy-other" && record.phase == "applying_commit"
    }));
    let error = store
        .upsert_job_upgrade(upgrade_record("legacy-new", "job-legacy", "verifying", 10))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        StorageError::JobUpgradeActiveConflict { .. }
    ));
}

#[tokio::test]
async fn legacy_duplicate_active_rows_collapse_on_schema_init() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legacy.sqlite");
    let path = path.to_str().unwrap();
    let store = ControlPlaneStore::open(path).await.unwrap();
    // Simulate a v7 database produced by an older binary; keep all other
    // tables, indexes, and the real schema-version stamp intact.
    store
        .with_connection(|connection| {
            connection.execute("DROP INDEX cp_job_upgrades_active_job", [])?;
            Ok(())
        })
        .unwrap();
    seed_legacy_duplicates(&store).await;
    drop(store);

    // Exercise the actual startup migration (not a copied SQL fragment).
    for _ in 0..2 {
        let store = ControlPlaneStore::open(path).await.unwrap();
        assert!(store.index_exists("cp_job_upgrades_active_job").unwrap());
        assert_legacy_upgrade_migrated(&store).await;
    }
}

#[tokio::test]
async fn postgres_current_schema_reinstalls_missing_upgrade_exclusivity_index() {
    // The normal contract suite does not require PostgreSQL; when the
    // integration database is available, use the same isolated DB harness.
    if std::env::var("ARKFLOW_TEST_POSTGRES_URL").is_err() {
        return;
    }
    let url = contract_database_url("legacy_upgrade_index").await;
    let store = ControlPlaneStore::open(&url).await.unwrap();
    let ControlPlaneStore::Postgres(backend) = &store else {
        panic!("expected PostgreSQL");
    };
    // Keep the current schema stamp. Previously that skipped the entire
    // PG_DDL batch, so the uniqueness guard never reached upgraded DBs.
    sqlx::query("DROP INDEX cp_job_upgrades_active_job")
        .execute(backend.pool())
        .await
        .unwrap();
    seed_legacy_duplicates(&store).await;
    drop(store);

    for _ in 0..2 {
        let store = ControlPlaneStore::open(&url).await.unwrap();
        let ControlPlaneStore::Postgres(backend) = &store else {
            panic!("expected PostgreSQL");
        };
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('cp_job_upgrades_active_job') IS NOT NULL")
                .fetch_one(backend.pool())
                .await
                .unwrap();
        assert!(installed);
        assert_legacy_upgrade_migrated(&store).await;
    }
}
