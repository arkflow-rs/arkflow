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

/// Legacy databases may carry more than one non-terminal row per job
/// (written before the index existed). Schema initialization collapses the
/// older duplicates to `failed` and the index creation succeeds. This test
/// runs the exact DDL fragment from the schema init against a legacy-shaped
/// table (no exclusivity index, duplicate active rows).
#[tokio::test]
async fn legacy_duplicate_active_rows_collapse_on_schema_init() {
    let mut connection = rusqlite::Connection::open_in_memory().unwrap();
    // The legacy shape: the table WITHOUT the exclusivity index.
    connection
        .execute_batch(
            "CREATE TABLE cp_job_upgrades (
                upgrade_id TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                from_version INTEGER NOT NULL,
                to_version INTEGER NOT NULL,
                phase TEXT NOT NULL,
                savepoint_id TEXT,
                target_spec_json TEXT NOT NULL,
                phase_deadline_at_ms INTEGER NOT NULL,
                savepoint_retries INTEGER NOT NULL DEFAULT 0,
                verify_timeout_ms INTEGER NOT NULL DEFAULT 0,
                actor TEXT,
                correlation_id TEXT,
                last_error TEXT,
                paused_from TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );",
        )
        .unwrap();
    for (id, phase, created) in [
        ("job-upgrade-legacy", "verifying", 5),
        ("job-upgrade-legacy-2", "saving_savepoint", 6),
    ] {
        connection
            .execute(
                "INSERT INTO cp_job_upgrades (upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms) VALUES (?1, 'job-legacy', 1, 2, ?2, NULL, '{}', 0, 0, 0, NULL, NULL, NULL, NULL, ?3, ?3)",
                rusqlite::params![id, phase, created],
            )
            .unwrap();
    }
    // Schema-init fragment (kept in sync with sqlite.rs): collapse older
    // duplicates, then create the partial unique index.
    connection
        .execute(
            "UPDATE cp_job_upgrades SET phase = 'failed'
             WHERE phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
               AND upgrade_id IN (
                 SELECT u.upgrade_id FROM cp_job_upgrades u
                 WHERE u.phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
                   AND EXISTS (
                     SELECT 1 FROM cp_job_upgrades v
                     WHERE v.job_id = u.job_id
                       AND v.phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
                       AND (v.created_at_ms > u.created_at_ms
                            OR (v.created_at_ms = u.created_at_ms AND v.upgrade_id > u.upgrade_id))
                   )
               )",
            [],
        )
        .unwrap();
    connection
        .execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS cp_job_upgrades_active_job ON cp_job_upgrades(job_id) WHERE phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')",
            [],
        )
        .unwrap();

    let phase_of = |id: &str| -> String {
        connection
            .query_row(
                "SELECT phase FROM cp_job_upgrades WHERE upgrade_id = ?1",
                rusqlite::params![id],
                |row| row.get(0),
            )
            .unwrap()
    };
    assert_eq!(
        phase_of("job-upgrade-legacy"),
        "failed",
        "the older duplicate collapses to failed"
    );
    assert_eq!(
        phase_of("job-upgrade-legacy-2"),
        "saving_savepoint",
        "the newest duplicate stays active"
    );
    // The rebuilt index rejects a third active row for the job.
    let error = connection
        .execute(
            "INSERT INTO cp_job_upgrades (upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms) VALUES ('job-upgrade-legacy-3', 'job-legacy', 1, 2, 'verifying', NULL, '{}', 0, 0, 0, NULL, NULL, NULL, NULL, 7, 7)",
            [],
        )
        .unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("UNIQUE constraint failed: cp_job_upgrades.job_id"),
        "the third active row must violate the partial unique index: {message}"
    );
}
