use super::*;

#[tokio::test]
async fn job_records_survive_store_reopen() {
    let store = ControlPlaneStore::contract("job_records_survive_store_reopen").await;
    let job = JobRecord {
        job_id: "orders".into(),
        version: 1,
        spec_json: "{}".into(),
        desired_state: "stopped".into(),
        observed_state: "draft".into(),
        convergence: "unknown".into(),
        generation: 0,
        node_ids: vec!["node-a".into()],
        checkpoint_id: None,
        last_error: None,
        updated_at_ms: 1,

        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    };
    let stored = store.upsert_job(job.clone()).await.unwrap();
    assert_eq!(stored.generation, 1);
    assert_eq!(store.get_job("orders").await.unwrap(), Some(stored));
    let updated = store
        .update_job(
            "orders",
            Some("running"),
            Some("running"),
            Some("in_sync"),
            Some(1),
            Some("cp-1"),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.desired_state, "running");
    assert_eq!(updated.checkpoint_id.as_deref(), Some("cp-1"));
    assert_eq!(store.list_jobs().await.unwrap().len(), 1);
}

#[tokio::test]
async fn replacing_a_job_advances_its_generation() {
    let store = ControlPlaneStore::contract("replacing_a_job_advances_its_generation").await;
    let original = JobRecord {
        job_id: "orders".into(),
        version: 1,
        spec_json: "{\"version\":1}".into(),
        desired_state: "stopped".into(),
        observed_state: "stopped".into(),
        convergence: "converged".into(),
        generation: 4,
        node_ids: Vec::new(),
        checkpoint_id: None,
        last_error: None,
        updated_at_ms: 1,

        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    };
    assert_eq!(store.upsert_job(original).await.unwrap().generation, 4);

    let replacement = store
        .upsert_job(JobRecord {
            job_id: "orders".into(),
            version: 2,
            spec_json: "{\"version\":2}".into(),
            desired_state: "running".into(),
            observed_state: "validated".into(),
            convergence: "pending".into(),
            generation: 1,
            node_ids: Vec::new(),
            checkpoint_id: None,
            last_error: None,
            updated_at_ms: 2,

            pause_phase: None,
            pause_artifact_id: None,
            pause_prev_checkpoint_id: None,
            pause_retry_count: 0,
            paused_at_ms: None,
            paused_by: None,
        })
        .await
        .unwrap();

    assert_eq!(replacement.generation, 5);
    assert_eq!(replacement.version, 2);
    assert_eq!(store.get_job("orders").await.unwrap(), Some(replacement));
}

#[tokio::test]
async fn desired_state_update_marks_job_as_reconciling() {
    let store = ControlPlaneStore::contract("desired_state_update_marks_job_as_reconciling").await;
    store
        .upsert_job(JobRecord {
            job_id: "orders".into(),
            version: 1,
            spec_json: "{}".into(),
            desired_state: "stopped".into(),
            observed_state: "stopped".into(),
            convergence: "converged".into(),
            generation: 3,
            node_ids: Vec::new(),
            checkpoint_id: None,
            last_error: None,
            updated_at_ms: 1,

            pause_phase: None,
            pause_artifact_id: None,
            pause_prev_checkpoint_id: None,
            pause_retry_count: 0,
            paused_at_ms: None,
            paused_by: None,
        })
        .await
        .unwrap();

    let updated = store
        .update_job_desired_state("orders", "running", 3)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.generation, 4);
    assert_eq!(updated.convergence, "reconciling");
}

#[tokio::test]
async fn start_cas_cannot_replace_an_unconfirmed_stop() {
    let store = ControlPlaneStore::contract("start_cas_cannot_replace_an_unconfirmed_stop").await;
    for (job_id, generation, observed, convergence, startable) in [
        ("first-launch", 1, "validated", "pending", true),
        ("already-stopped", 4, "stopped", "converged", true),
        ("staged-recovery", 4, "stopped", "pending_recovery", true),
        ("old-owner-missing", 4, "running", "reconciling", false),
        (
            "state-without-confirmation",
            4,
            "stopped",
            "reconciling",
            false,
        ),
        ("failed-stop", 4, "failed", "reconciling", false),
    ] {
        let record = store
            .upsert_job(JobRecord {
                job_id: job_id.into(),
                version: 1,
                spec_json: "{}".into(),
                desired_state: "stopped".into(),
                observed_state: observed.into(),
                convergence: convergence.into(),
                generation,
                node_ids: Vec::new(),
                checkpoint_id: None,
                last_error: None,
                updated_at_ms: 1,
                pause_phase: None,
                pause_artifact_id: None,
                pause_prev_checkpoint_id: None,
                pause_retry_count: 0,
                paused_at_ms: None,
                paused_by: None,
            })
            .await
            .unwrap();
        let attempted = store
            .update_job_desired_state(job_id, "running", generation)
            .await;
        if startable {
            let started = attempted.unwrap().unwrap();
            assert_eq!(started.generation, generation + 1, "{job_id}");
            assert_eq!(started.desired_state, "running", "{job_id}");
        } else {
            assert!(
                matches!(attempted, Err(StorageError::JobStopUnconfirmed)),
                "{job_id}: {attempted:?}"
            );
            let before = store.job_dispatch_snapshot(job_id).await.unwrap();
            let retry = store
                .update_job_desired_state_attributed(
                    job_id,
                    "stopped",
                    generation,
                    Some("second-operator"),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retry, record, "{job_id}");
            assert_eq!(
                store.job_dispatch_snapshot(job_id).await.unwrap(),
                before,
                "{job_id}"
            );
            assert_eq!(
                store.get_job(job_id).await.unwrap(),
                Some(record),
                "{job_id}"
            );
        }
    }
}

#[tokio::test]
async fn config_and_version_writers_do_not_replace_a_pending_stop() {
    let store =
        ControlPlaneStore::contract("config_and_version_writers_do_not_replace_a_pending_stop")
            .await;
    let record = JobRecord {
        job_id: "configured".into(),
        version: 1,
        spec_json: "{}".into(),
        desired_state: "running".into(),
        observed_state: "running".into(),
        convergence: "converged".into(),
        generation: 1,
        node_ids: Vec::new(),
        checkpoint_id: Some("cut".into()),
        last_error: None,
        updated_at_ms: 1,
        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    };
    let initial = store.upsert_job(record.clone()).await.unwrap();
    let stopped = store
        .update_job_desired_state("configured", "stopped", initial.generation)
        .await
        .unwrap()
        .unwrap();
    let mut new_config = record.clone();
    new_config.version = 2;
    let restored = JobRecord {
        desired_state: "stopped".into(),
        observed_state: "stopped".into(),
        convergence: "pending_recovery".into(),
        ..new_config.clone()
    };
    let (apply, restore) = tokio::join!(
        store.upsert_job(new_config.clone()),
        store.update_job_with_expected_generation(restored.clone(), stopped.generation),
    );
    assert!(matches!(apply, Err(StorageError::JobStopUnconfirmed)));
    assert!(matches!(restore, Err(StorageError::JobStopUnconfirmed)));
    assert_eq!(
        store.get_job("configured").await.unwrap(),
        Some(stopped.clone())
    );

    let confirmed = store
        .update_job_observation(
            "configured",
            "stopped",
            "converged",
            stopped.generation,
            stopped.generation,
            None,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let ready = store
        .update_job_with_expected_generation(restored, confirmed.generation)
        .await
        .unwrap();
    assert_eq!(ready.convergence, "pending_recovery");
    assert_eq!(ready.checkpoint_id.as_deref(), Some("cut"));
    let changed = store.upsert_job(new_config).await.unwrap();
    assert_eq!(changed.generation, ready.generation + 1);
}

#[tokio::test]
async fn overview_retains_newest_tied_command_counters_before_limiting() {
    let store = ControlPlaneStore::contract("overview_tied_commands").await;
    for n in 1..=105 {
        store
            .upsert_operation(PersistedOperation {
                operation_id: format!("hop-{n}"),
                node_id: "node-a".into(),
                resource_id: "orders".into(),
                operation: "job_stop".into(),
                state: "succeeded".into(),
                created_at_ms: 400,
                updated_at_ms: 400,
                operation_json: "{}".into(),
            })
            .await
            .unwrap();
    }
    let ids: Vec<_> = store
        .job_overview_commands("orders")
        .await
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let expected: Vec<_> = (1..=105)
        .rev()
        .take(JOB_OVERVIEW_LIMIT + 1)
        .map(|n| format!("hop-{n}"))
        .collect();
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn operation_pruning_preserves_the_latest_job_start_recovery_fact() {
    let store = ControlPlaneStore::contract(
        "operation_pruning_preserves_the_latest_job_start_recovery_fact",
    )
    .await;
    store
        .upsert_operation(PersistedOperation {
            operation_id: "job-start-1".into(),
            node_id: "node-a".into(),
            resource_id: "orders".into(),
            operation: "job_start".into(),
            state: "succeeded".into(),
            created_at_ms: 1,
            updated_at_ms: 1,
            operation_json: r#"{"operation":"job_start","resource_id":"orders","generation":1,"state":"succeeded"}"#.into(),
        })
        .await.unwrap();
    store
        .upsert_operation(PersistedOperation {
            operation_id: "old-stop".into(),
            node_id: "node-a".into(),
            resource_id: "orders".into(),
            operation: "job_stop".into(),
            state: "succeeded".into(),
            created_at_ms: 1,
            updated_at_ms: 1,
            operation_json: "{}".into(),
        })
        .await
        .unwrap();

    store.prune_operation_history(100, 0).await.unwrap();
    assert!(store.get_operation("job-start-1").await.unwrap().is_some());
    assert!(store.get_operation("old-stop").await.unwrap().is_none());
    assert_eq!(
        store
            .list_job_start_operations("orders")
            .await
            .unwrap()
            .len(),
        1
    );
}

/// Labels are operator-managed fleet state: the storage contract must keep
/// them across Agent re-registration upserts and audit every replacement.
#[tokio::test]
async fn node_labels_roundtrip_and_re_registration_preserves_them() {
    let store = ControlPlaneStore::contract("node_labels_roundtrip").await;
    let mutation = || NodeMutation {
        node_id: "node-a".into(),
        version: "v1".into(),
        state: "online".into(),
        capabilities_json: "[]".into(),
        boot_id: Some("boot-1".into()),
        report_seq: Some(1),
        last_seen_at_ms: 10,
        lease_expires_at_ms: 4_102_444_800_000,
        maintenance_state: None,
        maintenance_updated_at_ms: None,
    };
    store.upsert_node(mutation()).await.unwrap();

    // Unknown node returns None and persists nothing.
    assert!(store
        .replace_node_labels(
            NodeLabelsMutation {
                node_id: "node-zzz".into(),
                labels: BTreeMap::from([("env".into(), "prod".into())]),
                actor: Some("operator-1".into()),
                correlation_id: None,
            },
            now_ms()
        )
        .await
        .unwrap()
        .is_none());

    // First replacement returns the previous (empty) map.
    let labels = BTreeMap::from([
        ("env".to_owned(), "prod".to_owned()),
        ("tier".to_owned(), "edge".to_owned()),
    ]);
    let previous = store
        .replace_node_labels(
            NodeLabelsMutation {
                node_id: "node-a".into(),
                labels: labels.clone(),
                actor: Some("operator-1".into()),
                correlation_id: Some("corr-1".into()),
            },
            now_ms(),
        )
        .await
        .unwrap()
        .expect("node exists");
    assert!(previous.is_empty());
    assert_eq!(
        store.get_node_labels("node-a").await.unwrap().unwrap(),
        labels
    );

    // Agent re-registration upsert must NOT touch the labels column.
    store.upsert_node(mutation()).await.unwrap();
    assert_eq!(
        store.get_node_labels("node-a").await.unwrap().unwrap(),
        labels
    );

    // Full replacement semantics: the new map wins entirely.
    let replacement = BTreeMap::from([("env".to_owned(), "staging".to_owned())]);
    let previous = store
        .replace_node_labels(
            NodeLabelsMutation {
                node_id: "node-a".into(),
                labels: replacement.clone(),
                actor: Some("operator-2".into()),
                correlation_id: None,
            },
            now_ms(),
        )
        .await
        .unwrap()
        .expect("node exists");
    assert_eq!(previous, labels);
    assert_eq!(
        store.get_node_labels("node-a").await.unwrap().unwrap(),
        replacement
    );

    // Every accepted replacement is audited with its actor.
    let audit_records = store.list_audit(Some("node-a")).await.unwrap();
    let audit = audit_records
        .iter()
        .filter(|record| record.action == "node.labels")
        .collect::<Vec<_>>();
    assert_eq!(audit.len(), 2, "both replacements audited");
    assert!(audit.iter().all(|record| record.outcome == "accepted"));

    assert!(store
        .get_node_labels("node-missing")
        .await
        .unwrap()
        .is_none());
}

/// Webhook subscriptions are operator-managed durable state: full
/// replacement semantics, disabled→enabled transitions persist
/// `webhook.resumed` events, and auto-pause persists `webhook.paused`
/// events plus system audit rows.
#[tokio::test]
async fn webhooks_roundtrip_replace_pause_and_lifecycle_events() {
    let store = ControlPlaneStore::contract("webhooks_roundtrip").await;
    let subscription = |id: &str, enabled: bool| WebhookSubscription {
        id: id.into(),
        url: format!("https://example.com/hook/{id}"),
        event_types: vec!["rollout.".into()],
        enabled,
        secret: Some(format!("secret-{id}")),
        created_by: Some("operator-1".into()),
        created_at_ms: now_ms(),
    };

    // Full replacement: the submitted list becomes the complete set.
    store
        .replace_webhooks(
            WebhookSetMutation {
                subscriptions: vec![subscription("alerts", true), subscription("quiet", false)],
                actor: Some("operator-1".into()),
                correlation_id: Some("corr-1".into()),
            },
            now_ms(),
        )
        .await
        .unwrap();
    let stored = store.list_webhooks().await.unwrap();
    assert_eq!(
        stored.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["alerts", "quiet"]
    );
    assert_eq!(stored[0].secret.as_deref(), Some("secret-alerts"));
    assert!(stored[0].enabled);
    assert!(!stored[1].enabled);

    // Re-enabling the paused subscription reports the resumed id.
    let resumed = store
        .replace_webhooks(
            WebhookSetMutation {
                subscriptions: vec![subscription("quiet", true)],
                actor: Some("operator-1".into()),
                correlation_id: None,
            },
            now_ms(),
        )
        .await
        .unwrap();
    assert_eq!(resumed, ["quiet".to_owned()]);

    // A fresh enabled subscription is not a "resumed" transition.
    let resumed = store
        .replace_webhooks(
            WebhookSetMutation {
                subscriptions: vec![subscription("quiet", true), subscription("fresh", true)],
                actor: None,
                correlation_id: None,
            },
            now_ms(),
        )
        .await
        .unwrap();
    assert!(resumed.is_empty());

    // Auto-pause flips the flag once and persists lifecycle events.
    assert!(store
        .pause_webhook("quiet", "5 consecutive failures", now_ms())
        .await
        .unwrap());
    assert!(!store
        .pause_webhook("quiet", "already paused", now_ms())
        .await
        .unwrap());
    assert!(!store
        .pause_webhook("missing", "unknown id", now_ms())
        .await
        .unwrap());
    let stored = store.list_webhooks().await.unwrap();
    let quiet = stored.iter().find(|s| s.id == "quiet").unwrap();
    assert!(!quiet.enabled);

    // Lifecycle events are durable control-plane events under the hub
    // identity (visible to REST/SSE replay), and mutations are audited.
    let events = store.list_events(None).await.unwrap();
    assert!(events
        .iter()
        .any(|event| event.event_type == "webhook.resumed"
            && event.node_id.as_deref() == Some("hub")));
    assert!(events.iter().any(
        |event| event.event_type == "webhook.paused" && event.node_id.as_deref() == Some("hub")
    ));
    let audit = store.list_audit(None).await.unwrap();
    assert!(audit
        .iter()
        .any(|record| record.action == "webhook.replace"));
    assert!(audit
        .iter()
        .any(|record| record.action == "webhook.pause"
            && record.resource_id.as_deref() == Some("quiet")));
}

/// Subscriptions must survive a backend reopen (Hub restart) unchanged.
#[tokio::test]
async fn webhooks_survive_backend_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("webhooks-reopen.db");
    {
        let backend = SqliteBackend::open(&path).unwrap();
        backend
            .replace_webhooks(
                WebhookSetMutation {
                    subscriptions: vec![WebhookSubscription {
                        id: "alerts".into(),
                        url: "https://example.com/hook".into(),
                        event_types: vec!["node.".into(), "rollout.".into()],
                        enabled: true,
                        secret: Some("secret".into()),
                        created_by: Some("operator-1".into()),
                        created_at_ms: now_ms(),
                    }],
                    actor: Some("operator-1".into()),
                    correlation_id: None,
                },
                now_ms(),
            )
            .unwrap();
    }
    let backend = SqliteBackend::open(&path).unwrap();
    let stored = backend.list_webhooks().unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].id, "alerts");
    assert_eq!(stored[0].event_types, ["node.", "rollout."]);
    assert_eq!(stored[0].secret.as_deref(), Some("secret"));
    assert!(stored[0].enabled);
}

#[test]
fn sqlite_node_labels_column_migrates_existing_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("labels-migrate.db");
    {
        let backend = SqliteBackend::open(&path).unwrap();
        backend
            .with_connection(|connection| {
                connection.execute("ALTER TABLE cp_nodes DROP COLUMN labels_json", [])?;
                Ok(())
            })
            .unwrap();
    }
    // Reopen runs the guarded migration: the column returns with its
    // default, and re-running is idempotent.
    let backend = SqliteBackend::open(&path).unwrap();
    backend
        .with_connection(|connection| {
            let has_column: bool = connection
                .prepare("PRAGMA table_info(cp_nodes)")?
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .any(|name| name == "labels_json");
            assert!(has_column);
            Ok(())
        })
        .unwrap();
}

fn identity_user(user_id: &str) -> UserRecord {
    UserRecord {
        user_id: user_id.into(),
        display_name: format!("{user_id} display"),
        role: "operator".into(),
        scopes_json: r#"[{"resource_type":"node","resource_id":"node-a"}]"#.into(),
        disabled: false,
        oidc_subject: None,
        tokens_valid_after_ms: 0,
        created_at_ms: 1,
        updated_at_ms: 1,
    }
}

/// The managed identity directory round-trips through both backends:
/// users (with unique OIDC subjects), credentials (revocation/rotation),
/// sessions (user cascade), and user deletion (cascade).
/// Opening a database creates the identity tables (including the partial
/// unique OIDC-subject index) without touching existing rows.
#[test]
fn sqlite_open_creates_identity_tables() {
    let backend = SqliteBackend::in_memory().unwrap();
    assert!(backend.index_exists("cp_users_oidc_subject").unwrap());
    assert!(backend.index_exists("cp_credentials_user").unwrap());
    assert!(backend.index_exists("cp_sessions_expiry").unwrap());
    assert!(backend.list_users().unwrap().is_empty());
}

#[tokio::test]
async fn identity_directory_credentials_and_sessions_round_trip() {
    let store = ControlPlaneStore::contract("identity_directory_credentials_and_sessions").await;
    let alice = identity_user("alice");
    assert_eq!(store.upsert_user(alice.clone()).await.unwrap(), alice);
    assert_eq!(store.get_user("alice").await.unwrap(), Some(alice.clone()));
    assert_eq!(store.list_users().await.unwrap(), vec![alice.clone()]);

    // Update in place and keep a unique OIDC subject binding.
    let mut updated = alice.clone();
    updated.role = "viewer".into();
    updated.oidc_subject = Some("sub-alice".into());
    updated.updated_at_ms = 2;
    store.upsert_user(updated.clone()).await.unwrap();
    let read = store.get_user("alice").await.unwrap().unwrap();
    assert_eq!(read.role, "viewer");
    assert_eq!(read.oidc_subject.as_deref(), Some("sub-alice"));

    let mut bob = identity_user("bob");
    bob.oidc_subject = Some("sub-alice".into());
    assert!(
        store.upsert_user(bob).await.is_err(),
        "the OIDC subject binding is unique"
    );

    // Credential lifecycle: create, list, revoke, rotate.
    let first = CredentialRecord {
        credential_id: "cred-1".into(),
        user_id: "alice".into(),
        secret_hash: "hash-1".into(),
        label: "laptop".into(),
        created_at_ms: 10,
        expires_at_ms: None,
        last_used_at_ms: None,
        revoked_at_ms: None,
    };
    assert!(store.create_credential(first.clone()).await.unwrap());
    assert_eq!(
        store.get_credential("cred-1").await.unwrap(),
        Some(first.clone())
    );
    assert_eq!(store.list_credentials("alice").await.unwrap().len(), 1);
    let second = CredentialRecord {
        credential_id: "cred-2".into(),
        created_at_ms: 21,
        secret_hash: "hash-2".into(),
        ..first.clone()
    };
    assert!(store
        .rotate_credential(second.clone(), "cred-1", 22)
        .await
        .unwrap());
    assert_eq!(store.get_credential("cred-2").await.unwrap(), Some(second));
    // The previous credential was revoked by the rotation; rotating it
    // again must fail (it can no longer spawn a second replacement).
    assert!(!store
        .rotate_credential(
            CredentialRecord {
                credential_id: "cred-3".into(),
                created_at_ms: 23,
                secret_hash: "hash-3".into(),
                ..first.clone()
            },
            "cred-1",
            24,
        )
        .await
        .unwrap());
    // A second revocation keeps the first timestamp (idempotent).
    assert!(store.revoke_credential("cred-1", 99).await.unwrap());
    assert_eq!(
        store
            .get_credential("cred-1")
            .await
            .unwrap()
            .unwrap()
            .revoked_at_ms,
        Some(22)
    );

    // Sessions are revocable per user and pruned when expired.
    let session = SessionRecord {
        session_hash: "session-a".into(),
        user_id: Some("alice".into()),
        principal_json: r#"{"id":"alice","roles":["Viewer"],"scopes":[]}"#.into(),
        created_at_ms: 30,
        expires_at_ms: 60,
        revoked_at_ms: None,
    };
    assert!(store.upsert_session(session.clone()).await.unwrap());
    assert_eq!(store.get_session("session-a").await.unwrap(), Some(session));
    assert_eq!(store.delete_user_sessions("alice").await.unwrap(), 1);
    assert!(store.get_session("session-a").await.unwrap().is_none());
    let expired = SessionRecord {
        session_hash: "session-b".into(),
        user_id: Some("alice".into()),
        principal_json: "{}".into(),
        created_at_ms: 1,
        expires_at_ms: 2,
        revoked_at_ms: None,
    };
    store.upsert_session(expired).await.unwrap();
    assert_eq!(store.prune_sessions(100).await.unwrap(), 1);

    // Deleting a user cascades its credentials and sessions.
    let session = SessionRecord {
        session_hash: "session-c".into(),
        user_id: Some("alice".into()),
        principal_json: "{}".into(),
        created_at_ms: 40,
        expires_at_ms: 100,
        revoked_at_ms: None,
    };
    store.upsert_session(session).await.unwrap();
    assert!(store.delete_user("alice").await.unwrap());
    assert!(store.get_user("alice").await.unwrap().is_none());
    assert!(store.list_credentials("alice").await.unwrap().is_empty());
    assert!(store.get_session("session-c").await.unwrap().is_none());
}

#[tokio::test]
async fn create_user_rejects_duplicates_without_overwriting_and_cleans_unbound_sessions() {
    let store = ControlPlaneStore::contract("create_user_and_unbound_sessions").await;
    let mut alice = identity_user("alice");
    alice.display_name = "Original Alice".into();
    alice.oidc_subject = Some("sub-alice".into());
    assert_eq!(store.create_user(alice.clone()).await.unwrap(), alice);

    // Insert-only semantics: a duplicate user_id fails with
    // UserAlreadyExists and never overwrites the existing record.
    let mut overwrite_attempt = identity_user("alice");
    overwrite_attempt.display_name = "Overwritten Alice".into();
    overwrite_attempt.role = "admin".into();
    assert!(matches!(
        store.create_user(overwrite_attempt).await,
        Err(StorageError::UserAlreadyExists)
    ));
    assert_eq!(
        store.get_user("alice").await.unwrap().unwrap().display_name,
        "Original Alice"
    );

    // Duplicate OIDC subject on a distinct user_id maps to
    // OidcSubjectConflict.
    let mut bob = identity_user("bob");
    bob.oidc_subject = Some("sub-alice".into());
    assert!(matches!(
        store.create_user(bob).await,
        Err(StorageError::OidcSubjectConflict)
    ));

    // Unbound sessions (`user_id: None`) are selectively removable by
    // OIDC subject without touching other subjects or bound sessions.
    let unbound_alice = SessionRecord {
        session_hash: "unbound-alice".into(),
        user_id: None,
        principal_json: r#"{"id":"sub-alice","roles":["operator"],"scopes":[]}"#.into(),
        created_at_ms: 10,
        expires_at_ms: 1000,
        revoked_at_ms: None,
    };
    let unbound_other = SessionRecord {
        session_hash: "unbound-other".into(),
        user_id: None,
        principal_json: r#"{"id":"sub-other","roles":["viewer"],"scopes":[]}"#.into(),
        created_at_ms: 10,
        expires_at_ms: 1000,
        revoked_at_ms: None,
    };
    let bound_alice = SessionRecord {
        session_hash: "bound-alice".into(),
        user_id: Some("alice".into()),
        principal_json: r#"{"id":"alice","roles":["operator"],"scopes":[]}"#.into(),
        created_at_ms: 10,
        expires_at_ms: 1000,
        revoked_at_ms: None,
    };
    store.upsert_session(unbound_alice.clone()).await.unwrap();
    store.upsert_session(unbound_other.clone()).await.unwrap();
    store.upsert_session(bound_alice.clone()).await.unwrap();

    assert_eq!(
        store
            .delete_sessions_by_oidc_subject("sub-alice")
            .await
            .unwrap(),
        1
    );
    assert!(store.get_session("unbound-alice").await.unwrap().is_none());
    assert!(store.get_session("unbound-other").await.unwrap().is_some());
    assert!(store.get_session("bound-alice").await.unwrap().is_some());

    // Deleting the bound user also removes any lingering unbound session
    // matching its `oidc_subject` in the same transaction.
    store.upsert_session(unbound_alice).await.unwrap();
    assert!(store.delete_user("alice").await.unwrap());
    assert!(store.get_session("unbound-alice").await.unwrap().is_none());
    assert!(store.get_session("bound-alice").await.unwrap().is_none());
    assert!(store.get_session("unbound-other").await.unwrap().is_some());
}

#[test]
fn node_credentials_round_trip_and_table_copier_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("creds.sqlite");
    let backend = SqliteBackend::open(path.to_str().unwrap()).unwrap();

    let rec1 = NodeCredentialRecord {
        credential_id: "nc1".into(),
        node_id: "node-1".into(),
        secret_hash: "h1".into(),
        label: "initial".into(),
        created_at_ms: 100,
        expires_at_ms: Some(1_000),
        last_used_at_ms: None,
        revoked_at_ms: None,
    };
    assert!(backend.create_node_credential(rec1.clone()).unwrap());
    assert_eq!(
        backend
            .count_active_node_credentials("node-1", 500)
            .unwrap(),
        1
    );
    // Expired at t=1_000 is no longer counted active.
    assert_eq!(
        backend
            .count_active_node_credentials("node-1", 1_000)
            .unwrap(),
        0
    );

    let rec2 = NodeCredentialRecord {
        credential_id: "nc2".into(),
        node_id: "node-1".into(),
        secret_hash: "h2".into(),
        label: "initial".into(),
        created_at_ms: 600,
        expires_at_ms: None,
        last_used_at_ms: None,
        revoked_at_ms: None,
    };
    assert!(backend
        .rotate_node_credential(rec2.clone(), "nc1", 600)
        .unwrap());
    assert_eq!(
        backend
            .count_active_node_credentials("node-1", 650)
            .unwrap(),
        1
    );
    let listed = backend.list_node_credentials("node-1").unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed
        .iter()
        .any(|row| row.credential_id == "nc1" && row.revoked_at_ms == Some(600)));

    assert!(super::table_copier::TABLE_ORDER.contains(&"cp_node_credentials"));
    let (_cols, rows) =
        super::table_copier::read_sqlite_table_ordered(&backend, "cp_node_credentials").unwrap();
    assert_eq!(rows.len(), 2);

    let (revoked, newly) = backend.revoke_node_credential("nc2", 700).unwrap().unwrap();
    assert!(newly);
    assert_eq!(revoked.revoked_at_ms, Some(700));
    assert_eq!(
        backend
            .count_active_node_credentials("node-1", 750)
            .unwrap(),
        0
    );
}

#[test]
fn sqlite_job_edge_secrets_roundtrip_and_table_order() {
    let backend = SqliteBackend::in_memory().unwrap();
    let rec1 = JobEdgeSecretRecord {
        job_id: "job-1".into(),
        generation: 1,
        src_node: "node-a".into(),
        dst_node: "node-b".into(),
        secret_hex: "aa".repeat(32),
    };
    assert!(backend
        .upsert_job_edge_secrets("job-1", 1, vec![rec1.clone()])
        .unwrap());
    // Re-upserting same generation preserves existing edge secret (DO NOTHING).
    let rec1_different = JobEdgeSecretRecord {
        secret_hex: "bb".repeat(32),
        ..rec1.clone()
    };
    assert!(backend
        .upsert_job_edge_secrets("job-1", 1, vec![rec1_different])
        .unwrap());
    let listed = backend.list_job_edge_secrets().unwrap();
    assert_eq!(listed, vec![rec1.clone()]);

    assert!(super::table_copier::TABLE_ORDER.contains(&"cp_job_edge_secrets"));
    let (_cols, rows) =
        super::table_copier::read_sqlite_table_ordered(&backend, "cp_job_edge_secrets").unwrap();
    assert_eq!(rows.len(), 1);

    // Generation advancement replaces prior generation rows.
    let rec2 = JobEdgeSecretRecord {
        generation: 2,
        secret_hex: "cc".repeat(32),
        ..rec1.clone()
    };
    assert!(backend
        .upsert_job_edge_secrets("job-1", 2, vec![rec2.clone()])
        .unwrap());
    assert_eq!(backend.list_job_edge_secrets().unwrap(), vec![rec2.clone()]);

    // Older generation write is atomically rejected and leaves generation 2 intact.
    assert!(!backend
        .upsert_job_edge_secrets("job-1", 1, vec![rec1])
        .unwrap());
    assert_eq!(backend.list_job_edge_secrets().unwrap(), vec![rec2]);

    backend.delete_job_edge_secrets("job-1").unwrap();
    assert!(backend.list_job_edge_secrets().unwrap().is_empty());
}
