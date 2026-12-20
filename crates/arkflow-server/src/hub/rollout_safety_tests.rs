use super::wire::{AgentAuth, CommandResult, HubOperationState, RegisterRequest};
use super::{default_session_ttl_ms, Hub, HubConfig, HubHaConfig};
use crate::storage::{ControlPlaneStore, PersistedOperation, StorageActor, StorageError};

fn hub_config() -> HubConfig {
    HubConfig {
        operator_token: Some("operator".into()),
        node_token: Some("node-secret".into()),
        insecure_local: false,
        lease_ttl_ms: 60_000,
        poll_interval_ms: 10,
        session_ttl_ms: default_session_ttl_ms(),
        approval_required: false,
        approval_ttl_ms: super::default_approval_ttl_ms(),
    }
}

async fn enroll(hub: &Hub) -> AgentAuth {
    let session = hub
        .register(RegisterRequest {
            data_address: None,
            node_id: "node-1".into(),
            node_token: "node-secret".into(),
            protocol_version: "v1".into(),
            capabilities: vec!["configuration".into()],
            boot_id: Some("boot-a".into()),
            data_plane_max_connections: None,
        })
        .await
        .unwrap();
    AgentAuth {
        node_id: session.node_id,
        session_token: session.session_token,
    }
}

async fn start_rollout(hub: &Hub) -> String {
    hub.create_rollout_with_content(
        "cfg-safety".into(),
        r#"{"format":"yaml","content":"streams: []"}"#.into(),
        vec!["node-1".into()],
        1,
        None,
        None,
    )
    .await
    .unwrap()
    .rollout_id
}

#[tokio::test]
async fn rollout_safety_cancel_retires_outbox_and_already_buffered_commands() {
    for buffer_first in [false, true] {
        let store = ControlPlaneStore::in_memory().unwrap();
        let storage = StorageActor::start(store, 8);
        let hub = Hub::with_storage(hub_config(), storage.clone());
        let auth = enroll(&hub).await;
        let rollout_id = start_rollout(&hub).await;
        hub.reconcile_rollouts().await.unwrap();
        let (_, targets) = hub.rollout(&rollout_id).await.unwrap().unwrap();
        let intent_id = targets[0].attempt_id.as_deref().unwrap();
        if buffer_first {
            assert!(hub.reconcile_once("test").await.unwrap().is_some());
        }
        hub.act_rollout(&rollout_id, "cancel", None, None, None)
            .await
            .unwrap();
        assert_eq!(
            storage.get_intent(intent_id).await.unwrap().unwrap().state,
            "cancelled"
        );
        // A later sweep and recovery must not resurrect it, and the Agent
        // must not see any command that was only buffered in the Hub.
        storage
            .recover_reconciliation(super::now_ms())
            .await
            .unwrap();
        assert!(hub.reconcile_once("test").await.unwrap().is_none());
        assert!(hub.commands(auth).await.unwrap().is_empty());
        assert_eq!(hub.reconcile_rollouts().await.unwrap(), 0);
        assert_eq!(
            hub.rollout(&rollout_id).await.unwrap().unwrap().0.state,
            "cancelled"
        );
    }
}

#[tokio::test]
async fn operator_pause_records_withdrawal_and_resume_mints_a_fresh_attempt() {
    let storage = StorageActor::start(
        ControlPlaneStore::contract("rollout_pause_reissue").await,
        8,
    );
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let _session = enroll(&hub).await;
    let id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    let before = hub.rollout(&id).await.unwrap().unwrap().1.remove(0);
    let old = before.attempt_id.unwrap();
    let queued = hub.reconcile_once("worker").await.unwrap().unwrap();
    hub.act_rollout(&id, "pause", None, None, None)
        .await
        .unwrap();
    let (parent, paused) = hub.rollout(&id).await.unwrap().unwrap();
    assert_eq!(parent.state, "paused");
    assert_eq!(paused[0].state, "paused");
    assert_eq!(paused[0].attempt_id.as_deref(), Some(old.as_str()));
    assert_eq!(
        storage.get_intent(&old).await.unwrap().unwrap().state,
        "cancelled"
    );
    let receipt = hub.operation(&queued.id).await.unwrap();
    assert_eq!(receipt.state, HubOperationState::Cancelled);
    assert_eq!(receipt.failure_class.as_deref(), Some("rollout_paused"));
    // A status lookup by the target's intent ID must agree with the
    // operation receipt rather than showing withdrawn work as queued.
    let by_intent = hub.operation(&old).await.unwrap();
    assert_eq!(by_intent.state, receipt.state);
    assert_eq!(by_intent.intent_state.as_deref(), Some("cancelled"));
    assert_eq!(by_intent.failure_class, receipt.failure_class);
    assert!(receipt
        .error
        .as_deref()
        .unwrap()
        .contains("before dispatch"));
    hub.act_rollout(&id, "resume", None, None, None)
        .await
        .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    let fresh = hub.rollout(&id).await.unwrap().unwrap().1.remove(0);
    assert_ne!(fresh.attempt_id.as_deref(), Some(old.as_str()));
    assert_eq!(fresh.state, "applying");
    assert_eq!(
        storage.get_intent(&old).await.unwrap().unwrap().state,
        "cancelled"
    );
    for id in [&queued.id, &old] {
        assert_eq!(
            hub.operation(id).await.unwrap().state,
            HubOperationState::Cancelled
        );
    }
}

#[tokio::test]
async fn pausing_unconfirmed_rollout_preserves_completed_command_receipt() {
    let storage = StorageActor::start(
        ControlPlaneStore::contract("pause_after_command_success").await,
        8,
    );
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let auth = enroll(&hub).await;
    let rollout_id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    let op = hub.reconcile_once("worker").await.unwrap().unwrap();
    let cmd = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    let receipt = hub
        .command_result(
            auth,
            CommandResult {
                command_id: cmd.id,
                operation_id: op.id.clone(),
                state: HubOperationState::Succeeded,
                progress: 100,
                error: None,
                correlation_id: None,
                generation: op.generation,
                observed_generation: None,
                action_id: None,
                failure_class: None,
                config_version_id: None,
                rollout_id: None,
                observed_checkpoint_id: None,
                checkpoint_manifest_uri: None,
                result: Some(serde_json::json!({"applied": true})),
            },
        )
        .await
        .unwrap();
    hub.act_rollout(&rollout_id, "pause", None, None, None)
        .await
        .unwrap();
    let (rollout, targets) = hub.rollout(&rollout_id).await.unwrap().unwrap();
    assert_eq!(rollout.state, "paused");
    assert_eq!(targets[0].state, "paused");
    let intent_id = targets[0].attempt_id.as_deref().unwrap();
    // No config observation was supplied. A successful command does not
    // confirm the release; an unconfirmed release does not cancel a receipt.
    let cold = Hub::with_storage(hub_config(), storage.clone());
    // A reader may have captured a pre-completion operation. Both public
    // reads must choose the durable terminal receipt over this stale copy.
    let stale_reader = Hub::with_storage(hub_config(), storage);
    stale_reader
        .operations
        .write()
        .await
        .insert(op.id.clone(), op);
    for reader in [&hub, &cold, &stale_reader] {
        let listed: Vec<_> = reader
            .operations(Some("node-1"))
            .await
            .into_iter()
            .filter(|record| record.intent_id.as_deref() == Some(intent_id))
            .collect();
        assert_eq!(listed.len(), 1);
        for actual in [
            reader.operation(&receipt.id).await.unwrap(),
            reader.operation(intent_id).await.unwrap(),
            listed.into_iter().next().unwrap(),
        ] {
            assert_eq!(actual.command_id, receipt.command_id);
            assert_eq!(actual.state, HubOperationState::Succeeded);
            assert_eq!(actual.progress, 100);
            assert_eq!(actual.finished_at_ms, receipt.finished_at_ms);
            assert_eq!(actual.result, receipt.result);
            assert_eq!(actual.failure_class, None);
            assert_eq!(actual.intent_state.as_deref(), Some("cancelled"));
            assert_eq!(actual.convergence_state.as_deref(), Some("degraded"));
        }
    }
}

#[tokio::test]
async fn converged_rollout_preserves_failed_command_receipt() {
    let storage = StorageActor::start(
        ControlPlaneStore::contract("converged_after_command_failure").await,
        8,
    );
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let session = enroll_startup(&hub, "node-1", "boot-a", None).await;
    let id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    let queued = hub.reconcile_once("worker").await.unwrap().unwrap();
    let cold = Hub::with_storage(hub_config(), storage.clone());
    // Without a terminal receipt, a cold lookup still returns the intent view.
    assert!(cold
        .operation(&queued.id)
        .await
        .unwrap()
        .attempt_id
        .is_none());
    let auth = AgentAuth {
        node_id: session.node_id.clone(),
        session_token: session.session_token.clone(),
    };
    let cmd = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    let receipt = hub
        .command_result(
            auth,
            CommandResult {
                command_id: cmd.id,
                operation_id: queued.id.clone(),
                state: HubOperationState::Failed,
                progress: 37,
                error: Some("apply did not confirm".into()),
                correlation_id: None,
                generation: queued.generation,
                observed_generation: None,
                action_id: None,
                failure_class: Some("temporary_execution".into()),
                config_version_id: None,
                rollout_id: None,
                observed_checkpoint_id: None,
                checkpoint_manifest_uri: None,
                result: Some(serde_json::json!({"confirmed": false})),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_intent(&queued.id).await.unwrap().unwrap().state,
        "retrying"
    );
    report_startup(&hub, &session, "boot-a", 1, Some("cfg-safety")).await;
    assert_eq!(
        storage.get_intent(&queued.id).await.unwrap().unwrap().state,
        "converged"
    );
    hub.reconcile_rollouts().await.unwrap();
    assert_eq!(
        hub.rollout(&id).await.unwrap().unwrap().0.state,
        "converged"
    );

    let stale_reader = Hub::with_storage(hub_config(), storage);
    stale_reader
        .operations
        .write()
        .await
        .insert(queued.id.clone(), queued.clone());
    for reader in [&hub, &cold, &stale_reader] {
        let mut listed = reader
            .operations(Some("node-1"))
            .await
            .into_iter()
            .filter(|record| record.id == queued.id);
        for actual in [
            reader.operation(&queued.id).await.unwrap(),
            listed.next().unwrap(),
        ] {
            assert_eq!(actual.attempt_id, receipt.attempt_id);
            assert_eq!(actual.command_id, receipt.command_id);
            assert_eq!(actual.state, HubOperationState::Failed);
            assert_eq!(actual.progress, 37);
            assert_eq!(actual.finished_at_ms, receipt.finished_at_ms);
            assert_eq!(actual.result, receipt.result);
            assert_eq!(actual.error, receipt.error);
            assert_eq!(actual.failure_class.as_deref(), Some("temporary_execution"));
            assert_eq!(actual.intent_state.as_deref(), Some("converged"));
            assert_eq!(actual.convergence_state.as_deref(), Some("in_sync"));
        }
        assert!(listed.next().is_none());
    }
}

#[tokio::test]
async fn rollout_safety_resume_creates_a_new_intent_after_failure() {
    let storage = StorageActor::start(ControlPlaneStore::in_memory().unwrap(), 8);
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let auth = enroll(&hub).await;
    let rollout_id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    let op = hub.reconcile_once("test").await.unwrap().unwrap();
    let original = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    hub.command_result(
        auth,
        CommandResult {
            command_id: original.id,
            operation_id: op.id.clone(),
            state: HubOperationState::Failed,
            progress: 0,
            error: Some("configuration unavailable".into()),
            correlation_id: None,
            generation: op.generation,
            observed_generation: None,
            action_id: None,
            failure_class: Some("invalid_config".into()),
            config_version_id: None,
            rollout_id: None,
            observed_checkpoint_id: None,
            checkpoint_manifest_uri: None,
            result: None,
        },
    )
    .await
    .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    let (paused, failed) = hub.rollout(&rollout_id).await.unwrap().unwrap();
    assert_eq!(paused.state, "paused");
    assert_eq!(failed[0].state, "failed");

    // A failed target can carry the requested version; that is not proof.
    assert!(storage
        .applied_config_publications("node-1")
        .await
        .unwrap()
        .is_empty());
    assert!(!hub
        .version_was_applied_to("cfg-safety", &["node-1".into()])
        .await
        .unwrap());

    hub.act_rollout(&rollout_id, "resume", None, None, None)
        .await
        .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    let (resumed, targets) = hub.rollout(&rollout_id).await.unwrap().unwrap();
    assert_eq!(resumed.state, "applying");
    assert_eq!(targets[0].state, "applying");
    assert_ne!(targets[0].attempt_id, failed[0].attempt_id);
    let retry = hub.reconcile_once("test").await.unwrap().unwrap();
    assert_ne!(retry.id, op.id);
    assert!(retry.generation > op.generation);
}

#[tokio::test]
async fn rollout_safety_promotion_refreshes_standby_id_floors() {
    let store = ControlPlaneStore::in_memory().unwrap();
    let storage = StorageActor::start(store.clone(), 8);
    let hub = Hub::with_storage(hub_config(), storage).with_ha(HubHaConfig {
        enabled: true,
        holder_id: Some("test-standby".into()),
        ..Default::default()
    });
    hub.enter_election().await;

    // Simulate durable ids written by a former leader after the standby
    // started, without touching the standby's process-local atomics.
    let floor = 10_000_000_000_i64;
    let operation = serde_json::json!({
        "id": "hop-1",
        "command_id": format!("cmd-{floor}"),
        "node_id": "old-node",
        "operation": "job_start",
        "resource_id": "old-job",
        "state": "succeeded",
        "progress": 100,
        "created_at_ms": 1,
    });
    // Promotion must be able to deserialize the simulated former leader's
    // record, not only extract the command id for the sequence floor.
    let operation: super::wire::HubOperation = serde_json::from_value(operation).unwrap();
    let operation_json = serde_json::to_string(&operation).unwrap();
    store
        .with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_operations (operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json) VALUES ('hop-1', 'old-node', 'old-job', 'job_start', 'succeeded', 1, 1, ?1)",
                [operation_json],
            )?;
            connection.execute(
                "INSERT INTO cp_intents (intent_id, node_id, stream_id, generation, intent_type, state, convergence_state, created_at_ms, updated_at_ms) VALUES (?1, 'old-node', 'old-job', 1, 'set_state', 'cancelled', 'degraded', 1, 1)",
                [format!("intent-1-{floor}")],
            )?;
            Ok(())
        })
        .unwrap();

    assert!(hub.run_election_tick().await.is_leader());
    enroll(&hub).await;
    let id = start_rollout(&hub).await;
    assert!(id.rsplit('-').next().unwrap().parse::<i64>().unwrap() > floor);
    hub.reconcile_rollouts().await.unwrap();
    let (_, targets) = hub.rollout(&id).await.unwrap().unwrap();
    let intent = targets[0].attempt_id.as_deref().unwrap();
    assert!(intent.rsplit('-').next().unwrap().parse::<i64>().unwrap() > floor);
}

#[tokio::test]
async fn rollout_safety_persisted_hop_id_cannot_be_reassigned() {
    let storage = StorageActor::start(ControlPlaneStore::in_memory().unwrap(), 8);
    let mut op = PersistedOperation {
        operation_id: "hop-1".into(),
        node_id: "node-a".into(),
        resource_id: "job-a".into(),
        operation: "job_start".into(),
        state: "queued".into(),
        created_at_ms: 1,
        updated_at_ms: 1,
        operation_json: "{}".into(),
    };
    storage.upsert_operation(op.clone()).await.unwrap();
    op.state = "succeeded".into();
    op.updated_at_ms = 2;
    storage.upsert_operation(op.clone()).await.unwrap();

    let mut collision = op;
    collision.node_id = "node-b".into();
    collision.state = "queued".into();
    assert!(matches!(
        storage.upsert_operation(collision).await,
        Err(StorageError::OperationIdCollision(id)) if id == "hop-1"
    ));
    let row = storage.get_operation("hop-1").await.unwrap().unwrap();
    assert_eq!(row.node_id, "node-a");
    assert_eq!(row.state, "succeeded");
}
use super::wire::{NodeReport, RegisterResponse};

async fn enroll_startup(
    hub: &Hub,
    node_id: &str,
    boot: &str,
    previous: Option<&RegisterResponse>,
) -> RegisterResponse {
    let token = previous.map_or("node-secret", |session| {
        session
            .node_credential
            .as_deref()
            .expect("durable bootstrap issued a per-node credential")
    });
    hub.register(RegisterRequest {
        data_address: None,
        node_id: node_id.into(),
        node_token: token.into(),
        protocol_version: "v1".into(),
        capabilities: vec![
            "configuration".into(),
            super::MANAGED_STREAM_STARTUP_CAPABILITY.into(),
        ],
        boot_id: Some(boot.into()),
        data_plane_max_connections: None,
    })
    .await
    .unwrap()
}

async fn report_startup(
    hub: &Hub,
    session: &RegisterResponse,
    boot: &str,
    report_seq: u64,
    version: Option<&str>,
) {
    hub.report(NodeReport {
        auth: AgentAuth {
            node_id: session.node_id.clone(),
            session_token: session.session_token.clone(),
        },
        version: "agent".into(),
        state: "online".into(),
        capabilities: vec!["configuration".into()],
        streams: vec![],
        operations: vec![],
        events: vec![],
        metrics: Default::default(),
        jobs: Default::default(),
        configuration: None,
        configuration_version: version.map(str::to_owned),
        boot_id: Some(boot.into()),
        connected_hub: None,
        report_seq,
        config_versions: vec![],
        job_tasks: Default::default(),
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rollout_legacy_agent_joining_late_pauses_before_dispatch_and_can_upgrade() {
    let store = ControlPlaneStore::contract("rollout_legacy_agent_late").await;
    let storage = StorageActor::start(store, 8);
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    let old = enroll_startup(&hub, "node-1", "  ", None).await;
    hub.reconcile_rollouts().await.unwrap();
    let (rollout, targets) = hub.rollout(&id).await.unwrap().unwrap();
    assert_eq!(rollout.state, "paused");
    assert_eq!(targets[0].state, "failed");
    assert!(targets[0].error.as_deref().unwrap().contains("boot_id"));
    assert!(targets[0].attempt_id.is_none());
    assert!(storage
        .get_desired("node-1", "__configuration__")
        .await
        .unwrap()
        .is_none());
    assert!(hub.reconcile_once("worker").await.unwrap().is_none());

    let err = hub
        .act_rollout(&id, "resume", None, None, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("upgrade"));
    assert_eq!(hub.rollout(&id).await.unwrap().unwrap().0.state, "paused");
    let upgraded = enroll_startup(&hub, "node-1", "boot-new", Some(&old)).await;
    hub.act_rollout(&id, "resume", None, None, None)
        .await
        .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    assert!(hub.reconcile_once("worker").await.unwrap().is_some());
    report_startup(&hub, &upgraded, "boot-new", 1, Some("cfg-safety")).await;
    hub.reconcile_rollouts().await.unwrap();
    assert_eq!(
        hub.rollout(&id).await.unwrap().unwrap().0.state,
        "converged"
    );
}

#[tokio::test]
async fn rollout_legacy_agent_does_not_inherit_an_unleased_apply() {
    let store = ControlPlaneStore::contract("rollout_legacy_agent_downgrade").await;
    let hub = Hub::with_storage(hub_config(), StorageActor::start(store, 8));
    let current = enroll_startup(&hub, "node-1", "boot-a", None).await;
    // A fresh sequenced report with no configuration is compatible.
    report_startup(&hub, &current, "boot-a", 1, None).await;
    let id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    assert!(hub.reconcile_once("worker").await.unwrap().is_some());
    let legacy = enroll_startup(&hub, "node-1", "", Some(&current)).await;
    let auth = |session: RegisterResponse| AgentAuth {
        node_id: session.node_id,
        session_token: session.session_token,
    };
    assert!(hub.commands(auth(current)).await.is_err());
    assert!(hub.commands(auth(legacy)).await.unwrap().is_empty());
    hub.reconcile_rollouts().await.unwrap();
    assert_eq!(hub.rollout(&id).await.unwrap().unwrap().0.state, "paused");
}

#[tokio::test]
async fn rollout_initial_unsequenced_report_pauses_and_can_recover() {
    let store = ControlPlaneStore::in_memory().unwrap();
    let storage = StorageActor::start(store, 8);
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let session = enroll_startup(&hub, "node-1", "boot-a", None).await;
    let node_ids = [session.node_id.clone()];

    // An older boot is not evidence about this session's report protocol.
    report_startup(&hub, &session, "boot-old", 0, Some("cfg-stale")).await;
    let id = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    assert!(hub.reconcile_once("worker").await.unwrap().is_some());
    let attempt = hub.rollout(&id).await.unwrap().unwrap().1[0]
        .attempt_id
        .clone()
        .unwrap();

    report_startup(&hub, &session, "boot-a", 0, Some("cfg-stale")).await;
    assert!(hub
        .validate_rollout_agents(&node_ids)
        .await
        .unwrap_err()
        .to_string()
        .contains("report_seq"));
    {
        let nodes = hub.nodes.read().await;
        let node = &nodes["node-1"];
        assert_eq!(node.last_report_at_ms, 0);
        assert_eq!(node.report_seq, 0);
        assert!(node.configuration_observation.is_none());
    }

    // The existing compatibility pause withdraws the buffered command.
    hub.reconcile_rollouts().await.unwrap();
    let (paused, targets) = hub.rollout(&id).await.unwrap().unwrap();
    assert_eq!(paused.state, "paused");
    assert_eq!(targets[0].state, "failed");
    assert_eq!(
        storage.get_intent(&attempt).await.unwrap().unwrap().state,
        "cancelled"
    );
    assert!(hub
        .commands(AgentAuth {
            node_id: session.node_id.clone(),
            session_token: session.session_token.clone(),
        })
        .await
        .unwrap()
        .is_empty());
    assert!(hub
        .act_rollout(&id, "resume", None, None, None)
        .await
        .is_err());

    // Valid sequencing restores eligibility; a later replay cannot revoke
    // it or replace the accepted observation. Resuming is still explicit.
    report_startup(&hub, &session, "boot-a", 1, None).await;
    report_startup(&hub, &session, "boot-a", 0, Some("cfg-stale")).await;
    hub.validate_rollout_agents(&node_ids).await.unwrap();
    {
        let nodes = hub.nodes.read().await;
        let node = &nodes["node-1"];
        assert_eq!(node.report_seq, 1);
        assert_eq!(node.configuration_observation.as_ref().unwrap().1, None);
    }
    assert_eq!(hub.rollout(&id).await.unwrap().unwrap().0.state, "paused");
    hub.act_rollout(&id, "resume", None, None, None)
        .await
        .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    let (resumed, targets) = hub.rollout(&id).await.unwrap().unwrap();
    assert_eq!(resumed.state, "applying");
    assert_ne!(targets[0].attempt_id.as_deref(), Some(attempt.as_str()));
}

#[tokio::test]
async fn boot_restores_last_converged_configuration_not_cancelled_work_and_keeps_stop() {
    let store = ControlPlaneStore::contract(
        "boot_restores_last_converged_configuration_not_cancelled_work_and_keeps_stop",
    )
    .await;
    let storage = StorageActor::start(store, 8);
    let hub = Hub::with_storage(hub_config(), storage.clone());
    let a = enroll_startup(&hub, "node-1", "boot-first", None).await;
    assert!(a.stream_startup.as_ref().unwrap().configuration.is_none());
    let status = start_rollout(&hub).await;
    hub.reconcile_rollouts().await.unwrap();
    report_startup(&hub, &a, "boot-first", 1, Some("cfg-safety")).await;
    hub.reconcile_rollouts().await.unwrap();
    assert_eq!(
        hub.rollout(&status).await.unwrap().unwrap().0.state,
        "converged"
    );

    let unwanted = hub
        .create_rollout_with_content(
            "cfg-cancelled".into(),
            r#"{"format":"yaml","content":"streams: []"}"#.into(),
            vec!["node-1".into()],
            1,
            None,
            None,
        )
        .await
        .unwrap();
    hub.reconcile_rollouts().await.unwrap();
    hub.act_rollout(&unwanted.rollout_id, "cancel", None, None, None)
        .await
        .unwrap();
    let stop = hub
        .set_desired_state(crate::storage::DesiredMutation {
            node_id: "node-1".into(),
            stream_id: "orders".into(),
            desired_state: "stopped".into(),
            config_version_id: None,
            action_id: None,
            expected_generation: None,
            actor: None,
            correlation_id: None,
            idempotency_key: Some("stop-orders".into()),
            intent_type: None,
            payload_json: None,
        })
        .await
        .unwrap();

    let fresh_hub = Hub::with_storage(hub_config(), storage);
    let b = enroll_startup(&fresh_hub, "node-1", "boot-new", Some(&a)).await;
    let plan = b.stream_startup.unwrap();
    assert_eq!(plan.configuration.unwrap().version, "cfg-safety");
    assert_eq!(
        plan.targets["orders"].state,
        arkflow_core::control::DesiredState::Stopped
    );
    assert_eq!(plan.targets["orders"].generation, stop.generation);
    let unrelated = enroll_startup(&fresh_hub, "node-2", "boot-other", None).await;
    let unrelated = unrelated.stream_startup.unwrap();
    assert!(unrelated.configuration.is_none());
    assert!(unrelated.targets.is_empty());
}

#[tokio::test]
async fn fleet_rollout_rechecks_previous_target_after_new_boot() {
    for report_drift in [false, true] {
        let store = ControlPlaneStore::in_memory().unwrap();
        store
            .with_connection(|connection| {
                connection.execute(
                    "INSERT INTO cp_config_versions \
                     (config_version_id, content_digest, content_ref, format, created_at_ms) \
                     VALUES ('cfg-fleet', 'inline-json', ?1, 'json', 1)",
                    [r#"{"format":"yaml","content":"streams: []"}"#],
                )?;
                Ok(())
            })
            .unwrap();
        let storage = StorageActor::start(store, 8);
        let hub = Hub::with_storage(hub_config(), storage);
        let a = enroll_startup(&hub, "node-a", "boot-a-first", None).await;
        let b = enroll_startup(&hub, "node-b", "boot-b", None).await;
        let roll = hub
            .create_rollout(
                "cfg-fleet".into(),
                vec!["node-a".into(), "node-b".into()],
                1,
                None,
                None,
            )
            .await
            .unwrap();
        hub.reconcile_rollouts().await.unwrap();
        report_startup(&hub, &a, "boot-a-first", 1, Some("cfg-fleet")).await;
        hub.reconcile_rollouts().await.unwrap();
        // A later downgrade of an already completed target must not rewind
        // the batch or prevent B from resuming. Final freshness still applies.
        enroll_startup(&hub, "node-a", "", Some(&a)).await;
        for action in ["pause", "resume"] {
            hub.act_rollout(&roll.rollout_id, action, None, None, None)
                .await
                .unwrap();
        }
        hub.reconcile_rollouts().await.unwrap();
        let (next, targets) = hub.rollout(&roll.rollout_id).await.unwrap().unwrap();
        assert_eq!(next.current_batch, 1);
        assert_eq!(targets[0].state, "succeeded");
        assert_eq!(targets[1].state, "applying");
        let fresh_a = enroll_startup(&hub, "node-a", "boot-a-second", Some(&a)).await;
        assert_eq!(
            fresh_a
                .stream_startup
                .as_ref()
                .unwrap()
                .configuration
                .as_ref()
                .unwrap()
                .version,
            "cfg-fleet"
        );
        report_startup(&hub, &b, "boot-b", 1, Some("cfg-fleet")).await;
        hub.reconcile_rollouts().await.unwrap();
        let (blocked, targets) = hub.rollout(&roll.rollout_id).await.unwrap().unwrap();
        assert_eq!(
            blocked.state, "applying",
            "A has not reported after registration"
        );
        assert_eq!(targets[1].state, "succeeded");
        if report_drift {
            let storage = hub.storage().unwrap();
            let before = storage.applied_config_publications("node-a").await.unwrap();
            assert_eq!(before.len(), 1);
            assert_eq!(before[0].id, "cfg-fleet");
            report_startup(&hub, &fresh_a, "boot-a-second", 1, None).await;
            hub.reconcile_rollouts().await.unwrap();
            let (paused, targets) = hub.rollout(&roll.rollout_id).await.unwrap().unwrap();
            assert_eq!(paused.state, "paused");
            assert_eq!(paused.current_batch, 0);
            assert_eq!(targets[0].state, "failed");
            assert_eq!(targets[0].observed_config_version, None);
            assert_eq!(targets[1].state, "succeeded");
            assert_eq!(
                storage.applied_config_publications("node-a").await.unwrap(),
                before
            );
            // Resume retries only the stale batch, retaining B's completed work.
            hub.act_rollout(&roll.rollout_id, "resume", None, None, None)
                .await
                .unwrap();
            hub.reconcile_rollouts().await.unwrap();
            // Replacing attempt_id must not lose A's earlier confirmation.
            assert_eq!(
                storage.applied_config_publications("node-a").await.unwrap(),
                before
            );
            assert!(hub
                .version_was_applied_to("cfg-fleet", &["node-a".into(), "node-b".into()])
                .await
                .unwrap());
        }
        report_startup(&hub, &fresh_a, "boot-a-second", 2, Some("cfg-fleet")).await;
        hub.reconcile_rollouts().await.unwrap();
        hub.reconcile_rollouts().await.unwrap();
        let (done, targets) = hub.rollout(&roll.rollout_id).await.unwrap().unwrap();
        assert_eq!(done.state, "converged");
        assert!(targets.iter().all(|target| target.state == "succeeded"));
    }
}
