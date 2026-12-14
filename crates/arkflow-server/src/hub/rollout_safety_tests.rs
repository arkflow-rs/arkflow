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
            boot_id: None,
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
