//! Exercise the bounded operation ring through the command protocol. A
//! Running lease, an old boot or a durable row alone are not start proof.
use super::*;
use crate::hub::{JobObservationRequest, MAX_OPERATIONS};

const JOB: &str = "zz-periodic";
const OWNER: &str = "node-a";

fn settings() -> HubConfig {
    HubConfig {
        lease_ttl_ms: 120_000,
        ..config()
    }
}

fn running(pinned: bool) -> JobRecord {
    let mut job = ha_job_record(JOB);
    job.spec_json = durable_job_spec_json(JOB);
    job.desired_state = "running".into();
    job.observed_state = "validated".into();
    job.convergence = "pending".into();
    if pinned {
        job.node_ids = vec![OWNER.into()];
    }
    job
}

async fn session(hub: &Hub, boot: &str, token: &str) -> (AgentAuth, Option<String>) {
    let session = hub
        .register(RegisterRequest {
            data_address: None,
            node_id: OWNER.into(),
            node_token: token.into(),
            protocol_version: "v1".into(),
            capabilities: vec!["job_runtime".into(), "state_backend".into()],
            boot_id: Some(boot.into()),
            data_plane_max_connections: None,
        })
        .await
        .unwrap();
    (
        AgentAuth {
            node_id: session.node_id,
            session_token: session.session_token,
        },
        session.node_credential,
    )
}

async fn register(hub: &Hub, boot: &str) -> AgentAuth {
    session(hub, boot, "node-secret").await.0
}

async fn result(hub: &Hub, auth: &AgentAuth, cmd: &AgentCommand, state: HubOperationState) {
    let result: CommandResult = serde_json::from_value(serde_json::json!({
        "command_id": cmd.id, "operation_id": cmd.operation_id,
        "generation": cmd.generation, "state": state,
        "progress": if state.is_terminal() { 100 } else { 5 },
        "observed_generation": state.is_terminal().then_some(cmd.generation),
        "observed_checkpoint_id": cmd.payload.as_ref().and_then(|p| p.get("checkpoint_id"))
    }))
    .unwrap();
    hub.command_result(auth.clone(), result).await.unwrap();
}

async fn churn(hub: &Hub, auth: &AgentAuth) {
    let filler_round = crate::hub::next_control_plane_id("test-ring-filler");
    for i in 0..=MAX_OPERATIONS {
        // The ring and durable history break millisecond ties by operation
        // ID. Sort filler after real hop-N receipts without waiting on time.
        hub.enqueue_with_metadata(
            auth.node_id.clone(),
            AgentOperation::JobStop,
            format!("history-{i:04}"),
            None,
            None,
            0,
            None,
            None,
            Some(format!("{filler_round}-{i:04}")),
            None,
            None,
        )
        .await
        .unwrap();
        succeed_command(hub, auth, "job_stop").await.unwrap();
    }
    let history = hub.operations.read().await;
    assert_eq!(history.len(), MAX_OPERATIONS);
    assert!(history.values().all(|op| op.resource_id != JOB));
}

async fn no_capture(hub: &Hub) {
    assert_eq!(hub.schedule_periodic_checkpoints().await.unwrap(), 0);
    assert!(hub.job_checkpoints(JOB).await.unwrap().is_empty());
    assert!(hub.job(JOB).await.unwrap().unwrap().checkpoint_id.is_none());
}

async fn capture(hub: &Hub, auth: &AgentAuth) {
    assert_eq!(hub.schedule_periodic_checkpoints().await.unwrap(), 1);
    let capture = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    assert_eq!(capture.operation, AgentOperation::JobCheckpoint);
    assert_eq!(capture.resource_id, JOB);
    let current = hub.job(JOB).await.unwrap().unwrap();
    assert_eq!(capture.generation, current.generation);
    assert_eq!(
        capture.payload.as_ref().unwrap()["checkpoint_id"],
        current.checkpoint_id.unwrap()
    );
}

#[tokio::test]
async fn restart_then_ring_eviction_outside_the_256_job_tick() {
    let storage = StorageActor::start(
        crate::storage::ControlPlaneStore::contract("periodic_restart_ring").await,
        8,
    );
    let hub = Hub::with_storage(settings(), storage.clone());
    let (auth, credential) = session(&hub, "before", "node-secret").await;
    hub.upsert_job(running(true)).await.unwrap();
    succeed_command(&hub, &auth, "job_start").await.unwrap();
    churn(&hub, &auth).await;
    assert!(!storage
        .list_job_start_operations(JOB)
        .await
        .unwrap()
        .is_empty());
    // Keep the target out of the ordinary reconciliation window even
    // when a progress report bumps its update time.
    for i in 0..256 {
        let mut filler = ha_job_record(&format!("stopped-{i:03}"));
        filler.observed_state = "stopped".into();
        filler.convergence = "converged".into();
        filler.updated_at_ms = now_ms() + 3_600_000;
        storage.upsert_job(filler).await.unwrap();
    }
    drop(hub);
    let hub = Hub::with_storage(settings(), storage.clone());
    hub.recover_persisted_state().await.unwrap();
    hub.restore_persisted_operations().await.unwrap();
    assert_eq!(hub.jobs().await.unwrap()[256].job_id, JOB);
    assert!(hub
        .operations
        .read()
        .await
        .values()
        .all(|op| op.resource_id != JOB));
    no_capture(&hub).await;
    let (auth, _) = session(&hub, "after", &credential.unwrap()).await;
    no_capture(&hub).await;
    let start = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    assert_eq!(start.operation, AgentOperation::JobStart);
    result(&hub, &auth, &start, HubOperationState::Running).await;
    no_capture(&hub).await;
    result(&hub, &auth, &start, HubOperationState::Succeeded).await;
    churn(&hub, &auth).await;
    assert_eq!(hub.jobs().await.unwrap()[256].job_id, JOB);
    assert_eq!(hub.reconcile_jobs().await.unwrap(), 0);
    capture(&hub, &auth).await;
    assert!(!storage
        .pin_periodic_checkpoint(JOB, 2, "wrong-generation")
        .await
        .unwrap());
    assert_ne!(
        hub.job(JOB)
            .await
            .unwrap()
            .unwrap()
            .checkpoint_id
            .as_deref(),
        Some("wrong-generation")
    );
}

#[tokio::test]
async fn volatile_auto_owner_outlives_history_but_not_an_offline_node() {
    let hub = Hub::new(settings());
    let auth = register(&hub, "one").await;
    hub.upsert_job(running(false)).await.unwrap();
    succeed_command(&hub, &auth, "job_start").await.unwrap();
    churn(&hub, &auth).await;
    hub.nodes
        .write()
        .await
        .get_mut(OWNER)
        .unwrap()
        .resource
        .lease_expires_at_ms = 0;
    no_capture(&hub).await;
    hub.nodes
        .write()
        .await
        .get_mut(OWNER)
        .unwrap()
        .resource
        .lease_expires_at_ms = now_ms() + 60_000;
    capture(&hub, &auth).await;
}

#[tokio::test]
async fn replacement_failure_cannot_resurrect_a_success_after_eviction() {
    let hub = Hub::new(settings());
    let auth = register(&hub, "one").await;
    hub.upsert_job(running(true)).await.unwrap();
    let old = succeed_command(&hub, &auth, "job_start").await.unwrap();
    hub.enqueue_intent(
        OWNER.into(),
        AgentOperation::JobStart,
        JOB.into(),
        1,
        None,
        None,
    )
    .await
    .unwrap();
    let newer = hub.commands(auth.clone()).await.unwrap().pop().unwrap();
    assert_ne!(old.id, newer.id);
    result(&hub, &auth, &newer, HubOperationState::Running).await;
    no_capture(&hub).await;
    result(&hub, &auth, &newer, HubOperationState::Failed).await;
    result(&hub, &auth, &old, HubOperationState::Succeeded).await;
    churn(&hub, &auth).await;
    hub.report_job_observation(JobObservationRequest {
        auth,
        job_id: JOB.into(),
        generation: 1,
        state: "running".into(),
        error: None,
    })
    .await
    .unwrap();
    no_capture(&hub).await;
}

#[tokio::test]
async fn new_boot_and_runtime_failure_require_a_new_success() {
    let hub = Hub::new(settings());
    let auth = register(&hub, "one").await;
    hub.upsert_job(running(true)).await.unwrap();
    succeed_command(&hub, &auth, "job_start").await.unwrap();
    churn(&hub, &auth).await;
    let auth = register(&hub, "two").await;
    no_capture(&hub).await;
    succeed_command(&hub, &auth, "job_start").await.unwrap();
    for state in ["failed", "running"] {
        hub.report_job_observation(JobObservationRequest {
            auth: auth.clone(),
            job_id: JOB.into(),
            generation: 1,
            state: state.into(),
            error: None,
        })
        .await
        .unwrap();
    }
    no_capture(&hub).await;
}
