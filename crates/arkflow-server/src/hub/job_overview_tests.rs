//! Exercise the overview through real authenticated Hub routes and the
//! sequenced Agent report protocol. No throughput samples are required.
use super::*;
use crate::api::{hub_router, ServerConfig};
use crate::hub::{
    default_approval_ttl_ms, default_session_ttl_ms, AgentAuth, AgentCommand, CommandResult,
    HeartbeatRequest, HubConfig, RegisterRequest,
};
use crate::storage::{ControlPlaneStore, StorageActor};
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use tower::ServiceExt;

fn config() -> HubConfig {
    HubConfig {
        operator_token: Some("viewer|viewer|viewer-secret".into()),
        node_token: Some("node-secret".into()),
        insecure_local: false,
        lease_ttl_ms: 60_000,
        poll_interval_ms: 10,
        session_ttl_ms: default_session_ttl_ms(),
        approval_required: false,
        approval_ttl_ms: default_approval_ttl_ms(),
    }
}

fn job() -> JobRecord {
    JobRecord {
        job_id: "orders".into(),
        version: 1,
        spec_json: json!({
            "id":"orders","version":1,
            "operators":[{"id":"source","kind":"source"},{"id":"sink","kind":"sink"}],
            "edges":[{"id":"forward","from":"source","to":"sink"}],
            "sources":[{"operator_id":"source","input_type":"memory","time":{"mode":"processing_time"}}],
            "sinks":[{"operator_id":"sink","output_type":"drop"}],
            "connection_string":"private-spec"
        }).to_string(),
        desired_state: "running".into(),
        observed_state: "validated".into(),
        convergence: "pending".into(),
        generation: 1,
        node_ids: vec!["worker".into()],
        checkpoint_id: None,
        last_error: Some("private-error".into()),
        updated_at_ms: 0,
        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    }
}

async fn register(hub: &Hub, node: &str, boot: &str) -> AgentAuth {
    let session = hub
        .register(RegisterRequest {
            data_address: None,
            node_id: node.into(),
            node_token: "node-secret".into(),
            protocol_version: "v1".into(),
            capabilities: vec!["job_runtime".into(), "state_backend".into()],
            boot_id: Some(boot.into()),
            data_plane_max_connections: None,
        })
        .await
        .unwrap();
    AgentAuth {
        node_id: node.into(),
        session_token: session.session_token,
    }
}

async fn command(hub: &Hub, auth: &AgentAuth) -> AgentCommand {
    hub.commands(auth.clone())
        .await
        .unwrap()
        .into_iter()
        .find(|cmd| cmd.operation == AgentOperation::JobStart)
        .unwrap()
}

async fn settle(hub: &Hub, auth: &AgentAuth, cmd: &AgentCommand, state: State) {
    hub.command_result(
        auth.clone(),
        CommandResult {
            command_id: cmd.id.clone(),
            operation_id: cmd.operation_id.clone(),
            state,
            progress: 100,
            error: None,
            correlation_id: None,
            generation: cmd.generation,
            observed_generation: Some(cmd.generation),
            action_id: None,
            failure_class: None,
            config_version_id: None,
            rollout_id: None,
            observed_checkpoint_id: None,
            checkpoint_manifest_uri: None,
            result: Some(json!({"private-result":true})),
        },
    )
    .await
    .unwrap();
    // Keep test order deterministic even with a millisecond Hub clock.
    if state.is_terminal() {
        let mut ops = hub.operations.write().await;
        let op = ops.get_mut(&cmd.operation_id).unwrap();
        op.finished_at_ms = Some(now_ms().saturating_sub(10));
    }
}

async fn overview(app: &Router) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::get("/api/v1/jobs/orders/overview")
                .header("authorization", "Bearer viewer-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert!(!std::str::from_utf8(&body).unwrap().contains("private-"));
    let value: Value = serde_json::from_slice(&body).unwrap();
    let confirmed = value["confirmed_tasks"].as_array().unwrap().len();
    assert_eq!(value["observed_tasks"], confirmed);
    assert_eq!(
        value["expected_tasks"],
        confirmed + value["pending_tasks"].as_array().unwrap().len()
    );
    value
}

fn report(auth: &AgentAuth, seq: u64, generation: u64) -> Value {
    json!({
        "node_id":auth.node_id, "session_token":auth.session_token,
        "version":"v1", "state":"online", "boot_id":"boot-a", "report_seq":seq,
        "capabilities":["job_runtime","state_backend"],
        "job_tasks":{"orders":["source-0","sink-0"]},
        "job_task_identities":{"orders":{"version":1,"generation":generation}}
    })
}

async fn send(app: &Router, body: Value) {
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/agent/report")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn accepts_legacy_without_readiness_and_fences_old_generation_and_replays() {
    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    for (token, status) in [
        ("bad", StatusCode::UNAUTHORIZED),
        ("viewer-secret", StatusCode::NOT_FOUND),
    ] {
        let r = app
            .clone()
            .oneshot(
                Request::get("/api/v1/jobs/orders/overview")
                    .header("authorization", format!("Bearer {token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status(), status);
    }
    hub.upsert_job(job()).await.unwrap();
    let init = overview(&app).await;
    assert_eq!(init["status"], "accepted");
    assert_eq!(init["timeline"], json!([]));
    assert!(init["latest_checkpoint"].is_null());
    let auth = register(&hub, "worker", "boot-a").await;
    let cmd = command(&hub, &auth).await;
    for state in [State::Acknowledged, State::Running] {
        settle(&hub, &auth, &cmd, state).await;
        send(&app, report(&auth, 1, 1)).await;
        let view = overview(&app).await;
        assert_eq!(view["status"], "starting");
        assert_eq!(view["observed_tasks"], 0);
    }
    settle(&hub, &auth, &cmd, State::Succeeded).await;
    let mut legacy = report(&auth, 2, 1);
    legacy
        .as_object_mut()
        .unwrap()
        .remove("job_task_identities");
    send(&app, legacy).await;
    let stale = overview(&app).await;
    assert_eq!(stale["reason"], "unversioned_report");
    assert_eq!(stale["observed_tasks"], 0);
    send(&app, report(&auth, 3, 1)).await;
    let idle = overview(&app).await;
    assert_eq!(idle["status"], "running");
    assert_eq!(idle["reason"], "tasks_confirmed");
    assert_eq!(idle["observed_tasks"], 2);

    hub.update_job_desired_state("orders", "running", 1)
        .await
        .unwrap();
    let next = command(&hub, &auth).await;
    assert_eq!(next.generation, 2);
    settle(&hub, &auth, &next, State::Succeeded).await;
    send(&app, report(&auth, 4, 1)).await;
    // A duplicated sequence and a foreign boot cannot override the old
    // generation, even if they claim all current tasks.
    send(&app, report(&auth, 4, 2)).await;
    let mut other_boot = report(&auth, 99, 2);
    other_boot["boot_id"] = json!("former-boot");
    send(&app, other_boot).await;
    let stale = overview(&app).await;
    assert_eq!(stale["status"], "stale");
    // The legacy command-derived read is already green. An old kernel
    // reporting exactly the same task ids must not confirm this generation.
    assert_eq!(
        hub.job("orders").await.unwrap().unwrap().observed_state,
        "running"
    );
    assert_eq!(stale["reason"], "generation_mismatch");
    assert_eq!(stale["observed_tasks"], 0);
    let mut wrong_version = report(&auth, 5, 2);
    wrong_version["job_task_identities"]["orders"]["version"] = json!(9);
    send(&app, wrong_version).await;
    assert_eq!(overview(&app).await["reason"], "generation_mismatch");
    let mut partial = report(&auth, 6, 2);
    partial["job_tasks"]["orders"] = json!(["source-0", "source-0", "not-planned"]);
    send(&app, partial).await;
    let view = overview(&app).await;
    assert_eq!(view["status"], "degraded");
    assert_eq!(view["observed_tasks"], 1);
    assert_eq!(
        view["pending_tasks"],
        json!([{"task_id":"sink-0","node_id":"worker"}])
    );
    send(&app, report(&auth, 7, 2)).await;
    send(&app, report(&auth, 6, 1)).await;
    assert_eq!(overview(&app).await["status"], "running");
    let mut no_sequence = report(&auth, 8, 2);
    no_sequence.as_object_mut().unwrap().remove("boot_id");
    send(&app, no_sequence).await;
    assert_eq!(overview(&app).await["reason"], "unversioned_report");
}

#[tokio::test]
async fn success_on_both_nodes_does_not_hide_a_lost_kernel() {
    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let mut record = job();
    record.node_ids = vec!["worker-a".into(), "worker-b".into()];
    let mut spec: Value = serde_json::from_str(&record.spec_json).unwrap();
    spec["operators"].as_array_mut().unwrap().extend([
        json!({"id":"source-b", "kind":"source"}),
        json!({"id":"sink-b", "kind":"sink"}),
    ]);
    spec["edges"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"forward-b","from":"source-b","to":"sink-b"}));
    spec["sources"].as_array_mut().unwrap().push(
        json!({"operator_id":"source-b","input_type":"memory","time":{"mode":"processing_time"}}),
    );
    spec["sinks"]
        .as_array_mut()
        .unwrap()
        .push(json!({"operator_id":"sink-b","output_type":"drop"}));
    record.spec_json = spec.to_string();
    let a = register(&hub, "worker-a", "boot-a").await;
    let b = register(&hub, "worker-b", "boot-a").await;
    hub.upsert_job(record).await.unwrap();
    for worker in [&a, &b] {
        let cmd = command(&hub, worker).await;
        settle(&hub, worker, &cmd, State::Succeeded).await;
    }
    send(&app, report(&a, 1, 1)).await;
    let mut peer = report(&b, 1, 1);
    peer["job_tasks"]["orders"] = json!(["source-b-0", "sink-b-0"]);
    send(&app, peer).await;
    assert_eq!(overview(&app).await["status"], "running");
    // Real restart regression: a late stop can leave no kernel on one
    // Agent even after both starts completed successfully.
    let mut empty = report(&a, 2, 1);
    empty["job_tasks"] = json!({});
    empty["job_task_identities"] = json!({});
    send(&app, empty).await;
    let view = overview(&app).await;
    assert_eq!(view["status"], "degraded");
    assert_eq!(view["reason"], "incomplete_coverage");
    assert_eq!(view["observed_tasks"], 2);
    assert_eq!(view["expected_tasks"], 4);
    assert!(view["pending_tasks"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["node_id"] == "worker-a"));
}

#[tokio::test]
async fn heartbeat_never_refreshes_task_evidence_and_registration_resets_it() {
    let hub = Hub::new(config());
    let auth = register(&hub, "worker", "boot-a").await;
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let mut automatic = job();
    automatic.node_ids.clear();
    hub.upsert_job(automatic).await.unwrap();
    let cmd = command(&hub, &auth).await;
    settle(&hub, &auth, &cmd, State::Succeeded).await;
    assert_eq!(overview(&app).await["reason"], "awaiting_task_reports");
    send(&app, report(&auth, 1, 1)).await;
    assert_eq!(overview(&app).await["status"], "running");
    let old = now_ms() - config().lease_ttl_ms;
    hub.operations
        .write()
        .await
        .get_mut(&cmd.operation_id)
        .unwrap()
        .finished_at_ms = Some(old - 1);
    hub.nodes
        .write()
        .await
        .get_mut("worker")
        .unwrap()
        .last_report_at_ms = old;
    hub.heartbeat(HeartbeatRequest {
        auth: auth.clone(),
        state: "online".into(),
        protocol_version: None,
        software_version: None,
        capabilities: vec![],
        rollout_id: None,
    })
    .await
    .unwrap();
    let view = overview(&app).await;
    assert_eq!(view["reason"], "report_expired");
    assert_eq!(view["observed_tasks"], 0);
    send(&app, report(&auth, 2, 1)).await;
    assert_eq!(overview(&app).await["status"], "running");
    let _ = register(&hub, "worker", "boot-a").await;
    assert_ne!(overview(&app).await["status"], "running");
}

fn cut(id: &str, created: u64) -> JobCheckpointRecord {
    JobCheckpointRecord {
        job_id: "orders".into(),
        job_version: 1,
        checkpoint_id: id.into(),
        kind: "checkpoint".into(),
        status: "completed".into(),
        manifest_uri: Some("s3://private-manifest".into()),
        format_version: 1,
        created_at_ms: created,
        updated_at_ms: created + 1,
    }
}

#[tokio::test]
async fn history_uses_only_committed_records_and_explicit_generation_evidence() {
    let hub = Hub::new(config());
    let auth = register(&hub, "worker", "boot-a").await;
    hub.upsert_job(job()).await.unwrap();
    let cmd = command(&hub, &auth).await;
    let original = hub.operation(&cmd.operation_id).await.unwrap();
    let mut capture = original.clone();
    capture.id = "capture".into();
    capture.operation = AgentOperation::JobCheckpoint;
    capture.state = State::Succeeded;
    capture.created_at_ms = 100;
    capture.finished_at_ms = Some(101);
    capture.checkpoint_id = Some("committed".into());
    let mut reused = capture.clone();
    reused.id = "old-capture".into();
    reused.created_at_ms = 1;
    reused.finished_at_ms = Some(2);
    reused.checkpoint_id = Some("unattributed".into());
    let mut foreign = original.clone();
    foreign.id = "private-foreign".into();
    foreign.resource_id = "other".into();
    let mut stream = original.clone();
    stream.id = "private-stream".into();
    stream.operation = AgentOperation::Start;
    {
        let mut ops = hub.operations.write().await;
        for op in [capture, reused, foreign, stream] {
            ops.insert(op.id.clone(), op);
        }
    }
    hub.job_checkpoints.write().await.insert(
        "orders".into(),
        vec![
            cut("committed", 100),
            cut("unattributed", 50),
            JobCheckpointRecord {
                status: "failed".into(),
                ..cut("private-failed", 120)
            },
            JobCheckpointRecord {
                status: "pending".into(),
                ..cut("private-pending", 130)
            },
            JobCheckpointRecord {
                job_version: 2,
                ..cut("private-version", 140)
            },
            JobCheckpointRecord {
                format_version: 2,
                ..cut("private-format", 150)
            },
        ],
    );
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let view = overview(&app).await;
    assert_eq!(
        view["latest_checkpoint"],
        json!({"checkpoint_id":"committed","kind":"checkpoint","completed_at_ms":101})
    );
    assert_eq!(view["timeline"].as_array().unwrap().len(), 3);
    assert_eq!(view["timeline"][1]["kind"], "checkpoint_completed");
    assert_eq!(view["timeline"][1]["state"], "completed");
    assert_eq!(view["timeline"][1]["generation"], 1);
    assert!(view["timeline"][2]["generation"].is_null());
    let mut tied = (1..=41)
        .map(|n| HubOperation {
            id: format!("hop-{n}"),
            ..original.clone()
        })
        .collect::<Vec<_>>();
    let (events, truncated) = history(&tied, &[]);
    assert!(truncated);
    assert_eq!(events.len(), TIMELINE_LIMIT);
    assert_eq!(events[0].id, "hop-41");
    assert_eq!(events[32].id, "hop-9");
    tied.reverse();
    assert_eq!(latest_starts(&tied, 1)["worker"].id, "hop-41");
}

#[tokio::test]
async fn durable_restart_keeps_the_timeline_not_the_old_runtime_observation() {
    let storage = StorageActor::start(ControlPlaneStore::in_memory().unwrap(), 8);
    let hub = Hub::with_storage(config(), storage.clone());
    let auth = register(&hub, "worker", "boot-a").await;
    hub.upsert_job(job()).await.unwrap();
    let cmd = command(&hub, &auth).await;
    settle(&hub, &auth, &cmd, State::Succeeded).await;
    let app = hub_router(hub.clone(), &ServerConfig::default());
    send(&app, report(&auth, 1, 1)).await;
    let active = overview(&app).await;
    assert_eq!(active["status"], "running");
    assert_eq!(active["timeline"].as_array().unwrap().len(), 1);
    let restored = Hub::with_storage(config(), storage);
    restored.restore_persisted_operations().await.unwrap();
    let view = overview(&hub_router(restored, &ServerConfig::default())).await;
    assert_eq!(view["status"], "unknown");
    assert_eq!(view["observed_tasks"], 0);
    assert_eq!(view["timeline"][0]["id"], cmd.operation_id);
}

#[tokio::test]
async fn job_read_scope_and_unique_assignment_are_both_required() {
    let limited = Hub::new(HubConfig {
        operator_token: Some("viewer|viewer|viewer-secret|job=other".into()),
        ..config()
    });
    limited.upsert_job(job()).await.unwrap();
    let denied = hub_router(limited, &ServerConfig::default())
        .oneshot(
            Request::get("/api/v1/jobs/orders/overview")
                .header("authorization", "Bearer viewer-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let auth = register(&hub, "worker", "boot-a").await;
    let other = register(&hub, "unexpected", "boot-a").await;
    hub.upsert_job(job()).await.unwrap();
    let cmd = command(&hub, &auth).await;
    settle(&hub, &auth, &cmd, State::Succeeded).await;
    send(&app, report(&auth, 1, 1)).await;
    assert_eq!(overview(&app).await["status"], "running");
    let mut conflicting = report(&other, 1, 1);
    conflicting["job_tasks"]["orders"] = json!(["sink-0"]);
    send(&app, conflicting).await;
    let blocked = overview(&app).await;
    assert_eq!(blocked["status"], "degraded");
    assert_eq!(blocked["reason"], "conflicting_ownership");
    assert_eq!(blocked["observed_tasks"], 1);
    assert_eq!(blocked["pending_tasks"][0]["node_id"], "worker");
    send(&app, report(&other, 2, 0)).await;
    assert_eq!(overview(&app).await["status"], "running");
}

#[tokio::test]
async fn start_and_stop_intent_are_not_terminal_evidence() {
    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let auth = register(&hub, "worker", "boot-a").await;
    hub.upsert_job(job()).await.unwrap();
    let cmd = command(&hub, &auth).await;
    settle(&hub, &auth, &cmd, State::Succeeded).await;
    // The old read API reports a running Job even with no kernel report.
    let legacy = hub.job("orders").await.unwrap().unwrap();
    assert_eq!(legacy.observed_state, "running");
    assert_eq!(overview(&app).await["status"], "starting");
    send(&app, report(&auth, 1, 1)).await;
    hub.update_job_desired_state("orders", "stopped", 1)
        .await
        .unwrap();
    let stopping = overview(&app).await;
    assert_eq!(stopping["status"], "stopping");
    assert_eq!(stopping["observed_tasks"], 0);
    let stop = hub
        .commands(auth.clone())
        .await
        .unwrap()
        .into_iter()
        .find(|c| c.operation == AgentOperation::JobStop)
        .unwrap();
    settle(&hub, &auth, &stop, State::Running).await;
    assert_eq!(overview(&app).await["status"], "stopping");
    settle(&hub, &auth, &stop, State::Succeeded).await;
    let stopped = overview(&app).await;
    assert_eq!(stopped["status"], "stopped");
    assert_eq!(stopped["generation"], 2);
    assert!(stopped["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["kind"] == "job_stop" && e["state"] == "succeeded"));
}

#[tokio::test]
async fn recovery_requires_a_new_execution_and_a_single_recorded_cut() {
    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    let auth = register(&hub, "worker", "boot-a").await;
    hub.upsert_job(job()).await.unwrap();
    let first = command(&hub, &auth).await;
    settle(&hub, &auth, &first, State::Succeeded).await;
    send(&app, report(&auth, 1, 1)).await;

    let next = register(&hub, "worker", "replacement").await;
    let view = overview(&app).await;
    assert_ne!(view["status"], "running");
    assert!(view["timeline"].as_array().unwrap().iter().any(|e| {
        e["id"] == first.operation_id
            && e["kind"] == "recovery_required"
            && e["generation"] == 1
            && e["state"] == "node_unavailable"
    }));

    // A replacement can receive a same-generation retry before the next
    // operator-requested execution. Settle that real command first.
    let retry = command(&hub, &next).await;
    assert_eq!(retry.generation, 1);
    settle(&hub, &next, &retry, State::Succeeded).await;
    hub.update_job_desired_state("orders", "running", 1)
        .await
        .unwrap();
    let start = command(&hub, &next).await;
    assert_eq!(start.generation, 2);
    // Model a retained, completed cut captured in generation 1. The live
    // update must not attribute the previous cut to the current generation.
    let cut = cut("committed", 50);
    hub.job_checkpoints
        .write()
        .await
        .insert("orders".into(), vec![cut]);
    {
        let mut ops = hub.operations.write().await;
        let mut evidence = ops.get(&first.operation_id).unwrap().clone();
        evidence.id = "capture-generation-1".into();
        evidence.operation = AgentOperation::JobCheckpointCommit;
        evidence.state = State::Succeeded;
        evidence.created_at_ms = 50;
        evidence.finished_at_ms = Some(51);
        evidence.checkpoint_id = Some("committed".into());
        ops.insert(evidence.id.clone(), evidence);
        ops.get_mut(&start.operation_id).unwrap().checkpoint_id = Some("committed".into());
    }
    assert_eq!(overview(&app).await["reason"], "restoring_checkpoint");
    settle(&hub, &next, &start, State::Succeeded).await;
    assert_eq!(overview(&app).await["status"], "recovering");
    let mut current = report(&next, 1, 2);
    current["boot_id"] = json!("replacement");
    send(&app, current).await;
    let confirmed = overview(&app).await;
    assert_eq!(confirmed["status"], "running");
    assert_eq!(confirmed["reason"], "recovery_confirmed");
    assert!(confirmed["timeline"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| { e["kind"] == "checkpoint_completed" && e["generation"] == 1 }));
    hub.job_checkpoints.write().await.clear();
    assert_eq!(overview(&app).await["reason"], "tasks_confirmed");
}

#[tokio::test]
async fn bounded_history_filters_before_limiting_and_keeps_explicit_pin() {
    // contract() exercises the same production actor/query on SQLite and,
    // when ARKFLOW_TEST_POSTGRES_URL is set, a fresh PostgreSQL database.
    let store = ControlPlaneStore::contract("job_overview_cuts").await;
    let storage = StorageActor::start(store, 8);
    let hub = Hub::with_storage(config(), storage.clone());
    let mut intent = job();
    hub.upsert_job(intent.clone()).await.unwrap();
    let plan = hub.cached_plan(&intent.spec_json).unwrap();
    storage
        .upsert_job_checkpoint(cut("valid", 1))
        .await
        .unwrap();
    for n in 0..48 {
        for record in [
            JobCheckpointRecord {
                kind: "savepoint".into(),
                ..cut(&format!("manual-{n:02}"), n + 100)
            },
            JobCheckpointRecord {
                job_version: 2,
                ..cut(&format!("private-version-{n}"), n + 200)
            },
            JobCheckpointRecord {
                format_version: 2,
                ..cut(&format!("private-format-{n}"), n + 300)
            },
            JobCheckpointRecord {
                status: "pending".into(),
                ..cut(&format!("private-pending-{n}"), n + 400)
            },
        ] {
            storage.upsert_job_checkpoint(record).await.unwrap();
        }
    }
    let window = storage
        .job_overview_cuts("orders", 1, 1, Some("manual-00".into()), "checkpoint")
        .await
        .unwrap();
    // 41 recent manual savepoints, one older pin and a single compatible checkpoint.
    assert_eq!(window.len(), TIMELINE_LIMIT + 3);
    assert!(window
        .iter()
        .all(|r| r.manifest_uri.is_none() && !r.checkpoint_id.starts_with("private-")));
    assert!(window.iter().any(|r| r.checkpoint_id == "manual-00"));
    assert!(window.iter().any(|r| r.checkpoint_id == "valid"));
    assert!(
        hub.overview_cut_window(&intent, &plan)
            .await
            .unwrap()
            .available
    );
    for id in [
        "missing",
        "manual-00",
        "private-version-0",
        "private-format-0",
        "private-pending-0",
    ] {
        intent.checkpoint_id = Some(id.into());
        assert!(
            !hub.overview_cut_window(&intent, &plan)
                .await
                .unwrap()
                .available,
            "{id}"
        );
    }
    let view = overview(&hub_router(hub, &ServerConfig::default())).await;
    assert_eq!(view["latest_checkpoint"]["checkpoint_id"], "manual-47");
    assert_eq!(view["timeline"][39]["checkpoint_id"], "manual-08");
    assert_eq!(view["timeline"].as_array().unwrap().len(), TIMELINE_LIMIT);
    assert_eq!(view["timeline_truncated"], true);
}

#[tokio::test]
async fn storage_less_window_invalidates_when_a_record_changes_in_place() {
    let hub = Hub::new(config());
    let app = hub_router(hub.clone(), &ServerConfig::default());
    hub.upsert_job(job()).await.unwrap();
    for (phase, completed) in [("pending", false), ("completed", true), ("failed", false)] {
        hub.complete_job_checkpoint("orders", "cut", phase, Some("private-uri".into()))
            .await
            .unwrap();
        for _ in 0..2 {
            let view = overview(&app).await;
            assert_eq!(view["latest_checkpoint"].is_object(), completed, "{phase}");
        }
    }
}
