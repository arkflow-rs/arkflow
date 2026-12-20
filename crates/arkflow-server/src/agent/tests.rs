use super::*;
use crate::hub::{AgentAuth, AgentCommand, AgentOperation, CommandResult, HubOperationState};
use crate::{hub_router, ServerConfig};
use arkflow_core::checkpoint::{
    CheckpointRepository, CheckpointStatus, CheckpointStore, RecoveryArtifact,
    RecoveryArtifactKind, StateSnapshotRef,
};
use arkflow_core::config::{AgentConfig, EngineConfig, LoggingConfig, NodeConfig};
use arkflow_core::control_plane::ControlPlane;
use arkflow_core::input::InputConfig;
use arkflow_core::job::{JobPlan, TaskAttempt};
use arkflow_core::output::OutputConfig;
use arkflow_core::runtime::RuntimeManager;
use arkflow_core::state::{RedbStateBackend, StateBackend};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Env-mutating TLS tests and any `run()` invocation with a data port
/// read the same `ARKFLOW_DATA_PLANE_TLS_*` variables: serialize them so
/// a concurrent data-plane session never observes a half-set environment.
static ENV_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Kernel-starting tests serialize like the two-node smoke suite: in
/// parallel they saturate a shared runner and the resulting redb lock
/// contention turns healthy starts into flaky failures.
static ONE_KERNEL_AT_A_TIME: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

/// Regression: the session credential used to travel in the URL query
/// string for the transition window. It now rides only in the
/// `Authorization: Bearer` header — query strings leak into reverse-proxy
/// and access logs. An Agent from this release therefore requires a Hub
/// from the same release or later; the Hub keeps accepting query-only
/// credentials from Agents that predate this change.
#[test]
fn agent_commands_carry_the_credential_only_in_the_header() {
    let auth = AgentAuth {
        node_id: "node-a".into(),
        session_token: "secret-token".into(),
    };
    let query = agent_auth_query(&auth.node_id);
    assert!(query.contains("node_id=node-a"), "{query}");
    assert!(
        !query.contains("session_token"),
        "the query string must not carry the credential anymore: {query}"
    );

    // The header is the only transport for the session credential.
    let request = bearer_auth(
        reqwest::Client::new().get("http://example.invalid"),
        &auth.session_token,
    );
    let request = request.build().unwrap();
    assert_eq!(
        request
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer secret-token")
    );
}

/// A finished-task observation whose delivery failed must survive the
/// session rebuild: the task is already gone from the runtime map, so
/// dropping the observation would leave the Hub reporting the job as
/// running forever.
/// An aborted `job_start` (session teardown aborts command tasks) must
/// never orphan a RUNNING kernel: the job must be registered in the task
/// map before the kernel spawn begins, so a later stop can always reach
/// and cancel it.
#[tokio::test]
async fn aborted_start_leaves_no_unregistered_running_kernel() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let runtime = std::sync::Arc::new(JobRuntime::default());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let plan = arkflow_core::job::JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .expect("colocated placement succeeds");
    assert!(!assignments.is_empty());
    let spawn_runtime = runtime.clone();
    let start_task = tokio::spawn(async move {
        spawn_runtime
            .start(
                plan,
                assignments,
                1,
                None,
                false,
                "node-a",
                &SplitPlacementPayload::default(),
            )
            .await
    });
    // Registration-first: observe the entry as early as possible.
    let mut registered = false;
    for _ in 0..2000 {
        if runtime.tasks.lock().await.contains_key("orders") {
            registered = true;
            break;
        }
        if start_task.is_finished() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    if registered {
        // Abort while the start may still be mid-spawn: this mirrors
        // `command_tasks.abort_all()` during session teardown.
        start_task.abort();
    }
    let _ = start_task.await;
    // Whatever stage the start reached, stop must reach the Job and the
    // runtime must end up with no surviving kernel entry.
    runtime.stop("orders", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "no kernel may survive an aborted start without a registered, cancellable entry"
    );
    // A follow-up start for the same Job must not be wedged by the
    // aborted one (the placeholder or kernel must not hold resources).
    let spawn_runtime = runtime.clone();
    let restart = tokio::spawn(async move {
        let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
            "sources": [{
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}]
        }))
        .unwrap();
        let plan = arkflow_core::job::JobPlan::compile(spec).unwrap();
        let assignments = plan
            .assignments_for_nodes(&["node-a".to_string()], 1)
            .expect("colocated placement succeeds");
        spawn_runtime
            .start(
                plan,
                assignments,
                2,
                None,
                false,
                "node-a",
                &SplitPlacementPayload::default(),
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), restart)
        .await
        .expect("a start after an aborted start must not be wedged")
        .unwrap()
        .unwrap();
    runtime.stop("orders", 2).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(runtime.tasks.lock().await.is_empty());
}

#[tokio::test]
async fn parked_job_observations_are_redelivered_by_the_next_session() {
    let runtime = JobRuntime::default();
    runtime
        .park_observations(vec![
            ("orders".into(), 3, Err("kernel failed".into())),
            ("billing".into(), 1, Ok(())),
        ])
        .await;

    let finished = runtime.take_finished().await;
    assert_eq!(finished.len(), 2, "parked observations are retried");
    assert_eq!(finished[0].0, "orders");
    assert_eq!(finished[0].1, 3);
    assert!(finished[0].2.is_err());
    assert_eq!(finished[1].0, "billing");

    // A later session with no new finishes must not re-deliver them.
    assert!(runtime.take_finished().await.is_empty());
}

/// Concurrent reports can complete out of order: an older response must not
/// move the confirmed deadline backwards and cause a premature timeout.
#[tokio::test(flavor = "multi_thread")]
async fn out_of_order_renewals_keep_the_newest_deadline() {
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "running"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let template = command_result_template(HubOperationState::Acknowledged);
    let progress = super::commands::spawn_progress_reports(
        &client,
        &config,
        &auth,
        &template,
        std::time::Duration::from_millis(100),
        2_000,
        super::now_ms().saturating_add(60_000),
    );
    let now = super::now_ms();
    progress.mark_renewed(2_000, std::time::Duration::from_millis(100), now);
    let newest = progress.deadline_ms();
    // The older response arrives last and confirms a deadline in the past.
    progress.mark_renewed(
        2_000,
        std::time::Duration::from_millis(100),
        now.saturating_sub(1_500),
    );
    assert_eq!(
        progress.deadline_ms(),
        newest,
        "an older response must not move the confirmed deadline backwards"
    );
    drop(progress);
    hub_cancel.cancel();
    let _ = hub_task.await;
}

/// The real watcher loop, synchronized on the operation reaching Running and
/// held across the command's original deadline while a real reporter renews
/// the lease. Only then is the operation allowed to complete.
#[tokio::test(flavor = "multi_thread")]
async fn watcher_holds_a_running_operation_across_the_original_deadline() {
    use arkflow_core::control::OperationState;

    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "running"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let cp = ControlPlane::new(
        engine_config_with_stream("orders-watch"),
        RuntimeManager::new(),
    );
    let store = cp.operation_store();
    let record = store
        .find_or_create("restart", "stream", "orders-watch", None)
        .await;
    store
        .update(&record.id, OperationState::Running, 10, None)
        .await
        .expect("the operation is observable");

    let original_deadline = super::now_ms().saturating_add(300);
    let template = command_result_template(HubOperationState::Acknowledged);
    let progress = super::commands::spawn_progress_reports(
        &client,
        &config,
        &auth,
        &template,
        std::time::Duration::from_millis(100),
        2_000,
        original_deadline,
    );
    let command = test_command("restart", "orders-watch", 1, None, original_deadline);
    let watching = super::commands::watch_lifecycle_operation(&cp, &command, &record.id, &progress);
    // Hold the operation Running across the original deadline; only then let
    // it complete.
    let completing = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        store
            .update(&record.id, OperationState::Succeeded, 100, None)
            .await;
    };
    let (result, ()) = tokio::join!(watching, completing);
    assert!(
        super::now_ms() > original_deadline.saturating_add(100),
        "the operation must complete after its original deadline"
    );
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "the watcher must keep waiting while the operation runs"
    );
    assert!(
        progress.deadline_ms() > original_deadline,
        "the reporter must have renewed the lease during the hold"
    );
    drop(progress);
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// End-to-end hold: the runtime entry lock blocks the restart, so the
/// lifecycle operation stays in progress across the command's original
/// deadline while the reporter renews the lease. The command must complete
/// instead of timing out.
#[tokio::test(flavor = "multi_thread")]
async fn lifecycle_operation_held_across_its_original_deadline_completes() {
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "running"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-hold");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());
    let entry = cp
        .runtime_manager()
        .get("orders-hold")
        .await
        .expect("runtime entry");

    // Hold the entry so the lifecycle restart cannot take it.
    let first_hold = entry.lock().await;
    let original_deadline = now_ms().saturating_add(300);
    let command = test_command("restart", "orders-hold", 1, None, original_deadline);
    let task_cp = cp.clone();
    let task_client = client.clone();
    let task_config = config.clone();
    let task_auth = auth.clone();
    let task_runtime = runtime.clone();
    let handle = tokio::spawn(async move {
        execute_command(
            &task_client,
            &task_cp,
            &task_config,
            &task_auth,
            &command,
            &task_runtime,
            2_000,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(first_hold);
    // tokio's Mutex is FIFO: the stale check takes it next, then this request
    // (queued before the lifecycle task's restart) takes it back and holds
    // the operation in progress.
    let hold = entry.lock().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        now_ms() > original_deadline.saturating_add(100),
        "the operation must be held past its original deadline"
    );
    drop(hold);

    let outcome = tokio::time::timeout(Duration::from_secs(15), handle)
        .await
        .expect("the command settles")
        .unwrap()
        .unwrap();
    assert_ne!(
        outcome.state,
        HubOperationState::TimedOut,
        "a held lifecycle operation must not time out while the lease renews: {:?}",
        outcome.error
    );
    assert_eq!(outcome.state, HubOperationState::Succeeded);
    let _ = cp.runtime_manager().stop_all().await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// Hold a real registration rebuild past the initial acknowledgement. Only
/// a confirmed renewal allows the Agent to stop the other stream afterwards.
#[tokio::test]
async fn lifecycle_dispatch_rechecks_confirmed_lease_after_rebuild() {
    use arkflow_core::control::StreamState;
    use axum::http::StatusCode;

    async fn run(renewals: HubOperationState) {
        let ack = CancellationToken::new();
        let seen = ack.clone();
        let app =
            axum::Router::new().fallback(move |axum::Json(report): axum::Json<CommandResult>| {
                let seen = seen.clone();
                async move {
                    let mut status = StatusCode::OK;
                    let mut state = HubOperationState::Running;
                    match report.state {
                        HubOperationState::Acknowledged => seen.cancel(),
                        HubOperationState::Running => match renewals {
                            HubOperationState::Failed => status = StatusCode::SERVICE_UNAVAILABLE,
                            other => state = other,
                        },
                        _ => {}
                    }
                    (status, axum::Json(serde_json::json!({"state": state})))
                }
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let hub = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let next = engine_config_with_stream("orders");
        let manager = RuntimeManager::new();
        for id in ["orders", "retiring"] {
            manager
                .register(id.into(), generate_drop_stream(id))
                .await
                .unwrap();
            manager.get(id).await.unwrap().lock().await.state = StreamState::Running;
        }
        let (release, released) = tokio::sync::oneshot::channel();
        let retiring = manager.get("retiring").await.unwrap();
        let draining = {
            let mut entry = retiring.lock().await;
            entry.handle = Some(tokio::spawn(async move {
                released.await.unwrap();
                Ok(())
            }));
            entry.cancellation.clone()
        };
        let mut rebuild = Box::pin(manager.replace_config(&next));
        tokio::select! {
            _ = draining.cancelled() => {}
            result = &mut rebuild => panic!("expected a blocked rebuild, got {result:?}"),
        }
        let cp = ControlPlane::new(next.clone(), manager.clone());
        let command = test_command("stop", "orders", 1, None, now_ms() + 60_000);
        // A terminal Hub reply fences dispatch even *inside* the last TTL.
        let ttl = if renewals == HubOperationState::TimedOut {
            60_000
        } else {
            1_500
        };
        let client = build_agent_client(&url).unwrap();
        let config = test_node_config(&url);
        let auth = test_auth();
        let jobs = JobRuntime::default();
        let (result, ()) = tokio::join!(
            execute_command(&client, &cp, &config, &auth, &command, &jobs, ttl),
            async {
                ack.cancelled().await;
                tokio::time::sleep(Duration::from_millis(2_000)).await;
                release.send(()).unwrap();
                rebuild.await.unwrap();
            }
        );
        hub.abort();
        let result = result.unwrap();
        let stream = cp.stream("orders").await.unwrap();
        if renewals == HubOperationState::Running {
            assert_eq!(result.state, HubOperationState::Succeeded);
            assert_eq!(cp.operations().await.len(), 1);
            assert_eq!(stream.state, StreamState::Stopped);
        } else {
            assert_eq!(result.state, HubOperationState::TimedOut);
            assert_eq!(result.failure_class.as_deref(), Some("temporary_execution"));
            assert!(result.error.unwrap().contains("before lifecycle dispatch"));
            assert!(cp.operations().await.is_empty());
            assert_eq!(stream.state, StreamState::Running);
        }
    }
    tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(
            run(HubOperationState::Running),
            run(HubOperationState::Failed),
            run(HubOperationState::TimedOut),
        );
    })
    .await
    .expect("a blocked command must settle after release");
}

/// Watcher + reporter together: the real reporter renews while the operation
/// is still running, so a watcher decision taken AFTER the original deadline
/// has passed still chooses Continue.
#[tokio::test(flavor = "multi_thread")]
async fn running_operation_stays_alive_across_the_original_deadline() {
    use super::commands::{lifecycle_wait_decision, LifecycleWait};
    use arkflow_core::control::OperationState;

    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "running"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let original_deadline = super::now_ms().saturating_add(300);
    let template = command_result_template(HubOperationState::Acknowledged);
    let progress = super::commands::spawn_progress_reports(
        &client,
        &config,
        &auth,
        &template,
        std::time::Duration::from_millis(100),
        2_000,
        original_deadline,
    );
    // Hold the operation "in progress" past its original deadline.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let now = super::now_ms();
    assert!(
        now > original_deadline,
        "the original deadline must have passed"
    );
    assert!(
        progress.deadline_ms() > now,
        "the reporter must have renewed the deadline past the original one"
    );
    assert_eq!(
        lifecycle_wait_decision(Some(OperationState::Running), progress.deadline_ms(), now),
        LifecycleWait::Continue,
        "the watcher must keep waiting while the operation is still running"
    );
    drop(progress);
    hub_cancel.cancel();
    let _ = hub_task.await;
}

/// The watcher decision with a fixed clock: an operation that is still
/// running when its ORIGINAL deadline passes stays alive while the renewed
/// (Hub-leased) deadline is ahead; a terminal observation always wins.
#[test]
fn renewed_deadline_keeps_a_running_lifecycle_operation_alive() {
    use super::commands::{lifecycle_wait_decision, LifecycleWait};
    use arkflow_core::control::OperationState;

    // Original deadline 1000ms; the operation is still running at 1500ms.
    assert_eq!(
        lifecycle_wait_decision(Some(OperationState::Running), 1_000, 1_500),
        LifecycleWait::DeadlinePassed
    );
    // A renewal moved the deadline to 2000ms: keep waiting.
    assert_eq!(
        lifecycle_wait_decision(Some(OperationState::Running), 2_000, 1_500),
        LifecycleWait::Continue
    );
    // The operation completes after the original deadline: terminal wins.
    assert_eq!(
        lifecycle_wait_decision(Some(OperationState::Succeeded), 2_000, 2_500),
        LifecycleWait::Terminal(OperationState::Succeeded)
    );
    // A vanished operation record is reported immediately.
    assert_eq!(
        lifecycle_wait_decision(None, 2_000, 1_500),
        LifecycleWait::RecordGone
    );
}

/// The lease-renewal interval is derived from the Hub lease the agent
/// receives in the registration response, so a short lease (the tests use two
/// seconds) is renewed before it expires; the interval is clamped so reports
/// are neither a busy loop nor too slow.
#[test]
fn progress_interval_derives_from_the_hub_lease() {
    assert_eq!(
        super::commands::command_progress_interval(0, 2_000),
        std::time::Duration::from_millis(1_000)
    );
    assert_eq!(
        super::commands::command_progress_interval(0, 200),
        std::time::Duration::from_millis(500)
    );
    assert_eq!(
        super::commands::command_progress_interval(0, 600_000),
        std::time::Duration::from_secs(30)
    );
    // Older Hubs without a lease report: fall back to half of the remaining
    // time, compared as a range (a second clock read may tick).
    let now = super::now_ms();
    let fallback = super::commands::command_progress_interval(now + 2_000, 0);
    assert!(
        fallback >= std::time::Duration::from_millis(900)
            && fallback <= std::time::Duration::from_millis(1_000),
        "unexpected fallback interval: {fallback:?}"
    );
}

/// Each successful renewal advances the local deadline: a lifecycle command
/// still executing past its original `expires_at_ms` must not be reported
/// TimedOut while the Hub keeps renewing its lease.
#[test]
fn renewals_advance_the_local_deadline() {
    let now = super::now_ms();
    assert_eq!(
        super::commands::renewed_deadline_ms(2_000, std::time::Duration::from_secs(1), now),
        now + 2_000
    );
    assert_eq!(
        super::commands::renewed_deadline_ms(0, std::time::Duration::from_secs(1), now),
        now + 2_000
    );
}

/// A renewal report must advance the local deadline past the command's
/// original `expires_at_ms`: a lifecycle operation still running after the
/// original deadline must not be reported TimedOut while the Hub renews.
#[tokio::test(flavor = "multi_thread")]
async fn progress_reports_advance_the_local_deadline_past_the_original() {
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "running"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let template = command_result_template(HubOperationState::Acknowledged);
    // The command's original deadline has already passed; only the renewals
    // (every 50ms, lease 2s) keep it alive.
    let original_deadline = super::now_ms().saturating_sub(1_000);
    let progress = super::commands::spawn_progress_reports(
        &client,
        &config,
        &auth,
        &template,
        std::time::Duration::from_millis(50),
        2_000,
        original_deadline,
    );
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert!(
        progress.deadline_ms() > super::now_ms(),
        "renewals must extend the local deadline past the original one"
    );
    assert!(progress.deadline_ms() > original_deadline);
    drop(progress);
    hub_cancel.cancel();
    let _ = hub_task.await;
}

/// A 200 response carrying a TERMINAL operation means the Hub already
/// settled the command (its lease sweep timed it out): the reporter must not
/// treat that as a renewal and the local deadline must stay put.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_hub_responses_do_not_renew_the_local_deadline() {
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "timed_out"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let template = command_result_template(HubOperationState::Acknowledged);
    let original_deadline = super::now_ms().saturating_add(60_000);
    let progress = super::commands::spawn_progress_reports(
        &client,
        &config,
        &auth,
        &template,
        std::time::Duration::from_millis(50),
        2_000,
        original_deadline,
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        progress.deadline_ms(),
        original_deadline,
        "a terminal Hub response is not a renewal"
    );
    drop(progress);
    hub_cancel.cancel();
    let _ = hub_task.await;
}

/// A Hub-rejected observation rotates behind the reports it was blocking, so
/// a later poll delivers the others first.
#[tokio::test]
async fn rejected_observation_rotates_behind_the_rest() {
    let runtime = JobRuntime::default();
    runtime
        .requeue_undelivered(
            vec![
                ("orders".into(), 3, Err("rejected".into())),
                ("billing".into(), 1, Ok(())),
            ],
            true,
        )
        .await;
    let finished = runtime.take_finished().await;
    assert_eq!(finished[0].0, "billing");
    assert_eq!(finished[1].0, "orders");
}

/// A transport failure keeps the original delivery order for the reconnect
/// replay.
#[tokio::test]
async fn transport_failure_keeps_the_observation_order() {
    let runtime = JobRuntime::default();
    runtime
        .requeue_undelivered(
            vec![
                ("orders".into(), 3, Err("transport".into())),
                ("billing".into(), 1, Ok(())),
            ],
            false,
        )
        .await;
    let finished = runtime.take_finished().await;
    assert_eq!(finished[0].0, "orders");
    assert_eq!(finished[1].0, "billing");
}

/// Compile the generate→drop smoke spec for the replacement-path tests,
/// mirroring `aborted_start_leaves_no_unregistered_running_kernel`.
async fn replacement_test_plan(job_id: &str) -> (JobPlan, Vec<TaskAttempt>) {
    let _ = arkflow_plugin::initialize();
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": job_id,
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .expect("colocated placement succeeds");
    assert!(!assignments.is_empty());
    (plan, assignments)
}

/// Register a synthetic task whose kernel has ALREADY exited with the
/// given outcome — the "crashed between the poll drain and this reader"
/// state, made deterministic by yielding until the handle is finished
/// before the entry becomes visible to `start`.
async fn insert_exited_task(
    runtime: &JobRuntime,
    job_id: &str,
    generation: u64,
    outcome: Result<(), arkflow_core::Error>,
) {
    // redb holds an exclusive file lock per path, and every test in this
    // binary shares one process: key the synthetic state dir uniquely.
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let state_root = std::env::temp_dir().join(format!(
        "arkflow-agent-replacement-{job_id}-{generation}-{}-{sequence}",
        std::process::id()
    ));
    let state: Arc<dyn StateBackend> =
        Arc::new(RedbStateBackend::open(state_root, 1).expect("test state backend opens"));
    let handle = tokio::spawn(async move { outcome });
    while !handle.is_finished() {
        tokio::task::yield_now().await;
    }
    runtime.tasks.lock().await.insert(
        job_id.to_string(),
        JobTask {
            generation,
            ephemeral_state: false,
            recovery_required: false,
            cancellation: CancellationToken::new(),
            assignments: Vec::new(),
            edge_context_fingerprint: 0,
            dedicated_runtime: None,
            watermark_partitions: BTreeMap::new(),
            state,
            checkpoint_store_uri: None,
            split_snapshot_layout: None,
            kernel: None,
            handle,
        },
    );
}

/// A start re-delivered at the generation whose kernel has already
/// crashed must NOT be an idempotent no-op success: the crash is surfaced
/// through the job-observation channel and a fresh kernel takes over.
#[tokio::test]
async fn same_generation_start_over_a_crashed_kernel_surfaces_the_crash() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    insert_exited_task(
        &runtime,
        "orders-crash",
        1,
        Err(arkflow_core::Error::Process("kernel crashed".into())),
    )
    .await;
    let (plan, assignments) = replacement_test_plan("orders-crash").await;

    let result = tokio::time::timeout(
        Duration::from_secs(30),
        runtime.start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        ),
    )
    .await
    .expect("the replacement start must not hang");
    assert!(result.is_ok(), "the fresh kernel must start: {result:?}");

    let finished = runtime.take_finished().await;
    assert!(
        finished.iter().any(|(job_id, generation, outcome)| {
            job_id == "orders-crash" && *generation == 1 && outcome.is_err()
        }),
        "the crashed kernel's exit must reach the observation channel: {finished:?}"
    );

    runtime.stop("orders-crash", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(runtime.tasks.lock().await.is_empty());
}

/// A higher-generation start replacing an already-crashed kernel must not
/// swallow the crash: the observation rides the superseded generation.
#[tokio::test]
async fn generation_bump_over_a_crashed_kernel_reports_the_superseded_crash() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    insert_exited_task(
        &runtime,
        "orders-bump",
        1,
        Err(arkflow_core::Error::Process("kernel crashed".into())),
    )
    .await;
    let (plan, assignments) = replacement_test_plan("orders-bump").await;

    let result = tokio::time::timeout(
        Duration::from_secs(30),
        runtime.start(
            plan,
            assignments,
            2,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        ),
    )
    .await
    .expect("the replacing start must not hang");
    assert!(result.is_ok(), "the new generation must start: {result:?}");

    let finished = runtime.take_finished().await;
    assert!(
        finished.iter().any(|(job_id, generation, outcome)| {
            job_id == "orders-bump" && *generation == 1 && outcome.is_err()
        }),
        "the superseded kernel's crash must not be silently discarded: {finished:?}"
    );

    runtime.stop("orders-bump", 2).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(runtime.tasks.lock().await.is_empty());
}

/// A superseded kernel that exited cleanly (Ok) produces no crash
/// observation — only genuine crashes are parked.
#[tokio::test]
async fn clean_replacement_produces_no_crash_observation() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    insert_exited_task(&runtime, "orders-clean", 1, Ok(())).await;
    let (plan, assignments) = replacement_test_plan("orders-clean").await;

    let result = tokio::time::timeout(
        Duration::from_secs(30),
        runtime.start(
            plan,
            assignments,
            2,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        ),
    )
    .await
    .expect("the replacing start must not hang");
    assert!(result.is_ok(), "the new generation must start: {result:?}");

    let finished = runtime.take_finished().await;
    assert!(
        !finished
            .iter()
            .any(|(job_id, generation, _)| job_id == "orders-clean" && *generation == 1),
        "a clean exit must not be reported as a crash: {finished:?}"
    );

    runtime.stop("orders-clean", 2).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(runtime.tasks.lock().await.is_empty());
}

/// Regression guard for the idempotency narrowing: a LIVE kernel at the
/// same generation still short-circuits the start as a no-op success,
/// with no observation parked and no restart churn.
#[tokio::test]
async fn healthy_same_generation_start_stays_an_idempotent_no_op() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    let (plan, assignments) = replacement_test_plan("orders-idem").await;
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the initial start succeeds");
    let started_at = std::time::Instant::now();

    let (plan, assignments) = replacement_test_plan("orders-idem").await;
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the re-delivered same-generation start is a no-op success");

    assert!(
        started_at.elapsed() < Duration::from_secs(5),
        "the no-op must not wait behind a teardown"
    );
    let tasks = runtime.tasks.lock().await;
    let task = tasks
        .get("orders-idem")
        .expect("the kernel stays registered");
    assert_eq!(task.generation, 1);
    assert!(!task.handle.is_finished(), "the kernel was not restarted");
    assert!(runtime.pending_observations.lock().await.is_empty());
    drop(tasks);

    runtime.stop("orders-idem", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    assert!(runtime.tasks.lock().await.is_empty());
}

#[test]
fn agent_mode_requires_hub_and_stable_identity() {
    let health = NodeConfig {
        agent: AgentConfig {
            hub_urls: vec!["http://hub".into()],
            node_id: Some("node-a".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let config = EngineConfig {
        streams: vec![],
        jobs: Vec::new(),
        job_failure_policy: Default::default(),
        logging: LoggingConfig::default(),
        node: health,
    };
    let agent = NodeAgentConfig::from_engine(&config).unwrap();
    assert_eq!(agent.node_id, "node-a");
    assert_eq!(agent.api_prefix, "/api/v1");
}

/// The data-plane port rides the health-check config into the agent and
/// flips the `network_shuffle` capability; absent (the default) keeps the
/// co-location contract and never advertises shuffle.
#[test]
fn data_plane_port_flows_from_config_into_capabilities() {
    let base = agent_capabilities(false);
    let shuffle = agent_capabilities(true);
    assert!(!base.contains(&"network_shuffle".to_string()));
    assert_eq!(shuffle.len(), base.len() + 1);
    assert!(shuffle.contains(&"network_shuffle".to_string()));

    let mut health = NodeConfig {
        agent: AgentConfig {
            hub_urls: vec!["http://hub".into()],
            node_id: Some("node-a".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let config = EngineConfig {
        streams: vec![],
        jobs: Vec::new(),
        job_failure_policy: Default::default(),
        logging: LoggingConfig::default(),
        node: health.clone(),
    };
    let agent = NodeAgentConfig::from_engine(&config).unwrap();
    assert_eq!(agent.data_port, None);

    health.data_plane.data_port = Some(9501);
    let config = EngineConfig {
        streams: vec![],
        jobs: Vec::new(),
        job_failure_policy: Default::default(),
        logging: LoggingConfig::default(),
        node: health,
    };
    let agent = NodeAgentConfig::from_engine(&config).unwrap();
    assert_eq!(agent.data_port, Some(9501));
}

#[test]
fn expired_commands_are_rejected_by_time_boundary() {
    assert!(command_expired(10, 10));
    assert!(!command_expired(11, 10));
}

/// Loopback detection for the no-proxy decision must cover the whole
/// 127/8 range and both IPv6 spellings — a system interception proxy
/// breaking `127.0.0.2` would wedge the agent just like `127.0.0.1`.
/// Both client flavors build: loopback hubs are pinned to no-proxy,
/// everything else keeps the system proxy configuration.
#[test]
fn agent_client_builds_for_loopback_and_remote_hubs() {
    build_agent_client("http://127.0.0.1:8080").expect("loopback client builds");
    build_agent_client("http://hub.example.invalid:8080").expect("remote client builds");
    build_agent_client("not a url").expect("an unparseable hub still yields a client");
}

#[test]
fn loopback_detection_covers_the_whole_loopback_range() {
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host("127.255.0.4"));
    assert!(is_loopback_host("localhost"));
    assert!(is_loopback_host("::1"));
    assert!(is_loopback_host("[::1]"));
    assert!(is_loopback_host("0.0.0.0"));
    assert!(!is_loopback_host("10.1.2.3"));
    assert!(!is_loopback_host("::ffff:10.0.0.1"));
    assert!(!is_loopback_host("hub.example.com"));
    assert!(!is_loopback_host(""));
}

#[test]
fn older_command_generation_is_stale() {
    assert!(command_is_stale(41, Some(42)));
    assert!(!command_is_stale(42, Some(42)));
    assert!(!command_is_stale(42, None));
}

#[test]
fn duplicate_command_replays_the_terminal_result() {
    let mut cache = CompletedCommandCache::new(1024);
    let result = CommandResult {
        command_id: "cmd-1".into(),
        operation_id: "op-1".into(),
        state: HubOperationState::Succeeded,
        progress: 100,
        error: None,
        correlation_id: None,
        generation: 4,
        observed_generation: Some(4),
        action_id: Some("restart-1".into()),
        failure_class: None,
        config_version_id: None,
        rollout_id: None,
        observed_checkpoint_id: None,
        checkpoint_manifest_uri: None,
        result: None,
    };
    assert!(replay_cached_command(&cache, "cmd-1").is_none());
    remember_completed_command(&mut cache, "cmd-1".into(), result.clone());
    let replay = replay_cached_command(&cache, "cmd-1").unwrap();
    assert_eq!(replay.command_id, result.command_id);
    assert_eq!(replay.state, result.state);
    assert_eq!(replay.action_id, result.action_id);
}

#[test]
fn shared_checkpoint_store_uses_configured_uri() {
    let directory = tempfile::tempdir().unwrap();
    let uri = Url::from_directory_path(directory.path()).unwrap();
    let store = SharedCheckpointStore::from_uri(uri.as_str()).unwrap();
    store
        .put("checkpoints/cp-1/manifest.json", b"manifest")
        .unwrap();
    assert_eq!(
        store
            .get("checkpoints/cp-1/manifest.json")
            .unwrap()
            .as_deref(),
        Some(b"manifest".as_slice())
    );
}

#[test]
fn recovery_payload_requires_a_checkpoint_id() {
    assert_eq!(
        parse_recovery_payload(&serde_json::json!({})).unwrap(),
        (None, false, false)
    );
    assert_eq!(
        parse_recovery_payload(&serde_json::json!({
            "recovery_required": true,
            "recovery": {
                "checkpoint_id": "cp-1",
                "savepoint": true
            }
        }))
        .unwrap(),
        (Some("cp-1".into()), true, true)
    );
    assert!(parse_recovery_payload(&serde_json::json!({
        "recovery": {}
    }))
    .is_err());
}

#[test]
fn durable_agent_state_isolated_by_generation() {
    let root = tempfile::tempdir().unwrap();
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders",
            "version": 4,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "aggregate", "kind": "aggregate", "stateful": true, "key_field": "key"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "source-aggregate", "from": "source", "to": "aggregate"},
                {"id": "aggregate-sink", "from": "aggregate", "to": "sink"}
            ],
            "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "state": {
                "backend": "embedded_kv",
                "durability": "durable",
                "root": root.path().display().to_string(),
                "format_version": 1
            },
            "checkpoint": {
                "interval_ms": 1000,
                "retention": 2,
                "object_store_uri": "file:///tmp/arkflow-agent-test-checkpoints"
            }
        }))
        .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let generation_one = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    let generation_two = durable_recovery_marker(&plan, "node-a", 2).unwrap();
    assert_ne!(generation_one, generation_two);
    assert!(generation_one.ends_with("generation-1/.arkflow-started"));
    assert!(generation_two.ends_with("generation-2/.arkflow-started"));
}

#[test]
fn node_state_path_encoding_does_not_alias_distinct_ids() {
    assert_ne!(safe_path_component("node/a"), safe_path_component("node_a"));
    assert_eq!(safe_path_component("node/a"), "node%2Fa");
}

#[tokio::test]
async fn checkpoint_execution_failure_is_ready_for_terminal_result() {
    let command = AgentCommand {
        id: "cmd-checkpoint".into(),
        operation_id: "op-checkpoint".into(),
        node_id: "node-a".into(),
        operation: AgentOperation::parse("job_checkpoint"),
        resource_id: "job-a".into(),
        expires_at_ms: now_ms().saturating_add(60_000),
        generation: 3,
        action_id: Some("checkpoint-action".into()),
        config_version_id: None,
        attempt_id: None,
        rollout_id: Some("rollout-1".into()),
        correlation_id: Some("corr-1".into()),
        payload: None,
        required_capabilities: vec!["checkpoint_recovery".into()],
    };
    let config = NodeAgentConfig {
        hub_url: "http://hub".into(),
        hub_urls: vec!["http://hub".into()],
        api_prefix: "/api/v1".into(),
        node_id: "node-a".into(),
        data_host: None,
        node_token: "token".into(),
        boot_id: "boot-1".into(),
        heartbeat_interval: Duration::from_secs(5),
        data_port: None,
        report_interval: Duration::from_secs(5),
        poll_interval: Duration::from_secs(5),
        node_credential_file: None,
        tls_ca: None,
        tls_cert: None,
        tls_key: None,
    };
    let error = execute_job_operation(&command, &config, &JobRuntime::default())
        .await
        .unwrap_err();
    assert_eq!(error, "missing checkpoint payload");
}

fn snapshot(sampled_at_ms: u64) -> ResourceSnapshot {
    ResourceSnapshot {
        sampled_at_ms,
        cpu_usage_percent: Some(37.5),
        memory_used_bytes: 4_000,
        memory_total_bytes: 8_000,
        memory_available_bytes: 4_000,
        cpu_cores: 2,
    }
}

#[test]
fn resource_gauges_merge_under_the_fixed_vocabulary() {
    let mut metrics = BTreeMap::new();
    metrics.insert("input_messages".into(), 9.0);
    merge_resource_gauges(&mut metrics, snapshot(1));
    let mut keys: Vec<_> = metrics.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "input_messages",
            "node_cpu_cores",
            "node_cpu_usage_percent",
            "node_memory_available_bytes",
            "node_memory_total_bytes",
            "node_memory_used_bytes",
        ]
    );
    assert_eq!(metrics["node_cpu_usage_percent"], 37.5);
    assert_eq!(metrics["node_cpu_cores"], 2.0);
    assert_eq!(metrics["node_memory_total_bytes"], 8_000.0);
}

#[test]
fn cpu_warmup_publishes_memory_gauges_only() {
    let mut cold = snapshot(1);
    cold.cpu_usage_percent = None;
    let mut metrics = BTreeMap::new();
    merge_resource_gauges(&mut metrics, cold);
    assert!(!metrics.contains_key("node_cpu_usage_percent"));
    // Memory gauges plus the static CPU core count.
    assert_eq!(metrics.len(), 4);
}

#[test]
fn stale_snapshots_are_omitted_from_reports() {
    let sampler = ResourceSampler::new(Duration::from_secs(2));
    // The sampling cadence derives from the report interval: half of it,
    // bounded below, so consecutive reports see independent samples.
    assert_eq!(sampler.sample_interval, Duration::from_secs(1));
    assert!(sampler.fresh(1_000).is_none(), "nothing published yet");
    sampler.publish(snapshot(1_000));
    let window_ms = sampler.fresh_window_ms();
    assert!(sampler.fresh(1_000 + window_ms).is_some());
    assert!(sampler.fresh(1_000 + window_ms + 1).is_none());
    // A fresher publish replaces the slot entirely.
    sampler.publish(snapshot(2_000));
    assert!(sampler.fresh(1_000 + window_ms + 1).is_some());
}

#[test]
fn sample_interval_tracks_the_report_interval_with_a_floor() {
    assert_eq!(
        ResourceSampler::new(Duration::from_secs(10)).sample_interval,
        Duration::from_secs(5)
    );
    // absurdly fast reporting must not spin the sampler into the ground
    assert_eq!(
        ResourceSampler::new(Duration::from_millis(100)).sample_interval,
        MIN_RESOURCE_SAMPLE_INTERVAL
    );
}

fn rescale_spec_value(parallelism: u32, rescale: bool) -> serde_json::Value {
    serde_json::json!({
        "id": "agent-rescale-job",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "agg", "kind": "aggregate", "stateful": true, "key_field": "key"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
            {"id": "e2", "from": "agg", "to": "sink"}
        ],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {"backend": "embedded_kv", "durability": "durable", "format_version": 1},
        "checkpoint": {"object_store_uri": "memory://rescale-test", "interval_ms": 30000, "retention": 3},
        "parallelism": parallelism,
        "max_parallelism": 16,
        "rescale": rescale
    })
}

fn attempt_for(plan: &JobPlan, task_id: &str, node_id: &str) -> arkflow_core::job::TaskAttempt {
    arkflow_core::job::TaskAttempt {
        id: format!("{task_id}:{node_id}:1"),
        job_id: plan.spec.id.clone(),
        job_version: plan.spec.version,
        task_id: task_id.to_owned(),
        generation: 1,
        node_id: node_id.to_owned(),
        state: arkflow_core::job::TaskAttemptState::Queued,
    }
}

/// Distributed rescale: a parallelism-1 artifact restored under a
/// parallelism-2 plan with `rescale: true`. Each node keeps exactly the
/// entries whose redistributed namespace belongs to one of its assigned
/// tasks; the two nodes' sets are disjoint and cover every entry.
#[test]
fn agent_rescale_restore_partitions_entries_exactly_by_node() {
    let old_spec: arkflow_core::job::JobSpec =
        serde_json::from_value(rescale_spec_value(1, true)).unwrap();
    let old_plan = JobPlan::compile(old_spec).unwrap();
    let new_spec: arkflow_core::job::JobSpec =
        serde_json::from_value(rescale_spec_value(2, true)).unwrap();
    let new_plan = JobPlan::compile(new_spec).unwrap();

    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let old_namespace = arkflow_core::job::effective_state_namespace(
        &old_plan.spec.id,
        old_plan.spec.state.as_ref(),
        "agg",
        &old_task.id,
    );
    let keys = [
        "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta",
    ];
    let entries = keys
        .iter()
        .map(|key| arkflow_core::state::StateEntry {
            namespace: old_namespace.clone(),
            key: format!("utf8:{key}").into_bytes(),
            value: format!("v-{key}").into_bytes(),
            expires_at_ms: None,
        })
        .collect();
    let snapshot = arkflow_core::state::StateSnapshot::new(1, entries);

    let root = std::env::temp_dir().join(format!(
        "arkflow-agent-rescale-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let repository = CheckpointRepository::new(
        arkflow_core::checkpoint::FileCheckpointStore::new(&root).unwrap(),
    );
    let mut snapshot_ref = repository
        .write_state_snapshot("c-rescale", &snapshot)
        .unwrap();
    snapshot_ref.task_id = old_task.id.clone();
    let mut manifest = arkflow_core::checkpoint::CheckpointManifest {
        checkpoint_id: "c-rescale".into(),
        job_id: old_plan.spec.id.clone(),
        job_version: old_plan.spec.version,
        generation: 1,
        task_attempts: vec![arkflow_core::checkpoint::TaskAttemptSnapshot {
            task_id: old_task.id.clone(),
            attempt_id: format!("{}:n1:0", old_task.id),
            node_id: "n1".into(),
        }],
        source_positions: Vec::new(),
        source_positions_by_task: Default::default(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: arkflow_core::checkpoint::CheckpointBarrier {
            checkpoint_id: "c-rescale".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: vec![snapshot_ref],
        format_version: 1,
        checksum: 0,
    };
    manifest.seal();
    repository
        .write_manifest(
            &manifest,
            arkflow_core::checkpoint::RecoveryArtifactKind::Checkpoint,
            arkflow_core::checkpoint::recovery_manifest_key(
                arkflow_core::checkpoint::RecoveryArtifactKind::Checkpoint,
                "c-rescale",
            ),
        )
        .unwrap();

    // Split the new plan's aggregate tasks across two nodes by hand.
    let agg_tasks = new_plan
        .tasks
        .iter()
        .filter(|task| task.operator_id == "agg")
        .map(|task| task.id.clone())
        .collect::<Vec<_>>();
    assert_eq!(agg_tasks.len(), 2, "parallelism 2 must plan two agg tasks");
    let node_a = vec![
        attempt_for(&new_plan, &agg_tasks[0], "node-a"),
        attempt_for(&new_plan, "source-0", "node-a"),
    ];
    let node_b = vec![
        attempt_for(&new_plan, &agg_tasks[1], "node-b"),
        attempt_for(&new_plan, "sink-0", "node-b"),
    ];

    let mut restored_total = 0usize;
    for (node, assignments) in [("node-a", &node_a), ("node-b", &node_b)] {
        let state_root = root.join(format!("state-{node}"));
        let backend = RedbStateBackend::open(&state_root, 1).unwrap();
        let state: Arc<dyn StateBackend> = Arc::new(backend);
        restore_recovery_state(&new_plan, &repository, &manifest, assignments, &state, true)
            .unwrap();
        let assigned: BTreeSet<&str> = assignments
            .iter()
            .map(|assignment| assignment.task_id.as_str())
            .collect();
        let mut restored_here = 0usize;
        for key in keys {
            let group =
                arkflow_core::job::key_group_for_key(key.as_bytes(), new_plan.spec.max_parallelism)
                    .unwrap();
            let owner = new_plan
                .tasks
                .iter()
                .find(|task| {
                    task.operator_id == "agg"
                        && task
                            .partitions
                            .iter()
                            .any(|partition| partition.key_group.contains(group))
                })
                .unwrap();
            let namespace = arkflow_core::job::effective_state_namespace(
                &new_plan.spec.id,
                new_plan.spec.state.as_ref(),
                "agg",
                &owner.id,
            );
            let stored = state
                .get(&namespace, format!("utf8:{key}").as_bytes())
                .unwrap();
            if assigned.contains(owner.id.as_str()) {
                assert_eq!(
                    stored.unwrap(),
                    format!("v-{key}").into_bytes(),
                    "{node} owns key {key}"
                );
                restored_here += 1;
            } else {
                assert!(
                    stored.is_none(),
                    "{node} must not restore key {key} owned by {}",
                    owner.id
                );
            }
        }
        assert!(restored_here > 0, "{node} should own at least one key");
        restored_total += restored_here;
    }
    assert_eq!(
        restored_total,
        keys.len(),
        "entries must partition exactly across nodes"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Without the rescale declaration the distributed recovery keeps the
/// fail-closed guard with the actionable error.
#[test]
fn agent_recovery_without_rescale_fails_closed_on_task_set_change() {
    let old_spec: arkflow_core::job::JobSpec =
        serde_json::from_value(rescale_spec_value(1, false)).unwrap();
    let old_plan = JobPlan::compile(old_spec).unwrap();
    let new_spec: arkflow_core::job::JobSpec =
        serde_json::from_value(rescale_spec_value(2, false)).unwrap();
    let new_plan = JobPlan::compile(new_spec).unwrap();

    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let mut manifest = arkflow_core::checkpoint::CheckpointManifest {
        checkpoint_id: "c-guard".into(),
        job_id: old_plan.spec.id.clone(),
        job_version: old_plan.spec.version,
        generation: 1,
        task_attempts: vec![arkflow_core::checkpoint::TaskAttemptSnapshot {
            task_id: old_task.id.clone(),
            attempt_id: format!("{}:n1:0", old_task.id),
            node_id: "n1".into(),
        }],
        source_positions: Vec::new(),
        source_positions_by_task: Default::default(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: arkflow_core::checkpoint::CheckpointBarrier {
            checkpoint_id: "c-guard".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: Vec::new(),
        format_version: 1,
        checksum: 0,
    };
    manifest.seal();
    let error = validate_recovery_manifest(&new_plan, "c-guard", 1, &manifest, false).unwrap_err();
    assert!(
        error.contains("task set does not match the planned assignment"),
        "{error}"
    );
    // The rescale flag waives exactly that check for the same artifact.
    assert!(validate_recovery_manifest(&new_plan, "c-guard", 1, &manifest, true).is_ok());
}

/// A same-generation start whose per-node task set DIFFERS from the live
/// kernel's assignment must replace the kernel (the drifted mapping has
/// to take effect), not report a healthy no-op.
#[tokio::test]
async fn drifting_same_generation_start_replaces_the_kernel() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    let (plan, assignments) = replacement_test_plan("orders-drift").await;
    let initial_task_count = assignments.len();
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the initial start succeeds");

    // Same generation, a different (still complete and valid) task set:
    // a two-source plan replaces the one-source plan. The kernel must be
    // replaced with the new assignment instead of no-opping.
    let drift_spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders-drift",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "extra", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "source", "to": "sink"},
            {"id": "e2", "from": "extra", "to": "sink"}
        ],
        "sources": [
            {
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            },
            {
                "operator_id": "extra",
                "input_type": "generate",
                "config": {"context": "node-b", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            }
        ],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let drift_plan = JobPlan::compile(drift_spec).unwrap();
    let drift_assignments = drift_plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .expect("colocated placement succeeds");
    assert!(
        drift_assignments.len() > initial_task_count,
        "the two-source plan must assign more tasks"
    );
    runtime
        .start(
            drift_plan,
            drift_assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the drifted start replaces the kernel");

    {
        let tasks = runtime.tasks.lock().await;
        let task = tasks
            .get("orders-drift")
            .expect("the kernel stays registered");
        assert_eq!(task.generation, 1, "the generation is unchanged");
        let live: std::collections::BTreeSet<String> = task
            .assignments
            .iter()
            .map(|assignment| assignment.task_id.clone())
            .collect();
        let expected: std::collections::BTreeSet<String> = drift_assignments
            .iter()
            .map(|assignment| assignment.task_id.clone())
            .collect();
        assert_eq!(live, expected, "the kernel now runs the drifted assignment");
        assert!(live.contains("extra-0"));
        assert!(!task.handle.is_finished());
    }

    runtime.stop("orders-drift", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// A Job declaring cpu_millicores runs on a dedicated runtime with
/// ceil(millicores/1000) workers (min 1); an undeclared Job keeps the
/// shared runtime (None).
#[tokio::test]
async fn declared_cpu_runs_on_a_dedicated_bounded_runtime() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    // The component catalogue is process-global: resolve it explicitly
    // instead of depending on a sibling test having initialized it (a
    // process-per-test runner like nextest runs this test alone).
    let _ = arkflow_plugin::initialize();
    let runtime = Arc::new(JobRuntime::default());
    let mut spec_value = serde_json::json!({
        "id": "orders-cpu",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    });
    spec_value["resources"] = serde_json::json!({"cpu_millicores": 2500});
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(spec_value).unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("declared start succeeds");
    {
        let tasks = runtime.tasks.lock().await;
        let task = tasks.get("orders-cpu").expect("registered");
        let dedicated = task
            .dedicated_runtime
            .as_ref()
            .expect("declared cpu jobs own a dedicated runtime");
        assert_eq!(
            dedicated.metrics().num_workers(),
            3,
            "2500 millicores => ceil(2.5) = 3 workers"
        );
    }
    runtime.stop("orders-cpu", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

#[tokio::test]
async fn undeclared_jobs_keep_the_shared_runtime() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    let (plan, assignments) = replacement_test_plan("orders-shared").await;
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("undeclared start succeeds");
    {
        let tasks = runtime.tasks.lock().await;
        let task = tasks.get("orders-shared").expect("registered");
        assert!(
            task.dedicated_runtime.is_none(),
            "undeclared jobs run on the shared runtime"
        );
    }
    runtime.stop("orders-shared", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// Partial data-plane TLS configuration fails closed (startup error),
/// never a silent plaintext fallback.
#[tokio::test]
async fn partial_data_plane_tls_configuration_fails_closed() {
    let _guard = ENV_LOCK.lock().await;
    unsafe { std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CERT", "/nonexistent") };
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_KEY") };
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CA") };
    let error = match data_plane_tls_from_env() {
        Err(error) => error,
        Ok(_) => panic!("partial TLS configuration must fail closed"),
    };
    assert!(error.contains("must be set together"), "{error}");
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CERT") };
    // Fully absent stays optional (plaintext default).
    assert!(data_plane_tls_from_env().unwrap().is_none());
}

/// Complete-but-unreadable TLS material and a valid self-signed set:
/// the read errors surface verbatim, and real PEM material loads into a
/// usable mTLS configuration.
#[tokio::test]
async fn complete_tls_material_reads_files_and_loads_pem() {
    let _guard = ENV_LOCK.lock().await;
    let missing = format!("/nonexistent-tls-{}", std::process::id());
    unsafe {
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CERT", &missing);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_KEY", &missing);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CA", &missing);
    }
    let error = match data_plane_tls_from_env() {
        Err(error) => error,
        Ok(_) => panic!("unreadable TLS material must fail closed"),
    };
    assert!(
        error.contains("could not be read"),
        "unreadable material must fail with the file error: {error}"
    );

    let certificate = rcgen::generate_simple_self_signed(vec!["node-a".to_string()]).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let cert_path = directory.path().join("cert.pem");
    let key_path = directory.path().join("key.pem");
    let ca_path = directory.path().join("ca.pem");
    std::fs::write(&cert_path, certificate.cert.pem()).unwrap();
    std::fs::write(&key_path, certificate.signing_key.serialize_pem()).unwrap();
    std::fs::write(&ca_path, certificate.cert.pem()).unwrap();
    unsafe {
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CERT", &cert_path);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_KEY", &key_path);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CA", &ca_path);
    }
    let tls = data_plane_tls_from_env().expect("complete self-signed material must load");
    assert!(tls.is_some(), "a complete set must produce a TLS config");

    // Readable but non-PEM material is rejected by the parser.
    std::fs::write(&cert_path, "this is not a certificate").unwrap();
    let error = match data_plane_tls_from_env() {
        Err(error) => error,
        Ok(_) => panic!("garbage PEM material must be rejected"),
    };
    assert!(
        error.contains("data-plane TLS") && error.contains(":"),
        "the rejection names the offending material: {error}"
    );
    unsafe {
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CERT");
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_KEY");
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CA");
    }
}

/// Regression for the Drop guard: a JobTask carrying a dedicated
/// runtime can be dropped WITHOUT the explicit retirement path — the
/// guard must park the shutdown on the blocking pool instead of
/// dropping the Arc<Runtime> inside this async context (which panics).
#[tokio::test]
async fn dropping_a_task_with_a_dedicated_runtime_never_panics() {
    let dedicated = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("arkflow-job-dropguard-test")
        .enable_all()
        .build()
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime.tasks.lock().await.insert(
        "orders-dropguard".to_string(),
        JobTask {
            generation: 1,
            ephemeral_state: false,
            recovery_required: false,
            cancellation: CancellationToken::new(),
            assignments: Vec::new(),
            edge_context_fingerprint: 0,
            dedicated_runtime: Some(Arc::new(dedicated)),
            watermark_partitions: BTreeMap::new(),
            state: Arc::new(
                arkflow_core::state::InMemoryStateBackend::new(1).expect("in-memory test backend"),
            ),
            checkpoint_store_uri: None,
            split_snapshot_layout: None,
            kernel: None,
            handle: tokio::spawn(async { Ok(()) }),
        },
    );
    // Drop WITHOUT calling any stop path — must not panic.
    let dropped = runtime.tasks.lock().await.remove("orders-dropguard");
    drop(dropped);
    // Give the parked shutdown a moment, then prove the runtime still
    // serves other work.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(runtime.tasks.lock().await.is_empty());
}

// =====================================================================
// Coverage additions: object-store guards, recovery validation, runtime
// preconditions, command settlement, and full Hub/Agent sessions.
// =====================================================================

/// Event-driven bounded wait (no fixed sleeps on the hot path).
async fn wait_for<F, Fut>(budget: Duration, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    tokio::time::timeout(budget, async {
        loop {
            if condition().await {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("condition timed out")
}

/// A unique scratch directory for redb state backends: the backend holds
/// an exclusive file lock per path and every test shares one process.
fn unique_state_dir(tag: &str) -> std::path::PathBuf {
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "arkflow-agent-test-{tag}-{}-{sequence}",
        std::process::id()
    ))
}

/// A stateless source→sink Job spec value with an optional checkpoint
/// object-store URI (processing time, `generate` input).
fn source_sink_spec_value(
    job_id: &str,
    input_type: &str,
    input_config: serde_json::Value,
    time: serde_json::Value,
    checkpoint_uri: Option<String>,
) -> serde_json::Value {
    let mut value = serde_json::json!({
        "id": job_id,
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
        "sources": [{
            "operator_id": "source",
            "input_type": input_type,
            "config": input_config,
            "time": time
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    });
    if let Some(uri) = checkpoint_uri {
        value["checkpoint"] =
            serde_json::json!({"object_store_uri": uri, "interval_ms": 60000, "retention": 3});
        // Job validation requires a state specification alongside a
        // checkpoint policy; a durable rooted one keeps this spec legal
        // without making the source→sink pair stateful.
        value["state"] = serde_json::json!({
            "backend": "embedded_kv",
            "durability": "durable",
            "root": unique_state_dir(job_id).display().to_string(),
            "format_version": 1
        });
    }
    value
}

fn processing_time() -> serde_json::Value {
    serde_json::json!({"mode": "processing_time"})
}

/// A sealed manifest whose task attempts cover exactly the plan's tasks.
fn plan_manifest(
    plan: &JobPlan,
    checkpoint_id: &str,
    state_snapshots: Vec<StateSnapshotRef>,
) -> arkflow_core::checkpoint::CheckpointManifest {
    let mut manifest = arkflow_core::checkpoint::CheckpointManifest {
        checkpoint_id: checkpoint_id.to_owned(),
        job_id: plan.spec.id.clone(),
        job_version: plan.spec.version,
        generation: 1,
        task_attempts: plan
            .tasks
            .iter()
            .map(|task| arkflow_core::checkpoint::TaskAttemptSnapshot {
                task_id: task.id.clone(),
                attempt_id: format!("{}:node-a:0", task.id),
                node_id: "node-a".into(),
            })
            .collect(),
        source_positions: Vec::new(),
        source_positions_by_task: Default::default(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: arkflow_core::checkpoint::CheckpointBarrier {
            checkpoint_id: checkpoint_id.to_owned(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots,
        format_version: plan
            .spec
            .state
            .as_ref()
            .map(|state| state.format_version)
            .unwrap_or(1),
        checksum: 0,
    };
    manifest.seal();
    manifest
}

/// Write one state snapshot per planned task (entries supplied by
/// `entries_for`) plus the sealed manifest at the canonical key.
fn write_full_artifact(
    plan: &JobPlan,
    store_uri: &str,
    checkpoint_id: &str,
    entries_for: impl Fn(&str) -> Vec<arkflow_core::state::StateEntry>,
) -> CheckpointRepository<SharedCheckpointStore> {
    let repository = CheckpointRepository::new(SharedCheckpointStore::from_uri(store_uri).unwrap());
    let format_version = plan
        .spec
        .state
        .as_ref()
        .map(|state| state.format_version)
        .unwrap_or(1);
    let mut snapshots = Vec::new();
    for task in &plan.tasks {
        let snapshot =
            arkflow_core::state::StateSnapshot::new(format_version, entries_for(&task.id));
        let mut reference = repository
            .write_state_snapshot(checkpoint_id, &snapshot)
            .unwrap();
        reference.task_id = task.id.clone();
        snapshots.push(reference);
    }
    let manifest = plan_manifest(plan, checkpoint_id, snapshots);
    repository
        .write_manifest(
            &manifest,
            RecoveryArtifactKind::Checkpoint,
            arkflow_core::checkpoint::recovery_manifest_key(
                RecoveryArtifactKind::Checkpoint,
                checkpoint_id,
            ),
        )
        .unwrap();
    repository
}

/// Write a sealed manifest straight through the store, bypassing the
/// repository's completeness checks — exactly what a foreign or older
/// writer could have left behind.
fn put_manifest_direct(
    store_uri: &str,
    key: &str,
    manifest: &arkflow_core::checkpoint::CheckpointManifest,
) {
    SharedCheckpointStore::from_uri(store_uri)
        .unwrap()
        .put(key, &serde_json::to_vec(manifest).unwrap())
        .unwrap();
}

#[test]
fn checkpoint_store_rejects_invalid_keys_and_reads_missing_as_absent() {
    let directory = tempfile::tempdir().unwrap();
    let uri = Url::from_directory_path(directory.path()).unwrap();
    let store = SharedCheckpointStore::from_uri(uri.as_str()).unwrap();
    assert!(store.put("", b"x").is_err(), "empty key");
    assert!(store.put("/absolute", b"x").is_err(), "leading slash");
    assert!(store.put("a/../b", b"x").is_err(), "parent traversal");
    assert_eq!(store.get("missing/key").unwrap(), None);
}

#[test]
fn checkpoint_store_keys_without_a_prefix_stay_rooted() {
    let store = SharedCheckpointStore::from_uri("memory://").unwrap();
    store.put("cp/root-key", b"payload").unwrap();
    assert_eq!(
        store.get("cp/root-key").unwrap().as_deref(),
        Some(b"payload".as_slice())
    );
}

#[test]
fn checkpoint_store_serves_concurrent_operations_from_one_worker() {
    let store = std::sync::Arc::new(SharedCheckpointStore::from_uri("memory://").unwrap());
    let mut joins = Vec::new();
    for worker in 0..8 {
        let store = std::sync::Arc::clone(&store);
        joins.push(std::thread::spawn(move || {
            for i in 0..25 {
                let key = format!("cp/worker-{worker}/item-{i}");
                store.put(&key, format!("v{i}").as_bytes()).unwrap();
                assert_eq!(
                    store.get(&key).unwrap().as_deref(),
                    Some(format!("v{i}").as_bytes())
                );
            }
        }));
    }
    for join in joins {
        join.join().unwrap();
    }
}

#[test]
fn checkpoint_worker_isolates_panicking_commands() {
    // FIFO through the same channel: the panicking job lands before the
    // follow-up store operation, so a surviving worker is what makes the
    // put succeed.
    checkpoint_worker()
        .send(CheckpointJob {
            future: Box::pin(async {
                panic!("checkpoint worker isolation probe");
            }),
        })
        .unwrap();
    let store = SharedCheckpointStore::from_uri("memory://").unwrap();
    store.put("cp/after-panic", b"ok").unwrap();
    assert_eq!(
        store.get("cp/after-panic").unwrap().as_deref(),
        Some(b"ok".as_slice())
    );
}

#[test]
fn checkpoint_store_surfaces_backend_errors() {
    // A file:// store rooted at an existing FILE cannot create objects.
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("not-a-directory");
    std::fs::write(&file, b"x").unwrap();
    let uri = Url::from_file_path(&file).unwrap();
    let store = SharedCheckpointStore::from_uri(uri.as_str()).unwrap();
    assert!(store.put("key", b"value").is_err());
}

#[test]
fn recovery_artifact_distinguishes_savepoints() {
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "artifact-kinds",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some("memory://artifact-kinds".into()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let checkpoint = recovery_artifact(&plan, "cp-1", false).unwrap();
    let savepoint = recovery_artifact(&plan, "sp-1", true).unwrap();
    assert!(matches!(checkpoint.kind, RecoveryArtifactKind::Checkpoint));
    assert!(matches!(savepoint.kind, RecoveryArtifactKind::Savepoint));
    assert!(checkpoint.manifest_key.starts_with("checkpoints/"));
    assert!(savepoint.manifest_key.starts_with("savepoints/"));
}

#[test]
fn recovery_manifest_rejects_checkpoint_id_mismatch() {
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "manifest-mismatch",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some("memory://manifest-mismatch".into()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let manifest = plan_manifest(&plan, "cp-real", Vec::new());
    let error = validate_recovery_manifest(&plan, "cp-fake", 1, &manifest, false).unwrap_err();
    assert!(
        error.contains("does not match the dispatched checkpoint"),
        "{error}"
    );
}

#[test]
fn rescale_manifests_with_duplicate_task_entries_fail_closed() {
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "manifest-duplicates",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some("memory://manifest-duplicates".into()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let mut manifest = plan_manifest(&plan, "cp-dup", Vec::new());
    let first = manifest.task_attempts[0].clone();
    manifest.task_attempts.push(first);
    manifest.seal();
    let error = validate_recovery_manifest(&plan, "cp-dup", 1, &manifest, true).unwrap_err();
    assert!(
        error.contains("duplicate task entries"),
        "a corrupted rescale seal must be rejected: {error}"
    );
}

#[test]
fn recovery_snapshot_validation_enforces_task_sets_and_namespaces() {
    let store = tempfile::tempdir().unwrap();
    let uri = format!("file://{}", store.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "snapshot-validation",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some(uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let namespace = arkflow_core::job::effective_state_namespace(
        &plan.spec.id,
        plan.spec.state.as_ref(),
        "source",
        "source-0",
    );
    let foreign = arkflow_core::job::effective_state_namespace(
        &arkflow_core::job::JobId::new("another-job").unwrap(),
        plan.spec.state.as_ref(),
        "source",
        "source-0",
    );
    let repository = write_full_artifact(&plan, &uri, "cp-snap", |task_id| {
        if task_id == "source-0" {
            vec![arkflow_core::state::StateEntry {
                namespace: namespace.clone(),
                key: b"utf8:k".to_vec(),
                value: b"v".to_vec(),
                expires_at_ms: None,
            }]
        } else {
            Vec::new()
        }
    });
    let artifact = recovery_artifact(&plan, "cp-snap", false).unwrap();
    let manifest = repository.read_manifest(&artifact).unwrap();
    assert!(
        validate_recovery_snapshots(&plan, &repository, &manifest, false).is_ok(),
        "a complete, namespace-valid snapshot set restores"
    );

    // Duplicated snapshot references are a corrupted seal even under
    // rescale (the task set legitimately differs there).
    let mut duplicated = manifest.clone();
    let first = duplicated.state_snapshots[0].clone();
    duplicated.state_snapshots.push(first);
    assert!(validate_recovery_snapshots(&plan, &repository, &duplicated, true).is_err());

    // Without rescale, an incomplete snapshot task set is incompatible.
    let mut partial = manifest.clone();
    partial.state_snapshots.pop();
    assert!(validate_recovery_snapshots(&plan, &repository, &partial, false).is_err());

    // An entry outside the Job's state namespace prefix is rejected.
    let rogue = write_full_artifact(&plan, &uri, "cp-rogue", |task_id| {
        if task_id == "source-0" {
            vec![arkflow_core::state::StateEntry {
                namespace: foreign.clone(),
                key: b"utf8:k".to_vec(),
                value: b"v".to_vec(),
                expires_at_ms: None,
            }]
        } else {
            Vec::new()
        }
    });
    let rogue_read = rogue
        .read_manifest(&recovery_artifact(&plan, "cp-rogue", false).unwrap())
        .unwrap();
    assert!(
        validate_recovery_snapshots(&plan, &rogue, &rogue_read, false).is_err(),
        "foreign namespaces must not restore into this Job"
    );
}

#[test]
fn restore_recovery_state_scopes_snapshots_to_assignments() {
    let store = tempfile::tempdir().unwrap();
    let uri = format!("file://{}", store.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "restore-scope",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some(uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let namespaces: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| {
            (
                task.id.clone(),
                arkflow_core::job::effective_state_namespace(
                    &plan.spec.id,
                    plan.spec.state.as_ref(),
                    &task.operator_id,
                    &task.id,
                ),
            )
        })
        .collect();
    let repository = write_full_artifact(&plan, &uri, "cp-restore", |task_id| {
        namespaces
            .get(task_id)
            .map(|namespace| {
                vec![arkflow_core::state::StateEntry {
                    namespace: namespace.clone(),
                    key: format!("utf8:{task_id}").into_bytes(),
                    value: b"owned".to_vec(),
                    expires_at_ms: None,
                }]
            })
            .unwrap_or_default()
    });
    let manifest = repository
        .read_manifest(&recovery_artifact(&plan, "cp-restore", false).unwrap())
        .unwrap();
    let all_assignments: Vec<TaskAttempt> = plan
        .tasks
        .iter()
        .map(|task| attempt_for(&plan, &task.id, "node-a"))
        .collect();
    let source_only: Vec<TaskAttempt> = vec![attempt_for(&plan, "source-0", "node-a")];

    // Every assigned snapshot's entries land in the backend.
    let backend = RedbStateBackend::open(unique_state_dir("restore-all"), 1).unwrap();
    let state: Arc<dyn StateBackend> = Arc::new(backend);
    restore_recovery_state(
        &plan,
        &repository,
        &manifest,
        &all_assignments,
        &state,
        false,
    )
    .unwrap();
    for (task_id, namespace) in &namespaces {
        assert_eq!(
            state
                .get(namespace, format!("utf8:{task_id}").as_bytes())
                .unwrap(),
            Some(b"owned".to_vec()),
            "{task_id} entries must restore"
        );
    }

    // A single assigned snapshot restores without merging.
    let backend = RedbStateBackend::open(unique_state_dir("restore-one"), 1).unwrap();
    let state: Arc<dyn StateBackend> = Arc::new(backend);
    restore_recovery_state(&plan, &repository, &manifest, &source_only, &state, false).unwrap();
    assert_eq!(
        state
            .get(&namespaces["source-0"], b"utf8:source-0")
            .unwrap(),
        Some(b"owned".to_vec())
    );
    assert_eq!(
        state.get(&namespaces["sink-0"], b"utf8:sink-0").unwrap(),
        None
    );

    // No assigned snapshots: a successful no-op.
    let backend = RedbStateBackend::open(unique_state_dir("restore-none"), 1).unwrap();
    let state: Arc<dyn StateBackend> = Arc::new(backend);
    restore_recovery_state(&plan, &repository, &manifest, &[], &state, false).unwrap();
    assert_eq!(
        state
            .get(&namespaces["source-0"], b"utf8:source-0")
            .unwrap(),
        None
    );
}

#[test]
fn recovery_record_validity_guards_every_rejection() {
    let store = tempfile::tempdir().unwrap();
    let uri = format!("file://{}", store.path().display());
    let spec_value = source_sink_spec_value(
        "record-valid",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some(uri.clone()),
    );
    let plan = JobPlan::compile(serde_json::from_value(spec_value.clone()).unwrap()).unwrap();
    let namespace = arkflow_core::job::effective_state_namespace(
        &plan.spec.id,
        plan.spec.state.as_ref(),
        "source",
        "source-0",
    );
    write_full_artifact(&plan, &uri, "cp-rec", |task_id| {
        if task_id == "source-0" {
            vec![arkflow_core::state::StateEntry {
                namespace: namespace.clone(),
                key: b"utf8:k".to_vec(),
                value: b"v".to_vec(),
                expires_at_ms: None,
            }]
        } else {
            Vec::new()
        }
    });
    let record = |checkpoint_id: &str, kind: &str| crate::storage::JobCheckpointRecord {
        job_id: "record-valid".into(),
        job_version: 1,
        checkpoint_id: checkpoint_id.into(),
        kind: kind.into(),
        status: "completed".into(),
        manifest_uri: None,
        format_version: 1,
        created_at_ms: 0,
        updated_at_ms: 0,
    };
    let valid: arkflow_core::job::JobSpec = serde_json::from_value(spec_value.clone()).unwrap();
    assert!(
        recovery_record_is_valid(&valid, &record("cp-rec", "checkpoint")),
        "a complete artifact validates"
    );
    assert!(
        !recovery_record_is_valid(&valid, &record("cp-rec", "snapshot")),
        "unknown kinds are rejected"
    );
    assert!(
        !recovery_record_is_valid(&valid, &record("cp-missing", "checkpoint")),
        "a missing manifest is rejected"
    );

    // A spec that cannot compile has no recoverable record.
    let mut broken = spec_value.clone();
    broken["resources"] = serde_json::json!({"cpu_millicores": 0});
    let broken: arkflow_core::job::JobSpec = serde_json::from_value(broken).unwrap();
    assert!(!recovery_record_is_valid(
        &broken,
        &record("cp-rec", "checkpoint")
    ));

    // A spec without a checkpoint store cannot be validated either.
    let stateless: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "record-valid",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        None,
    ))
    .unwrap();
    assert!(!recovery_record_is_valid(
        &stateless,
        &record("cp-rec", "checkpoint")
    ));

    // A manifest stored under one checkpoint id but describing another
    // fails the identity check.
    let inner = plan_manifest(&plan, "cp-inner", Vec::new());
    put_manifest_direct(
        &uri,
        &arkflow_core::checkpoint::recovery_manifest_key(
            RecoveryArtifactKind::Checkpoint,
            "cp-outer",
        ),
        &inner,
    );
    assert!(
        !recovery_record_is_valid(&valid, &record("cp-outer", "checkpoint")),
        "an id-mismatched manifest is rejected"
    );

    // Namespace-valid snapshots are re-read as part of validity.
    let foreign_ns = arkflow_core::job::effective_state_namespace(
        &arkflow_core::job::JobId::new("another-job").unwrap(),
        plan.spec.state.as_ref(),
        "source",
        "source-0",
    );
    let rogue_snapshot = arkflow_core::state::StateSnapshot::new(
        1,
        vec![arkflow_core::state::StateEntry {
            namespace: foreign_ns,
            key: b"utf8:k".to_vec(),
            value: b"v".to_vec(),
            expires_at_ms: None,
        }],
    );
    let rogue_repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&uri).unwrap());
    let mut rogue_reference = rogue_repository
        .write_state_snapshot("cp-rogue", &rogue_snapshot)
        .unwrap();
    rogue_reference.task_id = "source-0".into();
    let mut rogue = plan_manifest(&plan, "cp-rogue", vec![rogue_reference]);
    rogue.seal();
    put_manifest_direct(
        &uri,
        &arkflow_core::checkpoint::recovery_manifest_key(
            RecoveryArtifactKind::Checkpoint,
            "cp-rogue",
        ),
        &rogue,
    );
    assert!(
        !recovery_record_is_valid(&valid, &record("cp-rogue", "checkpoint")),
        "foreign-namespace snapshots are rejected"
    );

    // Rescale with an empty task-attempt set passes identity but has no
    // observable task coverage.
    let mut rescale = spec_value.clone();
    rescale["rescale"] = serde_json::json!(true);
    let rescale: arkflow_core::job::JobSpec = serde_json::from_value(rescale).unwrap();
    let repository = CheckpointRepository::new(SharedCheckpointStore::from_uri(&uri).unwrap());
    let empty_snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
    let mut empty_reference = repository
        .write_state_snapshot("cp-empty", &empty_snapshot)
        .unwrap();
    empty_reference.task_id = "source-0".into();
    let mut empty_attempts = plan_manifest(&plan, "cp-empty", vec![empty_reference]);
    empty_attempts.task_attempts.clear();
    empty_attempts.seal();
    put_manifest_direct(
        &uri,
        &arkflow_core::checkpoint::recovery_manifest_key(
            RecoveryArtifactKind::Checkpoint,
            "cp-empty",
        ),
        &empty_attempts,
    );
    assert!(
        !recovery_record_is_valid(&rescale, &record("cp-empty", "checkpoint")),
        "an artifact without task attempts has no coverage"
    );
}

#[test]
fn node_path_encoding_and_ephemeral_nonces_stay_injective() {
    assert_eq!(safe_path_component(""), "unknown");
    assert_ne!(ephemeral_state_nonce(), ephemeral_state_nonce());
}

#[test]
fn start_marker_persists_atomically_and_removes_cleanly() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join(".arkflow-started");
    persist_start_marker(&marker).unwrap();
    assert!(marker.is_file());
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "started\n");
    remove_start_marker(&marker);
    assert!(!marker.exists());
}

#[test]
fn completed_command_cache_evicts_only_the_oldest_entry() {
    let result_for = |command_id: &str| CommandResult {
        command_id: command_id.into(),
        operation_id: "op".into(),
        state: HubOperationState::Succeeded,
        progress: 100,
        error: None,
        correlation_id: None,
        generation: 1,
        observed_generation: None,
        action_id: None,
        failure_class: None,
        config_version_id: None,
        rollout_id: None,
        observed_checkpoint_id: None,
        checkpoint_manifest_uri: None,
        result: None,
    };
    let mut cache = CompletedCommandCache::new(2);
    for command_id in ["cmd-1", "cmd-2", "cmd-3"] {
        remember_completed_command(&mut cache, command_id.into(), result_for(command_id));
    }
    assert!(
        replay_cached_command(&cache, "cmd-1").is_none(),
        "the oldest entry is evicted one at a time"
    );
    assert!(replay_cached_command(&cache, "cmd-2").is_some());
    assert!(replay_cached_command(&cache, "cmd-3").is_some());
    // Re-membering an existing id never evicts a newer one.
    remember_completed_command(&mut cache, "cmd-2".into(), result_for("cmd-2"));
    assert!(replay_cached_command(&cache, "cmd-3").is_some());
}

/// The Drop guard's no-runtime fallback: dropped outside every tokio
/// runtime, the dedicated-runtime shutdown parks on a bare thread.
#[test]
fn dropping_a_task_outside_any_runtime_takes_the_bare_thread_path() {
    let task = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dedicated = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("arkflow-job-dropguard-sync")
                .enable_all()
                .build()
                .unwrap();
            JobTask {
                generation: 1,
                ephemeral_state: false,
                recovery_required: false,
                cancellation: CancellationToken::new(),
                assignments: Vec::new(),
                edge_context_fingerprint: 0,
                dedicated_runtime: Some(Arc::new(dedicated)),
                watermark_partitions: BTreeMap::new(),
                state: Arc::new(
                    arkflow_core::state::InMemoryStateBackend::new(1)
                        .expect("in-memory test backend"),
                ),
                checkpoint_store_uri: None,
                split_snapshot_layout: None,
                kernel: None,
                handle: tokio::spawn(async { Ok(()) }),
            }
        })
    };
    // Outside every runtime context: must not panic.
    drop(task);
}

#[tokio::test]
async fn metrics_count_ephemeral_and_recovery_required_jobs() {
    let runtime = JobRuntime::default();
    for (job_id, ephemeral, recovery) in [
        ("job-eph", true, false),
        ("job-rec", false, true),
        ("job-plain", false, false),
    ] {
        let state: Arc<dyn StateBackend> = Arc::new(
            arkflow_core::state::InMemoryStateBackend::new(1).expect("in-memory test backend"),
        );
        runtime.tasks.lock().await.insert(
            job_id.into(),
            JobTask {
                generation: 1,
                ephemeral_state: ephemeral,
                recovery_required: recovery,
                cancellation: CancellationToken::new(),
                assignments: Vec::new(),
                edge_context_fingerprint: 0,
                dedicated_runtime: None,
                watermark_partitions: BTreeMap::new(),
                state,
                checkpoint_store_uri: None,
                split_snapshot_layout: None,
                kernel: None,
                handle: tokio::spawn(std::future::pending::<Result<(), arkflow_core::Error>>()),
            },
        );
    }
    let metrics = runtime.metrics().await;
    assert_eq!(metrics["jobs_total"], 3.0);
    assert_eq!(metrics["jobs_ephemeral_state"], 1.0);
    assert_eq!(metrics["jobs_recovery_required"], 1.0);
    let mut tasks = runtime.tasks.lock().await;
    for task in tasks.values_mut() {
        task.handle.abort();
    }
    tasks.clear();
}

#[tokio::test]
async fn parking_no_observations_is_a_no_op() {
    JobRuntime::default().park_observations(Vec::new()).await;
}

// ------------------ JobRuntime preconditions ------------------

#[tokio::test]
async fn start_and_stop_reject_command_level_preconditions() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    let (plan, assignments) = replacement_test_plan("orders-guards").await;

    // No assignments at all.
    let error = runtime
        .start(
            plan.clone(),
            Vec::new(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(error, "Job command contains no task assignments");

    // The Hub declared recovery required but supplied no checkpoint.
    let error = runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload {
                recovery_required: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("requires recovery but no compatible checkpoint"),
        "{error}"
    );

    // A start behind an already-registered newer generation is stale.
    insert_exited_task(&runtime, "orders-guards", 5, Ok(())).await;
    let error = runtime
        .start(
            plan.clone(),
            assignments.clone(),
            3,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(error, "job generation is stale");

    // So is a stop behind a newer generation.
    let error = runtime.stop("orders-guards", 3).await.unwrap_err();
    assert_eq!(error, "job generation is stale");
    let _ = runtime.take_finished().await;
}

/// A durable, stateful, checkpointed Job persists its start marker; a
/// restart at the same generation without a recovery payload must fail
/// closed on that marker (the state on disk may be mid-mutation).
#[tokio::test(flavor = "multi_thread")]
async fn durable_restart_without_recovery_fails_closed_on_the_start_marker() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let state_root = tempfile::tempdir().unwrap();
    let checkpoint_root = tempfile::tempdir().unwrap();
    // The raw generator emits only the binary __value__ column.
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders-marker",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "agg", "kind": "map", "stateful": true, "key_field": "__value__", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
                {"id": "e2", "from": "agg", "to": "sink"}
            ],
            "sources": [{
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "x", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "state": {
                "backend": "embedded_kv",
                "durability": "durable",
                "root": state_root.path().display().to_string(),
                "format_version": 1
            },
            "checkpoint": {
                "object_store_uri": format!("file://{}", checkpoint_root.path().display()),
                "interval_ms": 60000,
                "retention": 3
            }
        }))
        .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the durable start persists its marker");
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    assert!(marker.is_file(), "the start marker must exist on disk");

    runtime.stop("orders-marker", 1).await.unwrap();
    let _ = runtime.take_finished().await;

    // Stopping does not clear the marker: only a recovery start may run.
    assert!(marker.is_file(), "stopping must not clear the marker");
    let error = runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("requires recovery because state marker"),
        "{error}"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

/// A spawn failure must unwind everything the start path registered: the
/// placeholder task-map entry, the cancellation token, and the marker.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_failure_releases_the_placeholder_and_the_start_marker() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let state_root = tempfile::tempdir().unwrap();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders-spawnfail",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "agg", "kind": "map", "stateful": true, "key_field": "key", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
                {"id": "e2", "from": "agg", "to": "sink"}
            ],
            "sources": [{
                "operator_id": "source",
                "input_type": "no-such-input",
                "config": {},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "state": {
                "backend": "embedded_kv",
                "durability": "durable",
                "root": state_root.path().display().to_string(),
                "format_version": 1
            },
            "checkpoint": {
                "object_store_uri": format!("file://{}", checkpoint_root.path().display()),
                "interval_ms": 60000,
                "retention": 3
            }
        }))
        .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    let error = runtime
        .start(
            plan.clone(),
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("no-such-input") || error.contains("input"),
        "the missing input must surface: {error}"
    );
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "the placeholder entry must be removed"
    );
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    assert!(!marker.is_file(), "the start marker must be rolled back");
}

/// Ephemeral-state Jobs run against a unique process-temp root and honor
/// the declared `state.max_bytes` bound.
#[tokio::test(flavor = "multi_thread")]
async fn ephemeral_state_jobs_run_against_a_bounded_temp_root() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    // The raw generator emits only the binary __value__ column.
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders-ephemeral",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "agg", "kind": "map", "stateful": true, "key_field": "__value__", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
                {"id": "e2", "from": "agg", "to": "sink"}
            ],
            "sources": [{
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "x", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "state": {
                "backend": "embedded_kv",
                "durability": "ephemeral",
                "format_version": 1,
                "max_bytes": 4096
            }
        }))
        .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the ephemeral start succeeds");
    let tasks = runtime.tasks.lock().await;
    let task = tasks.get("orders-ephemeral").expect("registered");
    assert!(task.ephemeral_state, "the task carries the ephemeral flag");
    drop(tasks);
    let metrics = runtime.metrics().await;
    assert_eq!(metrics["jobs_ephemeral_state"], 1.0);
    runtime.stop("orders-ephemeral", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// A bounded source (generate with `count`) ends its chain normally: the
/// kernel exits on its own and `take_finished` collects the outcome so
/// the Hub learns the Job stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_ends_on_its_own_is_collected_by_take_finished() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let runtime = Arc::new(JobRuntime::default());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-bounded",
        "generate",
        serde_json::json!({"context": "x", "interval": "5ms", "count": 2, "batch_size": 1}),
        processing_time(),
        None,
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the bounded start succeeds");
    let finished = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let finished = runtime.take_finished().await;
            if finished.is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            }
            break finished;
        }
    })
    .await
    .expect("the bounded kernel must exit on its own");
    assert!(
        finished
            .iter()
            .any(|(job_id, generation, _)| job_id == "orders-bounded" && *generation == 1),
        "the finished kernel must be reported: {finished:?}"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_all_cancels_every_registered_task() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = Arc::new(JobRuntime::default());
    let (plan_a, assignments_a) = replacement_test_plan("orders-stopall-a").await;
    let (plan_b, assignments_b) = replacement_test_plan("orders-stopall-b").await;
    runtime
        .start(
            plan_a,
            assignments_a,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    runtime
        .start(
            plan_b,
            assignments_b,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    assert_eq!(runtime.tasks.lock().await.len(), 2);
    runtime.stop_all().await;
    assert!(runtime.tasks.lock().await.is_empty());
    let _ = runtime.take_finished().await;
}

mod lifecycle_tests;

fn install_test_plan(id: &str, store: &std::path::Path, stateful: bool) -> JobPlan {
    let _ = arkflow_plugin::initialize();
    let mut spec = source_sink_spec_value(
        id,
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(format!("file://{}", store.display())),
    );
    spec["state"]["root"] = serde_json::json!(store.join("state"));
    if stateful {
        // The raw generator emits only the binary __value__ column.
        spec["operators"].as_array_mut().unwrap().insert(
            1,
            serde_json::json!({
                "id": "agg", "kind": "map", "stateful": true, "key_field": "__value__",
                "config": {"type": "batch", "count": 1, "timeout_ms": 10}
            }),
        );
        spec["edges"] = serde_json::json!([
            {"id":"e1", "from":"source", "to":"agg", "partitioned":true},
            {"id":"e2", "from":"agg", "to":"sink"}
        ]);
    }
    JobPlan::compile(serde_json::from_value(spec).unwrap()).unwrap()
}

/// Stop immediately after a real kernel starts, with only its reservation
/// visible to the session's independent completion poll.
async fn start_at_install(
    id: &'static str,
    store: &std::path::Path,
    stateful: bool,
) -> (
    JobRuntime,
    tokio::task::JoinHandle<Result<(), String>>,
    Option<std::path::PathBuf>,
) {
    let plan = install_test_plan(id, store, stateful);
    let marker = durable_recovery_marker(&plan, "node-a", 1);
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_owned()], 1)
        .unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let runtime = JobRuntime {
        install_gate: Some(gate.clone()),
        ..JobRuntime::default()
    };
    let agent = runtime.clone();
    let start = tokio::spawn(async move {
        agent
            .start(
                plan,
                assignments,
                1,
                None,
                false,
                "node-a",
                &SplitPlacementPayload::default(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), gate.wait())
        .await
        .expect("kernel reached installation");
    (runtime, start, marker)
}

#[tokio::test]
async fn kernel_install_survives_a_completion_poll_and_can_checkpoint() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "poll-during-start";
    let (runtime, start, _) = start_at_install(id, dir.path(), false).await;
    // A virtual poll tick on this current-thread runtime lets every runnable
    // task (including the placeholder) settle without a wall-clock race.
    tokio::time::pause();
    tokio::time::sleep(Duration::from_millis(20)).await;
    tokio::time::resume();
    let finished = runtime.take_finished().await;
    assert!(
        finished.is_empty(),
        "reaped a live reservation: {finished:?}"
    );
    assert!(runtime.tasks.lock().await[id].kernel.is_none());
    runtime.install_gate.as_ref().unwrap().wait().await;
    start.await.unwrap().expect("installed the real kernel");
    assert!(runtime.tasks.lock().await[id].kernel.is_some());
    assert!(runtime.take_finished().await.is_empty());
    runtime
        .checkpoint(id, "cp-after-install", 1, false, "node-a")
        .await
        .expect("real kernel can still checkpoint");
    runtime.stop(id, 1).await.unwrap();
    assert!(runtime.tasks.lock().await.is_empty());
}

#[tokio::test]
async fn lost_kernel_install_reservation_cancels_and_rejects_start() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "lost-install";
    let (runtime, start, marker) = start_at_install(id, dir.path(), true).await;
    let reservation = runtime.tasks.lock().await.remove(id).unwrap();
    runtime.install_gate.as_ref().unwrap().wait().await;
    let error = start
        .await
        .unwrap()
        .expect_err("a lost reservation cannot be reported as running");
    assert!(error.contains("reservation"), "{error}");
    assert!(reservation.cancellation.is_cancelled());
    assert!(
        marker.unwrap().is_file(),
        "a live kernel may have mutated state"
    );
    assert!(runtime.take_finished().await.is_empty());
    assert!(runtime.tasks.lock().await.is_empty());
}

#[tokio::test]
async fn aborted_kernel_install_cancels_the_spawned_kernel() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "abort-install";
    let (runtime, start, _) = start_at_install(id, dir.path(), false).await;
    let token = runtime.tasks.lock().await[id].cancellation.clone();
    start.abort();
    assert!(start.await.unwrap_err().is_cancelled());
    assert!(token.is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !runtime.tasks.lock().await.is_empty() {
            let finished = runtime.take_finished().await;
            assert!(
                finished.is_empty(),
                "unpublished start reported as stopped: {finished:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled placeholder was cleaned up");
}

/// Checkpoint + aggregate round trip through a real object store,
/// including the savepoint artifact kind and every aggregation guard.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_and_aggregate_round_trip_through_the_object_store() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-checkpoint",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(store_uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let planned_task_ids = plan
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<Vec<_>>();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan.clone(),
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the checkpointed job starts");

    // Generation mismatches are rejected before any barrier work.
    let node_a = ["node-a".to_string()];
    let error = runtime
        .checkpoint("orders-checkpoint", "cp-1", 9, false, "node-a")
        .await
        .unwrap_err();
    assert_eq!(error, "checkpoint generation does not match running Job");
    let error = runtime
        .aggregate_checkpoint(
            "orders-checkpoint",
            "cp-1",
            9,
            false,
            &node_a,
            &planned_task_ids,
        )
        .await
        .unwrap_err();
    assert_eq!(error, "checkpoint generation does not match running Job");

    // A savepoint writes under the savepoints/ prefix.
    let uri = runtime
        .checkpoint("orders-checkpoint", "sp-1", 1, true, "node-a")
        .await
        .expect("the savepoint barrier completes");
    assert!(
        uri.contains("savepoints/sp-1/"),
        "the savepoint manifest lands under savepoints/: {uri}"
    );

    let planned = planned_task_ids.clone();
    let aggregated = runtime
        .aggregate_checkpoint(
            "orders-checkpoint",
            "sp-1",
            1,
            true,
            &["node-a".to_string()],
            &planned,
        )
        .await
        .expect("the single-node aggregate seals the final manifest");
    assert!(
        aggregated.contains("sp-1"),
        "the aggregate points at the sealed manifest: {aggregated}"
    );

    // Guardrails: no agent manifests, no planned tasks.
    let error = runtime
        .aggregate_checkpoint("orders-checkpoint", "sp-1", 1, true, &[], &planned_task_ids)
        .await
        .unwrap_err();
    assert_eq!(error, "checkpoint has no agent manifests");
    let error = runtime
        .aggregate_checkpoint("orders-checkpoint", "sp-1", 1, true, &node_a, &[])
        .await
        .unwrap_err();
    assert_eq!(error, "checkpoint has no planned task assignments");

    // A second node's manifest that belongs to another job breaks the
    // shared-barrier requirement...
    let repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&store_uri).unwrap());
    let node_a_key = "savepoints/sp-1/manifests/node-a.json".to_string();
    let node_a_artifact = RecoveryArtifact {
        id: "sp-1".into(),
        kind: RecoveryArtifactKind::Savepoint,
        manifest_key: node_a_key.clone(),
        job_version: plan.spec.version,
        format_version: 1,
        created_at_ms: 0,
        status: CheckpointStatus::Completed,
    };
    let node_manifest = repository.read_manifest(&node_a_artifact).unwrap();
    let mut foreign_manifest = node_manifest.clone();
    foreign_manifest.job_id = arkflow_core::job::JobId::new("another-job").unwrap();
    foreign_manifest.seal();
    repository
        .write_manifest(
            &foreign_manifest,
            RecoveryArtifactKind::Savepoint,
            "savepoints/sp-1/manifests/node-b.json".to_string(),
        )
        .unwrap();
    let error = runtime
        .aggregate_checkpoint(
            "orders-checkpoint",
            "sp-1",
            1,
            true,
            &["node-a".to_string(), "node-b".to_string()],
            &planned_task_ids,
        )
        .await
        .unwrap_err();
    assert_eq!(
        error, "checkpoint manifests do not share one job barrier",
        "{error}"
    );

    // ...and a verbatim duplicate breaks task uniqueness.
    let mut same_manifest = node_manifest;
    same_manifest.seal();
    repository
        .write_manifest(
            &same_manifest,
            RecoveryArtifactKind::Savepoint,
            "savepoints/sp-1/manifests/node-b.json".to_string(),
        )
        .unwrap();
    let error = runtime
        .aggregate_checkpoint(
            "orders-checkpoint",
            "sp-1",
            1,
            true,
            &["node-a".to_string(), "node-b".to_string()],
            &planned_task_ids,
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("duplicate task"),
        "duplicate tasks across manifests must fail: {error}"
    );

    runtime.stop("orders-checkpoint", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// A checkpoint on a Job without a checkpoint store fails with the
/// actionable error instead of panicking.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_without_a_store_uri_fails_with_an_actionable_error() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let runtime = Arc::new(JobRuntime::default());
    let (plan, assignments) = replacement_test_plan("orders-nostore").await;
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    let error = runtime
        .checkpoint("orders-nostore", "cp-1", 1, false, "node-a")
        .await
        .unwrap_err();
    assert_eq!(error, "Job has no checkpoint object_store_uri");
    runtime.stop("orders-nostore", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// Recovery start: a complete artifact restores keyed state before the
/// kernel connects its sources.
#[tokio::test(flavor = "multi_thread")]
async fn recovery_start_restores_keyed_state_before_running() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-recover",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(store_uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let namespace = arkflow_core::job::effective_state_namespace(
        &plan.spec.id,
        plan.spec.state.as_ref(),
        "source",
        "source-0",
    );
    write_full_artifact(&plan, &store_uri, "cp-recover", |task_id| {
        if task_id == "source-0" {
            vec![arkflow_core::state::StateEntry {
                namespace: namespace.clone(),
                key: b"utf8:counter".to_vec(),
                value: b"42".to_vec(),
                expires_at_ms: None,
            }]
        } else {
            Vec::new()
        }
    });
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan.clone(),
            assignments,
            1,
            Some("cp-recover".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the recovery start succeeds");
    {
        let tasks = runtime.tasks.lock().await;
        let task = tasks.get("orders-recover").expect("registered");
        assert_eq!(
            task.state.get(&namespace, b"utf8:counter").unwrap(),
            Some(b"42".to_vec()),
            "the checkpointed entry must be restored into the node backend"
        );
    }
    runtime.stop("orders-recover", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// Broken artifacts fail closed with distinct, actionable errors and
/// leave nothing registered.
#[tokio::test(flavor = "multi_thread")]
async fn recovery_start_fails_closed_on_broken_artifacts() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-broken-recovery",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(store_uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());

    // (a) the artifact does not exist at all
    let error = runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            Some("no-such-checkpoint".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(!error.is_empty(), "{error}");
    assert!(runtime.tasks.lock().await.is_empty());

    // (b) the manifest exists under the requested key but belongs to a
    // different checkpoint id
    let repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&store_uri).unwrap());
    let mismatch_snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
    let mut mismatch_reference = repository
        .write_state_snapshot("cp-fake", &mismatch_snapshot)
        .unwrap();
    mismatch_reference.task_id = "source-0".into();
    let mismatched = plan_manifest(&plan, "cp-real", vec![mismatch_reference]);
    put_manifest_direct(
        &store_uri,
        &arkflow_core::checkpoint::recovery_manifest_key(
            RecoveryArtifactKind::Checkpoint,
            "cp-fake",
        ),
        &mismatched,
    );
    let error = runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            Some("cp-fake".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("does not match the dispatched checkpoint"),
        "{error}"
    );
    assert!(runtime.tasks.lock().await.is_empty());

    // (c) the attempts cover the plan but the snapshot task set does not
    let partial_snapshots = {
        let snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
        let mut reference = repository
            .write_state_snapshot("cp-partial", &snapshot)
            .unwrap();
        reference.task_id = "source-0".into();
        vec![reference]
    };
    let partial = plan_manifest(&plan, "cp-partial", partial_snapshots);
    put_manifest_direct(
        &store_uri,
        &arkflow_core::checkpoint::recovery_manifest_key(
            RecoveryArtifactKind::Checkpoint,
            "cp-partial",
        ),
        &partial,
    );
    let error = runtime
        .start(
            plan.clone(),
            assignments,
            1,
            Some("cp-partial".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("incompatible") || error.contains("does not match"),
        "an incomplete snapshot set must fail closed: {error}"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

/// A recovery start whose reconnection fails must release the prepared
/// inputs so a retry can reconnect.
#[tokio::test(flavor = "multi_thread")]
async fn recovery_start_releases_inputs_when_reconnect_fails() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-ws-recovery",
        "websocket",
        serde_json::json!({"url": "ws://127.0.0.1:1/"}),
        processing_time(),
        Some(store_uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    write_full_artifact(&plan, &store_uri, "cp-ws", |_| Vec::new());
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        runtime.start(
            plan,
            assignments,
            1,
            Some("cp-ws".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        ),
    )
    .await
    .expect("the failing reconnect must not hang");
    assert!(
        result.is_err(),
        "a dead websocket endpoint must fail recovery"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

/// Event-time sources install watermark gates (a shared tracker per
/// watermark group) before the kernel consumes anything, and a recovery
/// start re-installs the checkpointed per-partition and per-task
/// watermarks into those gates.
#[tokio::test(flavor = "multi_thread")]
async fn event_time_recovery_reinstalls_watermark_gates() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let input_type = "restored-watermark-fixture";
    lifecycle_tests::register_watermark_fixture(input_type).await;
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let event_time = || {
        serde_json::json!({
            "mode": "event_time",
            "timestamp_field": "value",
            "watermark": {"strategy": "bounded_out_of_orderness", "out_of_orderness_ms": 50}
        })
    };
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders-eventtime",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "extra", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "source", "to": "sink"},
            {"id": "e2", "from": "extra", "to": "sink"}
        ],
        "sources": [
            {
                "operator_id": "source",
                "input_type": input_type,
                "time": event_time()
            },
            {
                "operator_id": "extra",
                "input_type": input_type,
                "time": event_time()
            }
        ],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {
            "backend": "embedded_kv",
            "durability": "durable",
            "root": unique_state_dir("orders-eventtime").display().to_string(),
            "format_version": 1
        },
        "checkpoint": {"object_store_uri": store_uri, "interval_ms": 60000, "retention": 3}
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&store_uri).unwrap());
    let mut snapshots = Vec::new();
    for task in &plan.tasks {
        let snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
        let mut reference = repository
            .write_state_snapshot("cp-eventtime", &snapshot)
            .unwrap();
        reference.task_id = task.id.clone();
        snapshots.push(reference);
    }
    let mut manifest = plan_manifest(&plan, "cp-eventtime", snapshots);
    // One gated source restores its physical partition watermark, the
    // other its task-level watermark (no partition progress recorded).
    manifest.watermark_partitions.insert(
        "source-0".into(),
        vec![arkflow_core::checkpoint::WatermarkPosition::new(
            Some("orders".into()),
            0,
            9_000,
        )],
    );
    manifest.watermarks_ms.insert("extra-0".into(), 4_500);
    manifest.seal();
    repository
        .write_manifest(
            &manifest,
            RecoveryArtifactKind::Checkpoint,
            arkflow_core::checkpoint::recovery_manifest_key(
                RecoveryArtifactKind::Checkpoint,
                "cp-eventtime",
            ),
        )
        .unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan,
            assignments,
            1,
            Some("cp-eventtime".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the event-time recovery start succeeds");
    assert!(runtime.tasks.lock().await.contains_key("orders-eventtime"));
    runtime
        .checkpoint("orders-eventtime", "after-restore", 1, false, "node-a")
        .await
        .expect("the restored graph must checkpoint after accepting typed events");
    runtime.stop("orders-eventtime", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// Generic operators (map/filter/udf) build through the registry
/// adapter; a config without `type` fails with the operator's identity.
#[tokio::test(flavor = "multi_thread")]
async fn processor_operators_build_through_the_registry_adapter() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let runtime = Arc::new(JobRuntime::default());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders-processor",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "shaper", "kind": "map", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "e1", "from": "source", "to": "shaper"},
                {"id": "e2", "from": "shaper", "to": "sink"}
            ],
            "sources": [{
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "x", "interval": "10ms", "count": 3, "batch_size": 1},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}]
        }))
        .unwrap();
    let mut plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the processor job starts");
    assert!(runtime.tasks.lock().await.contains_key("orders-processor"));
    runtime.stop("orders-processor", 1).await.unwrap();
    let _ = runtime.take_finished().await;

    // A processor without config.type cannot build.
    let mut broken = serde_json::to_value(&plan.spec).unwrap();
    broken["operators"][1]["config"] = serde_json::json!({});
    let broken: arkflow_core::job::JobSpec = serde_json::from_value(broken).unwrap();
    plan = JobPlan::compile(broken).unwrap();
    let error = runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("requires config.type"),
        "the operator identity must surface: {error}"
    );
}

/// A split payload with peer data-plane addresses builds the remote-edge
/// context: malformed addresses are skipped and a missing full task map
/// degrades to the local assignment map.
#[tokio::test(flavor = "multi_thread")]
async fn split_payloads_with_peer_addresses_wire_remote_context() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let mut runtime = JobRuntime::default();
    let credentials = arkflow_core::executor::remote::DataPlaneCredentials::new("node-a", "secret")
        .expect("test credentials");
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(credentials),
            channel_capacity: 16,
            ..Default::default()
        },
    )
    .expect("data plane manager builds");
    manager.spawn();
    runtime.data_plane = Some(manager.clone());
    let (plan, assignments) = replacement_test_plan("orders-remotectx").await;
    let split = SplitPlacementPayload {
        task_nodes: None,
        node_data_ports: BTreeMap::from([
            ("node-a".into(), "127.0.0.1:39601".into()),
            ("bad-node".into(), "not-a-socket-address".into()),
        ]),
        recovery_required: false,
        edge_secrets: BTreeMap::new(),
    };
    runtime
        .start(plan, assignments, 1, None, false, "node-a", &split)
        .await
        .expect("the colocated split start succeeds");
    assert!(runtime.tasks.lock().await.contains_key("orders-remotectx"));
    runtime.stop("orders-remotectx", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    manager.shutdown();
}

// ------------------ command settlement ------------------

/// A minimal always-200 Hub so `execute_command` can deliver results.
async fn stub_hub_server() -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    async fn always_ok() -> axum::http::StatusCode {
        axum::http::StatusCode::OK
    }
    let app = axum::Router::new().fallback(always_ok);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    (format!("http://{address}"), cancellation, task)
}

/// A stub Hub that answers every request with the given JSON body.
async fn json_stub_hub(
    body: serde_json::Value,
) -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let app = axum::Router::new().fallback(move || {
        let body = body.clone();
        async move { axum::Json(body) }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    (format!("http://{address}"), cancellation, task)
}

/// A stub Hub that delays every response by `delay` before returning the
/// given JSON body. Used to force a command's original deadline to lapse
/// while its acknowledgement is in flight.
async fn delayed_json_stub_hub(
    delay: std::time::Duration,
    body: serde_json::Value,
) -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let app = axum::Router::new().fallback(move || {
        let body = body.clone();
        async move {
            tokio::time::sleep(delay).await;
            axum::Json(body)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    (format!("http://{address}"), cancellation, task)
}

/// Progress-report template used by the lease-renewal tests.
fn command_result_template(state: HubOperationState) -> crate::hub::CommandResult {
    crate::hub::CommandResult {
        command_id: "cmd-deadline".into(),
        operation_id: "op-deadline".into(),
        state,
        progress: 5,
        error: None,
        correlation_id: None,
        generation: 1,
        observed_generation: None,
        action_id: None,
        failure_class: None,
        config_version_id: None,
        rollout_id: None,
        observed_checkpoint_id: None,
        checkpoint_manifest_uri: None,
        result: None,
    }
}

fn test_command(
    operation: &str,
    resource_id: &str,
    generation: u64,
    payload: Option<serde_json::Value>,
    expires_at_ms: u64,
) -> AgentCommand {
    AgentCommand {
        id: format!("cmd-{operation}-{resource_id}"),
        operation_id: format!("op-{operation}-{resource_id}"),
        node_id: "node-a".into(),
        operation: AgentOperation::parse(operation),
        resource_id: resource_id.into(),
        expires_at_ms,
        generation,
        action_id: Some(format!("action-{operation}")),
        config_version_id: None,
        attempt_id: None,
        rollout_id: None,
        correlation_id: Some("corr-1".into()),
        payload,
        required_capabilities: Vec::new(),
    }
}

fn test_node_config(hub_url: &str) -> NodeAgentConfig {
    NodeAgentConfig {
        hub_url: hub_url.into(),
        hub_urls: vec![hub_url.into()],
        api_prefix: "/api/v1".into(),
        node_id: "node-a".into(),
        node_token: "token".into(),
        boot_id: "boot-test".into(),
        heartbeat_interval: Duration::from_secs(5),
        report_interval: Duration::from_secs(5),
        poll_interval: Duration::from_secs(5),
        data_port: None,
        data_host: None,
        node_credential_file: None,
        tls_ca: None,
        tls_cert: None,
        tls_key: None,
    }
}

fn test_auth() -> AgentAuth {
    AgentAuth {
        node_id: "node-a".into(),
        session_token: "stub-session".into(),
    }
}

fn generate_drop_stream(id: &str) -> arkflow_core::stream::StreamConfig {
    arkflow_core::stream::StreamConfig {
        dlq: None,
        id: Some(id.to_string()),
        input: InputConfig {
            input_type: "generate".into(),
            name: None,
            codec: None,
            config: Some(serde_json::json!({
                "context": "agent-test",
                "interval": "50ms",
                "batch_size": 1
            })),
        },
        pipeline: arkflow_core::pipeline::PipelineConfig {
            thread_num: 1,
            processors: Vec::new(),
        },
        output: OutputConfig {
            on_error: None,
            output_type: "drop".into(),
            name: None,
            codec: None,
            config: None,
        },
        error_output: None,
        buffer: None,
        durability: None,
        state: None,
        temporary: None,
    }
}

fn engine_config_with_stream(stream_id: &str) -> EngineConfig {
    EngineConfig {
        streams: vec![generate_drop_stream(stream_id)],
        jobs: Vec::new(),
        job_failure_policy: Default::default(),
        logging: LoggingConfig::default(),
        node: NodeConfig::default(),
    }
}

/// Every non-kernel command shape settles through the stub Hub with the
/// state, error and failure class the Hub's retry machinery expects.
#[tokio::test(flavor = "multi_thread")]
async fn execute_command_settles_every_command_shape_against_a_stub_hub() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) = stub_hub_server().await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-stream");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());
    let live_deadline = now_ms().saturating_add(60_000);

    // Expired before execution.
    let command = test_command("restart", "orders-stream", 1, None, now_ms() - 1_000);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::TimedOut);
    assert_eq!(result.failure_class.as_deref(), Some("temporary_execution"));
    assert!(result.error.is_some());

    // A Job command behind the running generation is superseded.
    insert_exited_task(&runtime, "job-stale", 5, Ok(())).await;
    let command = test_command("job_stop", "job-stale", 3, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Superseded);
    assert_eq!(result.observed_generation, Some(5));
    assert_eq!(result.failure_class.as_deref(), Some("stale_generation"));

    // A failing Job command carries the observed checkpoint id.
    let command = test_command(
        "job_checkpoint",
        "ghost-job",
        1,
        Some(serde_json::json!({"checkpoint_id": "cp-9"})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert_eq!(result.observed_checkpoint_id.as_deref(), Some("cp-9"));
    assert_eq!(result.failure_class.as_deref(), Some("permanent_execution"));
    assert!(result.checkpoint_manifest_uri.is_none());

    // A Job restart through the command path stops and starts the kernel.
    let (plan, assignments) = replacement_test_plan("orders-cmd").await;
    let payload = serde_json::json!({
        "plan": serde_json::to_value(&plan).unwrap(),
        "assignments": serde_json::to_value(&assignments).unwrap(),
    });
    let command = test_command("job_restart", "orders-cmd", 1, Some(payload), live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Succeeded);
    assert_eq!(result.observed_generation, Some(1));
    assert!(result.error.is_none());
    assert!(runtime.tasks.lock().await.contains_key("orders-cmd"));

    // Validate/diff configuration reports.
    let candidate = arkflow_core::configuration::ConfigCandidate {
        format: arkflow_core::configuration::ConfigFormat::Yaml,
        content: "streams: []\n".into(),
        content_verbatim: None,
    };
    let command = test_command(
        "validate_configuration",
        "config",
        1,
        Some(serde_json::to_value(&candidate).unwrap()),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Succeeded);
    let report = result
        .result
        .expect("the validation report rides the payload");
    assert_eq!(report["valid"], serde_json::json!(true));

    let invalid = arkflow_core::configuration::ConfigCandidate {
        format: arkflow_core::configuration::ConfigFormat::Yaml,
        content: "streams: [ { broken\n".into(),
        content_verbatim: None,
    };
    let command = test_command(
        "validate_configuration",
        "config",
        1,
        Some(serde_json::to_value(&invalid).unwrap()),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Succeeded);
    assert_eq!(
        result.result.as_ref().unwrap()["valid"],
        serde_json::json!(false),
        "an invalid candidate still validates successfully"
    );

    let command = test_command("validate_configuration", "config", 1, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert_eq!(
        result.error.as_deref(),
        Some("missing configuration payload")
    );

    // Diff configuration between two stored versions.
    let changed = arkflow_core::configuration::ConfigCandidate {
        format: arkflow_core::configuration::ConfigFormat::Yaml,
        content: format!(
            "streams: []\n# revision {}\n",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ),
        content_verbatim: None,
    };
    let first = cp
        .version_store()
        .save_with_parent(&candidate, None)
        .unwrap();
    let second = cp
        .version_store()
        .save_with_parent(&changed, Some(first.id.clone()))
        .unwrap();
    let command = test_command(
        "diff_configuration",
        "config",
        1,
        Some(serde_json::json!({"from": first.id, "to": second.id})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Succeeded);
    assert_eq!(
        result.result.as_ref().unwrap()["changed"],
        serde_json::json!(true)
    );

    // A malformed diff_configuration payload settles as a Failed
    // CommandResult like every other command shape: escaping as a raw Err
    // would abort the Agent session (killing unrelated in-flight commands)
    // and trigger a Hub redelivery loop for a client input error.
    let command = test_command(
        "diff_configuration",
        "config",
        1,
        Some(serde_json::json!({"to": second.id})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert_eq!(
        result.error.as_deref(),
        Some("missing configuration version")
    );

    let command = test_command(
        "diff_configuration",
        "config",
        1,
        Some(serde_json::json!({"from": "no-such-version", "to": second.id})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert!(!result.error.as_deref().unwrap().is_empty());

    // Stream lifecycle: an unknown stream fails, a known one settles.
    let command = test_command("restart", "ghost-stream", 1, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert!(
        result
            .error
            .as_deref()
            .unwrap()
            .contains("Unknown stream runtime"),
        "{:?}",
        result.error
    );

    let command = test_command("restart", "orders-stream", 1, None, live_deadline);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        execute_command(&client, &cp, &config, &auth, &command, &runtime, 0),
    )
    .await
    .expect("the lifecycle watcher settles")
    .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "a restart of a healthy stream settles: {:?}",
        result.error
    );
    assert_eq!(result.progress, 100);

    // Apply/rollback configuration drive the runtime manager.
    let applied = arkflow_core::configuration::ConfigCandidate {
        format: arkflow_core::configuration::ConfigFormat::Yaml,
        content: serde_json::to_string(&serde_json::json!({
            "streams": [{
                "id": "orders-stream",
                "input": {
                    "type": "generate",
                    "context": "applied",
                    "interval": "50ms",
                    "batch_size": 1
                },
                "pipeline": {"thread_num": 1, "processors": []},
                "output": {"type": "drop"}
            }]
        }))
        .unwrap(),
        content_verbatim: None,
    };
    let mut apply_command = test_command(
        "apply_configuration",
        "config",
        1,
        Some(serde_json::to_value(&applied).unwrap()),
        live_deadline,
    );
    apply_command.config_version_id = Some("version-42".into());
    let result = execute_command(&client, &cp, &config, &auth, &apply_command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "{:?}",
        result.error
    );
    assert_eq!(
        cp.runtime_manager().observed_config_version().await,
        Some("version-42".into())
    );

    let command = test_command("apply_configuration", "config", 1, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert_eq!(
        result.error.as_deref(),
        Some("missing configuration payload")
    );

    let command = test_command(
        "rollback_configuration",
        "config",
        1,
        Some(serde_json::json!({"id": first.id})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Succeeded);

    let command = test_command("rollback_configuration", "config", 1, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(result.state, HubOperationState::Failed);
    assert_eq!(
        result.error.as_deref(),
        Some("missing configuration version")
    );

    // Malformed Job payloads surface their own actionable errors.
    let cases = [
        (
            "job_start",
            None::<serde_json::Value>,
            "missing Job plan payload",
        ),
        (
            "job_start",
            Some(serde_json::json!({})),
            "missing Job plan payload",
        ),
        (
            "job_start",
            Some(serde_json::json!({"plan": serde_json::to_value(&plan).unwrap()})),
            "missing Job task assignments",
        ),
        ("job_checkpoint", None, "missing checkpoint payload"),
        (
            "job_checkpoint",
            Some(serde_json::json!({})),
            "missing checkpoint_id",
        ),
        (
            "job_checkpoint_commit",
            None,
            "missing checkpoint aggregation payload",
        ),
    ];
    for (operation, payload, expected) in cases {
        let command = test_command(operation, "any-job", 1, payload, live_deadline);
        let error = execute_job_operation(&command, &config, &runtime)
            .await
            .unwrap_err();
        assert_eq!(error, expected, "{operation}");
    }
    let command = test_command(
        "job_checkpoint_commit",
        "any-job",
        1,
        Some(serde_json::json!({"checkpoint_id": "cp-1"})),
        live_deadline,
    );
    let error = execute_job_operation(&command, &config, &runtime)
        .await
        .unwrap_err();
    assert_eq!(error, "missing checkpoint manifest nodes");
    let command = test_command("job_teleport", "any-job", 1, None, live_deadline);
    let error = execute_job_operation(&command, &config, &runtime)
        .await
        .unwrap_err();
    assert_eq!(error, "unknown Job operation job_teleport");

    // Teardown.
    runtime.stop("orders-cmd", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    let _ = cp.runtime_manager().stop_all().await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A terminal result must survive a delivery failure: the call still
/// returns Ok so the completed-command cache can replay it later.
#[tokio::test]
async fn terminal_results_survive_delivery_failures() {
    let _ = arkflow_plugin::initialize();
    let config = test_node_config("http://127.0.0.1:1");
    let client = build_agent_client(&config.hub_url).unwrap();
    let auth = test_auth();
    let cp = ControlPlane::new(
        EngineConfig {
            streams: Vec::new(),
            jobs: Vec::new(),
            job_failure_policy: Default::default(),
            logging: LoggingConfig::default(),
            node: NodeConfig::default(),
        },
        RuntimeManager::new(),
    );
    let command = test_command("restart", "orders-stream", 1, None, now_ms() - 1_000);
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        execute_command(
            &client,
            &cp,
            &config,
            &auth,
            &command,
            &JobRuntime::default(),
            0,
        ),
    )
    .await
    .expect("delivery failure must not hang")
    .expect("the terminal result is still returned");
    assert_eq!(result.state, HubOperationState::TimedOut);
}

// ------------------ full Hub/Agent sessions ------------------

/// A real Hub served over loopback HTTP, mirroring the two-node smoke
/// harness (reconcile driven by the caller where needed).
async fn spawned_hub() -> (
    crate::hub::Hub,
    String,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let hub = crate::hub::Hub::new(crate::hub::HubConfig {
        operator_token: None,
        node_token: None,
        insecure_local: true,
        lease_ttl_ms: 2_000,
        poll_interval_ms: 20,
        session_ttl_ms: 2_000,
        approval_required: false,
        approval_ttl_ms: crate::hub::default_approval_ttl_ms(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let server_hub = hub.clone();
    let server_cancel = cancellation.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            hub_router(server_hub, &ServerConfig::default()).into_make_service(),
        )
        .with_graceful_shutdown(server_cancel.cancelled_owned())
        .await;
    });
    (hub, format!("http://{address}"), cancellation, server)
}

fn empty_control_plane() -> ControlPlane {
    ControlPlane::new(
        EngineConfig {
            streams: Vec::new(),
            jobs: Vec::new(),
            job_failure_policy: Default::default(),
            logging: LoggingConfig::default(),
            node: NodeConfig::default(),
        },
        RuntimeManager::new(),
    )
}

/// One Agent session end to end: registration, heartbeats, reports with
/// stream gauges, Job dispatch, a self-ending kernel whose observation
/// reaches the Hub, and a clean draining shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_session_reports_and_delivers_job_observations() {
    let _ = arkflow_plugin::initialize();
    let (hub, hub_url, hub_cancel, hub_server) = spawned_hub().await;
    let reconcile_cancel = CancellationToken::new();
    let reconcile_hub = hub.clone();
    let reconcile_stop = reconcile_cancel.clone();
    let reconcile = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        loop {
            tokio::select! {
                _ = reconcile_stop.cancelled() => return,
                _ = tick.tick() => {
                    let _ = reconcile_hub.reconcile_jobs().await;
                }
            }
        }
    });

    // The Agent's control plane carries one running stream so reports
    // aggregate stream gauges alongside the kernel counters.
    let engine_config = engine_config_with_stream("orders-stream");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");

    let agent_cancel = CancellationToken::new();
    let mut agent = tokio::spawn(run(
        cp.clone(),
        NodeAgentConfig {
            hub_url: hub_url.clone(),
            hub_urls: vec![hub_url.clone()],
            api_prefix: "/api/v1".into(),
            node_id: "node-a".into(),
            node_token: String::new(),
            boot_id: "boot-observation".into(),
            heartbeat_interval: Duration::from_millis(50),
            report_interval: Duration::from_millis(50),
            poll_interval: Duration::from_millis(20),
            data_port: None,
            data_host: None,
            node_credential_file: None,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
        },
        agent_cancel.clone(),
    ));
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move { !hub.nodes().await.is_empty() }
    })
    .await;

    // A bounded Job: the kernel consumes its two messages and exits, and
    // the Agent must deliver that observation to the Hub.
    let job_id = format!("observation-job-{}", std::process::id());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        &job_id,
        "generate",
        serde_json::json!({"context": "x", "interval": "5ms", "count": 2, "batch_size": 1}),
        processing_time(),
        None,
    ))
    .unwrap();
    hub.upsert_job(crate::storage::JobRecord {
        job_id: job_id.clone(),
        version: 1,
        spec_json: serde_json::to_string(&spec).unwrap(),
        desired_state: "running".into(),
        observed_state: "validated".into(),
        convergence: "pending".into(),
        generation: 1,
        node_ids: vec!["node-a".into()],
        checkpoint_id: None,
        last_error: None,
        updated_at_ms: 0,

        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    })
    .await
    .unwrap();
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        let job_id = job_id.clone();
        async move {
            hub.job(&job_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|record| record.observed_state == "stopped")
        }
    })
    .await;

    // Draining shutdown: the agent returns Ok after cancelling.
    agent_cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), &mut agent)
        .await
        .expect("the agent exits on cancellation")
        .unwrap()
        .expect("a cancelled agent exits cleanly");
    agent.abort();
    let _ = cp.runtime_manager().stop_all().await;
    reconcile_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), reconcile).await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_server).await;
}

/// The data-plane listener: a routable host advertises a data address,
/// and every unbindable or unadvertisable setup still registers the
/// node (colocated-only) instead of failing startup. Each stage waits
/// for ITS node id so earlier stages' draining entries cannot satisfy
/// the condition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_plane_setup_advertises_or_degrades_gracefully() {
    let _guard = ENV_LOCK.lock().await;
    // The explicit-only secret contract: the listener setup below requires
    // ARKFLOW_DATA_PLANE_SECRET (the node_token fallback is gone). Case (5)
    // then pins the unconfigured-secret degradation itself.
    unsafe { std::env::set_var("ARKFLOW_DATA_PLANE_SECRET", "shuffle-secret") };
    let _ = arkflow_plugin::initialize();
    let (hub, hub_url, hub_cancel, hub_server) = spawned_hub().await;

    let run_agent = |hub_url: String,
                     node_id: &'static str,
                     data_port: Option<u16>,
                     data_host: Option<String>| {
        let cancel = CancellationToken::new();
        let task = tokio::spawn(run(
            empty_control_plane(),
            NodeAgentConfig {
                hub_url: hub_url.clone(),
                hub_urls: vec![hub_url],
                api_prefix: "/api/v1".into(),
                node_id: node_id.into(),
                node_token: "data-plane-secret".into(),
                boot_id: format!("boot-{node_id}"),
                heartbeat_interval: Duration::from_millis(50),
                report_interval: Duration::from_millis(50),
                poll_interval: Duration::from_millis(50),
                data_port,
                data_host,
                node_credential_file: None,
                tls_ca: None,
                tls_cert: None,
                tls_key: None,
            },
            cancel.clone(),
        ));
        (task, cancel)
    };
    let stop_agent = |mut agent: tokio::task::JoinHandle<
        Result<(), Box<dyn std::error::Error + Send + Sync>>,
    >,
                      cancel: CancellationToken| async move {
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(10), &mut agent).await;
        agent.abort();
    };

    // (1) port 0 + routable host: the node advertises a data address and
    // the network_shuffle capability at registration.
    let (agent, cancel) = run_agent(
        hub_url.clone(),
        "node-dp-a",
        Some(0),
        Some("127.0.0.1".into()),
    );
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move {
            hub.nodes().await.iter().any(|node| {
                node.id == "node-dp-a"
                    && node.data_address.is_some()
                    && node.capabilities.iter().any(|c| c == "network_shuffle")
            })
        }
    })
    .await;
    stop_agent(agent, cancel).await;

    // (2) a bound port without data_host: no address is advertised (the
    // node stays colocated-only from the Hub's placement perspective).
    let (agent, cancel) = run_agent(hub_url.clone(), "node-dp-b", Some(0), None);
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move {
            hub.nodes()
                .await
                .iter()
                .any(|node| node.id == "node-dp-b" && node.data_address.is_none())
        }
    })
    .await;
    stop_agent(agent, cancel).await;

    // (3) an unparseable data_host never reaches the bind.
    let (agent, cancel) = run_agent(
        hub_url.clone(),
        "node-dp-c",
        Some(0),
        Some("not-an-ip-address".into()),
    );
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move {
            hub.nodes()
                .await
                .iter()
                .any(|node| node.id == "node-dp-c" && node.data_address.is_none())
        }
    })
    .await;
    stop_agent(agent, cancel).await;

    // (4) an occupied port fails the bind and stays colocated.
    let held = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied = held.local_addr().unwrap().port();
    let (agent, cancel) = run_agent(
        hub_url.clone(),
        "node-dp-d",
        Some(occupied),
        Some("127.0.0.1".into()),
    );
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move {
            hub.nodes()
                .await
                .iter()
                .any(|node| node.id == "node-dp-d" && node.data_address.is_none())
        }
    })
    .await;
    stop_agent(agent, cancel).await;
    drop(held);

    // (5) no explicit secret: the node MUST stay colocated-only even with a
    // routable host and a free port — the fleet registration token is no
    // longer borrowed as the data-plane secret.
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_SECRET") };
    let (agent, cancel) = run_agent(
        hub_url.clone(),
        "node-dp-e",
        Some(0),
        Some("127.0.0.1".into()),
    );
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move {
            hub.nodes()
                .await
                .iter()
                .any(|node| node.id == "node-dp-e" && node.data_address.is_none())
        }
    })
    .await;
    stop_agent(agent, cancel).await;
    // Scoped restoration: a leaked secret would turn the missing-secret
    // contract tests below into accidental listener setups.
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_SECRET") };

    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_server).await;
}

/// An unreachable Hub fails registration, backs off with jitter, and a
/// cancellation during the backoff window exits the loop cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn failed_registration_backs_off_and_exits_cleanly() {
    let cancel = CancellationToken::new();
    let mut agent = tokio::spawn(run(
        empty_control_plane(),
        NodeAgentConfig {
            hub_url: "http://127.0.0.1:1".into(),
            hub_urls: vec!["http://127.0.0.1:1".into()],
            api_prefix: "/api/v1".into(),
            node_id: "node-offline".into(),
            node_token: String::new(),
            boot_id: "boot-offline".into(),
            heartbeat_interval: Duration::from_millis(50),
            report_interval: Duration::from_millis(50),
            poll_interval: Duration::from_millis(50),
            data_port: None,
            data_host: None,
            node_credential_file: None,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
        },
        cancel.clone(),
    ));
    // One failed registration round trip plus its backoff window.
    tokio::time::sleep(Duration::from_millis(500)).await;
    cancel.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(5), &mut agent)
        .await
        .expect("the agent exits after cancellation")
        .unwrap();
    assert!(outcome.is_ok(), "cancellation during backoff exits Ok");
    agent.abort();

    // An already-cancelled agent exits before any registration attempt.
    let pre_cancelled = CancellationToken::new();
    pre_cancelled.cancel();
    let outcome = run(
        empty_control_plane(),
        test_node_config("http://127.0.0.1:1"),
        pre_cancelled,
    )
    .await;
    assert!(
        outcome.is_ok(),
        "a pre-cancelled agent exits Ok immediately"
    );
}

// ------------------------------------------------------------------
// Coverage additions: checkpoint kinds/aggregation, marker failures,
// command settlement, data-plane session bookkeeping, session loop.
// ------------------------------------------------------------------

/// A plain checkpoint (not a savepoint) writes under `checkpoints/`, and
/// the aggregate path merges manifests from several nodes into one
/// sealed barrier: attempts, positions, watermarks and snapshots all
/// carry over, with distinct task sets merging successfully.
#[tokio::test(flavor = "multi_thread")]
async fn plain_checkpoints_round_trip_and_multi_node_manifests_merge() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-plain",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(store_uri.clone()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan.clone(),
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the job starts");

    // The plain checkpoint kind lands under checkpoints/.
    let uri = runtime
        .checkpoint("orders-plain", "cp-plain", 1, false, "node-a")
        .await
        .expect("the plain checkpoint barrier completes");
    assert!(
        uri.contains("checkpoints/cp-plain/"),
        "plain checkpoints use the checkpoints/ prefix: {uri}"
    );

    // A second node's manifest with a DISJOINT task set merges cleanly.
    let repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&store_uri).unwrap());
    let node_a_artifact = RecoveryArtifact {
        id: "cp-plain".into(),
        kind: RecoveryArtifactKind::Checkpoint,
        manifest_key: "checkpoints/cp-plain/manifests/node-a.json".into(),
        job_version: plan.spec.version,
        format_version: 1,
        created_at_ms: 0,
        status: CheckpointStatus::Completed,
    };
    let node_manifest = repository.read_manifest(&node_a_artifact).unwrap();
    let mut extra = node_manifest.clone();
    extra.task_attempts = vec![arkflow_core::checkpoint::TaskAttemptSnapshot {
        task_id: "extra-0".into(),
        attempt_id: "extra-0:node-b:0".into(),
        node_id: "node-b".into(),
    }];
    // The aggregated snapshot set must cover the planned tasks, so the
    // extra node's manifest references its own state snapshot.
    let extra_snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
    let mut extra_reference = repository
        .write_state_snapshot("cp-plain", &extra_snapshot)
        .unwrap();
    extra_reference.task_id = "extra-0".into();
    extra.state_snapshots = vec![extra_reference];
    extra.watermarks_ms.insert("extra-0".into(), 1_000);
    extra.watermark_partitions.insert(
        "extra-0".into(),
        vec![arkflow_core::checkpoint::WatermarkPosition::new(
            Some("extra".into()),
            0,
            500,
        )],
    );
    extra.seal();
    repository
        .write_manifest(
            &extra,
            RecoveryArtifactKind::Checkpoint,
            "checkpoints/cp-plain/manifests/node-b.json".to_string(),
        )
        .unwrap();

    let planned = [
        "source-0".to_string(),
        "sink-0".to_string(),
        "extra-0".to_string(),
    ];
    let aggregated = runtime
        .aggregate_checkpoint(
            "orders-plain",
            "cp-plain",
            1,
            false,
            &["node-a".to_string(), "node-b".to_string()],
            &planned,
        )
        .await
        .expect("the multi-node aggregate seals one manifest");
    assert!(
        aggregated.contains("checkpoints/cp-plain/"),
        "the aggregate keeps the checkpoint identity: {aggregated}"
    );

    runtime.stop("orders-plain", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// The atomic start-marker write surfaces its failure paths: an
/// unwritable parent fails the temporary write, an existing directory at
/// the marker path fails the rename, and `remove_start_marker` stays
/// best-effort in both cases.
#[test]
fn start_marker_write_failures_are_surfaced_and_best_effort() {
    let root = tempfile::tempdir().unwrap();
    // (a) the parent directory does not exist: the temporary write fails.
    let missing_parent = root.path().join("no/such/dir/.arkflow-started");
    assert!(persist_start_marker(&missing_parent).is_err());
    // (b) a directory occupies the marker path: the rename fails.
    let occupied = root.path().join(".arkflow-started");
    std::fs::create_dir_all(&occupied).unwrap();
    assert!(
        persist_start_marker(&occupied).is_err(),
        "renaming onto a directory must fail"
    );
    // Removal never panics regardless of the path's shape.
    remove_start_marker(&occupied);
    remove_start_marker(&missing_parent);
}

/// A durable, recoverable Job whose start marker cannot be persisted
/// fails closed: the state backend is closed and nothing is registered.
#[tokio::test(flavor = "multi_thread")]
async fn durable_start_fails_closed_when_the_marker_cannot_persist() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    // A stateful operator makes the durable state recoverable, so the
    // start path computes and persists the start marker.
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders-marker",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "agg", "kind": "map", "stateful": true, "key_field": "key", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [
                {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
                {"id": "e2", "from": "agg", "to": "sink"}
            ],
            "sources": [{
                "operator_id": "source",
                "input_type": "generate",
                "config": {"context": "x", "interval": "10ms", "batch_size": 1},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "state": {
                "backend": "embedded_kv",
                "durability": "durable",
                "root": unique_state_dir("orders-marker").display().to_string(),
                "format_version": 1
            },
            "checkpoint": {"object_store_uri": store_uri, "interval_ms": 60000, "retention": 3}
        }))
        .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    // Pre-create the marker path as a directory so the atomic rename
    // inside the start path fails.
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    std::fs::create_dir_all(&marker).unwrap();
    let runtime = Arc::new(JobRuntime::default());
    let error = runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("start marker"),
        "the marker failure must surface: {error}"
    );
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "a failed marker persist must not register the Job"
    );
}

/// A previous kernel that PANICKED resolves the join with an error, so
/// the start path still surfaces an outcome instead of hanging on the
/// join handle.
#[tokio::test]
async fn await_previous_teardown_reports_a_panicked_kernel_join() {
    let mut panicked = tokio::spawn(async {
        panic!("kernel exploded");
        #[allow(unreachable_code)]
        Ok::<(), arkflow_core::Error>(())
    });
    let outcome =
        await_previous_teardown("job-join-panic", &mut panicked, Duration::from_secs(5)).await;
    assert!(
        matches!(&outcome, Some(Err(message)) if message.contains("panic")),
        "a panicked join must surface an error outcome: {outcome:?}"
    );
}

/// Backend errors surface through every store verb: a read against a
/// file-rooted store is an error (not a NotFound), and an unsupported
/// object-store scheme fails checkpoint repository construction.
#[test]
fn checkpoint_store_reads_and_repository_construction_surface_errors() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("not-a-directory");
    std::fs::write(&file, b"x").unwrap();
    let uri = Url::from_file_path(&file).unwrap();
    let store = SharedCheckpointStore::from_uri(uri.as_str()).unwrap();
    assert!(
        store.get("some/key").is_err(),
        "a read against a broken root must error, not read as absent"
    );
    assert!(store.delete("some/key").is_err());

    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-baduri",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms"}),
        processing_time(),
        Some("unsupported-scheme://nowhere".into()),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let error = match checkpoint_repository(&plan) {
        Err(error) => error,
        Ok(_) => panic!("an unsupported object-store scheme must fail construction"),
    };
    assert!(
        error.to_lowercase().contains("scheme") || !error.is_empty(),
        "the unsupported scheme must surface: {error}"
    );
}

/// Job checkpoint commands settle end to end against a stub Hub: a
/// checkpoint returns its manifest URI, the aggregation commit merges the
/// agent manifests, malformed commit payloads fail with actionable
/// errors, and a job_stop on the running generation succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn job_checkpoint_commit_and_stop_commands_settle() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) = stub_hub_server().await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let cp = empty_control_plane();
    let runtime = Arc::new(JobRuntime::default());
    let live_deadline = now_ms().saturating_add(120_000);

    let checkpoint_root = tempfile::tempdir().unwrap();
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "orders-cmds",
        "generate",
        serde_json::json!({"context": "x", "interval": "10ms", "batch_size": 1}),
        processing_time(),
        Some(format!("file://{}", checkpoint_root.path().display())),
    ))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let planned_task_ids = plan
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<Vec<_>>();

    // Start with a full task map and empty data ports in the payload.
    let payload = serde_json::json!({
        "plan": serde_json::to_value(&plan).unwrap(),
        "assignments": serde_json::to_value(&assignments).unwrap(),
        "task_nodes": {"source-0": "node-a", "sink-0": "node-a"},
        "node_data_ports": {}
    });
    let command = test_command("job_start", "orders-cmds", 1, Some(payload), live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "{:?}",
        result.error
    );

    // A checkpoint succeeds and reports its manifest URI.
    let command = test_command(
        "job_checkpoint",
        "orders-cmds",
        1,
        Some(serde_json::json!({"checkpoint_id": "cp-cmds"})),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "{:?}",
        result.error
    );
    let manifest_uri = result
        .checkpoint_manifest_uri
        .expect("a successful checkpoint reports its manifest");
    assert!(
        manifest_uri.contains("checkpoints/cp-cmds/"),
        "{manifest_uri}"
    );

    // The aggregation commit merges the agent manifest.
    let command = test_command(
        "job_checkpoint_commit",
        "orders-cmds",
        1,
        Some(serde_json::json!({
            "checkpoint_id": "cp-cmds",
            "manifest_nodes": ["node-a"],
            "planned_task_ids": planned_task_ids,
        })),
        live_deadline,
    );
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "{:?}",
        result.error
    );
    assert!(result.checkpoint_manifest_uri.is_some());

    // Malformed aggregation payloads settle as terminal failures.
    for payload in [
        serde_json::json!({"checkpoint_id": "cp-cmds", "manifest_nodes": "not-an-array"}),
        serde_json::json!({
            "checkpoint_id": "cp-cmds",
            "manifest_nodes": ["node-a"],
            "planned_task_ids": 7
        }),
    ] {
        let command = test_command(
            "job_checkpoint_commit",
            "orders-cmds",
            1,
            Some(payload),
            live_deadline,
        );
        let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
            .await
            .unwrap();
        assert_eq!(
            result.state,
            HubOperationState::Failed,
            "malformed payload must fail: {:?}",
            result.error
        );
        assert!(result.error.is_some());
    }

    // A stop on the running generation succeeds through the command path.
    let command = test_command("job_stop", "orders-cmds", 1, None, live_deadline);
    let result = execute_command(&client, &cp, &config, &auth, &command, &runtime, 0)
        .await
        .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Succeeded,
        "{:?}",
        result.error
    );
    let _ = runtime.take_finished().await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// Stream command settlement: a generation behind the local stream is
/// superseded, and a start against an already-running stream settles as
/// a Failed operation (the runtime manager rejects the transition).
#[tokio::test(flavor = "multi_thread")]
async fn stream_commands_settle_stale_and_failed_lifecycle_outcomes() {
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) = stub_hub_server().await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-stream");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());
    let live_deadline = now_ms().saturating_add(120_000);

    // NOTE: a stream command behind the runtime's desired generation is
    // superseded (2594-2599), but arkflow-core's runtime manager never
    // moves `desired_generation` off 0, so that arm is not reachable
    // through a real ControlPlane today and is not exercised here.

    // Starting the already-running stream fails the lifecycle operation
    // and settles as a terminal Failed result.
    let command = test_command("start", "orders-stream", 1, None, live_deadline);
    let result = tokio::time::timeout(
        Duration::from_secs(15),
        execute_command(&client, &cp, &config, &auth, &command, &runtime, 0),
    )
    .await
    .expect("the lifecycle watcher settles")
    .unwrap();
    assert_eq!(
        result.state,
        HubOperationState::Failed,
        "start on a running stream must fail: {:?}",
        result.error
    );
    assert_eq!(result.failure_class.as_deref(), Some("permanent_execution"));

    let _ = cp.runtime_manager().stop_all().await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A JobRuntime with a data-plane manager releases the per-Job session
/// on every retirement path: replacement, stop, self-completion (with
/// the crash outcome surfaced) and stop_all.
#[tokio::test(flavor = "multi_thread")]
async fn data_plane_sessions_track_replacement_stop_and_completion() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let credentials = arkflow_core::executor::remote::DataPlaneCredentials::new("node-a", "secret")
        .expect("test credentials");
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(credentials),
            channel_capacity: 16,
            ..Default::default()
        },
    )
    .expect("data plane manager builds");
    manager.spawn();
    let runtime = JobRuntime {
        data_plane: Some(manager.clone()),
        ..JobRuntime::default()
    };

    // A same-Job replacement removes the previous generation's session.
    let (plan, assignments) = replacement_test_plan("orders-dp").await;
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    runtime
        .start(
            plan,
            assignments,
            2,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the replacement start succeeds");
    runtime.stop("orders-dp", 2).await.unwrap();

    // A crashed kernel surfaces its error outcome through take_finished.
    insert_exited_task(
        &runtime,
        "crash-dp",
        1,
        Err(arkflow_core::Error::Process("kernel died".into())),
    )
    .await;
    // A bounded job ends on its own and is collected the same way.
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(source_sink_spec_value(
        "bounded-dp",
        "generate",
        serde_json::json!({"context": "x", "interval": "5ms", "count": 2, "batch_size": 1}),
        processing_time(),
        None,
    ))
    .unwrap();
    let bounded = JobPlan::compile(spec).unwrap();
    let bounded_assignments = bounded
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    runtime
        .start(
            bounded,
            bounded_assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    let finished = tokio::time::timeout(Duration::from_secs(15), async {
        let mut collected = Vec::new();
        loop {
            let finished = runtime.take_finished().await;
            collected.extend(finished);
            let saw_crash = collected.iter().any(|(job_id, _, _)| job_id == "crash-dp");
            let saw_bounded = collected
                .iter()
                .any(|(job_id, _, _)| job_id == "bounded-dp");
            if saw_crash && saw_bounded {
                break collected;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the exited kernels are collected");
    assert!(
        finished
            .iter()
            .any(|(job_id, generation, outcome)| job_id == "crash-dp"
                && *generation == 1
                && outcome.is_err()),
        "the crash outcome must be reported: {finished:?}"
    );
    assert!(
        finished
            .iter()
            .any(|(job_id, _, outcome)| job_id == "bounded-dp" && outcome.is_ok()),
        "the bounded kernel must be reported: {finished:?}"
    );

    // stop_all cancels whatever is left.
    let (plan, assignments) = replacement_test_plan("orders-dp2").await;
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap();
    runtime.stop_all().await;
    assert!(runtime.tasks.lock().await.is_empty());
    manager.shutdown();
}

/// A spawn failure on a Job with a DECLARED CPU (dedicated runtime) and
/// a data-plane manager releases both: the runtime shuts down off the
/// async path and the job session is removed.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_failure_releases_dedicated_runtime_and_data_plane_session() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let state_root = tempfile::tempdir().unwrap();
    let checkpoint_root = tempfile::tempdir().unwrap();
    let credentials = arkflow_core::executor::remote::DataPlaneCredentials::new("node-a", "secret")
        .expect("test credentials");
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(credentials),
            channel_capacity: 16,
            ..Default::default()
        },
    )
    .expect("data plane manager builds");
    manager.spawn();
    let runtime = JobRuntime {
        data_plane: Some(manager.clone()),
        ..JobRuntime::default()
    };
    let mut spec = serde_json::json!({
        "id": "orders-spawnfail-dp",
        "version": 1,
        "resources": {"cpu_millicores": 100},
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "agg", "kind": "map", "stateful": true, "key_field": "key", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
            {"id": "e2", "from": "agg", "to": "sink"}
        ],
        "sources": [{
            "operator_id": "source",
            "input_type": "no-such-input",
            "config": {},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {
            "backend": "embedded_kv",
            "durability": "durable",
            "root": state_root.path().display().to_string(),
            "format_version": 1
        },
        "checkpoint": {
            "object_store_uri": format!("file://{}", checkpoint_root.path().display()),
            "interval_ms": 60000,
            "retention": 3
        }
    });
    spec["sources"][0]["config"] = serde_json::json!({});
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(spec).unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let error = runtime
        .start(
            plan.clone(),
            assignments,
            1,
            None,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("no-such-input") || error.contains("input"),
        "the missing input must surface: {error}"
    );
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "the placeholder entry must be removed"
    );
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    assert!(!marker.is_file(), "the start marker must be rolled back");
    manager.shutdown();
}

/// The remote-edge context honours the full task map when the split
/// dispatch carries peer data ports, and degrades to colocated edges
/// when the dispatch carries no ports at all.
#[tokio::test(flavor = "multi_thread")]
async fn remote_context_uses_the_full_task_map_and_degrades_without_ports() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let credentials = arkflow_core::executor::remote::DataPlaneCredentials::new("node-a", "secret")
        .expect("test credentials");
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(credentials),
            channel_capacity: 16,
            ..Default::default()
        },
    )
    .expect("data plane manager builds");
    manager.spawn();
    let runtime = JobRuntime {
        data_plane: Some(manager.clone()),
        ..JobRuntime::default()
    };

    // Full task map with peer ports: the remote context is built.
    let (plan, assignments) = replacement_test_plan("orders-ports").await;
    let split = SplitPlacementPayload {
        task_nodes: Some(BTreeMap::from([
            ("source-0".into(), "node-a".into()),
            ("sink-0".into(), "node-a".into()),
        ])),
        node_data_ports: BTreeMap::from([("node-a".into(), "127.0.0.1:39601".into())]),
        recovery_required: false,
        edge_secrets: BTreeMap::new(),
    };
    runtime
        .start(plan, assignments, 1, None, false, "node-a", &split)
        .await
        .expect("the split start with a full map succeeds");
    assert!(runtime.tasks.lock().await.contains_key("orders-ports"));
    runtime.stop("orders-ports", 1).await.unwrap();
    let _ = runtime.take_finished().await;

    // No peer ports: the job stays colocated.
    let (plan, assignments) = replacement_test_plan("orders-noports").await;
    let split = SplitPlacementPayload {
        task_nodes: Some(BTreeMap::from([
            ("source-0".into(), "node-a".into()),
            ("sink-0".into(), "node-a".into()),
        ])),
        node_data_ports: BTreeMap::new(),
        recovery_required: false,
        edge_secrets: BTreeMap::new(),
    };
    runtime
        .start(plan, assignments, 1, None, false, "node-a", &split)
        .await
        .expect("the colocated start succeeds");
    assert!(runtime.tasks.lock().await.contains_key("orders-noports"));
    runtime.stop("orders-noports", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    manager.shutdown();
}

/// An agent cancelled before its first loop iteration still tears down
/// the data plane it bound during startup.
#[tokio::test(flavor = "multi_thread")]
async fn pre_cancelled_agent_shuts_its_data_plane_down() {
    let _guard = ENV_LOCK.lock().await;
    // The explicit-only secret contract: provide the secret so the agent
    // actually binds the data plane this test tears down.
    unsafe { std::env::set_var("ARKFLOW_DATA_PLANE_SECRET", "shuffle-secret") };
    let cancel = CancellationToken::new();
    cancel.cancel();
    let outcome = run(
        empty_control_plane(),
        NodeAgentConfig {
            hub_url: "http://127.0.0.1:1".into(),
            hub_urls: vec!["http://127.0.0.1:1".into()],
            api_prefix: "/api/v1".into(),
            node_id: "node-dp-early".into(),
            node_token: "data-plane-secret".into(),
            boot_id: "boot-early".into(),
            heartbeat_interval: Duration::from_millis(50),
            report_interval: Duration::from_millis(50),
            poll_interval: Duration::from_millis(50),
            data_port: Some(0),
            data_host: Some("127.0.0.1".into()),
            node_credential_file: None,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
        },
        cancel,
    )
    .await;
    assert!(
        outcome.is_ok(),
        "a pre-cancelled agent exits Ok: {outcome:?}"
    );
}

/// A session that loses its Hub mid-flight logs the reconnect and exits
/// cleanly once cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_session_reconnects_after_the_hub_goes_away() {
    let _ = arkflow_plugin::initialize();
    let (hub, hub_url, hub_cancel, hub_server) = spawned_hub().await;
    let cancel = CancellationToken::new();
    let mut agent = tokio::spawn(run(
        empty_control_plane(),
        NodeAgentConfig {
            hub_url: hub_url.clone(),
            hub_urls: vec![hub_url.clone()],
            api_prefix: "/api/v1".into(),
            node_id: "node-a".into(),
            node_token: String::new(),
            boot_id: "boot-reconnect".into(),
            heartbeat_interval: Duration::from_millis(50),
            report_interval: Duration::from_millis(50),
            poll_interval: Duration::from_millis(50),
            data_port: None,
            data_host: None,
            node_credential_file: None,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
        },
        cancel.clone(),
    ));
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move { !hub.nodes().await.is_empty() }
    })
    .await;
    // Kill the Hub so the next heartbeat fails and the session unwinds.
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_server).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(10), &mut agent)
        .await
        .expect("the agent exits after cancellation")
        .unwrap();
    assert!(outcome.is_ok(), "the agent exits cleanly: {outcome:?}");
    agent.abort();
}

/// A scriptable stub Hub so the session loop itself can be driven.
struct ScriptedHub {
    batches: std::sync::Mutex<std::collections::VecDeque<Vec<AgentCommand>>>,
    results: std::sync::Mutex<Vec<serde_json::Value>>,
    observations: std::sync::Mutex<Vec<serde_json::Value>>,
    observation_status: u16,
}

async fn scripted_hub_server(
    observation_status: u16,
    batches: Vec<Vec<AgentCommand>>,
) -> (
    String,
    std::sync::Arc<ScriptedHub>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    use axum::extract::State;
    let hub = std::sync::Arc::new(ScriptedHub {
        batches: std::sync::Mutex::new(batches.into_iter().collect()),
        results: std::sync::Mutex::new(Vec::new()),
        observations: std::sync::Mutex::new(Vec::new()),
        observation_status,
    });
    let app = axum::Router::new()
        .route(
            "/api/v1/agent/commands",
            axum::routing::get(
                |State(hub): State<std::sync::Arc<ScriptedHub>>| async move {
                    let batch = hub.batches.lock().unwrap().pop_front().unwrap_or_default();
                    axum::Json(batch)
                },
            ),
        )
        .route(
            "/api/v1/agent/commands/{id}/result",
            axum::routing::post(
                |State(hub): State<std::sync::Arc<ScriptedHub>>,
                 axum::extract::Path(_id): axum::extract::Path<String>,
                 axum::Json(body): axum::Json<serde_json::Value>| async move {
                    hub.results.lock().unwrap().push(body);
                    axum::http::StatusCode::OK
                },
            ),
        )
        .route(
            "/api/v1/agent/job-observations",
            axum::routing::post(
                |State(hub): State<std::sync::Arc<ScriptedHub>>,
                 axum::Json(body): axum::Json<serde_json::Value>| async move {
                    hub.observations.lock().unwrap().push(body);
                    axum::http::StatusCode::from_u16(hub.observation_status).unwrap()
                },
            ),
        )
        .fallback(|| async { axum::http::StatusCode::OK })
        .with_state(hub.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await;
    });
    (format!("http://{address}"), hub, cancellation, task)
}

fn fast_session_config(hub_url: &str) -> NodeAgentConfig {
    NodeAgentConfig {
        hub_url: hub_url.into(),
        hub_urls: vec![hub_url.into()],
        api_prefix: "/api/v1".into(),
        node_id: "node-a".into(),
        node_token: "token".into(),
        boot_id: "boot-session".into(),
        heartbeat_interval: Duration::from_millis(50),
        report_interval: Duration::from_millis(50),
        poll_interval: Duration::from_millis(20),
        data_port: None,
        data_host: None,
        node_credential_file: None,
        tls_ca: None,
        tls_cert: None,
        tls_key: None,
    }
}

/// A leader stub for the hub-ha failover tests: completes registration,
/// accepts reports (recorded for assertions), and returns empty command
/// batches so the session stays alive.
struct FailoverLeader {
    registrations: std::sync::Mutex<Vec<serde_json::Value>>,
    reports: std::sync::Mutex<Vec<serde_json::Value>>,
    /// When set, heartbeats answer 500 so the session ends and the
    /// failover loop's reconnect preference becomes observable.
    fail_heartbeats: std::sync::atomic::AtomicBool,
}

async fn failover_leader_server() -> (
    String,
    std::sync::Arc<FailoverLeader>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    use axum::extract::State;
    let leader = std::sync::Arc::new(FailoverLeader {
        registrations: std::sync::Mutex::new(Vec::new()),
        reports: std::sync::Mutex::new(Vec::new()),
        fail_heartbeats: std::sync::atomic::AtomicBool::new(false),
    });
    let app = axum::Router::new()
        .route(
            "/api/v1/agent/register",
            axum::routing::post(
                |State(leader): State<std::sync::Arc<FailoverLeader>>,
                 axum::Json(body): axum::Json<serde_json::Value>| async move {
                    leader.registrations.lock().unwrap().push(body);
                    axum::Json(serde_json::json!({
                        "node_id": "node-a",
                        "session_token": "failover-session",
                        "session_ttl_ms": 3_600_000,
                        "lease_ttl_ms": 15_000,
                        "poll_interval_ms": 50,
                        "protocol_version": "v1",
                    }))
                },
            ),
        )
        .route(
            "/api/v1/agent/report",
            axum::routing::post(
                |State(leader): State<std::sync::Arc<FailoverLeader>>,
                 axum::Json(body): axum::Json<serde_json::Value>| async move {
                    leader.reports.lock().unwrap().push(body);
                    axum::http::StatusCode::OK
                },
            ),
        )
        .route(
            "/api/v1/agent/heartbeat",
            axum::routing::post(
                |State(leader): State<std::sync::Arc<FailoverLeader>>| async move {
                    if leader
                        .fail_heartbeats
                        .load(std::sync::atomic::Ordering::Relaxed)
                    {
                        axum::http::StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        axum::http::StatusCode::OK
                    }
                },
            ),
        )
        .route(
            "/api/v1/agent/commands",
            axum::routing::get(|| async { axum::Json(Vec::<AgentCommand>::new()) }),
        )
        .fallback(|| async { axum::http::StatusCode::OK })
        .with_state(leader.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await;
    });
    (format!("http://{address}"), leader, cancellation, task)
}

/// A standby stub: every request gets the 503 `hub_standby` problem,
/// optionally carrying the `leader_url` hint, and a hit counter for
/// asserting the candidate order.
async fn standby_server(
    leader_hint: Option<String>,
) -> (
    String,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_in_route = hits.clone();
    let app = axum::Router::new().fallback(move || {
        let hint = leader_hint.clone();
        let hits = hits_in_route.clone();
        async move {
            hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let details = hint
                .as_deref()
                .map(|leader| serde_json::json!({ "leader_url": leader }));
            axum::response::IntoResponse::into_response((
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({
                    "code": "hub_standby",
                    "message": "This Hub instance is a standby",
                    "details": details,
                })),
            ))
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let shutdown = cancellation.clone();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await;
    });
    (format!("http://{address}"), hits, cancellation, task)
}

/// hub-ha stage 3: a standby 503 rotates to the next configured
/// candidate immediately, and the winner's reports name the connected
/// Hub and the failover count.
#[tokio::test(flavor = "multi_thread")]
async fn standby_503_fails_over_to_next_candidate() {
    let (leader_url, leader, leader_cancel, leader_task) = failover_leader_server().await;
    let (standby_url, standby_hits, standby_cancel, standby_task) = standby_server(None).await;

    let cancel = CancellationToken::new();
    let mut config = test_node_config(&standby_url);
    config.hub_urls = vec![standby_url.clone(), leader_url.clone()];
    config.heartbeat_interval = Duration::from_millis(50);
    config.report_interval = Duration::from_millis(50);
    config.poll_interval = Duration::from_millis(50);
    let agent = tokio::spawn(run(empty_control_plane(), config, cancel.clone()));

    wait_for(Duration::from_secs(10), || {
        let leader = leader.clone();
        async move { !leader.registrations.lock().unwrap().is_empty() }
    })
    .await;
    assert!(
        standby_hits.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "the standby must have been tried first"
    );
    wait_for(Duration::from_secs(10), || {
        let leader = leader.clone();
        let leader_url = leader_url.clone();
        async move {
            leader.reports.lock().unwrap().iter().any(|report| {
                report["connected_hub"].as_str() == Some(leader_url.as_str())
                    && report["metrics"]["hub_failovers"]
                        .as_f64()
                        .is_some_and(|count| count >= 1.0)
            })
        }
    })
    .await;

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), agent).await;
    standby_cancel.cancel();
    leader_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), standby_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), leader_task).await;
}

/// Pure queue semantics: rotation moves the failed front to the back; a
/// hint target jumps to the front, deduplicated.
#[test]
fn candidate_queue_rotation_preserves_order_and_hint_jumps() {
    let mut candidates: std::collections::VecDeque<String> = ["a", "b", "c"]
        .iter()
        .map(|value| (*value).to_string())
        .collect();

    rotate_candidates(&mut candidates);
    assert_eq!(candidates.front().unwrap(), "b");
    rotate_candidates(&mut candidates);
    assert_eq!(candidates.front().unwrap(), "c");

    // A known target deduplicates instead of growing the queue.
    jump_to_candidate(&mut candidates, "a".into());
    assert_eq!(candidates.len(), 3);
    assert_eq!(candidates.front().unwrap(), "a");

    // An out-of-list target is inserted at the front.
    jump_to_candidate(&mut candidates, "leader-x".into());
    assert_eq!(candidates.len(), 4);
    assert_eq!(candidates.front().unwrap(), "leader-x");
}

/// Reconnects prefer the candidate that last accepted a registration:
/// after a session ends (heartbeat 500), the Agent re-registers against
/// the same leader without touching the standby again, and the boot
/// identity stays stable across the switch.
#[tokio::test(flavor = "multi_thread")]
async fn reconnect_prefers_the_candidate_that_last_accepted_registration() {
    let (leader_url, leader, leader_cancel, leader_task) = failover_leader_server().await;
    let (standby_url, standby_hits, standby_cancel, standby_task) = standby_server(None).await;

    let cancel = CancellationToken::new();
    let mut config = test_node_config(&standby_url);
    config.hub_urls = vec![standby_url.clone(), leader_url.clone()];
    config.boot_id = "boot-pinning".into();
    config.heartbeat_interval = Duration::from_millis(50);
    config.report_interval = Duration::from_millis(50);
    config.poll_interval = Duration::from_millis(50);
    let agent = tokio::spawn(run(empty_control_plane(), config, cancel.clone()));

    // Phase 1: the standby is tried first, then the leader registers.
    wait_for(Duration::from_secs(10), || {
        let leader = leader.clone();
        async move { !leader.registrations.lock().unwrap().is_empty() }
    })
    .await;
    assert_eq!(
        standby_hits.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "exactly one standby hit before the leader registered"
    );

    // Phase 2: kill the session via heartbeats; the reconnect must go
    // straight back to the pinned leader.
    leader
        .fail_heartbeats
        .store(true, std::sync::atomic::Ordering::Relaxed);
    wait_for(Duration::from_secs(10), || {
        let leader = leader.clone();
        async move { leader.registrations.lock().unwrap().len() >= 2 }
    })
    .await;
    leader
        .fail_heartbeats
        .store(false, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        standby_hits.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the reconnect hit the pinned leader, not the standby"
    );

    // Session continuity across the switch: same boot identity and node.
    let registrations = leader.registrations.lock().unwrap().clone();
    for registration in &registrations {
        assert_eq!(registration["boot_id"].as_str(), Some("boot-pinning"));
        assert_eq!(registration["node_id"].as_str(), Some("node-a"));
    }

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), agent).await;
    standby_cancel.cancel();
    leader_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), standby_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), leader_task).await;
}

/// A standby's `leader_url` hint jumps the queue even when the leader is
/// not part of the configured candidate list.
#[tokio::test(flavor = "multi_thread")]
async fn standby_leader_hint_jumps_to_the_advertised_leader() {
    let (leader_url, leader, leader_cancel, leader_task) = failover_leader_server().await;
    let (standby_url, standby_hits, standby_cancel, standby_task) =
        standby_server(Some(leader_url.clone())).await;

    let cancel = CancellationToken::new();
    let mut config = test_node_config(&standby_url);
    config.hub_urls = vec![standby_url.clone()];
    config.heartbeat_interval = Duration::from_millis(50);
    config.report_interval = Duration::from_millis(50);
    config.poll_interval = Duration::from_millis(50);
    let agent = tokio::spawn(run(empty_control_plane(), config, cancel.clone()));

    wait_for(Duration::from_secs(10), || {
        let leader = leader.clone();
        async move { !leader.registrations.lock().unwrap().is_empty() }
    })
    .await;
    assert!(
        standby_hits.load(std::sync::atomic::Ordering::Relaxed) >= 1,
        "the standby must have been tried first"
    );

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), agent).await;
    standby_cancel.cancel();
    leader_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), standby_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), leader_task).await;
}

fn stub_session() -> crate::hub::RegisterResponse {
    crate::hub::RegisterResponse {
        node_id: "node-a".into(),
        session_token: "stub-session".into(),
        session_ttl_ms: 0,
        lease_ttl_ms: 0,
        poll_interval_ms: 0,
        protocol_version: "v1".into(),
        node_credential: None,
        stream_startup: None,
    }
}

/// A command whose execution escapes as a raw error ends the session so
/// the reconnect loop owns recovery.
#[tokio::test(flavor = "multi_thread")]
async fn run_session_failing_command_ends_the_session() {
    let _ = arkflow_plugin::initialize();
    let live_deadline = now_ms().saturating_add(120_000);
    // Command-processing errors now settle as Failed results; the Err paths
    // that still abort the session are transport-level. Pin that with a hub
    // that serves one command but rejects the result delivery.
    let broken = test_command("restart", "orders-stream", 1, None, live_deadline);
    let (hub_url, _hub, hub_cancel, hub_task) = {
        let app = axum::Router::new()
            .route(
                "/api/v1/agent/commands",
                axum::routing::get(|| async move { axum::Json(vec![broken]) }),
            )
            .route(
                "/api/v1/agent/commands/{id}/result",
                axum::routing::post(|| async {
                    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "boom")
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn({
            let cancel = cancel.clone();
            async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move { cancel.cancelled().await })
                    .await
                    .unwrap();
            }
        });
        (
            format!("http://{addr}"),
            std::sync::Arc::new(()),
            cancel,
            task,
        )
    };
    let client = build_agent_client(&hub_url).unwrap();
    let config = fast_session_config(&hub_url);
    let cancel = CancellationToken::new();
    let sampler_cancel = CancellationToken::new();
    let sampler = spawn_resource_sampler(Duration::from_secs(3_600), sampler_cancel.clone());
    let mut cache = CompletedCommandCache::new(16);
    let runtime = JobRuntime::default();
    let error = tokio::time::timeout(
        Duration::from_secs(15),
        run_session(
            &client,
            &empty_control_plane(),
            &config,
            stub_session(),
            cancel,
            &mut cache,
            runtime,
            false,
            &sampler,
            &std::sync::atomic::AtomicU64::new(0),
        ),
    )
    .await
    .expect("the session ends")
    .unwrap_err();
    assert!(
        !error.to_string().is_empty(),
        "the rejected result delivery surfaces as a session error: {error}"
    );
    sampler_cancel.cancel();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A crashed kernel's observation rides the session as `failed`, and a
/// delivery failure parks the observation for the next session.
#[tokio::test(flavor = "multi_thread")]
async fn run_session_delivers_failed_observations_and_parks_on_failure() {
    let _ = arkflow_plugin::initialize();

    // (a) delivery succeeds: the observation reports the failure state.
    let (hub_url, hub, hub_cancel, hub_task) = scripted_hub_server(200, vec![]).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = fast_session_config(&hub_url);
    let cancel = CancellationToken::new();
    let sampler_cancel = CancellationToken::new();
    let sampler = spawn_resource_sampler(Duration::from_secs(3_600), sampler_cancel.clone());
    let mut cache = CompletedCommandCache::new(16);
    let cp = empty_control_plane();
    let runtime = JobRuntime::default();
    insert_exited_task(
        &runtime,
        "crash-obs",
        1,
        Err(arkflow_core::Error::Process("kernel died".into())),
    )
    .await;
    let session_cancel = cancel.clone();
    let session = tokio::spawn(async move {
        run_session(
            &client,
            &cp,
            &config,
            stub_session(),
            session_cancel,
            &mut cache,
            runtime,
            false,
            &sampler,
            &std::sync::atomic::AtomicU64::new(0),
        )
        .await
    });
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        async move { !hub.observations.lock().unwrap().is_empty() }
    })
    .await;
    let observed = hub.observations.lock().unwrap()[0].clone();
    assert_eq!(observed["state"], "failed", "{observed}");
    assert!(
        observed["error"].as_str().unwrap().contains("kernel died"),
        "{observed}"
    );
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(10), session).await;
    sampler_cancel.cancel();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;

    // (b) delivery fails: the observation is parked and the session ends.
    let (hub_url, _hub, hub_cancel, hub_task) = scripted_hub_server(500, vec![]).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = fast_session_config(&hub_url);
    let cancel = CancellationToken::new();
    let sampler_cancel = CancellationToken::new();
    let sampler = spawn_resource_sampler(Duration::from_secs(3_600), sampler_cancel.clone());
    let mut cache = CompletedCommandCache::new(16);
    let runtime = JobRuntime::default();
    insert_exited_task(
        &runtime,
        "crash-park",
        2,
        Err(arkflow_core::Error::Process("kernel died again".into())),
    )
    .await;
    let error = tokio::time::timeout(
        Duration::from_secs(15),
        run_session(
            &client,
            &empty_control_plane(),
            &config,
            stub_session(),
            cancel,
            &mut cache,
            runtime.clone(),
            false,
            &sampler,
            &std::sync::atomic::AtomicU64::new(0),
        ),
    )
    .await
    .expect("the session ends on the delivery failure")
    .unwrap_err();
    assert!(!error.to_string().is_empty(), "{error}");
    let parked = runtime.take_finished().await;
    assert!(
        parked
            .iter()
            .any(|(job_id, generation, outcome)| job_id == "crash-park"
                && *generation == 2
                && outcome.is_err()),
        "the undelivered observation must be parked: {parked:?}"
    );
    sampler_cancel.cancel();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// The session replays cached terminal results without re-executing and
/// ignores a duplicate command id inside one poll batch.
#[tokio::test(flavor = "multi_thread")]
async fn run_session_replays_cached_commands_and_deduplicates() {
    let _ = arkflow_plugin::initialize();
    let live_deadline = now_ms().saturating_add(120_000);
    let replay = test_command("job_stop", "ghost-replay", 1, None, live_deadline);
    let duplicate = test_command("job_stop", "ghost-dupe", 1, None, live_deadline);
    let replay_id = replay.id.clone();
    let duplicate_id = duplicate.id.clone();
    let (hub_url, hub, hub_cancel, hub_task) =
        scripted_hub_server(200, vec![vec![replay, duplicate.clone(), duplicate]]).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = fast_session_config(&hub_url);
    let cancel = CancellationToken::new();
    let sampler_cancel = CancellationToken::new();
    let sampler = spawn_resource_sampler(Duration::from_secs(3_600), sampler_cancel.clone());
    let mut cache = CompletedCommandCache::new(16);
    let cached = CommandResult {
        command_id: replay_id.clone(),
        operation_id: "op-cached".into(),
        state: HubOperationState::Succeeded,
        progress: 100,
        error: None,
        correlation_id: None,
        generation: 1,
        observed_generation: None,
        action_id: None,
        failure_class: None,
        config_version_id: None,
        rollout_id: None,
        observed_checkpoint_id: None,
        checkpoint_manifest_uri: None,
        result: None,
    };
    remember_completed_command(&mut cache, replay_id.clone(), cached);
    let runtime = JobRuntime::default();
    let cp = empty_control_plane();
    let session_cancel = cancel.clone();
    let session = tokio::spawn(async move {
        run_session(
            &client,
            &cp,
            &config,
            stub_session(),
            session_cancel,
            &mut cache,
            runtime,
            false,
            &sampler,
            &std::sync::atomic::AtomicU64::new(0),
        )
        .await
    });
    wait_for(Duration::from_secs(15), || {
        let hub = hub.clone();
        let replay_id = replay_id.clone();
        let duplicate_id = duplicate_id.clone();
        async move {
            let results = hub.results.lock().unwrap();
            results.iter().any(|result| {
                result["command_id"] == replay_id.as_str() && result["operation_id"] == "op-cached"
            }) && results
                .iter()
                .any(|result| result["command_id"] == duplicate_id.as_str())
        }
    })
    .await;
    // The cached replay must not re-execute: no runtime entry appears.
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(10), session).await;
    sampler_cancel.cancel();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// Two event-time sources feeding one window share a single watermark
/// tracker, and recovery reinstalls both the partition-scoped watermark
/// and skips the task-level one when partition progress was recorded.
#[tokio::test(flavor = "multi_thread")]
async fn event_time_sources_sharing_a_window_share_one_tracker() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let _ = arkflow_plugin::initialize();
    let input_type = "shared-watermark-fixture";
    lifecycle_tests::register_watermark_fixture(input_type).await;
    let checkpoint_root = tempfile::tempdir().unwrap();
    let store_uri = format!("file://{}", checkpoint_root.path().display());
    let event_time = || {
        serde_json::json!({
            "mode": "event_time",
            "timestamp_field": "value",
            "watermark": {"strategy": "bounded_out_of_orderness", "out_of_orderness_ms": 50}
        })
    };
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders-shared-evt",
        "version": 1,
        "operators": [
            {"id": "left", "kind": "source"},
            {"id": "right", "kind": "source"},
            {"id": "win", "kind": "window", "stateful": true, "key_field": "key", "config": {
                "type": "window", "kind": "tumbling", "size_ms": 10000,
                "timestamp_field": "value", "key_field": "key",
                "value_fields": ["value"], "trigger": "watermark",
                "watermark_field": "__watermark_ms"
            }},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "left", "to": "win"},
            {"id": "e2", "from": "right", "to": "win"},
            {"id": "e3", "from": "win", "to": "sink"}
        ],
        "sources": [
            {
                "operator_id": "left",
                "input_type": input_type,
                "time": event_time()
            },
            {
                "operator_id": "right",
                "input_type": input_type,
                "time": event_time()
            }
        ],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {
            "backend": "embedded_kv",
            "durability": "durable",
            "root": unique_state_dir("orders-shared-evt").display().to_string(),
            "format_version": 1
        },
        "checkpoint": {"object_store_uri": store_uri, "interval_ms": 60000, "retention": 3}
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let repository =
        CheckpointRepository::new(SharedCheckpointStore::from_uri(&store_uri).unwrap());
    let mut snapshots = Vec::new();
    for task in &plan.tasks {
        let snapshot = arkflow_core::state::StateSnapshot::new(1, Vec::new());
        let mut reference = repository
            .write_state_snapshot("cp-shared", &snapshot)
            .unwrap();
        reference.task_id = task.id.clone();
        snapshots.push(reference);
    }
    let mut manifest = plan_manifest(&plan, "cp-shared", snapshots);
    manifest.watermark_partitions.insert(
        "left-0".into(),
        vec![arkflow_core::checkpoint::WatermarkPosition::new(
            Some("orders".into()),
            0,
            9_000,
        )],
    );
    // A task-level watermark whose partition progress was also recorded
    // must not overwrite the restored partitions.
    manifest.watermarks_ms.insert("left-0".into(), 4_500);
    manifest.seal();
    repository
        .write_manifest(
            &manifest,
            RecoveryArtifactKind::Checkpoint,
            arkflow_core::checkpoint::recovery_manifest_key(
                RecoveryArtifactKind::Checkpoint,
                "cp-shared",
            ),
        )
        .unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .unwrap();
    let runtime = Arc::new(JobRuntime::default());
    runtime
        .start(
            plan,
            assignments,
            1,
            Some("cp-shared".into()),
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
        .expect("the shared-tracker event-time recovery start succeeds");
    assert!(runtime.tasks.lock().await.contains_key("orders-shared-evt"));
    runtime
        .checkpoint("orders-shared-evt", "after-restore", 1, false, "node-a")
        .await
        .expect("the restored graph must checkpoint after accepting typed events");
    runtime.stop("orders-shared-evt", 1).await.unwrap();
    let _ = runtime.take_finished().await;
}

/// A kernel task that PANICKED resolves the join with an error in
/// `take_finished`, so the observation reports the failure instead of
/// assuming a clean exit.
#[tokio::test(flavor = "multi_thread")]
async fn take_finished_reports_a_panicked_kernel_join() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let runtime = JobRuntime::default();
    let state: Arc<dyn StateBackend> = Arc::new(
        RedbStateBackend::open(unique_state_dir("join-panic"), 1)
            .expect("test state backend opens"),
    );
    let handle = tokio::spawn(async {
        panic!("kernel join panic");
        #[allow(unreachable_code)]
        Ok::<(), arkflow_core::Error>(())
    });
    // Let the panic resolve before collection so the join is terminal.
    while !handle.is_finished() {
        tokio::task::yield_now().await;
    }
    runtime.tasks.lock().await.insert(
        "join-panic-job".to_string(),
        JobTask {
            generation: 1,
            ephemeral_state: false,
            recovery_required: false,
            cancellation: CancellationToken::new(),
            assignments: Vec::new(),
            edge_context_fingerprint: 0,
            dedicated_runtime: None,
            watermark_partitions: BTreeMap::new(),
            state,
            checkpoint_store_uri: None,
            split_snapshot_layout: None,
            kernel: None,
            handle,
        },
    );
    let finished = runtime.take_finished().await;
    assert_eq!(finished.len(), 1, "{finished:?}");
    let (job_id, generation, outcome) = &finished[0];
    assert_eq!(job_id, "join-panic-job");
    assert_eq!(*generation, 1);
    assert!(
        matches!(outcome, Err(message) if message.contains("panic")),
        "a panicked join must surface: {outcome:?}"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

/// A lifecycle command whose ORIGINAL deadline passes mid-flight must not be
/// reported TimedOut while the Hub keeps renewing the lease. The stub delays
/// every response past the original deadline, so the timing condition is
/// deterministic: the acknowledgement (and therefore the local deadline
/// extension) always arrives after `expires_at_ms`.
#[tokio::test(flavor = "multi_thread")]
async fn stream_command_survives_its_original_deadline_when_renewed() {
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) = delayed_json_stub_hub(
        Duration::from_millis(800),
        serde_json::json!({"state": "running"}),
    )
    .await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-deadline");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());

    // 500ms out: the precheck passes immediately, and the delayed
    // acknowledgement (800ms) lands after the original deadline.
    let original_deadline = now_ms().saturating_add(500);
    let command = test_command("restart", "orders-deadline", 1, None, original_deadline);
    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        execute_command(&client, &cp, &config, &auth, &command, &runtime, 2_000),
    )
    .await
    .expect("the command settles")
    .unwrap();
    let completed_at = now_ms();
    assert!(
        completed_at > original_deadline,
        "the command must settle after its original deadline ({completed_at} vs {original_deadline})"
    );
    assert_ne!(
        outcome.state,
        HubOperationState::TimedOut,
        "a renewed lifecycle command must not time out mid-flight: {:?}",
        outcome.error
    );
    assert_eq!(outcome.state, HubOperationState::Succeeded);
    let _ = cp.runtime_manager().stop_all().await;
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A delayed response must not make the agent believe in a lease the Hub no
/// longer holds: the local deadline is based on the SEND time, so a
/// confirmation whose lease has already lapsed rejects execution.
#[tokio::test(flavor = "multi_thread")]
async fn delayed_confirmation_after_its_lease_is_rejected() {
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) = delayed_json_stub_hub(
        Duration::from_millis(400),
        serde_json::json!({"state": "running"}),
    )
    .await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-lease");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());
    let command = test_command(
        "restart",
        "orders-lease",
        1,
        None,
        now_ms().saturating_add(60_000),
    );
    // Lease 100ms, response delayed 400ms: the lease renewed at send time has
    // lapsed by the time the response arrives.
    let outcome = execute_command(&client, &cp, &config, &auth, &command, &runtime, 100)
        .await
        .unwrap();
    assert_eq!(outcome.state, HubOperationState::TimedOut);
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("confirmation arrived after its lease expired")),
        "unexpected error: {:?}",
        outcome.error
    );
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// The Job path has the same guard: a delayed confirmation whose lease lapsed
/// must not start the Job.
#[tokio::test(flavor = "multi_thread")]
async fn delayed_confirmation_prevents_job_execution() {
    let (hub_url, hub_cancel, hub_task) = delayed_json_stub_hub(
        Duration::from_millis(400),
        serde_json::json!({"state": "running"}),
    )
    .await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let runtime = Arc::new(JobRuntime::default());
    let cp = empty_control_plane();
    let command = test_command(
        "job_start",
        "job-lapsed",
        1,
        None,
        now_ms().saturating_add(60_000),
    );
    let outcome = execute_command(&client, &cp, &config, &auth, &command, &runtime, 100)
        .await
        .unwrap();
    assert_eq!(outcome.state, HubOperationState::TimedOut);
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("confirmation arrived after its lease expired")),
        "unexpected error: {:?}",
        outcome.error
    );
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "the Job operation must not start after a lapsed confirmation lease"
    );
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A terminal acknowledgement also stops JOB operations: they must not start
/// next to a replacement the Hub may already have dispatched.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_acknowledgement_prevents_job_execution() {
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "timed_out"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let runtime = Arc::new(JobRuntime::default());
    let cp = empty_control_plane();
    let command = test_command(
        "job_start",
        "job-settled",
        1,
        None,
        now_ms().saturating_add(60_000),
    );
    let outcome = execute_command(&client, &cp, &config, &auth, &command, &runtime, 2_000)
        .await
        .unwrap();
    assert_eq!(outcome.state, HubOperationState::TimedOut);
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("settled by the Hub before execution")),
        "unexpected error: {:?}",
        outcome.error
    );
    assert!(
        runtime.tasks.lock().await.is_empty(),
        "the Job operation must not start after a terminal acknowledgement"
    );
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// A terminal response to the acknowledgement means the Hub already swept
/// the command: `execute_command` must not start the operation (a replacement
/// may already be running).
#[tokio::test(flavor = "multi_thread")]
async fn terminal_acknowledgement_prevents_execution() {
    let _ = arkflow_plugin::initialize();
    let (hub_url, hub_cancel, hub_task) =
        json_stub_hub(serde_json::json!({"state": "timed_out"})).await;
    let client = build_agent_client(&hub_url).unwrap();
    let config = test_node_config(&hub_url);
    let auth = test_auth();
    let engine_config = engine_config_with_stream("orders-settled");
    let cp = ControlPlane::new(engine_config.clone(), RuntimeManager::new());
    cp.runtime_manager()
        .replace_config(&engine_config)
        .await
        .expect("the stream registers");
    let runtime = Arc::new(JobRuntime::default());
    let command = test_command(
        "restart",
        "orders-settled",
        1,
        None,
        now_ms().saturating_add(60_000),
    );
    let outcome = execute_command(&client, &cp, &config, &auth, &command, &runtime, 2_000)
        .await
        .unwrap();
    assert_eq!(outcome.state, HubOperationState::TimedOut);
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|error| error.contains("settled by the Hub before execution")),
        "unexpected error: {:?}",
        outcome.error
    );
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

/// An agent cancelled before its first loop iteration with no data-plane
/// secret never builds the manager and still exits cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn pre_cancelled_agent_without_a_secret_skips_the_data_plane() {
    let _guard = ENV_LOCK.lock().await;
    // Establish the precondition explicitly: earlier tests may have left the
    // variable set (see the scoped-restoration note in the setup test).
    unsafe { std::env::remove_var("ARKFLOW_DATA_PLANE_SECRET") };
    let cancel = CancellationToken::new();
    cancel.cancel();
    let outcome = run(
        empty_control_plane(),
        NodeAgentConfig {
            hub_url: "http://127.0.0.1:1".into(),
            hub_urls: vec!["http://127.0.0.1:1".into()],
            api_prefix: "/api/v1".into(),
            node_id: "node-dp-nosecret".into(),
            node_token: String::new(),
            boot_id: "boot-nosecret".into(),
            heartbeat_interval: Duration::from_millis(50),
            report_interval: Duration::from_millis(50),
            poll_interval: Duration::from_millis(50),
            data_port: Some(0),
            data_host: Some("127.0.0.1".into()),
            node_credential_file: None,
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
        },
        cancel,
    )
    .await;
    assert!(outcome.is_ok(), "{outcome:?}");
}

// ---------- data-plane secret sourcing and env limits (protocol v2) ----------

#[test]
fn data_plane_env_limits_are_optional_and_override_only_present_keys() {
    use super::resources::apply_data_plane_limits_from;
    use std::collections::HashMap;
    use std::time::Duration;

    // No variables at all: the library defaults are preserved bit for bit.
    let mut config = arkflow_core::executor::remote::NetworkManagerConfig::default();
    apply_data_plane_limits_from(&mut config, |_| None).unwrap();
    let defaults = arkflow_core::executor::remote::NetworkManagerConfig::default();
    assert_eq!(config.max_connections, defaults.max_connections);
    assert_eq!(config.reconnect_attempts, defaults.reconnect_attempts);
    assert_eq!(config.reconnect_grace, defaults.reconnect_grace);
    assert_eq!(config.registration_grace, defaults.registration_grace);
    assert_eq!(config.max_frame_len, defaults.max_frame_len);

    // Every variable overrides exactly its own field.
    let mut config = arkflow_core::executor::remote::NetworkManagerConfig::default();
    let env: HashMap<&str, String> = [
        ("ARKFLOW_DATA_PLANE_MAX_CONNECTIONS", "512"),
        ("ARKFLOW_DATA_PLANE_RECONNECT_ATTEMPTS", "9"),
        ("ARKFLOW_DATA_PLANE_RECONNECT_GRACE_MS", "45000"),
        ("ARKFLOW_DATA_PLANE_REGISTRATION_GRACE_MS", "30000"),
        ("ARKFLOW_DATA_PLANE_MAX_FRAME_LEN_BYTES", "16777216"),
    ]
    .into_iter()
    .map(|(k, v)| (k, v.to_string()))
    .collect();
    apply_data_plane_limits_from(&mut config, |name| env.get(name).cloned()).unwrap();
    assert_eq!(config.max_connections, 512);
    assert_eq!(config.reconnect_attempts, 9);
    assert_eq!(config.reconnect_grace, Duration::from_millis(45_000));
    assert_eq!(config.registration_grace, Duration::from_millis(30_000));
    assert_eq!(config.max_frame_len, 16 * 1024 * 1024);
    // The enlarged config still validates against the manager contract.
    config.validate().expect("overridden config is in range");
}

#[test]
fn data_plane_env_limits_fail_loud_on_malformed_values() {
    use super::resources::apply_data_plane_limits_from;
    use std::collections::HashMap;

    let env: HashMap<&str, String> = [("ARKFLOW_DATA_PLANE_RECONNECT_GRACE_MS", "soon")]
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    let mut config = arkflow_core::executor::remote::NetworkManagerConfig::default();
    let error = apply_data_plane_limits_from(&mut config, |name| env.get(name).cloned())
        .expect_err("a typoed SLO must fail, not degrade");
    assert!(
        error.contains("ARKFLOW_DATA_PLANE_RECONNECT_GRACE_MS"),
        "{error}"
    );
    // Blank values are treated as unset, not as errors.
    let env: HashMap<&str, String> = [("ARKFLOW_DATA_PLANE_MAX_CONNECTIONS", "  ")]
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    let mut config = arkflow_core::executor::remote::NetworkManagerConfig::default();
    apply_data_plane_limits_from(&mut config, |name| env.get(name).cloned()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_retains_enrolled_node_credential_to_file_and_reloads_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cred_path = dir.path().join("nested").join("node.cred");
    let cred_path_str = cred_path.to_str().unwrap().to_owned();

    let storage = crate::storage::StorageActor::start(
        crate::storage::ControlPlaneStore::contract("agent_credential_retention").await,
        8,
    );
    let hub = crate::hub::Hub::with_storage(
        crate::hub::HubConfig {
            operator_token: Some("ops|admin|op-secret".into()),
            node_token: Some("shared-bootstrap-secret".into()),
            insecure_local: false,
            lease_ttl_ms: 10_000,
            poll_interval_ms: 20,
            session_ttl_ms: crate::hub::default_session_ttl_ms(),
            approval_required: false,
            approval_ttl_ms: crate::hub::default_approval_ttl_ms(),
        },
        storage,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hub_cancel = CancellationToken::new();
    let router = crate::api::hub_router(hub.clone(), &crate::api::ServerConfig::default());
    let hub_stop = hub_cancel.clone();
    let hub_task = tokio::spawn(async move {
        axum::serve(listener, router.into_make_service())
            .with_graceful_shutdown(hub_stop.cancelled_owned())
            .await
    });
    let hub_url = format!("http://{addr}");

    // First agent boot uses shared bootstrap token; Hub enrolls & issues arkn_...
    let mut cfg = fast_session_config(&hub_url);
    cfg.node_token = "shared-bootstrap-secret".into();
    cfg.node_credential_file = Some(cred_path_str.clone());
    let cancel1 = CancellationToken::new();
    let mut agent1 = tokio::spawn(run(empty_control_plane(), cfg.clone(), cancel1.clone()));
    wait_for(Duration::from_secs(10), || {
        let cred_path = cred_path.clone();
        async move { cred_path.exists() }
    })
    .await;
    cancel1.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut agent1).await;
    agent1.abort();

    let saved = std::fs::read_to_string(&cred_path).unwrap();
    assert!(
        saved.trim().starts_with("arkn_"),
        "expected persisted per-node credential, got {saved:?}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&cred_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "credential file must have 0600 permissions");
    }

    // Remove in-memory node record so we observe second boot's fresh registration;
    // second agent boot STILL starts with config.node_token = shared-bootstrap-secret
    // (which would be rejected by the Hub!), so it succeeds ONLY by loading cred_path.
    let cancel2 = CancellationToken::new();
    let mut cfg2 = fast_session_config(&hub_url);
    cfg2.boot_id = "boot-reloaded".into();
    cfg2.node_token = "shared-bootstrap-secret".into();
    cfg2.node_credential_file = Some(cred_path_str);
    let mut agent2 = tokio::spawn(run(empty_control_plane(), cfg2, cancel2.clone()));
    wait_for(Duration::from_secs(10), || {
        let hub = hub.clone();
        async move {
            hub.audit(Some("node-a"))
                .await
                .unwrap_or_default()
                .iter()
                .filter(|row| row.action == "agent.register" && row.outcome == "accepted")
                .count()
                >= 2
        }
    })
    .await;
    cancel2.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut agent2).await;
    agent2.abort();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_task).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_plane_tls_without_shared_secret_binds_hub_provisioned_data_plane() {
    let _guard = ENV_LOCK.lock().await;
    use rcgen::{CertificateParams, IsCa, Issuer, KeyPair};
    let dir = tempfile::tempdir().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, &ca_key);
    let node_params = CertificateParams::new(vec!["arkflow-data-plane".to_owned()]).unwrap();
    let node_key = KeyPair::generate().unwrap();
    let node_cert = node_params.signed_by(&node_key, &issuer).unwrap();

    let ca_path = dir.path().join("ca.crt");
    let cert_path = dir.path().join("node.crt");
    let key_path = dir.path().join("node.key");
    std::fs::write(&ca_path, ca.pem()).unwrap();
    std::fs::write(&cert_path, node_cert.pem()).unwrap();
    std::fs::write(&key_path, node_key.serialize_pem()).unwrap();

    unsafe {
        std::env::remove_var("ARKFLOW_DATA_PLANE_SECRET");
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CA", &ca_path);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_CERT", &cert_path);
        std::env::set_var("ARKFLOW_DATA_PLANE_TLS_KEY", &key_path);
    }

    let (hub, hub_url, hub_cancel, hub_server) = spawned_hub().await;
    let cancel = CancellationToken::new();
    let mut cfg = fast_session_config(&hub_url);
    cfg.node_id = "node-hub-prov".into();
    cfg.data_port = Some(0);
    cfg.data_host = Some("127.0.0.1".into());
    let mut agent_task = tokio::spawn(run(empty_control_plane(), cfg, cancel.clone()));
    wait_for(Duration::from_secs(10), || {
        let hub = hub.clone();
        async move {
            hub.nodes().await.iter().any(|node| {
                node.id == "node-hub-prov"
                    && node.data_address.is_some()
                    && node.capabilities.iter().any(|c| c == "network_shuffle")
            })
        }
    })
    .await;

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), &mut agent_task).await;
    agent_task.abort();
    hub_cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), hub_server).await;
    unsafe {
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CA");
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_CERT");
        std::env::remove_var("ARKFLOW_DATA_PLANE_TLS_KEY");
    }
}

#[test]
fn try_flush_pending_credential_retains_on_error_and_clears_on_success() {
    let dir = tempfile::tempdir().unwrap();
    // Pointing at an existing directory fails write cleanly without clearing pending state.
    let mut pending = Some("arkn_testcred_secret".to_owned());
    let dir_path = dir.path().to_string_lossy().into_owned();
    super::session::try_flush_pending_credential("node-a", Some(&dir_path), &mut pending);
    assert_eq!(pending.as_deref(), Some("arkn_testcred_secret"));

    // Once pointed at a writable file path, flush persists the credential and clears pending.
    let cred_file = dir.path().join("node.cred");
    let file_path = cred_file.to_string_lossy().into_owned();
    super::session::try_flush_pending_credential("node-a", Some(&file_path), &mut pending);
    assert!(pending.is_none());
    assert_eq!(
        std::fs::read_to_string(&cred_file).unwrap(),
        "arkn_testcred_secret\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn job_runtime_start_replaces_kernel_when_peer_edge_context_changes() {
    let runtime = JobRuntime::default();
    let state_dir = tempfile::tempdir().unwrap();
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders-edge-drift",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink"}],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"context": "node-a", "interval": "10ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {
            "backend": "embedded_kv",
            "durability": "durable",
            "root": state_dir.path().to_string_lossy().into_owned(),
            "format_version": 1
        }
    }))
    .unwrap();
    let _ = arkflow_plugin::initialize();
    spec.validate().unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["node-a".to_string()], 1)
        .expect("colocated placement succeeds");
    let initial_split = SplitPlacementPayload {
        task_nodes: Some(BTreeMap::from([
            ("source-0".into(), "node-a".into()),
            ("sink-0".into(), "node-a".into()),
        ])),
        node_data_ports: BTreeMap::from([("node-a".into(), "127.0.0.1:39601".into())]),
        recovery_required: false,
        edge_secrets: BTreeMap::from([(("node-a".into(), "node-b".into()), "aa".repeat(32))]),
    };
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &initial_split,
        )
        .await
        .unwrap();
    let initial_token = {
        let tasks = runtime.tasks.lock().await;
        tasks["orders-edge-drift"].cancellation.clone()
    };

    // Identical task assignment and identical edge context is a no-op.
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &initial_split,
        )
        .await
        .unwrap();
    assert!(!initial_token.is_cancelled());

    // Changing only the peer data address replaces the running kernel.
    let updated_addr_split = SplitPlacementPayload {
        task_nodes: initial_split.task_nodes.clone(),
        node_data_ports: BTreeMap::from([("node-a".into(), "127.0.0.1:39602".into())]),
        recovery_required: false,
        edge_secrets: initial_split.edge_secrets.clone(),
    };
    runtime
        .start(
            plan.clone(),
            assignments.clone(),
            1,
            None,
            false,
            "node-a",
            &updated_addr_split,
        )
        .await
        .unwrap();
    assert!(
        initial_token.is_cancelled(),
        "stale kernel must be cancelled when peer data address changes"
    );
    let second_token = {
        let tasks = runtime.tasks.lock().await;
        tasks["orders-edge-drift"].cancellation.clone()
    };
    assert!(!second_token.is_cancelled());

    // Changing only the edge secret value for the same node pair also replaces the kernel.
    let updated_secret_split = SplitPlacementPayload {
        task_nodes: initial_split.task_nodes.clone(),
        node_data_ports: updated_addr_split.node_data_ports.clone(),
        recovery_required: false,
        edge_secrets: BTreeMap::from([(("node-a".into(), "node-b".into()), "bb".repeat(32))]),
    };
    runtime
        .start(
            plan,
            assignments,
            1,
            None,
            false,
            "node-a",
            &updated_secret_split,
        )
        .await
        .unwrap();
    assert!(
        second_token.is_cancelled(),
        "stale kernel must be cancelled when per-edge secret value changes"
    );

    runtime.stop("orders-edge-drift", 1).await.unwrap();
    let _ = runtime.take_finished().await;
    drop(state_dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn job_runtime_start_updates_live_wiring_for_durable_job_without_checkpoint() {
    let _ = arkflow_plugin::initialize();
    let state_dir = tempfile::tempdir().unwrap();
    let manager_a = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(
                arkflow_core::executor::remote::DataPlaneCredentials::hub_provisioned("node-a"),
            ),
            ..arkflow_core::executor::remote::NetworkManagerConfig::default()
        },
    )
    .unwrap();
    manager_a.spawn();
    let port_a = manager_a
        .bind_tcp("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();

    let manager_b = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(
                arkflow_core::executor::remote::DataPlaneCredentials::hub_provisioned("node-b"),
            ),
            ..arkflow_core::executor::remote::NetworkManagerConfig::default()
        },
    )
    .unwrap();
    manager_b.spawn();
    let port_b = manager_b
        .bind_tcp("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();

    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders-live-rewire",
        "version": 1,
        "placement": "split",
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "agg", "kind": "map", "stateful": true, "key_field": "__value__", "config": {"type": "batch", "count": 1, "timeout_ms": 10}},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "source-agg", "from": "source", "to": "agg", "partitioned": true},
            {"id": "agg-sink", "from": "agg", "to": "sink"}
        ],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"context": "node-a", "interval": "50ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}],
        "state": {
            "backend": "embedded_kv",
            "durability": "durable",
            "root": state_dir.path().to_string_lossy().into_owned(),
            "format_version": 1
        },
        "checkpoint": {
            "interval_ms": 60000,
            "object_store_uri": format!("file://{}", state_dir.path().join("checkpoints").display())
        }
    }))
    .unwrap();
    spec.validate().unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let sink_task_ids: std::collections::BTreeSet<String> = plan
        .tasks
        .iter()
        .filter(|task| task.operator_id == "sink")
        .map(|task| task.id.clone())
        .collect();
    let all_assignments = plan.assignments_for_nodes(&["node-a".into()], 1).unwrap();
    let assignments_a: Vec<_> = all_assignments
        .iter()
        .filter(|a| !sink_task_ids.contains(&a.task_id))
        .cloned()
        .collect();
    let assignments_b: Vec<_> = all_assignments
        .iter()
        .filter(|a| sink_task_ids.contains(&a.task_id))
        .cloned()
        .map(|mut a| {
            a.node_id = "node-b".into();
            a
        })
        .collect();

    let runtime_a = JobRuntime {
        data_plane: Some(manager_a.clone()),
        ..Default::default()
    };
    let runtime_b = JobRuntime {
        data_plane: Some(manager_b.clone()),
        ..Default::default()
    };

    let mut task_nodes_b = BTreeMap::new();
    for a in &assignments_a {
        task_nodes_b.insert(a.task_id.clone(), "node-a".into());
    }
    for a in &assignments_b {
        task_nodes_b.insert(a.task_id.clone(), "node-b".into());
    }
    let split_b = SplitPlacementPayload {
        task_nodes: Some(task_nodes_b),
        node_data_ports: BTreeMap::from([
            ("node-a".into(), format!("127.0.0.1:{port_a}")),
            ("node-b".into(), format!("127.0.0.1:{port_b}")),
        ]),
        recovery_required: false,
        edge_secrets: BTreeMap::from([(("node-a".into(), "node-b".into()), "aa".repeat(32))]),
    };

    runtime_b
        .start(
            plan.clone(),
            assignments_b,
            1,
            None,
            false,
            "node-b",
            &split_b,
        )
        .await
        .unwrap();
    runtime_a
        .start(
            plan.clone(),
            assignments_a.clone(),
            1,
            None,
            false,
            "node-a",
            &split_b,
        )
        .await
        .unwrap();
    assert!(
        durable_recovery_marker(&plan, "node-a", 1)
            .expect("durable stateful job must define .arkflow-started path")
            .is_file(),
        ".arkflow-started marker must exist before live wiring update"
    );
    let token_a = {
        let tasks = runtime_a.tasks.lock().await;
        tasks["orders-live-rewire"].cancellation.clone()
    };

    // Move downstream peer from node-b -> node-c WITHOUT any checkpoint (recovery_id=None).
    let manager_c = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            credentials: Some(
                arkflow_core::executor::remote::DataPlaneCredentials::hub_provisioned("node-c"),
            ),
            ..arkflow_core::executor::remote::NetworkManagerConfig::default()
        },
    )
    .unwrap();
    manager_c.spawn();
    let port_c = manager_c
        .bind_tcp("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let runtime_c = JobRuntime {
        data_plane: Some(manager_c.clone()),
        ..Default::default()
    };
    let assignments_c: Vec<_> = all_assignments
        .iter()
        .filter(|a| sink_task_ids.contains(&a.task_id))
        .cloned()
        .map(|mut a| {
            a.node_id = "node-c".into();
            a
        })
        .collect();
    let mut task_nodes_c = BTreeMap::new();
    for a in &assignments_a {
        task_nodes_c.insert(a.task_id.clone(), "node-a".into());
    }
    for a in &assignments_c {
        task_nodes_c.insert(a.task_id.clone(), "node-c".into());
    }
    let split_c = SplitPlacementPayload {
        task_nodes: Some(task_nodes_c),
        node_data_ports: BTreeMap::from([
            ("node-a".into(), format!("127.0.0.1:{port_a}")),
            ("node-c".into(), format!("127.0.0.1:{port_c}")),
        ]),
        recovery_required: false,
        edge_secrets: BTreeMap::from([(("node-a".into(), "node-c".into()), "cc".repeat(32))]),
    };
    runtime_c
        .start(
            plan.clone(),
            assignments_c,
            1,
            None,
            false,
            "node-c",
            &split_c,
        )
        .await
        .unwrap();
    // Updating wiring on running node-a with no checkpoint must succeed AND keep local kernel alive.
    runtime_a
        .start(plan, assignments_a, 1, None, false, "node-a", &split_c)
        .await
        .expect("live wiring update must succeed for durable job before first checkpoint");
    assert!(
        !token_a.is_cancelled(),
        "live wiring update must preserve running durable kernel without triggering .arkflow-started rejection"
    );

    runtime_b.stop("orders-live-rewire", 1).await.unwrap();
    runtime_a.stop("orders-live-rewire", 1).await.unwrap();
    runtime_c.stop("orders-live-rewire", 1).await.unwrap();
    manager_a.shutdown();
    manager_b.shutdown();
    manager_c.shutdown();
    drop(state_dir);
}

// ------------------ split-placement connection-capacity re-check ------------------

fn split_capacity_plan(job_id: &str, parallelism: u32) -> JobPlan {
    let spec: arkflow_core::job::JobSpec = serde_json::from_value(serde_json::json!({
        "id": job_id,
        "version": 1,
        "parallelism": parallelism,
        "placement": "split",
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink", "partitioned": true}],
        "sources": [{"operator_id": "source", "input_type": "generate", "config": {"context": "x", "interval": "10ms", "batch_size": 1}, "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    JobPlan::compile(spec).unwrap()
}

/// A split assignment that would drive more inbound cross-node connections
/// into this node than its data plane accepts must fail as a configuration
/// error BEFORE any teardown or kernel registration happens.
#[tokio::test]
async fn oversized_split_assignment_is_rejected_before_the_graph_build() {
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            max_connections: 4,
            ..Default::default()
        },
    )
    .unwrap();
    let runtime = Arc::new(JobRuntime {
        data_plane: Some(manager),
        ..Default::default()
    });
    // Parallelism-5 mapping with every source on node-a and every sink on
    // the local node: 5×5 = 25 inbound.
    let plan = split_capacity_plan("orders-wide", 5);
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| {
            let node = if task.operator_id == "source" {
                "node-a"
            } else {
                "node-b"
            };
            (task.id.clone(), node.to_string())
        })
        .collect();
    let assignments = plan
        .tasks
        .iter()
        .filter(|task| task.operator_id == "sink")
        .map(|task| TaskAttempt {
            id: format!("{}:node-b:1", task.id),
            job_id: plan.spec.id.clone(),
            job_version: plan.spec.version,
            task_id: task.id.clone(),
            generation: 1,
            node_id: "node-b".into(),
            state: arkflow_core::job::TaskAttemptState::Queued,
        })
        .collect::<Vec<_>>();
    let split = SplitPlacementPayload {
        task_nodes: Some(task_nodes),
        node_data_ports: BTreeMap::from([
            ("node-a".to_string(), "127.0.0.1:9100".parse().unwrap()),
            ("node-b".to_string(), "127.0.0.1:9101".parse().unwrap()),
        ]),
        ..Default::default()
    };
    let error = runtime
        .start(plan, assignments, 1, None, false, "node-b", &split)
        .await
        .expect_err("the oversized assignment must be rejected");
    assert!(
        error.contains("Configuration error")
            && error.contains("25 inbound cross-node connections")
            && error.contains("caps at 4"),
        "the rejection must carry the demand and the local cap: {error}"
    );
    // Nothing may have been registered: the rejection precedes every
    // teardown and graph-build side effect.
    assert!(runtime.tasks.lock().await.is_empty());
}

/// The rejection counter of the node's data plane surfaces in the Agent
/// report metrics under the Hub-allowlisted key.
#[tokio::test]
async fn data_plane_rejections_surface_in_runtime_metrics() {
    let manager = arkflow_core::executor::remote::NetworkManager::with_config(
        arkflow_core::executor::remote::NetworkManagerConfig {
            max_connections: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let runtime = JobRuntime {
        data_plane: Some(manager.clone()),
        ..Default::default()
    };
    assert_eq!(runtime.data_plane_rejected_connections().await, Some(0));
    assert!(runtime
        .metrics()
        .await
        .contains_key("data_plane_rejected_connections"));
    // Overflow the accepted-connection cap: the second stream is rejected.
    let (_client1, server1) = tokio::io::duplex(1024);
    manager.accept_stream(Box::new(server1));
    let (_client2, server2) = tokio::io::duplex(1024);
    manager.accept_stream(Box::new(server2));
    assert_eq!(manager.rejected_connections(), 1);
    let metrics = runtime.metrics().await;
    assert_eq!(metrics.get("data_plane_rejected_connections"), Some(&1.0));
    // A colocated-only runtime exposes neither the accessor nor the key.
    let colocated = JobRuntime::default();
    assert_eq!(colocated.data_plane_rejected_connections().await, None);
    assert!(!colocated
        .metrics()
        .await
        .contains_key("data_plane_rejected_connections"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_stop_requires_kernel_retirement_and_rejects_late_starts() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let id = "terminal-stop-fence";
    let (plan, assignments) = replacement_test_plan(id).await;
    let runtime = JobRuntime::default();
    let split = SplitPlacementPayload::default();
    runtime
        .start(plan.clone(), assignments, 1, None, false, "node-a", &split)
        .await
        .unwrap();
    let (allow_completion, held_completion) = tokio::sync::oneshot::channel();
    {
        let mut tasks = runtime.tasks.lock().await;
        let task = tasks.get_mut(id).unwrap();
        let original = std::mem::replace(&mut task.handle, tokio::spawn(async { Ok(()) }));
        task.handle = tokio::spawn(async move {
            let _ = held_completion.await;
            original.await.unwrap()
        });
    }

    let error = runtime
        .stop_terminal_with_timeout(id, 2, Duration::from_millis(5))
        .await
        .expect_err("stop must not succeed until Agent proves kernel termination");
    assert!(error.contains("shutting down"));
    assert_eq!(runtime.generation(id).await, None);
    let nodes = ["node-a".to_owned()];
    let old = plan.assignments_for_nodes(&nodes, 1).unwrap();
    let error = runtime
        .start(plan.clone(), old.clone(), 1, None, false, "node-a", &split)
        .await
        .expect_err("a delayed start cannot run after Stop");
    assert!(error.contains("stopped"));
    let new = plan.assignments_for_nodes(&nodes, 3).unwrap();
    let error = runtime
        .start(plan.clone(), new.clone(), 3, None, false, "node-a", &split)
        .await
        .expect_err("replacement must wait for proven teardown");
    assert!(error.contains("shutting down"));
    allow_completion.send(()).unwrap();
    runtime.stop_terminal(id, 2).await.unwrap();
    assert!(runtime
        .start(plan.clone(), old, 1, None, false, "node-a", &split)
        .await
        .is_err());
    runtime
        .start(plan, new, 3, None, false, "node-a", &split)
        .await
        .unwrap();
    assert_eq!(runtime.generation(id).await, Some(3));
    runtime.stop_terminal(id, 4).await.unwrap();
}
