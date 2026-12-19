//! Deterministic interleavings at the boundaries between start, poll and stop.
use super::*;
use arkflow_core::executor::remote::{
    DataPlaneCredentials, NetworkManager, NetworkManagerConfig, PeerExpectation, Quad,
};
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatchRef};
use std::sync::Mutex;
use tokio::sync::{oneshot, Barrier};

/// Fail at connect (before readiness) or on the first read (after readiness).
#[derive(Clone)]
enum ProbeSource {
    ConnectFailure(Arc<Barrier>),
    ReadFailure,
    Idle,
    OneBatch(Arc<Mutex<Option<MessageBatchRef>>>),
}

impl InputBuilder for ProbeSource {
    fn build(
        &self,
        _: Option<&str>,
        _: &Option<serde_json::Value>,
        _: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let input = match self {
            Self::OneBatch(initial) => {
                Self::OneBatch(Arc::new(Mutex::new(initial.lock().unwrap().clone())))
            }
            _ => self.clone(),
        };
        Ok(Arc::new(input))
    }
}

#[async_trait::async_trait]
impl Input for ProbeSource {
    async fn connect(&self) -> Result<(), Error> {
        if let Self::ConnectFailure(gate) = self {
            gate.wait().await;
            gate.wait().await;
            return Err(Error::Process("connect failed before readiness".into()));
        }
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        if matches!(self, Self::ReadFailure) {
            return Err(Error::Process("read failed after readiness".into()));
        }
        if let Self::OneBatch(initial) = self {
            if let Some(batch) = initial.lock().unwrap().take() {
                return Ok((batch, Arc::new(NoopAck)));
            }
        }
        std::future::pending().await
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// The Agent's raw generator supplies only __value__. The watermark test
/// needs real key and integer timestamp columns, and wants both inputs
/// to stay live after the event rather than racing EOF with the checkpoint.
pub(super) async fn register_watermark_fixture(name: &str) {
    let codec = arkflow_core::codec::CodecConfig {
        codec_type: "json".into(),
        ..Default::default()
    }
    .build(&arkflow_core::Resource {
        temporary: Default::default(),
        input_names: Default::default(),
    })
    .unwrap();
    let row = codec
        .decode(vec![br#"{"key":"orders","value":9200}"#.to_vec()])
        .await
        .unwrap()
        .into_arc();
    register_input_builder(
        name,
        Arc::new(ProbeSource::OneBatch(Arc::new(Mutex::new(Some(row))))),
    )
    .unwrap();
}

fn idle_job(id: &str, store: &std::path::Path) -> JobPlan {
    let mut plan = install_test_plan(id, store, true);
    let name = format!("{id}-idle");
    register_input_builder(&name, Arc::new(ProbeSource::Idle)).unwrap();
    plan.spec.sources[0].input_type = name;
    plan
}

async fn launch(
    runtime: JobRuntime,
    plan: JobPlan,
    recovery: Option<String>,
) -> Result<(), String> {
    let assignments = plan.assignments_for_nodes(&["node-a".into()], 1).unwrap();
    runtime
        .start(
            plan,
            assignments,
            1,
            recovery,
            false,
            "node-a",
            &SplitPlacementPayload::default(),
        )
        .await
}

async fn wait_for(gate: &Barrier) {
    tokio::time::timeout(Duration::from_secs(5), gate.wait())
        .await
        .expect("startup reached rendezvous");
}

fn routed_runtime() -> JobRuntime {
    JobRuntime {
        data_plane: Some(
            NetworkManager::with_config(NetworkManagerConfig {
                credentials: Some(DataPlaneCredentials::new("node-a", "test").unwrap()),
                ..Default::default()
            })
            .unwrap(),
        ),
        ..Default::default()
    }
}

fn route(
    runtime: &JobRuntime,
    id: &str,
) -> flume::Receiver<arkflow_core::executor::envelope::Envelope> {
    let (tx, rx) = flume::bounded(1);
    runtime
        .data_plane
        .as_ref()
        .unwrap()
        .register_inbound_for_session(
            Quad {
                src_op: 1,
                src_subtask: 0,
                dst_op: 2,
                dst_subtask: 0,
            },
            tx,
            PeerExpectation {
                source_node: "node-b".into(),
                job_id: id.into(),
                generation: 1,
            },
        )
        .unwrap();
    rx
}

#[tokio::test]
async fn failed_start_after_completion_poll_allows_retry_and_respects_a_new_owner() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    for (id, successor) in [
        ("poll-before-rollback", false),
        ("successor-before-rollback", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let valid = idle_job(id, dir.path());
        let marker = durable_recovery_marker(&valid, "node-a", 1).unwrap();
        let mut failing = valid.clone();
        let gate = Arc::new(Barrier::new(2));
        register_input_builder(id, Arc::new(ProbeSource::ConnectFailure(gate.clone()))).unwrap();
        failing.spec.sources[0].input_type = id.into();
        let runtime = routed_runtime();
        let start = tokio::spawn(launch(runtime.clone(), failing, None));
        wait_for(&gate).await;
        // Reproduce the poll between startup cancellation and rollback.
        runtime.tasks.lock().await[id].cancellation.cancel();
        tokio::time::timeout(Duration::from_secs(5), async {
            while runtime.generation(id).await.is_some() {
                assert!(runtime.take_finished().await.is_empty());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("poll collected the cancelled placeholder");
        if successor {
            insert_exited_task(&runtime, id, 1, Ok(())).await;
            std::fs::write(&marker, b"successor").unwrap();
        }
        let inbound = route(&runtime, id);
        wait_for(&gate).await;
        let error = start.await.unwrap().unwrap_err();
        assert!(error.contains("connect failed before readiness"), "{error}");
        if successor {
            assert_eq!(std::fs::read(&marker).unwrap(), b"successor");
            assert!(!inbound.is_disconnected());
        } else {
            assert!(
                !marker.exists(),
                "first start left a false recovery requirement"
            );
            assert!(inbound.is_disconnected());
            launch(runtime.clone(), valid, None)
                .await
                .expect("same generation retry");
        }
        runtime.stop(id, 1).await.unwrap();
        assert!(inbound.is_disconnected());
    }
}

#[tokio::test]
async fn failed_recovery_cannot_remove_an_existing_marker() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "preserve-recovery-marker";
    let runtime = JobRuntime::default();
    let plan = idle_job(id, dir.path());
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    launch(runtime.clone(), plan.clone(), None).await.unwrap();
    runtime
        .checkpoint(id, "cut", 1, false, "node-a")
        .await
        .unwrap();
    let task_ids = plan.tasks.iter().map(|t| t.id.clone()).collect::<Vec<_>>();
    runtime
        .aggregate_checkpoint(id, "cut", 1, false, &["node-a".into()], &task_ids)
        .await
        .unwrap();
    runtime.stop(id, 1).await.unwrap();
    assert!(marker.is_file());
    let mut bad = plan.clone();
    bad.spec.sources[0].input_type = "no-such-input".into();
    let err = launch(runtime.clone(), bad, Some("cut".into()))
        .await
        .unwrap_err();
    assert!(err.contains("input"), "{err}");
    assert!(
        marker.is_file(),
        "recovery must not roll back an older marker"
    );
    assert!(launch(runtime, plan, None)
        .await
        .unwrap_err()
        .contains("requires recovery"));
}

#[tokio::test]
async fn kernel_cancelling_before_install_preserves_its_cause() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "self-cancel-before-install";
    let mut plan = install_test_plan(id, dir.path(), true);
    let marker = durable_recovery_marker(&plan, "node-a", 1).unwrap();
    register_input_builder(id, Arc::new(ProbeSource::ReadFailure)).unwrap();
    plan.spec.sources[0].input_type = id.into();
    let gate = Arc::new(Barrier::new(2));
    let runtime = JobRuntime {
        install_gate: Some(gate.clone()),
        ..Default::default()
    };
    let start = tokio::spawn(launch(runtime.clone(), plan, None));
    wait_for(&gate).await;
    let token = runtime.tasks.lock().await[id].cancellation.clone();
    tokio::time::timeout(Duration::from_secs(5), token.cancelled())
        .await
        .expect("kernel cancelled its start");
    wait_for(&gate).await;
    let error = start.await.unwrap().unwrap_err();
    assert!(error.contains("read failed after readiness"), "{error}");
    assert!(
        marker.is_file(),
        "possible post-readiness writes must stay fenced"
    );
    assert!(runtime.tasks.lock().await.is_empty());
}

async fn pending_stop(
    runtime: &JobRuntime,
    id: &str,
    dedicated: bool,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    insert_exited_task(runtime, id, 1, Ok(())).await;
    let (tx, rx) = oneshot::channel();
    let token = {
        let mut tasks = runtime.tasks.lock().await;
        let task = tasks.get_mut(id).unwrap();
        if dedicated {
            task.dedicated_runtime = Some(Arc::new(
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap(),
            ));
        }
        task.handle = tokio::spawn(async move {
            let _ = rx.await;
            Ok(())
        });
        task.cancellation.clone()
    };
    let agent = runtime.clone();
    let id = id.to_owned();
    let stop = tokio::spawn(async move { agent.stop(&id, 1).await });
    tokio::time::timeout(Duration::from_secs(5), token.cancelled())
        .await
        .expect("stop reached join");
    (tx, stop)
}

#[tokio::test]
async fn aborting_retirement_preserves_dedicated_runtime_shutdown_and_cleans_routes() {
    let runtime = routed_runtime();
    let id = "aborted-retirement";
    let inbound = route(&runtime, id);
    let (release, stop) = pending_stop(&runtime, id, true).await;
    stop.abort();
    let error = stop.await.unwrap_err();
    assert!(
        error.is_cancelled(),
        "dropping the command must not panic: {error}"
    );
    let _ = release.send(());
    runtime.stop(id, 1).await.unwrap();
    assert!(inbound.is_disconnected(), "route survived aborted stop");
}

#[tokio::test]
async fn removal_does_not_need_the_task_map_again_after_join() {
    let runtime = routed_runtime();
    let id = "stop-with-busy-map";
    let inbound = route(&runtime, id);
    let (release, stop) = pending_stop(&runtime, id, false).await;
    let _map = runtime.tasks.lock().await;
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), stop)
        .await
        .expect("route cleanup waited for the task map again")
        .unwrap()
        .unwrap();
    assert!(inbound.is_disconnected());
}

#[tokio::test]
async fn rejected_install_keeps_the_successors_session() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "replaced-at-install";
    let plan = idle_job(id, dir.path());
    let gate = Arc::new(Barrier::new(2));
    let mut runtime = routed_runtime();
    runtime.install_gate = Some(gate.clone());
    let start = tokio::spawn(launch(runtime.clone(), plan, None));
    wait_for(&gate).await;
    let reservation = runtime.tasks.lock().await.remove(id).unwrap();
    insert_exited_task(&runtime, id, 1, Ok(())).await;
    let inbound = route(&runtime, id);
    wait_for(&gate).await;
    let error = start.await.unwrap().unwrap_err();
    assert!(error.contains("reservation"), "{error}");
    assert!(reservation.cancellation.is_cancelled());
    assert_eq!(runtime.generation(id).await, Some(1));
    assert!(!inbound.is_disconnected());
    runtime.stop(id, 1).await.unwrap();
    assert!(inbound.is_disconnected());
}

#[tokio::test]
async fn aborting_before_readiness_does_not_drop_a_dedicated_runtime_inline() {
    let _serial = ONE_KERNEL_AT_A_TIME.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let id = "aborted-dedicated-spawn";
    let mut plan = install_test_plan(id, dir.path(), false);
    let gate = Arc::new(Barrier::new(2));
    register_input_builder(id, Arc::new(ProbeSource::ConnectFailure(gate.clone()))).unwrap();
    plan.spec.sources[0].input_type = id.into();
    plan.spec.resources.cpu_millicores = Some(250);
    let runtime = JobRuntime::default();
    let start = tokio::spawn(launch(runtime.clone(), plan, None));
    wait_for(&gate).await;
    let token = runtime.tasks.lock().await[id].cancellation.clone();
    start.abort();
    let error = start.await.unwrap_err();
    assert!(error.is_cancelled(), "aborting the start panicked: {error}");
    assert!(token.is_cancelled());
    runtime.stop(id, 1).await.unwrap();
    assert!(runtime.tasks.lock().await.is_empty());
}
