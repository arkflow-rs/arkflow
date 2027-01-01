//! Kill an actual Agent process after a completed cut. The parent controls
//! publication and reads collector observations, never fabricating a barrier,
//! snapshot, command result, failure report, or source offset.

use super::pause_resume::{HubHarness, ReplayFixture};
use super::split_topology::{DockerAgent, DockerTopology};
use super::{empty_control_plane, two_component_job, wait_until, ONE_AT_A_TIME};
use arkflow_core::checkpoint::{recovery_manifest_key, CheckpointManifest, RecoveryArtifactKind};
use arkflow_core::job::{EdgeSpec, JobId, JobPlan, OperatorKind, OperatorSpec, PlacementStrategy};
use arkflow_server::agent::{self, NodeAgentConfig};
use arkflow_server::storage::JobRecord;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const TEST: &str = "split_recovery::lost_split_source_restarts_survivor_from_one_committed_cut";
const JOB: &str = "split-recovery";
const BOOT: &str = "ARKFLOW_TEST_SPLIT_AGENT_BOOT";

/// Every boot has a new reader starting at zero. Only restore_positions
/// can move it to the cut. Reuse the pause/resume replay and collector probes.
async fn run_agent(boot: String) {
    let job_id = std::env::var("ARKFLOW_TEST_SPLIT_JOB").unwrap();
    let keys = std::env::var("ARKFLOW_TEST_SPLIT_KEYS")
        .unwrap()
        .parse()
        .unwrap();
    let fixture = ReplayFixture::register_with_keys(&job_id, keys);
    let root = PathBuf::from(std::env::var_os("ARKFLOW_TEST_SPLIT_ROOT").unwrap());
    let hub = std::env::var("ARKFLOW_TEST_SPLIT_HUB").unwrap();
    let config = NodeAgentConfig {
        hub_url: hub.clone(),
        hub_urls: vec![hub],
        api_prefix: "/api/v1".into(),
        node_id: boot.split_once('.').unwrap().0.to_owned(),
        node_token: std::env::var("ARKFLOW_TEST_SPLIT_NODE_TOKEN").unwrap_or_default(),
        boot_id: boot.clone(),
        heartbeat_interval: Duration::from_millis(50),
        report_interval: Duration::from_millis(50),
        poll_interval: Duration::from_millis(20),
        data_port: Some(
            std::env::var("ARKFLOW_TEST_SPLIT_PORT")
                .unwrap()
                .parse()
                .unwrap(),
        ),
        data_host: Some(
            std::env::var("ARKFLOW_TEST_SPLIT_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
        ),
        node_credential_file: None,
        tls_ca: None,
        tls_cert: None,
        tls_key: None,
    };
    let agent = agent::run(empty_control_plane(), config, CancellationToken::new());
    tokio::pin!(agent);
    let mut previous = Value::Null;
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    loop {
        tokio::select! {
            result = &mut agent => panic!("Agent {boot} exited: {result:?}"),
            _ = tick.tick() => {
                if let Some(count) = std::fs::read_to_string(root.join("published")).ok()
                    .and_then(|text| text.parse::<u64>().ok())
                {
                    fixture.publish_through(count);
                }
                let current = fixture.diagnostics();
                if current != previous {
                    std::fs::write(root.join(&boot), current.to_string()).unwrap();
                    previous = current;
                }
            }
        }
    }
}

enum AgentChild {
    Local(Child),
    Container(DockerAgent),
}

pub(super) struct AgentProcess {
    child: AgentChild,
    observation: PathBuf,
}

impl AgentProcess {
    fn start(root: &Path, hub: &str, boot: &str, port: u16) -> Self {
        // Environment changes are child-local. No unsafe process-global
        // set_var, even when other smoke tests run in the parent.
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture"])
            .env(BOOT, boot)
            .env("ARKFLOW_TEST_SPLIT_JOB", JOB)
            .env("ARKFLOW_TEST_SPLIT_KEYS", "1")
            .env("ARKFLOW_TEST_SPLIT_HOST", "127.0.0.1")
            .env_remove("ARKFLOW_TEST_SPLIT_NODE_TOKEN")
            .env("ARKFLOW_TEST_SPLIT_ROOT", root)
            .env("ARKFLOW_TEST_SPLIT_HUB", hub)
            .env("ARKFLOW_TEST_SPLIT_PORT", port.to_string())
            .env("ARKFLOW_DATA_PLANE_SECRET", "split-test-only-secret")
            .spawn()
            .unwrap();
        Self {
            child: AgentChild::Local(child),
            observation: root.join(boot),
        }
    }

    pub(super) fn start_in_container(
        topology: &DockerTopology,
        boot: &str,
        job_id: &str,
        keys: u64,
    ) -> Self {
        Self {
            child: AgentChild::Container(topology.start(boot, job_id, keys)),
            observation: topology.root().join(boot),
        }
    }

    pub(super) fn assert_worker_has_fresh_state(&self) {
        if let AgentChild::Container(agent) = &self.child {
            agent.assert_fresh();
        }
    }

    pub(super) fn crash(mut self) {
        match &mut self.child {
            AgentChild::Local(child) => {
                child.kill().expect("Agent must still be running");
                let status = child.wait().unwrap();
                assert!(!status.success(), "expected a hard process termination");
                eprintln!("node-a first boot terminated: {status}");
            }
            AgentChild::Container(agent) => agent.crash(),
        }
    }

    pub(super) fn feed(&self, source: &str) -> Value {
        std::fs::read(&self.observation)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|data| data.get(source).cloned())
            .unwrap_or_default()
    }

    pub(super) async fn assert_delivery(
        &self,
        source: &str,
        count: u64,
        expected: &[(u64, i64)],
    ) -> Value {
        // A read concurrent with the probe's update is retried, not treated
        // as a delivery. Check both data-plane output and committed cursor.
        let snapshot = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let feed = self.feed(source);
                if feed["acknowledged"] == count
                    && feed["rows"]
                        .as_array()
                        .is_some_and(|rows| rows.len() >= expected.len())
                {
                    return feed;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{source} did not reach {count}: {}", self.feed(source)));
        assert_eq!(
            snapshot["rows"],
            json!(expected),
            "{source}: incorrect per-key counts"
        );
        eprintln!("{source}: {snapshot}");
        if count == 16 {
            assert_eq!(
                snapshot["restored"],
                json!([8]),
                "{source}: wrong recovery offset"
            );
        }
        snapshot
    }
}

impl Drop for AgentProcess {
    fn drop(&mut self) {
        if let AgentChild::Local(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn rows(range: std::ops::Range<u64>) -> Vec<(u64, i64)> {
    range
        .map(|sequence| (sequence, sequence as i64 + 1))
        .collect()
}

fn job(root: &Path) -> JobRecord {
    job_with_keys(root, JOB, 1)
}

pub(super) fn job_with_keys(root: &Path, job_id: &str, keys: u64) -> JobRecord {
    let fixture = ReplayFixture::register_with_keys(job_id, keys);
    let mut spec = two_component_job(
        JobId::new(job_id).unwrap(),
        format!("file://{}", root.display()),
        root.join("state").display().to_string(),
    );
    spec.placement = PlacementStrategy::Split;
    // The paths run in opposite directions: A owns source-a AND count-b,
    // so its loss leaves B with both a newer cursor and a newer counter.
    for (source, sink) in spec.sources.iter_mut().zip(&mut spec.sinks) {
        source.input_type = fixture.input_type.clone();
        sink.output_type = fixture.output_type.clone();
        source.config = json!({"source":source.operator_id});
        sink.config = source.config.clone();
    }
    for (index, suffix) in ["a", "b"].into_iter().enumerate() {
        let id = format!("count-{suffix}");
        spec.operators.insert(
            index * 3 + 1,
            OperatorSpec {
                id: id.clone(),
                kind: OperatorKind::Map,
                stateful: true,
                key_field: Some("key".into()),
                config: json!({"type":"sql","query":"SELECT * FROM flow"}),
            },
        );
        spec.edges[index].to = id.clone();
        spec.edges[index].partitioned = true;
        spec.edges.push(EdgeSpec {
            id: format!("output-{suffix}"),
            from: id,
            to: format!("sink-{suffix}"),
            partitioned: false,
        });
    }
    let plan = JobPlan::compile(spec.clone()).unwrap();
    let node_ids = vec!["node-a".into(), "node-b".into()];
    for task in plan.assignments_for_nodes(&node_ids, 1).unwrap() {
        let on_a = matches!(
            task.task_id.as_str(),
            "source-a-0" | "sink-a-0" | "count-b-0"
        );
        assert_eq!(task.node_id, if on_a { "node-a" } else { "node-b" });
    }
    JobRecord {
        job_id: job_id.into(),
        version: 1,
        spec_json: serde_json::to_string(&spec).unwrap(),
        desired_state: "running".into(),
        observed_state: "validated".into(),
        convergence: "pending".into(),
        generation: 1,
        node_ids,
        checkpoint_id: None,
        last_error: None,
        updated_at_ms: 0,
        pause_phase: None,
        pause_artifact_id: None,
        pause_prev_checkpoint_id: None,
        pause_retry_count: 0,
        paused_at_ms: None,
        paused_by: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_split_source_restarts_survivor_from_one_committed_cut() {
    let _serial = ONE_AT_A_TIME.lock().await;
    arkflow_plugin::initialize().unwrap();
    if let Ok(boot) = std::env::var(BOOT) {
        return run_agent(boot).await;
    }

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let commands = Arc::new(Mutex::new(Vec::new()));
    let server = HubHarness::start(
        &root.join("hub.sqlite"),
        "127.0.0.1:0".parse().unwrap(),
        commands.clone(),
    )
    .await;
    let a = AgentProcess::start(root, &server.url, "node-a.first", 0);
    let b = AgentProcess::start(root, &server.url, "node-b.first", 0);
    wait_until(|| async {
        let nodes = server.hub.nodes().await;
        nodes.len() == 2 && nodes.iter().all(|node| node.data_address.is_some())
    })
    .await;

    let port_a = server
        .hub
        .nodes()
        .await
        .into_iter()
        .find(|node| node.id == "node-a")
        .unwrap()
        .data_address
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap()
        .port();
    let publish = |count: u64| std::fs::write(root.join("published"), count.to_string()).unwrap();
    publish(8);
    server.hub.upsert_job(job(root)).await.unwrap();
    for (process, source) in [(&a, "source-a"), (&b, "source-b")] {
        process.assert_delivery(source, 8, &rows(0..8)).await;
    }
    wait_until(|| async { server.hub.job(JOB).await.unwrap().unwrap().convergence == "converged" })
        .await;
    // Convergence alone does not guarantee checkpoint eligibility. Retry an
    // empty tick, but never issue a second round after a record is created.
    wait_until(|| async {
        match server.hub.schedule_periodic_checkpoints().await.unwrap() {
            1 => true,
            0 => {
                assert!(
                    server.hub.job_checkpoints(JOB).await.unwrap().is_empty(),
                    "checkpoint scheduler returned zero after creating a record"
                );
                false
            }
            count => panic!("unexpected checkpoint round count: {count}"),
        }
    })
    .await;
    wait_until(|| async {
        server
            .hub
            .job_checkpoints(JOB)
            .await
            .unwrap()
            .iter()
            .any(|record| record.status == "completed")
    })
    .await;
    let checkpoint = server
        .hub
        .job_checkpoints(JOB)
        .await
        .unwrap()
        .into_iter()
        .find(|record| record.status == "completed")
        .unwrap()
        .checkpoint_id;
    let key = recovery_manifest_key(RecoveryArtifactKind::Checkpoint, &checkpoint);
    let manifest: CheckpointManifest =
        serde_json::from_slice(&std::fs::read(root.join(key)).unwrap()).unwrap();
    assert!(manifest.verify());
    assert_eq!(manifest.generation, 1);
    assert_eq!(manifest.task_attempts.len(), 6);
    for source in ["source-a-0", "source-b-0"] {
        assert_eq!(manifest.source_positions_by_task[source][0].offset, 8);
    }
    eprintln!("committed {checkpoint}: six tasks, both offsets = 8");
    publish(12);
    for (process, source) in [(&a, "source-a"), (&b, "source-b")] {
        process.assert_delivery(source, 12, &rows(0..12)).await;
    }
    eprintln!("both paths acknowledged 12 rows and reached keyed count 12");
    commands.lock().unwrap().clear();
    // Hard process loss. Reuse the exact endpoint and task set: refreshing
    // wiring alone cannot repair the live peer's post-checkpoint state.
    a.crash();
    let replacement = AgentProcess::start(root, &server.url, "node-a.second", port_a);
    wait_until(|| async {
        commands
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.node_id == "node-a" && c.operation.as_str() == "job_start")
    })
    .await;
    {
        let captured = commands.lock().unwrap();
        let first = captured
            .iter()
            .find(|c| c.node_id == "node-a" && c.operation.as_str() == "job_start")
            .unwrap();
        assert_eq!(
            first.generation, 2,
            "a lost split participant must not rejoin a surviving execution"
        );
    }
    wait_until(|| async {
        let job = server.hub.job(JOB).await.unwrap().unwrap();
        job.generation == 2 && job.convergence == "converged" && job.observed_state == "running"
    })
    .await;
    for node in ["node-a", "node-b"] {
        let captured = commands.lock().unwrap();
        let start = captured
            .iter()
            .find(|c| c.node_id == node && c.operation.as_str() == "job_start")
            .unwrap();
        assert_eq!(start.generation, 2);
        eprintln!("{node} recovering on generation {}", start.generation);
        let payload = start.payload.as_ref().unwrap();
        assert_eq!(payload["recovery_required"], true);
        assert_eq!(payload["recovery"]["checkpoint_id"], checkpoint);
    }
    publish(16);
    // This collector is not transactional. Only the suffix after the cut
    // may recur, and each replay must compute the same counts as before.
    replacement
        .assert_delivery("source-a", 16, &rows(8..16))
        .await;
    let mut survivor = rows(0..12);
    survivor.extend(rows(8..16));
    b.assert_delivery("source-b", 16, &survivor).await;
    // A detached kernel can still deliver rows while the Agent no longer
    // owns a checkpoint handle. Seal a fresh cut to prove both registrations.
    wait_until(|| async { server.hub.schedule_periodic_checkpoints().await.unwrap() == 1 }).await;
    let next = server
        .hub
        .job(JOB)
        .await
        .unwrap()
        .unwrap()
        .checkpoint_id
        .unwrap();
    assert_ne!(next, checkpoint);
    let completed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if server
                .hub
                .job_checkpoints(JOB)
                .await
                .unwrap()
                .iter()
                .any(|record| record.checkpoint_id == next && record.status == "completed")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if completed.is_err() {
        // Collect evidence after the existing deadline. Don't schedule a
        // replacement cut or accept a checkpoint that completes while logging.
        let diagnostic = tokio::time::timeout(Duration::from_secs(2), async {
            let (catalog, operations) =
                tokio::join!(server.hub.job_checkpoints(JOB), server.hub.operations(None),);
            let status = catalog.map(|records| {
                records
                    .into_iter()
                    .find(|record| record.checkpoint_id == next)
                    .map(|record| record.status)
            });
            let mut commands = operations
                .into_iter()
                .filter(|op| {
                    op.resource_id == JOB
                        && op.generation == 2
                        && op.checkpoint_id.as_deref() == Some(next.as_str())
                        && matches!(
                            op.operation.as_str(),
                            "job_checkpoint" | "job_checkpoint_commit"
                        )
                })
                .map(|op| (op.node_id, op.operation, op.state, op.failure_class))
                .collect::<Vec<_>>();
            commands.sort_by(|a, b| (&a.0, a.1.as_str()).cmp(&(&b.0, b.1.as_str())));
            format!("checkpoint_status={status:?}; node_commands={commands:?}")
        })
        .await
        .unwrap_or_else(|_| "checkpoint diagnostics timed out".into());
        panic!("post-recovery checkpoint {next} did not complete: {diagnostic}");
    }
    let key = recovery_manifest_key(RecoveryArtifactKind::Checkpoint, &next);
    let restored: CheckpointManifest =
        serde_json::from_slice(&std::fs::read(root.join(key)).unwrap()).unwrap();
    assert!(restored.verify());
    assert_eq!(restored.generation, 2);
    assert_eq!(restored.task_attempts.len(), 6);
    for source in ["source-a-0", "source-b-0"] {
        assert_eq!(restored.source_positions_by_task[source][0].offset, 16);
    }
    eprintln!("committed {next}: six recovered tasks, both offsets = 16");
    drop((replacement, b));
    server.shutdown().await;
}
