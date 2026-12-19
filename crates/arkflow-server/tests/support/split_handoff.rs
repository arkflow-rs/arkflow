//! Hard-kill a participant without reusing its identity, port, or state
//! directory. A standby Agent is already connected to the actual Hub.
//! Exercise source replay, keyed state and the real TCP edges while the new
//! start is gated at delivery, not by a scheduler sleep.

use super::pause_resume::{CommandDeliveryGate, HubHarness};
use super::split_recovery::{job_with_keys, AgentProcess};
use super::split_topology::DockerTopology;
use super::{wait_until, ONE_AT_A_TIME};
use arkflow_core::checkpoint::{recovery_manifest_key, CheckpointManifest, RecoveryArtifactKind};
use arkflow_core::job::JobSpec;
use arkflow_server::hub::{AgentCommand, AgentOperation, NodeConnectionState};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

const KEYS: u64 = 3;
const SOURCES: [&str; 2] = ["source-a", "source-b"];
type Polls = Arc<Mutex<Vec<AgentCommand>>>;

fn rows(range: std::ops::Range<u64>) -> Vec<(u64, i64)> {
    range
        .map(|sequence| (sequence, (sequence / KEYS) as i64 + 1))
        .collect()
}

fn start_commands(polls: &Polls, job_id: &str) -> Vec<AgentCommand> {
    polls
        .lock()
        .unwrap()
        .iter()
        .filter(|cmd| cmd.resource_id == job_id && cmd.operation == AgentOperation::JobStart)
        .cloned()
        .collect()
}

fn owners(commands: &[AgentCommand], generation: u64) -> BTreeMap<String, String> {
    let mut owners = BTreeMap::new();
    for command in commands {
        assert_eq!(command.generation, generation);
        let payload = command.payload.as_ref().unwrap();
        for assignment in payload["assignments"].as_array().unwrap() {
            let task = assignment["task_id"].as_str().unwrap();
            assert_eq!(assignment["node_id"], command.node_id);
            if let Some(previous) = owners.insert(task.to_owned(), command.node_id.clone()) {
                assert_eq!(previous, command.node_id, "{task}: conflicting owner");
            }
        }
    }
    assert_eq!(owners.len(), 6, "one owner per physical task: {owners:?}");
    for suffix in ["a", "b"] {
        assert_eq!(
            owners[&format!("source-{suffix}-0")],
            owners[&format!("sink-{suffix}-0")]
        );
        assert_ne!(
            owners[&format!("source-{suffix}-0")],
            owners[&format!("count-{suffix}-0")],
            "keyed state must be across a real network edge"
        );
    }
    owners
}

fn owner<'a>(owners: &'a BTreeMap<String, String>, source: &str) -> &'a str {
    &owners[&format!("{source}-0")]
}

fn publish(root: &Path, count: u64) {
    let staged = root.join("publishing");
    std::fs::write(&staged, count.to_string()).unwrap();
    std::fs::rename(staged, root.join("published")).unwrap();
}

async fn first_committed_cut(server: &HubHarness, root: &Path, job_id: &str) -> String {
    assert_eq!(server.hub.schedule_periodic_checkpoints().await.unwrap(), 1);
    wait_until(|| async {
        server
            .hub
            .job_checkpoints(job_id)
            .await
            .unwrap()
            .iter()
            .any(|record| record.status == "completed")
    })
    .await;
    let records = server.hub.job_checkpoints(job_id).await.unwrap();
    assert_eq!(records.len(), 1);
    let cut = &records[0];
    let key = recovery_manifest_key(RecoveryArtifactKind::Checkpoint, &cut.checkpoint_id);
    let manifest: CheckpointManifest =
        serde_json::from_slice(&std::fs::read(root.join(key)).unwrap()).unwrap();
    assert!(manifest.verify());
    assert_eq!(manifest.generation, 1);
    assert_eq!(manifest.in_flight_barrier.generation, 1);
    assert_eq!(manifest.in_flight_barrier.checkpoint_id, cut.checkpoint_id);
    assert_eq!(manifest.task_attempts.len(), 6);
    for source in SOURCES {
        assert_eq!(
            manifest.source_positions_by_task[&format!("{source}-0")][0].offset,
            8
        );
    }
    eprintln!(
        "sealed cut {}: generation 1, 6 tasks, both source offsets=8",
        cut.checkpoint_id
    );
    cut.checkpoint_id.clone()
}

async fn interrupt_next_round(
    server: &HubHarness,
    root: &Path,
    job_id: &str,
    polls: &Polls,
    gate: &CommandDeliveryGate,
) -> String {
    gate.arm();
    // The actual schedule returns zero until the configured interval
    // elapses. No fabricated timestamp or pending catalog row.
    wait_until(|| async { server.hub.schedule_periodic_checkpoints().await.unwrap() == 1 }).await;
    gate.wait_until_entered().await;
    let round = server
        .hub
        .job(job_id)
        .await
        .unwrap()
        .unwrap()
        .checkpoint_id
        .unwrap();
    wait_until(|| async {
        polls.lock().unwrap().iter().any(|command| {
            command.node_id == "node-b"
                && command.resource_id == job_id
                && command.operation == AgentOperation::JobCheckpoint
                && command.payload.as_ref().unwrap()["checkpoint_id"] == round
        })
    })
    .await;
    assert!(server
        .hub
        .job_checkpoints(job_id)
        .await
        .unwrap()
        .iter()
        .any(|record| record.checkpoint_id == round && record.status == "pending"));
    let key = recovery_manifest_key(RecoveryArtifactKind::Checkpoint, &round);
    assert!(!root.join(key).exists());
    eprintln!("periodic round {round} pending; A's real poll response held before delivery");
    round
}

async fn replace_lost_split_owner(job_id: &str, interrupt_checkpoint: bool) {
    let _serial = ONE_AT_A_TIME.lock().await;
    arkflow_plugin::initialize().unwrap();
    let topology = DockerTopology::from_env();
    let root = topology.root();
    // The shared volume holds checkpoint artifacts and fixture controls;
    // the Hub's SQLite database and Agent KV state remain container-local.
    let hub_directory = tempfile::tempdir().unwrap();
    let sqlite_path = hub_directory.path().join("hub.sqlite");
    let polls = Polls::default();
    let hold_a = Arc::new(CommandDeliveryGate::new(
        "node-a",
        AgentOperation::JobCheckpoint,
    ));
    let hold_c = Arc::new(CommandDeliveryGate::new("node-c", AgentOperation::JobStart));
    hold_c.arm();
    let server = HubHarness::start_with_auth(
        &sqlite_path,
        topology.hub_address(),
        polls.clone(),
        vec![hold_a.clone(), hold_c.clone()],
        Some(topology.auth()),
    )
    .await;
    let spawn = |boot| AgentProcess::start_in_container(&topology, boot, job_id, KEYS);
    let a = spawn("node-a.initial");
    let b = spawn("node-b.initial");
    wait_until(|| async {
        let nodes = server.hub.nodes().await;
        nodes.len() == 2 && nodes.iter().all(|node| node.data_address.is_some())
    })
    .await;
    let mut job = job_with_keys(root, job_id, KEYS);
    // No fixed node IDs: only A/B exist for initial placement. C joins
    // after the successful placement and does not trigger rebalancing.
    job.node_ids.clear();
    let mut spec: JobSpec = serde_json::from_str(&job.spec_json).unwrap();
    spec.state.as_mut().unwrap().root = Some(topology.state_root().display().to_string());
    job.spec_json = serde_json::to_string(&spec).unwrap();
    publish(root, 8);
    server.hub.upsert_job(job).await.unwrap();
    wait_until(|| async {
        server.hub.job(job_id).await.unwrap().unwrap().convergence == "converged"
    })
    .await;
    let initial = owners(&start_commands(&polls, job_id), 1);
    for source in SOURCES {
        let process = if owner(&initial, source) == "node-a" {
            &a
        } else {
            &b
        };
        process.assert_delivery(source, 8, &rows(0..8)).await;
    }
    let committed = first_committed_cut(&server, root, job_id).await;
    publish(root, 12);
    let mut before_failure = BTreeMap::new();
    for source in SOURCES {
        let process = if owner(&initial, source) == "node-a" {
            &a
        } else {
            &b
        };
        let snapshot = process.assert_delivery(source, 12, &rows(0..12)).await;
        before_failure.insert(source, snapshot);
    }

    let c = spawn("node-c.standby");
    wait_until(|| async {
        let nodes = server.hub.nodes().await;
        nodes.len() == 3 && nodes.iter().all(|node| node.data_address.is_some())
    })
    .await;
    let endpoints = server
        .hub
        .nodes()
        .await
        .into_iter()
        .map(|node| (node.id, node.data_address.unwrap()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(endpoints.values().collect::<BTreeSet<_>>().len(), 3);
    topology.assert_endpoints(&endpoints);
    let starts = start_commands(&polls, job_id);
    assert!(starts.iter().all(|cmd| cmd.node_id != "node-c"));
    eprintln!("generation 1 assignments: {initial:?}; spare C has its own endpoint");

    let interrupted = if interrupt_checkpoint {
        Some(interrupt_next_round(&server, root, job_id, &polls, &hold_a).await)
    } else {
        None
    };
    polls.lock().unwrap().clear();
    a.crash();
    hold_a.release();

    // Do not mark A failed or invoke recovery manually. It takes an actual
    // heartbeat lease expiry and successful ownership detection. Keep C's
    // real gen-2 poll blocked to publish data DURING recovery deterministically.
    hold_c.wait_until_entered().await;
    let recovering = server.hub.job(job_id).await.unwrap().unwrap();
    let nodes = server.hub.nodes().await;
    assert!(nodes.iter().any(|node| node.id == "node-a"
        && (node.state != NodeConnectionState::Online
            || node.lease_expires_at_ms <= arkflow_server::hub::now_ms_for_metrics())));
    assert_eq!(recovering.generation, 2);
    assert_eq!(
        recovering.checkpoint_id.as_deref(),
        Some(committed.as_str())
    );
    assert_eq!(recovering.convergence, "reconciling");
    c.assert_worker_has_fresh_state();
    assert!(SOURCES.iter().all(|source| {
        let feed = c.feed(source);
        feed.is_null() || (feed["acknowledged"] == 0 && feed["restored"] == json!([]))
    }));
    publish(root, 18);
    eprintln!("source frontier advanced 12→18 while C's new-start response was held");
    hold_c.release();

    wait_until(|| async {
        let job = server.hub.job(job_id).await.unwrap().unwrap();
        job.generation == 2 && job.convergence == "converged" && job.observed_state == "running"
    })
    .await;
    let starts = start_commands(&polls, job_id);
    assert_eq!(
        starts
            .iter()
            .map(|cmd| cmd.node_id.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["node-b", "node-c"])
    );
    let recovered = owners(&starts, 2);
    for cmd in starts {
        let payload = cmd.payload.as_ref().unwrap();
        assert_eq!(payload["recovery_required"], true);
        assert_eq!(payload["recovery"]["checkpoint_id"], committed);
    }
    eprintln!("generation 2 assignments: {recovered:?}; both Agents use {committed}");
    let mut after_recovery = BTreeMap::new();
    for target in [18, 24] {
        publish(root, target);
        let mut observations = BTreeMap::new();
        for source in SOURCES {
            let (process, node) = match owner(&recovered, source) {
                "node-b" => (&b, "node-b"),
                "node-c" => (&c, "node-c"),
                other => panic!("unexpected post-failure node: {other}"),
            };
            let replay = rows(8..target);
            let mut output = if owner(&initial, source) == node {
                rows(0..12)
            } else {
                Vec::new()
            };
            output.extend(replay.iter().copied());
            let snapshot = process.assert_delivery(source, target, &output).await;
            assert_eq!(snapshot["restored"], json!([8]));
            observations.insert(source, snapshot);
            // Rows 8..12 in the old independent observations match the
            // replay exactly. External, nontransactional sinks see them
            // twice even if a replacement sink moved to the fresh process.
            assert_eq!(&replay[..4], &rows(0..12)[8..]);
        }
        after_recovery.insert(target.to_string(), observations);
    }

    if let Some(round) = &interrupted {
        let key = recovery_manifest_key(RecoveryArtifactKind::Checkpoint, round);
        assert!(!root.join(key).exists(), "partial round must not seal");
        assert!(server
            .hub
            .job_checkpoints(job_id)
            .await
            .unwrap()
            .iter()
            .any(|record| record.checkpoint_id == round.as_str() && record.status != "completed"));
        eprintln!("interrupted round {round} unsealed; recovered from prior {committed}");
    }
    topology.record_result(json!({
        "schema": 1,
        "job_id": job_id,
        "committed_checkpoint": committed,
        "interrupted_checkpoint": interrupted,
        "recovery_generation": 2,
        "published_while_recovering": 18,
        "initial_assignment": initial,
        "recovered_assignment": recovered,
        "before_failure": before_failure,
        "after_recovery": after_recovery,
    }));
    drop((b, c));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated Docker split recovery harness"]
async fn spare_replaces_lost_owner_while_inputs_continue() {
    replace_lost_split_owner("split-spare", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated Docker split recovery harness"]
async fn spare_recovery_ignores_interrupted_periodic_round() {
    replace_lost_split_owner("split-spare-interrupted", true).await;
}
