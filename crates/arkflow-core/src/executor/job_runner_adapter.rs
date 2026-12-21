//! High-level entry: run a JobSpec on the unified kernel.
//!
//! One code path for local mode (engine streams compiled to JobSpecs plus
//! YAML-declared jobs) and Agent mode (a subgraph of assigned tasks): compile
//! the plan, build the execution graph through a component adapter, and drive
//! it with `run_graph`.

use crate::executor::graph::ExecutionGraphBuilder;
use crate::executor::kernel_handle::KernelJobRunner;
use crate::executor::task::run_graph_with_metrics_startup;
#[cfg(test)]
use crate::executor::task::ChainHooks;
#[cfg(test)]
use crate::executor::task::{run_graph, run_graph_with_hooks};
use crate::job::{JobComponentAdapter, JobPlan, JobSpec};
use crate::Error;
use crate::Resource;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Deep-build a local Job without starting it: compile the plan, open the
/// local state backend, and construct the execution graph through the same
/// component path the real startup uses. Every constructed resource is
/// dropped before returning (redb handles release their locks on drop), so
/// the real startup can reopen them. Called before readiness so an invalid
/// component, unsupported backend, or broken graph fails startup visibly.
pub fn validate_local_job(spec: &JobSpec) -> Result<(), Error> {
    let plan = JobPlan::compile(spec.clone())?;
    // Validation must not open the candidate's durable state root: a
    // running Job holds the redb exclusive lock there, so applying,
    // rolling back, or even offline-validating a durable-state Job would
    // fail while the old version runs. Open the same backend kind and
    // format against a throwaway root instead — the same pattern the
    // stream validator uses for its temporary WAL.
    let validation_root = std::env::temp_dir()
        .join("arkflow-job-validation")
        .join(ephemeral_state_nonce());
    let state = local_state_backend_with_root(&plan, Some(&validation_root))?;
    let builder = match state {
        Some(state) => ExecutionGraphBuilder::default().with_state(state),
        None => ExecutionGraphBuilder::default(),
    };
    let adapter = crate::executor::stream_adapter::StreamJobAdapter::new(None)?;
    let resource = crate::Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    // Drop the graph (and with it the backend's redb lock) before deleting
    // the throwaway root.
    let outcome = builder.build(&plan, &adapter, &resource).map(|_| ());
    let _ = std::fs::remove_dir_all(&validation_root);
    outcome
}

/// Run a whole JobSpec locally (all tasks, single process).
///
/// The graph build consumes `resource` synchronously (component builders use
/// it during construction only) and releases it before the async run, so the
/// returned future is `Send` even though `Resource` itself is not.
pub async fn run_job<A: JobComponentAdapter>(
    spec: &JobSpec,
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
) -> Result<(), Error> {
    run_job_with_metrics_started(spec, adapter, resource, cancellation, None, None).await
}

/// Run a local Job and notify the caller once the graph's resource startup
/// has completed. The notification is used by the Engine to delay readiness
/// until component construction and resource connection have actually
/// succeeded; the ordinary API keeps the notification optional for existing
/// callers. When `metrics_registry` is `Some`, the spawned Job's
/// `KernelMetrics` are registered under the Job id for observability export
/// and unregistered once the run finishes.
pub(crate) async fn run_job_with_checkpoints_started<A: JobComponentAdapter>(
    spec: &JobSpec,
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
    mut startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
    metrics_registry: Option<crate::runtime::JobMetricsRegistry>,
) -> Result<(), Error> {
    let plan = JobPlan::compile(spec.clone())?;
    let checkpoint_root = spec
        .checkpoint
        .as_ref()
        .map(|checkpoint| local_checkpoint_root(&checkpoint.object_store_uri))
        .transpose()?;
    let recovery_required = durable_local_recovery_required(&plan);
    let recovery_manifest = if recovery_required {
        let Some(root) = checkpoint_root.as_deref() else {
            return Err(Error::Config(
                "durable local Job state requires a checkpoint artifact before restart".into(),
            ));
        };
        Some(latest_local_checkpoint(root, &plan)?.ok_or_else(|| {
            Error::Config(format!(
                "durable local Job '{}' requires recovery but no compatible checkpoint was found",
                plan.spec.id
            ))
        })?)
    } else {
        None
    };
    let mut rescale_context = None;
    if let Some(manifest) = recovery_manifest.as_ref() {
        match validate_manifest_task_compatibility(manifest, &plan) {
            Ok(()) => {}
            Err(error) if plan.spec.rescale => {
                rescale_context = Some(RescaleContext::from_plan(&plan)?);
                tracing::info!(
                    job = %plan.spec.id,
                    "rescale recovery: redistributing keyed state across the new task set ({error})"
                );
            }
            Err(error) => return Err(error),
        }
    }
    let state = local_state_backend(&plan)?;
    let builder = match state.clone() {
        Some(state) => ExecutionGraphBuilder::default().with_state(state),
        None => ExecutionGraphBuilder::default(),
    };
    let mut graph = builder.build(&plan, adapter, resource)?;
    graph.temporaries = resource.temporary.values().cloned().collect();
    let inputs = graph
        .chains
        .iter()
        .filter_map(|chain| chain.source.clone())
        .collect::<Vec<_>>();
    // Local checkpoint manifests are validated against the logical Job plan,
    // while adjacent stateless processors may be fused into one runtime
    // chain. Record every logical task so a fused graph still produces the
    // exact task set required for recovery.
    let participants = plan
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<Vec<_>>();
    let states = state_map(&plan, state.clone());
    let mut watermark_gates = event_time_gates(&graph)?;
    let mut prepared_inputs = false;
    if let Some(manifest) = recovery_manifest.as_ref() {
        let Some(root) = checkpoint_root.as_deref() else {
            return Err(Error::Config(
                "local checkpoint recovery requires a checkpoint root".into(),
            ));
        };
        let state = state.as_ref().ok_or_else(|| {
            Error::Config("local checkpoint recovery requires a state backend".into())
        })?;
        let repository = crate::checkpoint::CheckpointRepository::new(
            crate::checkpoint::FileCheckpointStore::new(root)?,
        );
        let namespace_prefix =
            crate::job::state_namespace_prefix(&plan.spec.id, plan.spec.state.as_ref());
        restore_local_snapshot(
            &repository,
            manifest,
            state,
            &namespace_prefix,
            rescale_context.as_ref(),
        )?;
        for input in &inputs {
            if let Err(error) = input.connect().await {
                close_inputs(&inputs).await;
                let _ = startup
                    .take()
                    .map(|sender| sender.send(Err(error.to_string())));
                return Err(error);
            }
        }
        if let Err(error) = seed_event_time_partitions(&graph, &watermark_gates).await {
            close_inputs(&inputs).await;
            let _ = state.close();
            let _ = startup
                .take()
                .map(|sender| sender.send(Err(error.to_string())));
            return Err(error);
        }
        // Restore each source from the positions ITS task reported: the
        // flattened manifest list loses task identity, so two sources with
        // the same topic/partition would otherwise consume each other's
        // offsets. Manifests written before per-task positions existed carry
        // an empty map and fall back to the flat list.
        for chain in &graph.chains {
            let Some(input) = chain.source.as_ref() else {
                continue;
            };
            let positions = manifest
                .source_positions_by_task
                .get(chain.entry_task_id())
                .map(|positions| positions.as_slice())
                .unwrap_or(manifest.source_positions.as_slice());
            if let Err(error) = input.restore_positions(positions).await {
                close_inputs(&inputs).await;
                let _ = startup
                    .take()
                    .map(|sender| sender.send(Err(error.to_string())));
                return Err(error);
            }
        }
        restore_event_time_watermarks(
            &graph,
            &watermark_gates,
            &manifest.watermarks_ms,
            &manifest.watermark_partitions,
        )
        .await;
        prepared_inputs = true;
    }
    let start_marker = if durable_local_state(&plan) {
        local_state_start_marker(&plan)
    } else {
        None
    };
    if let Some(marker) = start_marker.as_deref() {
        if let Err(error) = persist_start_marker(marker) {
            if prepared_inputs {
                close_inputs(&inputs).await;
            }
            if let Some(state) = state.as_ref() {
                let _ = state.close();
            }
            let error = Error::Process(format!(
                "durable local Job could not persist its start marker: {error}"
            ));
            let _ = startup
                .take()
                .map(|sender| sender.send(Err(error.to_string())));
            return Err(error);
        }
    }
    let spawned_result = if prepared_inputs {
        KernelJobRunner::spawn_prepared_with_cancellation_and_state_format(
            graph,
            inputs.clone(),
            states,
            watermark_gates,
            plan.spec
                .state
                .as_ref()
                .map(|state| state.format_version)
                .unwrap_or(1),
            cancellation.clone(),
        )
        .await
    } else {
        KernelJobRunner::spawn_with_cancellation_and_state_format(
            graph,
            inputs.clone(),
            states,
            std::mem::take(&mut watermark_gates),
            false,
            plan.spec
                .state
                .as_ref()
                .map(|state| state.format_version)
                .unwrap_or(1),
            cancellation.clone(),
        )
        .await
    };
    let spawned = match spawned_result {
        Ok(handle) => handle,
        Err(error) => {
            if let Some(marker) = start_marker.as_deref() {
                remove_start_marker(marker);
            }
            if prepared_inputs {
                close_inputs(&inputs).await;
            }
            if let Some(state) = state.as_ref() {
                let _ = state.close();
            }
            let _ = startup
                .take()
                .map(|sender| sender.send(Err(error.to_string())));
            return Err(error);
        }
    };
    let handle = Arc::new(spawned);
    if let Some(registry) = metrics_registry.as_ref() {
        registry.register(spec.id.as_str(), handle.metrics());
    }
    if let Some(startup) = startup.take() {
        let _ = startup.send(Ok(()));
    }

    let checkpoint_stop = CancellationToken::new();
    let checkpoint_task = spec.checkpoint.as_ref().map(|checkpoint| {
        let handle = handle.clone();
        let plan = plan.clone();
        let participants = participants.clone();
        let stop = checkpoint_stop.clone();
        let checkpoint = checkpoint.clone();
        tokio::spawn(async move {
            run_local_checkpoint_loop(handle, plan, participants, checkpoint, stop).await;
        })
    });

    let result = handle
        .watcher()
        .await
        .map_err(|error| Error::Process(format!("local Job runner task failed: {error}")))?;
    if let Some(registry) = metrics_registry.as_ref() {
        registry.unregister(spec.id.as_str());
    }
    checkpoint_stop.cancel();
    if let Some(task) = checkpoint_task {
        let _ = task.await;
    }
    if let Some(state) = state {
        state.close()?;
    }
    result
}

/// Metrics-enabled local Job runner with an optional startup handshake. The
/// sender is completed by the graph runner only after temporary stores,
/// sources, sinks, and state backends have connected successfully.
pub(crate) async fn run_job_with_metrics_started<A: JobComponentAdapter>(
    spec: &JobSpec,
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
    metrics: Option<std::sync::Arc<crate::runtime::RuntimeMetrics>>,
    startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> Result<(), Error> {
    let plan = JobPlan::compile(spec.clone())?;
    let state = local_state_backend(&plan)?;
    let builder = match state.clone() {
        Some(state) => ExecutionGraphBuilder::default().with_state(state),
        None => ExecutionGraphBuilder::default(),
    };
    let mut graph = builder.build(&plan, adapter, resource)?;
    graph.temporaries = resource.temporary.values().cloned().collect();
    // WAL flush failures are sampled from the WAL on every metrics snapshot:
    // attach it once here so the data path pays nothing per batch.
    if let (Some(metrics), Some(wal)) = (metrics.as_ref(), adapter.wal()) {
        metrics.kernel.set_wal(&wal);
    }
    let result = run_graph_with_metrics_startup(graph, cancellation, metrics, startup).await;
    if let Some(state) = state {
        state.close()?;
    }
    result
}

/// Build the durable local state backend described by a Job.  Streams that
/// only use the compatibility window operator are allowed to omit a Job state
/// section; the graph builder supplies an in-memory backend for that case.
fn local_state_backend(
    plan: &JobPlan,
) -> Result<Option<std::sync::Arc<dyn crate::state::StateBackend>>, Error> {
    local_state_backend_with_root(plan, None)
}

/// Same backend construction as [`local_state_backend`], with the state root
/// replaced by `root_override` for deep validation (the real run paths pass
/// `None` and use the configured root).
fn local_state_backend_with_root(
    plan: &JobPlan,
    root_override: Option<&std::path::Path>,
) -> Result<Option<std::sync::Arc<dyn crate::state::StateBackend>>, Error> {
    let Some(state) = &plan.spec.state else {
        return Ok(None);
    };
    if state.backend != "embedded_kv" && state.backend != "redb" {
        return Err(Error::Config(format!(
            "local Job state backend '{}' is not supported; use embedded_kv",
            state.backend
        )));
    }
    let root = match root_override {
        Some(root) => root.to_path_buf(),
        None => local_state_root(plan).expect("state section checked above"),
    };
    let backend = crate::state::RedbStateBackend::open(root, state.format_version)?;
    let backend = match state.max_bytes {
        Some(max_bytes) => backend.with_max_bytes(max_bytes),
        None => backend,
    };
    Ok(Some(std::sync::Arc::new(backend)))
}

fn local_state_root(plan: &JobPlan) -> Option<PathBuf> {
    let state = plan.spec.state.as_ref()?;
    let base = match state.durability {
        crate::job::StateDurability::Durable => crate::job::configured_state_root(state),
        crate::job::StateDurability::Ephemeral => std::env::temp_dir()
            .join("arkflow-ephemeral-job-state")
            .join(ephemeral_state_nonce()),
    };
    Some(
        base.join("jobs")
            .join(plan.spec.id.as_str())
            .join(format!("version-{}", plan.spec.version.0)),
    )
}

fn ephemeral_state_nonce() -> String {
    static ATTEMPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let attempt = ATTEMPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("{}-{timestamp}-{attempt}", std::process::id())
}

fn local_state_start_marker(plan: &JobPlan) -> Option<PathBuf> {
    Some(local_state_root(plan)?.join(".arkflow-started"))
}

fn persist_start_marker(marker: &std::path::Path) -> std::io::Result<()> {
    let temporary = marker.with_extension(format!("tmp-{}", std::process::id()));
    if let Err(error) = std::fs::write(&temporary, b"started\n") {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    if let Err(error) = std::fs::rename(&temporary, marker) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    Ok(())
}

fn remove_start_marker(marker: &std::path::Path) {
    let _ = std::fs::remove_file(marker);
    let temporary = marker.with_extension(format!("tmp-{}", std::process::id()));
    let _ = std::fs::remove_file(temporary);
}

fn durable_local_recovery_required(plan: &JobPlan) -> bool {
    durable_local_state(plan)
        && local_state_start_marker(plan).is_some_and(|marker| marker.is_file())
}

fn durable_local_state(plan: &JobPlan) -> bool {
    plan.spec
        .state
        .as_ref()
        .is_some_and(|state| state.durability == crate::job::StateDurability::Durable)
        && plan.spec.requires_state()
        && plan.spec.checkpoint.is_some()
}

fn state_map(
    plan: &JobPlan,
    state: Option<Arc<dyn crate::state::StateBackend>>,
) -> BTreeMap<String, Arc<dyn crate::state::StateBackend>> {
    let Some(state) = state else {
        return BTreeMap::new();
    };
    plan.tasks
        .iter()
        .filter(|task| {
            plan.spec
                .operators
                .iter()
                .find(|operator| operator.id == task.operator_id)
                .is_some_and(|operator| {
                    operator.stateful || operator.kind == crate::job::OperatorKind::Window
                })
        })
        .map(|task| (task.id.clone(), state.clone()))
        .collect()
}

#[allow(clippy::type_complexity)]
fn event_time_gates(
    graph: &crate::executor::graph::ExecutionGraph,
) -> Result<
    BTreeMap<
        String,
        Arc<tokio::sync::Mutex<Option<crate::executor::event_time_gate::EventTimeGate>>>,
    >,
    Error,
> {
    let mut gates = BTreeMap::new();
    let mut shared_trackers =
        BTreeMap::<String, Arc<std::sync::Mutex<crate::event_time::WatermarkTracker>>>::new();
    // Chains per watermark group: a group with MORE THAN ONE chain shares a
    // tracker, and its members' keys must be namespaced per chain so two
    // chains observing the same connector topic/partition keep independent
    // progress (otherwise the faster chain advances the shared entry and
    // closes windows the slower one still has events for).
    let mut group_sizes = BTreeMap::<String, usize>::new();
    for chain in &graph.chains {
        if chain
            .source_time
            .as_ref()
            .is_some_and(|time| time.mode == crate::job::TimeMode::EventTime)
        {
            let group = chain
                .watermark_group
                .clone()
                .unwrap_or_else(|| chain.entry_task_id().to_owned());
            *group_sizes.entry(group).or_insert(0) += 1;
        }
    }
    for chain in &graph.chains {
        let Some(source_time) = chain
            .source_time
            .as_ref()
            .filter(|time| time.mode == crate::job::TimeMode::EventTime)
        else {
            continue;
        };
        let group = chain
            .watermark_group
            .clone()
            .unwrap_or_else(|| chain.entry_task_id().to_owned());
        // The group is the identity of the downstream watermark component.
        // Source edges feeding the same Window must classify lateness against
        // one shared minimum, even when their local source contracts or
        // timing vectors were constructed independently.
        let gate_shared = group_sizes.get(&group).copied().unwrap_or(0) > 1;
        let tracker = match shared_trackers.entry(group) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let tracker = crate::event_time::WatermarkTracker::from_time_spec(source_time)?;
                let tracker = Arc::new(std::sync::Mutex::new(tracker));
                entry.insert(tracker.clone());
                tracker
            }
        };
        let mut gate = crate::executor::event_time_gate::EventTimeGate::new_with_shared_tracker(
            source_time,
            chain.window_timings.clone(),
            tracker,
        )?;
        if gate_shared {
            gate = gate.with_namespace(chain.entry_task_id());
        }
        gates.insert(
            chain.entry_task_id().to_owned(),
            Arc::new(tokio::sync::Mutex::new(Some(gate))),
        );
    }
    Ok(gates)
}

/// Seed every event-time gate with the connector's complete assignment before
/// restoring checkpointed progress.  A Kafka reader may have several idle
/// physical partitions; leaving those partitions out would let the first fast
/// partition advance the shared minimum before the idle partition's first
/// record arrives.
async fn seed_event_time_partitions(
    graph: &crate::executor::graph::ExecutionGraph,
    gates: &BTreeMap<
        String,
        Arc<tokio::sync::Mutex<Option<crate::executor::event_time_gate::EventTimeGate>>>,
    >,
) -> Result<(), Error> {
    for chain in &graph.chains {
        let Some(gate) = gates.get(chain.entry_task_id()) else {
            continue;
        };
        let Some(source) = chain.source.as_ref() else {
            continue;
        };
        let source_id = chain.entry_task_id();
        let mut partitions = source
            .watermark_partitions()
            .await?
            .into_iter()
            .map(|partition| partition.with_source_identity(source_id))
            .collect::<Vec<_>>();
        if partitions.is_empty() {
            if let Some(partition) = chain.source_partition {
                partitions.push(crate::event_time::EventTimePartition::for_source(
                    source_id, partition,
                ));
            }
        }
        if !partitions.is_empty() {
            if let Some(gate) = gate.lock().await.as_mut() {
                gate.seed_partitions(&partitions)
            }
        }
    }
    Ok(())
}

async fn restore_event_time_watermarks(
    graph: &crate::executor::graph::ExecutionGraph,
    gates: &BTreeMap<
        String,
        Arc<tokio::sync::Mutex<Option<crate::executor::event_time_gate::EventTimeGate>>>,
    >,
    watermarks_ms: &BTreeMap<String, i64>,
    watermark_partitions: &BTreeMap<String, Vec<crate::checkpoint::WatermarkPosition>>,
) {
    for (task_id, partitions) in watermark_partitions {
        if let Some(gate) = gates.get(task_id) {
            let mut gate = gate.lock().await;
            if let Some(gate) = gate.as_mut() {
                for partition in partitions {
                    gate.restore_partition_key(
                        &crate::event_time::EventTimePartition::new(
                            partition.topic.clone(),
                            partition.partition,
                        )
                        .with_source_identity(task_id),
                        partition.watermark_ms,
                    );
                }
            }
        }
    }
    for chain in &graph.chains {
        if watermark_partitions
            .get(chain.entry_task_id())
            .is_some_and(|partitions| !partitions.is_empty())
        {
            continue;
        }
        let Some(watermark) = watermarks_ms.get(chain.entry_task_id()) else {
            continue;
        };
        if let Some(gate) = gates.get(chain.entry_task_id()) {
            let mut gate_guard = gate.lock().await;
            if let Some(gate) = gate_guard.as_mut() {
                let known = gate.known_partitions();
                if known.is_empty() {
                    let partition = crate::event_time::EventTimePartition::for_source(
                        chain.entry_task_id(),
                        chain.source_partition.unwrap_or(0),
                    );
                    gate.restore_partition_key(&partition, *watermark);
                } else {
                    for partition in known {
                        gate.restore_partition_key(&partition, *watermark);
                    }
                }
            }
        }
    }
}

async fn close_inputs(inputs: &[Arc<dyn crate::input::Input>]) {
    for input in inputs.iter().rev() {
        if let Err(error) = input.close().await {
            tracing::warn!(%error, "failed to close input after local Job startup failure");
        }
    }
}

/// Determine whether keyed state can be restored without moving entries.
/// A changed task set needs an explicit, validated rescale.
fn validate_manifest_task_compatibility(
    manifest: &crate::checkpoint::CheckpointManifest,
    plan: &JobPlan,
) -> Result<(), Error> {
    let plan_tasks: BTreeSet<&str> = plan.tasks.iter().map(|task| task.id.as_str()).collect();
    let manifest_tasks: BTreeSet<&str> = manifest
        .task_attempts
        .iter()
        .map(|attempt| attempt.task_id.as_str())
        .collect();
    if plan_tasks != manifest_tasks {
        let removed: Vec<&str> = manifest_tasks.difference(&plan_tasks).copied().collect();
        let added: Vec<&str> = plan_tasks.difference(&manifest_tasks).copied().collect();
        return Err(Error::Config(format!(
            "recovery artifact '{}' was written under a different task set than the current plan \
             (parallelism or operator topology changed; removed tasks {:?}, added tasks {:?}); \
             enable rescale for a supported keyed parallelism change, restore the original \
             parallelism or reset state with a fresh checkpoint/savepoint",
            manifest.checkpoint_id, removed, added
        )));
    }
    Ok(())
}

enum LocalManifestScan {
    Restore,
    Retention,
}

/// A cut becomes recoverable when its manifest is published. Files added next
/// to an old manifest must not promote that cut on restart or at retention.
fn local_manifest_candidates(
    entries: impl IntoIterator<Item = std::io::Result<PathBuf>>,
    scan: LocalManifestScan,
) -> std::io::Result<Vec<(std::time::SystemTime, PathBuf)>> {
    let mut candidates = Vec::new();
    for entry in entries {
        let path = match entry {
            Ok(path) => path.join("manifest.json"),
            // A partial list is useful for retention, but must never drive
            // restore: a failed entry could have held the newest checkpoint.
            Err(_) if matches!(scan, LocalManifestScan::Retention) => continue,
            Err(error) => return Err(error),
        };
        let Ok(metadata) = path.metadata() else {
            continue;
        };
        if metadata.is_file() {
            let modified = metadata
                .modified()
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            candidates.push((modified, path));
        }
    }
    // A coarse filesystem may give several cuts the same timestamp. Locally
    // generated IDs end in numeric timestamp/sequence; compare them numerically
    // (10 follows 9). Other IDs still receive a deterministic path tie-break.
    fn local_id_order(path: &std::path::Path) -> Option<(u128, u64)> {
        let id = path
            .parent()?
            .file_name()?
            .to_str()?
            .strip_prefix("local-")?;
        let (prefix, sequence) = id.rsplit_once('-')?;
        let (_, timestamp) = prefix.rsplit_once('-')?;
        Some((timestamp.parse().ok()?, sequence.parse().ok()?))
    }
    candidates.sort_by(|(time_a, path_a), (time_b, path_b)| {
        time_a
            .cmp(time_b)
            .then_with(|| local_id_order(path_a).cmp(&local_id_order(path_b)))
            .then_with(|| path_a.cmp(path_b))
    });
    Ok(candidates)
}

fn latest_local_checkpoint(
    root: &std::path::Path,
    plan: &JobPlan,
) -> Result<Option<crate::checkpoint::CheckpointManifest>, Error> {
    let (directory, prefix, kind) = match plan.spec.recovery {
        crate::job::RecoveryPolicy::LatestSavepoint => (
            root.join("savepoints"),
            "savepoints",
            crate::checkpoint::RecoveryArtifactKind::Savepoint,
        ),
        _ => (
            root.join("checkpoints"),
            "checkpoints",
            crate::checkpoint::RecoveryArtifactKind::Checkpoint,
        ),
    };
    let entries = match std::fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(Error::Process(format!(
                "scan local recovery directory '{}': {error}",
                directory.display()
            )))
        }
    };
    let candidates = local_manifest_candidates(
        entries.map(|entry| entry.map(|entry| entry.path())),
        LocalManifestScan::Restore,
    )
    .map_err(|error| {
        Error::Process(format!(
            "scan local recovery directory '{}': {error}",
            directory.display()
        ))
    })?;
    let repository = crate::checkpoint::CheckpointRepository::new(
        crate::checkpoint::FileCheckpointStore::new(root)?,
    );
    let state_format = plan
        .spec
        .state
        .as_ref()
        .map(|state| state.format_version)
        .unwrap_or(1);
    let planned_tasks = plan
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<BTreeSet<_>>();
    for (_, path) in candidates.into_iter().rev() {
        let Some(id) = path
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
        else {
            continue;
        };
        let artifact = crate::checkpoint::RecoveryArtifact {
            id: id.to_owned(),
            kind,
            manifest_key: format!("{prefix}/{id}/manifest.json"),
            job_version: plan.spec.version,
            format_version: state_format,
            created_at_ms: 0,
            status: crate::checkpoint::CheckpointStatus::Completed,
        };
        let Ok(manifest) = repository.read_manifest(&artifact) else {
            continue;
        };
        if manifest.job_id == plan.spec.id
            && (manifest.task_attempts.len() != planned_tasks.len()
                || manifest
                    .task_attempts
                    .iter()
                    .any(|task| !planned_tasks.contains(&task.task_id))
                || crate::checkpoint::manifest_has_duplicate_tasks(&manifest))
        {
            // Pin this cut. Falling through to an older checkpoint at the
            // requested width could silently lose the newer committed state.
            if !plan.spec.rescale {
                return Ok(None);
            }
            validate_local_rescale_cut(&repository, plan, &manifest, id, state_format)?;
            return Ok(Some(manifest));
        }
        if manifest.state_snapshots.is_empty() {
            continue;
        }
        // One shared compatibility evaluation (task membership, formats,
        // version direction, checksum) — the same verdict the Hub and Agent
        // would reach for this artifact.
        let compatibility = crate::checkpoint::evaluate_recovery_compatibility(
            &manifest,
            &plan.spec.id,
            plan.spec.version,
            state_format,
            &planned_tasks,
        );
        if !compatibility.is_compatible() {
            tracing::warn!(
                job_id = %plan.spec.id,
                checkpoint = %manifest.checkpoint_id,
                reason = compatibility.reason.as_deref().unwrap_or("incompatible"),
                "skipping incompatible local recovery artifact"
            );
            continue;
        }
        if let Err(reason) = crate::checkpoint::validate_state_snapshot_task_set(
            &manifest.state_snapshots,
            &planned_tasks,
        ) {
            tracing::warn!(
                job_id = %plan.spec.id,
                checkpoint = %manifest.checkpoint_id,
                expected = ?planned_tasks,
                reason = %reason,
                "skipping local recovery artifact with invalid task snapshots"
            );
            continue;
        }
        let namespace_prefix =
            crate::job::state_namespace_prefix(&plan.spec.id, plan.spec.state.as_ref());
        let snapshots_are_compatible = manifest.state_snapshots.iter().all(|snapshot_ref| {
            repository
                .read_state_snapshot(snapshot_ref)
                .ok()
                .is_some_and(|snapshot| {
                    crate::checkpoint::validate_state_snapshot_namespace(
                        &snapshot,
                        &namespace_prefix,
                    )
                    .is_ok()
                })
        });
        if snapshots_are_compatible {
            return Ok(Some(manifest));
        }
    }
    Ok(None)
}

/// Bind a local snapshot to the JobSpec that wrote it. The reference URI
/// is covered by the manifest seal, so no unsealed side file or change to
/// the shared checkpoint schema is needed. On recovery the caller restores
/// the original width before comparing. Only the rescale opt-in may differ;
/// even changes to max_parallelism or same-ID operator config are rejected.
/// This is a compatibility check, not authentication of untrusted storage.
fn local_snapshot_scope(spec: &JobSpec, id: &str) -> Result<String, Error> {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let mut shape = serde_json::to_value(spec)?;
    shape["rescale"] = serde_json::Value::Bool(false);
    shape.sort_all_objects();
    let mut scope = format!("{id}/local-plan-v1-");
    for byte in Sha256::digest(serde_json::to_vec(&shape)?) {
        write!(scope, "{byte:02x}").expect("writing to a String cannot fail");
    }
    Ok(scope)
}

/// The local writer references one snapshot from all tasks. Reconstruct
/// its original width, validate the complete original operator layout and
/// then prove this was the same program except for the requested rescale.
fn validate_local_rescale_cut(
    repository: &crate::checkpoint::CheckpointRepository<crate::checkpoint::FileCheckpointStore>,
    plan: &JobPlan,
    manifest: &crate::checkpoint::CheckpointManifest,
    id: &str,
    state_format: u32,
) -> Result<(), Error> {
    let reference = manifest.state_snapshots.first().ok_or_else(|| {
        Error::Config(format!(
            "cannot rescale checkpoint '{id}': missing state snapshot"
        ))
    })?;
    if manifest.checkpoint_id != id
        || manifest.in_flight_barrier.checkpoint_id != id
        || manifest.in_flight_barrier.generation != manifest.generation
        || manifest.state_snapshots.iter().any(|other| {
            other.uri != reference.uri
                || other.checksum != reference.checksum
                || other.bytes != reference.bytes
        })
    {
        return Err(Error::Config(format!(
            "cannot rescale checkpoint '{id}': inconsistent local barrier or snapshot references"
        )));
    }
    // JobPlan assigns every operator the same width. The exact task-set
    // check below also excludes partial, duplicate and renamed subtasks.
    let width = manifest
        .task_attempts
        .len()
        .checked_div(plan.spec.operators.len())
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| Error::Config(format!("invalid task count in checkpoint '{id}'")))?;
    let previous = JobPlan::compile(JobSpec {
        parallelism: width,
        ..plan.spec.clone()
    })?;
    let tasks = previous
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<BTreeSet<_>>();
    let compatibility = crate::checkpoint::evaluate_recovery_compatibility(
        manifest,
        &plan.spec.id,
        plan.spec.version,
        state_format,
        &tasks,
    );
    if !compatibility.is_compatible() {
        return Err(Error::Config(
            compatibility
                .reason
                .unwrap_or_else(|| format!("incompatible checkpoint '{id}'")),
        ));
    }
    crate::checkpoint::validate_state_snapshot_task_set(&manifest.state_snapshots, &tasks)
        .map_err(Error::Config)?;
    validate_local_rescale(plan, manifest)?;

    // The task IDs and owner checks cannot distinguish, for example,
    // a different key field on an operator with the same name.
    let scope = local_snapshot_scope(&previous.spec, id)?;
    if !reference.uri.starts_with(&format!("checkpoints/{scope}/")) {
        return Err(Error::Config(format!(
            "cannot rescale checkpoint '{id}': missing or mismatched local JobSpec fingerprint; \
             restart with the original specification and parallelism to write a fresh checkpoint"
        )));
    }
    let snapshot = repository.read_state_snapshot(reference)?;
    let prefix = crate::job::state_namespace_prefix(&plan.spec.id, plan.spec.state.as_ref());
    crate::checkpoint::validate_state_snapshot_namespace(&snapshot, &prefix)
        .map_err(Error::Config)?;
    let original = RescaleContext { plan: previous };
    for entry in snapshot.entries {
        let namespace = entry.namespace.clone();
        if original.redistribute(entry)?.namespace != namespace {
            return Err(Error::Config(format!(
                "cannot rescale checkpoint '{id}': state does not match its original key-group owner"
            )));
        }
    }
    Ok(())
}

/// Local source tasks bind physical partitions by subtask number. Key-group
/// migration is not a protocol for moving their offsets or watermark gates.
/// Fail before opening the backend; falling back to an older cut here would
/// silently rewind progress.
fn validate_local_rescale(
    plan: &JobPlan,
    manifest: &crate::checkpoint::CheckpointManifest,
) -> Result<(), Error> {
    if !manifest.source_positions.is_empty()
        || manifest
            .source_positions_by_task
            .values()
            .any(|v| !v.is_empty())
        || !manifest.watermarks_ms.is_empty()
        || manifest
            .watermark_partitions
            .values()
            .any(|v| !v.is_empty())
    {
        return Err(Error::Config(format!(
            "cannot rescale checkpoint '{}': task-bound source progress requires the original parallelism",
            manifest.checkpoint_id
        )));
    }
    for operator in &plan.spec.operators {
        if (operator.stateful || operator.kind == crate::job::OperatorKind::Window)
            && plan
                .spec
                .edges
                .iter()
                .any(|edge| edge.to == operator.id && !edge.partitioned)
        {
            return Err(Error::Config(format!(
                "cannot rescale stateful operator '{}': all incoming edges must be partitioned",
                operator.id
            )));
        }
    }
    Ok(())
}

/// Redistributes keyed state entries across a rescaled task set: each
/// entry's user key is recovered from its operator-specific state-key
/// encoding, hashed with the same normalization the routing path uses, and
/// the entry is rewritten under the new owning task's namespace.
///
/// Shared by the local runner and the distributed Agent recovery path: the
/// encoding whitelist and key-group resolution must not fork.
pub struct RescaleContext {
    plan: JobPlan,
}

impl RescaleContext {
    pub fn from_plan(plan: &JobPlan) -> Result<Self, Error> {
        Ok(Self { plan: plan.clone() })
    }

    /// The routing-hash input for one state entry: the user key in the exact
    /// byte form `hash_column`/`task_for_key` hash.
    fn routing_key_bytes(&self, namespace: &str, key: &[u8]) -> Result<Vec<u8>, Error> {
        let operator_id = namespace_operator(namespace)?;
        let is_window = self.plan.spec.operators.iter().any(|operator| {
            operator.id == operator_id && operator.kind == crate::job::OperatorKind::Window
        });
        if is_window {
            // Window state key = window_start (8-byte BE) + utf8 user key.
            let user_key = key
                .get(8..)
                .ok_or_else(|| Error::Process("corrupt window state key during rescale".into()))?;
            return Ok(user_key.to_vec());
        }
        // StatefulOperator state key = "<tag>:" + value encoding for
        // string/binary keys, and the PERSISTED integer form is a BARE tag
        // ("i64" + 8-byte BE) — released versions wrote that shape, so both
        // forms parse here; the post-tag bytes are exactly the routing hash
        // input and the null sentinels ("null:<tag>") hash as-is.
        if let Some(rest) = key.strip_prefix(b"utf8:") {
            return Ok(rest.to_vec());
        }
        // Persisted integer keys are a BARE tag followed by the fixed-width
        // big-endian payload. Match the exact length FIRST: the first payload
        // byte can be ':' (0x3a), so a bare i8 key for value 58 is exactly
        // `b"i8:"` and would otherwise be taken for the colon-delimited form,
        // yielding an empty routing key. No tag is a prefix of another, so
        // the match is unambiguous.
        for (tag, width) in [
            (&b"i8"[..], 1usize),
            (&b"i16"[..], 2),
            (&b"i32"[..], 4),
            (&b"i64"[..], 8),
            (&b"u8"[..], 1),
            (&b"u16"[..], 2),
            (&b"u32"[..], 4),
            (&b"u64"[..], 8),
        ] {
            if key.len() == tag.len() + width {
                if let Some(rest) = key.strip_prefix(tag) {
                    return Ok(rest.to_vec());
                }
            }
        }
        // Colon-delimited tags: string/binary keys and the tagged integer
        // forms written by intermediate builds.
        for tag in [
            &b"binary:"[..],
            b"i8:",
            b"i16:",
            b"i32:",
            b"i64:",
            b"u8:",
            b"u16:",
            b"u32:",
            b"u64:",
        ] {
            if let Some(rest) = key.strip_prefix(tag) {
                return Ok(rest.to_vec());
            }
        }
        if key.starts_with(b"null:") {
            return Ok(key.to_vec());
        }
        Err(Error::Process(format!(
            "state entry for operator '{operator_id}' uses an unrecognized key encoding;              rescale redistribution cannot derive its routing key"
        )))
    }

    pub fn redistribute(
        &self,
        entry: crate::state::StateEntry,
    ) -> Result<crate::state::StateEntry, Error> {
        let operator_id = namespace_operator(&entry.namespace)?;
        let routing_key = self.routing_key_bytes(&entry.namespace, &entry.key)?;
        let group = crate::job::key_group_for_key(&routing_key, self.plan.spec.max_parallelism)?;
        let owner = self
            .plan
            .tasks
            .iter()
            .find(|task| {
                task.operator_id == operator_id
                    && task
                        .partitions
                        .iter()
                        .any(|partition| partition.key_group.contains(group))
            })
            .ok_or_else(|| {
                Error::Process(format!(
                    "rescale found no owner task for key group {group} of operator '{operator_id}'"
                ))
            })?;
        let new_namespace = crate::job::effective_state_namespace(
            &self.plan.spec.id,
            self.plan.spec.state.as_ref(),
            &operator_id,
            &owner.id,
        );
        Ok(crate::state::StateEntry {
            namespace: new_namespace,
            ..entry
        })
    }

    /// The task-id segment of a redistributed entry's namespace. Distributed
    /// recovery uses it to keep only the entries this node's assignments own
    /// (mirror of [`namespace_operator`]'s percent-decoding).
    pub fn task_of_namespace(namespace: &str) -> Result<String, Error> {
        let marker = ":task:";
        let start = namespace
            .find(marker)
            .ok_or_else(|| Error::Process("state namespace lacks a task segment".into()))?
            + marker.len();
        percent_decode(namespace[start..].split(':').next().unwrap_or_default())
    }
}

/// Decode the percent-encoding used by `encode_state_component` for every
/// escaped byte, not just `%3A`/`%25`: operator/task ids may contain `/`,
/// spaces, or non-ASCII characters and must round-trip to the plan's id.
fn percent_decode(value: &str) -> Result<String, Error> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = value.get(index + 1..index + 3).ok_or_else(|| {
                Error::Process(format!(
                    "state namespace has a truncated percent escape: {value}"
                ))
            })?;
            let byte = u8::from_str_radix(hex, 16).map_err(|_| {
                Error::Process(format!(
                    "state namespace has an invalid percent escape: {value}"
                ))
            })?;
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded)
        .map_err(|_| Error::Process(format!("state namespace is not valid UTF-8: {value}")))
}

/// Extract the operator-id segment from a state namespace built by
/// `effective_state_namespace` (`...:operator:<id>:task:<id>` with
/// percent-encoded components).
fn namespace_operator(namespace: &str) -> Result<String, Error> {
    let marker = ":operator:";
    let start = namespace
        .find(marker)
        .ok_or_else(|| Error::Process("state namespace lacks an operator segment".into()))?
        + marker.len();
    let rest = &namespace[start..];
    let end = rest.find(":task:").unwrap_or(rest.len());
    percent_decode(&rest[..end])
}

fn restore_local_snapshot<S: crate::checkpoint::CheckpointStore>(
    repository: &crate::checkpoint::CheckpointRepository<S>,
    manifest: &crate::checkpoint::CheckpointManifest,
    state: &Arc<dyn crate::state::StateBackend>,
    namespace_prefix: &str,
    rescale: Option<&RescaleContext>,
) -> Result<(), Error> {
    let mut entries = BTreeMap::<(String, Vec<u8>), crate::state::StateEntry>::new();
    let mut restored = BTreeSet::new();
    for snapshot_ref in &manifest.state_snapshots {
        if rescale.is_some()
            && !restored.insert((&snapshot_ref.uri, snapshot_ref.checksum, snapshot_ref.bytes))
        {
            continue;
        }
        let snapshot = repository.read_state_snapshot(snapshot_ref)?;
        crate::checkpoint::validate_state_snapshot_namespace(&snapshot, namespace_prefix)
            .map_err(Error::Config)?;
        if snapshot.format_version != state.format_version() {
            return Err(Error::Config(format!(
                "checkpoint state format {} is incompatible with local backend format {}",
                snapshot.format_version,
                state.format_version()
            )));
        }
        for entry in snapshot.entries {
            let entry = match rescale {
                Some(context) => context.redistribute(entry)?,
                None => entry,
            };
            let previous = entries.insert((entry.namespace.clone(), entry.key.clone()), entry);
            if rescale.is_some() && previous.is_some() {
                return Err(Error::Config(format!(
                    "cannot rescale checkpoint '{}': multiple state entries map to the same key",
                    manifest.checkpoint_id
                )));
            }
        }
    }
    let snapshot =
        crate::state::StateSnapshot::new(state.format_version(), entries.into_values().collect());
    state.restore(&snapshot)
}

fn local_checkpoint_catalog(
    root: &std::path::Path,
    store: &crate::checkpoint::FileCheckpointStore,
    plan: &JobPlan,
) -> crate::checkpoint::CheckpointCatalog {
    let mut catalog = crate::checkpoint::CheckpointCatalog::default();
    let directory = root.join("checkpoints");
    let Ok(candidates) = std::fs::read_dir(directory).and_then(|entries| {
        local_manifest_candidates(
            entries.map(|entry| entry.map(|entry| entry.path())),
            LocalManifestScan::Retention,
        )
    }) else {
        return catalog;
    };
    let repository = crate::checkpoint::CheckpointRepository::new(store.clone());
    let format_version = plan
        .spec
        .state
        .as_ref()
        .map(|state| state.format_version)
        .unwrap_or(1);
    for (modified, path) in candidates {
        let Some(id) = path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|name| name.to_str())
        else {
            continue;
        };
        let artifact = crate::checkpoint::RecoveryArtifact {
            id: id.to_owned(),
            kind: crate::checkpoint::RecoveryArtifactKind::Checkpoint,
            manifest_key: format!("checkpoints/{id}/manifest.json"),
            job_version: plan.spec.version,
            format_version,
            created_at_ms: modified
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .ok()
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or_default(),
            status: crate::checkpoint::CheckpointStatus::Completed,
        };
        if let Ok(manifest) = repository.read_manifest(&artifact) {
            if manifest.job_id == plan.spec.id
                && manifest.job_version <= plan.spec.version
                && manifest.format_version == format_version
            {
                catalog.record(artifact);
            }
        }
    }
    catalog
}

async fn run_local_checkpoint_loop(
    handle: Arc<crate::executor::kernel_handle::KernelJobHandle>,
    plan: JobPlan,
    participants: Vec<String>,
    checkpoint: crate::job::CheckpointSpec,
    stop: CancellationToken,
) {
    let root = match local_checkpoint_root(&checkpoint.object_store_uri) {
        Ok(root) => root,
        Err(error) => {
            tracing::error!(job_id = %plan.spec.id, %error, "local Job checkpointing disabled");
            return;
        }
    };
    let store = loop {
        match crate::checkpoint::FileCheckpointStore::new(&root) {
            Ok(store) => break store,
            Err(error) => {
                // A temporarily unwritable directory must not disable
                // checkpointing for the rest of the process lifetime; retry
                // until the store opens or the job stops.
                tracing::warn!(
                    job_id = %plan.spec.id,
                    %error,
                    "local Job checkpoint store could not be opened; retrying"
                );
                tokio::select! {
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
                }
            }
        }
    };
    let mut catalog = local_checkpoint_catalog(&root, &store, &plan);
    let mut ticker =
        tokio::time::interval(std::time::Duration::from_millis(checkpoint.interval_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sequence = 0u64;
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = ticker.tick() => {
                let timestamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|duration| duration.as_millis())
                    .unwrap_or(sequence as u128);
                let checkpoint_id = format!("local-{}-{timestamp}-{sequence}", plan.spec.id);
                sequence = sequence.saturating_add(1);
                match handle.checkpoint_barrier_with_details(checkpoint_id.clone(), 0).await {
                    Ok((
                        snapshot,
                        _flat_source_positions,
                        watermarks_ms,
                        watermark_partitions,
                        source_positions_by_task,
                    )) => {
                        if let Err(error) = persist_local_checkpoint(
                            &store,
                            &mut catalog,
                            &plan,
                            &participants,
                            &checkpoint,
                            snapshot,
                            source_positions_by_task,
                            watermarks_ms,
                            watermark_partitions,
                            &checkpoint_id,
                        ) {
                            tracing::warn!(job_id = %plan.spec.id, %error, "local Job checkpoint failed; data processing continues");
                        }
                    }
                    Err(error) => {
                        tracing::warn!(job_id = %plan.spec.id, %error, "local Job barrier failed; data processing continues");
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn persist_local_checkpoint(
    store: &crate::checkpoint::FileCheckpointStore,
    catalog: &mut crate::checkpoint::CheckpointCatalog,
    plan: &JobPlan,
    participants: &[String],
    checkpoint: &crate::job::CheckpointSpec,
    snapshot: crate::state::StateSnapshot,
    source_positions_by_task: BTreeMap<String, Vec<crate::checkpoint::SourcePosition>>,
    watermarks_ms: BTreeMap<String, i64>,
    watermark_partitions: BTreeMap<String, Vec<crate::checkpoint::WatermarkPosition>>,
    checkpoint_id: &str,
) -> Result<(), Error> {
    let repository = crate::checkpoint::CheckpointRepository::new(store.clone());
    let scope = local_snapshot_scope(&plan.spec, checkpoint_id)?;
    let state_ref = repository.write_state_snapshot(&scope, &snapshot)?;
    let state_refs = participants
        .iter()
        .map(|task_id| crate::checkpoint::StateSnapshotRef {
            task_id: task_id.clone(),
            ..state_ref.clone()
        })
        .collect::<Vec<_>>();
    let mut coordinator = crate::checkpoint::CheckpointCoordinator::new(
        plan.spec.id.clone(),
        plan.spec.version,
        0,
        snapshot.format_version,
        participants.iter().cloned(),
    );
    let barrier = coordinator.start(checkpoint_id.to_owned())?;
    for task_id in participants {
        coordinator.acknowledge(crate::checkpoint::TaskCheckpointAck {
            task_id: task_id.clone(),
            attempt_id: format!("{task_id}:local:0"),
            partition: plan
                .task(task_id)
                .and_then(|task| task.partitions.first())
                .map(|partition| partition.id)
                .unwrap_or_default(),
            checkpoint_id: barrier.checkpoint_id.clone(),
            generation: barrier.generation,
            state: snapshot.clone(),
            // Each source task carries ONLY the positions its own chain
            // reported: handing the whole flat list to the first source task
            // would mis-restore every other source sharing topic/partition.
            source_positions: source_positions_by_task
                .get(task_id)
                .cloned()
                .unwrap_or_default(),
            watermark_ms: watermarks_ms.get(task_id).copied(),
            watermark_partitions: watermark_partitions
                .get(task_id)
                .cloned()
                .unwrap_or_default(),
        })?;
    }
    let attempts = participants
        .iter()
        .map(|task_id| crate::checkpoint::TaskAttemptSnapshot {
            task_id: task_id.clone(),
            attempt_id: format!("{task_id}:local:0"),
            node_id: "local".into(),
        })
        .collect::<Vec<_>>();
    let manifest = coordinator.complete(attempts, state_refs)?;
    let planned_tasks = participants.iter().cloned().collect::<BTreeSet<_>>();
    let artifact = repository.write_checkpoint_with_plan(&manifest, &planned_tasks)?;
    catalog.record(artifact);
    let removed = catalog.retain_checkpoints(checkpoint.retention as usize);
    for (index, artifact) in removed.iter().enumerate() {
        if let Err(error) = repository.delete(artifact) {
            // The catalog already forgot these entries. Re-record the failed
            // item and every later one so a later cycle retries the physical
            // deletion instead of leaking objects until a restart.
            for pending in &removed[index..] {
                catalog.record(pending.clone());
            }
            return Err(error);
        }
    }
    Ok(())
}

fn local_checkpoint_root(uri: &str) -> Result<PathBuf, Error> {
    if let Some(path) = uri.strip_prefix("file://") {
        let path = PathBuf::from(path);
        if path.as_os_str().is_empty() {
            return Err(Error::Config(
                "file checkpoint URI has an empty path".into(),
            ));
        }
        return Ok(path);
    }
    if uri.contains("://") {
        return Err(Error::Config(format!(
            "local Job checkpoint store '{}' is not local; use file:///path",
            uri
        )));
    }
    Ok(PathBuf::from(uri))
}

#[cfg(test)]
/// Run a local Job through the same command-driven kernel runner used by an
/// Agent.  Jobs with a checkpoint section get an embedded interval driver;
/// jobs without one still use the same graph, state, and event-time setup but
/// do not create a checkpoint task.
pub(crate) async fn run_job_with_checkpoints<A: JobComponentAdapter>(
    spec: &JobSpec,
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
) -> Result<(), Error> {
    run_job_with_checkpoints_started(spec, adapter, resource, cancellation, None, None).await
}
#[cfg(test)]
/// Run a JobPlan's assigned task subset (Agent mode). The assignment must not
/// split an edge across the co-location boundary.
pub(crate) async fn run_job_tasks<A: JobComponentAdapter>(
    plan: &JobPlan,
    task_ids: &[String],
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
) -> Result<(), Error> {
    let mut graph =
        ExecutionGraphBuilder::default().build_subgraph(plan, task_ids, adapter, resource, None)?;
    graph.temporaries = resource.temporary.values().cloned().collect();
    run_graph(graph, cancellation).await
}
#[cfg(test)]
/// Run a whole JobSpec with per-chain checkpoint hooks (entry task id →
/// hook). Used by callers that drive a `BarrierCoordinator`.
pub(crate) async fn run_job_with_hooks<A: JobComponentAdapter>(
    spec: &JobSpec,
    adapter: &A,
    resource: &mut Resource,
    cancellation: CancellationToken,
    hooks: BTreeMap<String, ChainHooks>,
) -> Result<(), Error> {
    let plan = JobPlan::compile(spec.clone())?;
    let state = local_state_backend(&plan)?;
    let builder = match state {
        Some(state) => ExecutionGraphBuilder::default().with_state(state),
        None => ExecutionGraphBuilder::default(),
    };
    let mut graph = builder.build(&plan, adapter, resource)?;
    graph.temporaries = resource.temporary.values().cloned().collect();
    run_graph_with_hooks(graph, cancellation, hooks).await
}
#[cfg(test)]
/// Convenience for building the shared `Resource` outside the executor.
pub(crate) fn shared_resource(resource: Resource) -> std::sync::Arc<Resource> {
    // `Resource` is not `Sync` (its `input_names` RefCell is only touched
    // during the single-threaded build phase), so this Arc is shared for
    // cheap cloning, never for cross-thread mutation of that field.
    #[allow(clippy::arc_with_non_send_sync)]
    std::sync::Arc::new(resource)
}

#[cfg(test)]
mod validation_tests;

#[cfg(test)]
mod runner_tests;

#[cfg(test)]
mod metrics_registry_tests;
