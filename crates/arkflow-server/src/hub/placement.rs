//! Job reconciliation and node placement: retention, fencing, ranking.

use super::checkpoint::recovery_record_is_compatible;
use super::command_metrics::CommandMetrics;
use super::error::HubError;
use super::operations::{is_durable_job_start, MAX_JOB_OPERATION_RETRIES};
use super::wire::{AgentOperation, HubOperation, HubOperationState, NodeConnectionState};
use super::{now_ms, persist_operation, Hub, NodeRecord};
use crate::agent::recovery_record_is_valid;
use crate::storage::{JobCheckpointRecord, JobPauseUpdate, JobRecord, StorageError};
use arkflow_core::control::NodeMaintenanceState;
use arkflow_core::job::{JobSpec, PlacementStrategy, RecoveryPolicy, StateDurability};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

/// The checkpoint, not the TCP receipt session, is the common recovery
/// boundary for a pipelined split Job with durable operator state.
pub(super) fn coordinated_split(spec: &JobSpec) -> bool {
    spec.placement == PlacementStrategy::Split
        && spec.requires_state()
        && spec.checkpoint.is_some()
        && spec
            .state
            .as_ref()
            .is_some_and(|state| state.durability == StateDurability::Durable)
}

const MAX_JOB_RECONCILIATIONS_PER_TICK: usize = 256;
/// Fleet-level "node pressuring" judgment: memory used ratio or CPU above
/// the threshold. Evaluated against the LATEST report's gauges; a node
/// without usable gauges is never pressuring (fail-safe: no data, no move).
const PRESSURE_MEMORY_USED_RATIO: f64 = 0.9;
const PRESSURE_CPU_PERCENT: f64 = 90.0;

pub(crate) fn node_under_pressure(metrics: &BTreeMap<String, f64>) -> bool {
    let memory_pressuring = match (
        metrics.get("node_memory_used_bytes"),
        metrics.get("node_memory_total_bytes"),
    ) {
        (Some(used), Some(total)) if total.is_finite() && *total > 0.0 && used.is_finite() => {
            used / total >= PRESSURE_MEMORY_USED_RATIO
        }
        _ => false,
    };
    let cpu_pressuring = metrics
        .get("node_cpu_usage_percent")
        .is_some_and(|cpu| cpu.is_finite() && *cpu >= PRESSURE_CPU_PERCENT);
    memory_pressuring || cpu_pressuring
}

/// How long a node's gauges stay eligible for Hub resource decisions —
/// headroom ranking and rebalance pressure alike — after its last report.
/// Agents report every couple of seconds, so past this window (about five
/// missed report ticks) a silent node ranks as gauge-less and its frozen
/// pressure streak no longer drives relocation. The Agent-side sampler has
/// its own independent staleness window; the two are not coupled.
pub(crate) const RESOURCE_GAUGE_FRESH_MS: u64 = 10_000;

/// Headroom ordering key for placement ranking: fresh-gauged nodes rank
/// (1, memory-available ratio, CPU headroom), gauge-less nodes rank
/// (0, 0, 0) and land after every gauged node, in id order. Larger is
/// better in every component.
/// Declared per-node allocations from already-placed Jobs:
/// (cpu_millicores, memory_bytes). Ranking subtracts these from the
/// observed headroom so a loaded-by-declaration node ranks behind an
/// equally-idle one.
pub(crate) type NodeAllocations = BTreeMap<String, (u64, u64)>;

fn headroom_key(
    record: Option<&NodeRecord>,
    now: u64,
    allocated: Option<&(u64, u64)>,
) -> (u8, f64, f64) {
    let Some(record) = record else {
        return (0, 0.0, 0.0);
    };
    if record.last_report_at_ms == 0
        || now.saturating_sub(record.last_report_at_ms) > RESOURCE_GAUGE_FRESH_MS
    {
        return (0, 0.0, 0.0);
    }
    let (Some(used), Some(total)) = (
        record.metrics.get("node_memory_used_bytes"),
        record.metrics.get("node_memory_total_bytes"),
    ) else {
        return (0, 0.0, 0.0);
    };
    if !total.is_finite() || *total <= 0.0 || !used.is_finite() {
        return (0, 0.0, 0.0);
    }
    let (allocated_cpu, allocated_memory) = allocated.copied().unwrap_or((0, 0));
    let effective_available = (total - used - allocated_memory as f64).max(0.0);
    let memory_available_ratio = (effective_available / total).clamp(0.0, 1.0);
    let mut cpu_headroom = record
        .metrics
        .get("node_cpu_usage_percent")
        .filter(|cpu| cpu.is_finite())
        .map(|cpu| (100.0 - cpu).clamp(0.0, 100.0))
        .unwrap_or(0.0);
    // Convert declared millicores into a percentage of the node's CPU
    // capacity when the core count is known; without the gauge the
    // allocation cannot lower the (unknown) percentage.
    if allocated_cpu > 0 {
        if let Some(cores) = record
            .metrics
            .get("node_cpu_cores")
            .copied()
            .filter(|cores| cores.is_finite() && *cores > 0.0)
        {
            let allocated_percent = allocated_cpu as f64 / (cores * 1000.0) * 100.0;
            cpu_headroom = (cpu_headroom - allocated_percent).max(0.0);
        }
    }
    (1, memory_available_ratio, cpu_headroom)
}

/// Rank eligible placement candidates by resource headroom. Pure and
/// deterministic: the ordered output feeds the unchanged assignment logic,
/// so `split-placement`'s "same input, same mapping" contract holds by
/// construction. Nodes with equal headroom (and all gauge-less nodes) tie
/// on node id.
pub(crate) fn rank_candidates(
    candidates: Vec<String>,
    nodes: &BTreeMap<String, NodeRecord>,
    now: u64,
    allocations: &NodeAllocations,
) -> Vec<String> {
    let mut ranked = candidates;
    ranked.sort_by(|left, right| {
        let left_key = headroom_key(nodes.get(left), now, allocations.get(left));
        let right_key = headroom_key(nodes.get(right), now, allocations.get(right));
        right_key
            .0
            .cmp(&left_key.0)
            .then_with(|| right_key.1.total_cmp(&left_key.1))
            .then_with(|| right_key.2.total_cmp(&left_key.2))
            .then_with(|| left.cmp(right))
    });
    ranked
}

impl Hub {
    /// Deterministic fingerprint of one node's dispatched assignment and its
    /// edge-local split-placement context (the peer tasks/nodes/data-ports
    /// directly connected to `node_id` via `plan.spec.edges` and the node's
    /// touching `edge_secrets`). When a peer node is replaced, connected nodes
    /// refresh their wiring and secrets while unconnected survivors stay idle.
    fn assignment_fingerprint(
        assignments: &[arkflow_core::job::TaskAttempt],
        node_id: &str,
        split_context: Option<SplitEdgeFingerprintContext<'_>>,
    ) -> u64 {
        use std::hash::{Hash, Hasher};
        type LocalEdgeKey<'a> = (
            &'a str,
            &'a str,
            Option<&'a str>,
            &'a str,
            &'a str,
            Option<&'a str>,
        );
        let mut ids: Vec<&str> = assignments
            .iter()
            .filter(|assignment| assignment.node_id == node_id)
            .map(|assignment| assignment.task_id.as_str())
            .collect();
        ids.sort_unstable();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        ids.hash(&mut hasher);
        if let Some(ctx) = split_context {
            1u8.hash(&mut hasher);
            let mut local_edges: Vec<LocalEdgeKey<'_>> = Vec::new();
            for edge in &ctx.plan.spec.edges {
                for src_task in ctx
                    .plan
                    .tasks
                    .iter()
                    .filter(|task| task.operator_id == edge.from)
                {
                    let Some(src_node) = ctx.task_nodes.get(&src_task.id) else {
                        continue;
                    };
                    for dst_task in ctx
                        .plan
                        .tasks
                        .iter()
                        .filter(|task| task.operator_id == edge.to)
                    {
                        let Some(dst_node) = ctx.task_nodes.get(&dst_task.id) else {
                            continue;
                        };
                        if src_node != dst_node && (src_node == node_id || dst_node == node_id) {
                            local_edges.push((
                                src_task.id.as_str(),
                                src_node.as_str(),
                                ctx.node_data_ports.get(src_node).map(String::as_str),
                                dst_task.id.as_str(),
                                dst_node.as_str(),
                                ctx.node_data_ports.get(dst_node).map(String::as_str),
                            ));
                        }
                    }
                }
            }
            local_edges.sort_unstable();
            local_edges.hash(&mut hasher);
            if let Some(secrets) = ctx.edge_secrets {
                let node_secrets: Vec<(&str, &str, &str)> = secrets
                    .iter()
                    .filter(|((src, dst), _)| src == node_id || dst == node_id)
                    .map(|((src, dst), secret)| (src.as_str(), dst.as_str(), secret.as_str()))
                    .collect();
                node_secrets.hash(&mut hasher);
            } else {
                0usize.hash(&mut hasher);
            }
        } else {
            0u8.hash(&mut hasher);
        }
        hasher.finish()
    }
}

#[derive(Clone, Copy)]
struct SplitEdgeFingerprintContext<'a> {
    plan: &'a arkflow_core::job::JobPlan,
    task_nodes: &'a BTreeMap<String, String>,
    node_data_ports: &'a BTreeMap<String, String>,
    edge_secrets: Option<&'a BTreeMap<(String, String), String>>,
}

impl Hub {
    /// Reconcile a bounded set of durable Jobs so Agent failures and Hub
    /// recovery converge without waiting for a new lifecycle request.
    /// The retained placement set, in the order its placement was actually
    /// dispatched in (remembered at ranked-dispatch time), so a retained
    /// re-dispatch reproduces the identical task→node mapping. Nodes the
    /// memory does not know (e.g. after a Hub restart) are appended in id
    /// order.
    pub(crate) async fn retained_targets_in_dispatch_order(
        &self,
        job_id: &str,
        set: &BTreeSet<String>,
    ) -> Vec<String> {
        let remembered = self
            .placement_order
            .read()
            .await
            .get(job_id)
            .cloned()
            .unwrap_or_default();
        let mut ordered: Vec<String> = remembered
            .into_iter()
            .filter(|node_id| set.contains(node_id))
            .collect();
        for node_id in set {
            if !ordered.contains(node_id) {
                ordered.push(node_id.clone());
            }
        }
        ordered
    }

    /// Nodes holding a non-terminal (successful or in-flight) start for the
    /// Job at or before `generation` — the fallback placement view when the
    /// dispatch-order memory is absent.
    async fn successful_start_nodes(&self, job_id: &str, generation: u64) -> BTreeSet<String> {
        self.operations
            .read()
            .await
            .values()
            .filter(|operation| {
                operation.resource_id == job_id
                    && operation.operation == AgentOperation::JobStart
                    && operation.generation <= generation
                    && !matches!(
                        operation.state,
                        HubOperationState::Failed
                            | HubOperationState::TimedOut
                            | HubOperationState::NodeUnavailable
                            | HubOperationState::Cancelled
                            | HubOperationState::Superseded
                    )
            })
            .map(|operation| operation.node_id.clone())
            .collect()
    }

    /// Compiled plan for a spec, cached by content hash so reconcile ticks
    /// do not re-parse and re-compile unchanged specs fleet-wide. A parse
    /// or compile failure is cached as `None` — a malformed spec fails
    /// cheaply on every tick instead of being retried.
    pub(crate) fn cached_plan(
        &self,
        spec_json: &str,
    ) -> Option<std::sync::Arc<arkflow_core::job::JobPlan>> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        spec_json.hash(&mut hasher);
        let key = hasher.finish();
        let mut cache = self.plan_cache.lock().expect("plan cache lock");
        // Look up before any capacity reset: clearing first would discard
        // entries that are about to be hits, forcing a recompile of exactly
        // the plans the cache exists to keep.
        if let Some(plan) = cache.get(&key) {
            return plan.clone();
        }
        if cache.len() >= 1024 {
            cache.clear();
        }
        cache
            .entry(key)
            .or_insert_with(|| {
                serde_json::from_str::<arkflow_core::job::JobSpec>(spec_json)
                    .ok()
                    .and_then(|spec| arkflow_core::job::JobPlan::compile(spec).ok())
                    .map(std::sync::Arc::new)
            })
            .clone()
    }

    /// Stateless recompute of declared per-node allocations: every
    /// desired-running Job (except `exclude_job`) that declares resources
    /// contributes its per-task request times its per-node assignment count
    /// under its current placement view (dispatch-order memory, else
    /// successful-start nodes). Recomputing from the current view — instead
    /// of maintaining an incremental ledger — keeps the numbers self-healing
    /// across Hub restarts and retention re-dispatches.
    pub(crate) async fn declared_node_allocations(&self, exclude_job: &str) -> NodeAllocations {
        let jobs = match self.jobs().await {
            Ok(jobs) => jobs,
            Err(_) => return NodeAllocations::new(),
        };
        let mut allocations = NodeAllocations::new();
        for job in jobs {
            if job.job_id == exclude_job || job.desired_state != "running" {
                continue;
            }
            let Some(plan) = self.cached_plan(&job.spec_json) else {
                continue;
            };
            if !plan.spec.resources.is_declared() {
                continue;
            }
            let order = {
                let remembered = self
                    .placement_order
                    .read()
                    .await
                    .get(&job.job_id)
                    .cloned()
                    .unwrap_or_default();
                if remembered.is_empty() {
                    self.successful_start_nodes(&job.job_id, job.generation)
                        .await
                        .into_iter()
                        .collect::<Vec<_>>()
                } else {
                    remembered
                }
            };
            if order.is_empty() {
                continue;
            }
            let Ok(assignments) = plan.assignments_for_nodes(&order, job.generation) else {
                continue;
            };
            for assignment in assignments {
                let entry = allocations
                    .entry(assignment.node_id.clone())
                    .or_insert((0, 0));
                if let Some(cpu) = plan.spec.resources.cpu_millicores {
                    entry.0 += cpu as u64;
                }
                if let Some(memory) = plan.spec.resources.memory_bytes {
                    entry.1 += memory;
                }
            }
        }
        allocations
    }

    /// Stateless recompute of inbound cross-node quad demand from every
    /// other desired-running split Job: how many remote shuffle connections
    /// each node already accepts for them, under their current placement
    /// view (dispatch-order memory, else successful-start nodes). The split
    /// admission gate adds a new placement's demand on top before comparing
    /// against the node's reported `max_connections`. Storage failures
    /// propagate: admission is fail-closed, so an unavailable demand
    /// snapshot must not read as an empty fleet.
    async fn existing_split_inbound_quads(
        &self,
        exclude_job: &str,
    ) -> Result<BTreeMap<String, usize>, HubError> {
        let jobs = self.jobs().await?;
        let mut inbound = BTreeMap::new();
        for job in jobs {
            if job.job_id == exclude_job || job.desired_state != "running" {
                continue;
            }
            let Some(plan) = self.cached_plan(&job.spec_json) else {
                continue;
            };
            if plan.spec.placement != arkflow_core::job::PlacementStrategy::Split {
                continue;
            }
            let order = {
                let remembered = self
                    .placement_order
                    .read()
                    .await
                    .get(&job.job_id)
                    .cloned()
                    .unwrap_or_default();
                if remembered.is_empty() {
                    self.successful_start_nodes(&job.job_id, job.generation)
                        .await
                        .into_iter()
                        .collect::<Vec<_>>()
                } else {
                    remembered
                }
            };
            if order.is_empty() {
                continue;
            }
            let Ok(assignments) = plan.assignments_for_nodes(&order, job.generation) else {
                continue;
            };
            let mut task_nodes = BTreeMap::new();
            for assignment in &assignments {
                task_nodes.insert(assignment.task_id.clone(), assignment.node_id.clone());
            }
            for (node_id, demand) in arkflow_core::job::count_remote_edge_quads(&plan, &task_nodes)
            {
                *inbound.entry(node_id).or_insert(0) += demand.inbound_quads;
            }
        }
        Ok(inbound)
    }

    /// Feasibility gate for declared Jobs: (allocated + this Job's share)
    /// must fit the node's declared capacity (CPU millicores within
    /// cores x 1000; memory within 90% of total, keeping a system
    /// reserve). Nodes without fresh capacity gauges are exempt
    /// (fail-open, matching the gauge-less ranking exemption). Returns an
    /// explicit error so an overloaded fleet surfaces instead of stacking.
    async fn enforce_resource_feasibility(
        &self,
        spec: &arkflow_core::job::JobSpec,
        assignments: &[arkflow_core::job::TaskAttempt],
        targets: &[String],
        allocations: &NodeAllocations,
    ) -> Result<(), HubError> {
        if !spec.resources.is_declared() {
            return Ok(());
        }
        let now = now_ms();
        let nodes = self.nodes.read().await;
        for node_id in targets.iter().collect::<BTreeSet<_>>() {
            let count = assignments
                .iter()
                .filter(|assignment| &assignment.node_id == node_id)
                .count()
                .max(1) as u64;
            let Some(record) = nodes.get(node_id.as_str()) else {
                continue;
            };
            if record.last_report_at_ms == 0
                || now.saturating_sub(record.last_report_at_ms) > RESOURCE_GAUGE_FRESH_MS
            {
                continue;
            }
            let (allocated_cpu, allocated_memory) =
                allocations.get(node_id).copied().unwrap_or((0, 0));
            if let (Some(requested), Some(cores)) = (
                spec.resources.cpu_millicores,
                record
                    .metrics
                    .get("node_cpu_cores")
                    .copied()
                    .filter(|cores| cores.is_finite() && *cores > 0.0),
            ) {
                let capacity_millicores = cores * 1000.0;
                if allocated_cpu as f64 + (requested as u64 * count) as f64 > capacity_millicores {
                    return Err(HubError::Invalid(format!(
                        "insufficient CPU capacity on node '{node_id}': allocated {} + requested {} of {} millicores",
                        allocated_cpu,
                        requested as u64 * count,
                        capacity_millicores as u64
                    )));
                }
            }
            if let Some(requested) = spec.resources.memory_bytes {
                if let Some(total) = record
                    .metrics
                    .get("node_memory_total_bytes")
                    .copied()
                    .filter(|total| total.is_finite() && *total > 0.0)
                {
                    // 10% reserve for the OS and agent overhead.
                    let limit = total * 0.9;
                    if allocated_memory as f64 + (requested * count) as f64 > limit {
                        return Err(HubError::Invalid(format!(
                            "insufficient memory capacity on node '{node_id}': allocated {} + requested {} of {} bytes",
                            allocated_memory,
                            requested * count,
                            limit as u64
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// Incremental re-placement for partial node failures: keep the
    /// remembered dispatch order and replace only the failed slots in place,
    /// so every surviving node's task set stays byte-identical (the
    /// round-robin assignment `index % len` maps each slot position to one
    /// node; an in-place replacement moves only that slot's tasks). Failed
    /// slots are filled from the ranked candidates not already in the order
    /// (shuffle-capable when the Job needs the data plane); with no new
    /// candidate a surviving node duplicates into the slot, which keeps the
    /// list length — and therefore every survivor's mapping — stable.
    /// Returns an empty vector when nothing of the previous placement can
    /// host the Job, in which case the caller falls back to a full ranked
    /// placement.
    async fn incremental_targets(
        &self,
        job_id: &str,
        previous_nodes: &BTreeSet<String>,
        ranked: &[String],
        evictions: &BTreeSet<String>,
        requires_shuffle: bool,
    ) -> Vec<String> {
        let now = now_ms();
        // One guard for the whole merge: slot usability is evaluated against
        // the same registry snapshot.
        let nodes = self.nodes.read().await;
        let usable = |node_id: &str| -> bool {
            if evictions.contains(node_id) {
                return false;
            }
            nodes.get(node_id).is_some_and(|node| {
                node.resource.state == NodeConnectionState::Online
                    && node.resource.lease_expires_at_ms > now
                    && node.resource.maintenance_state == NodeMaintenanceState::Active
                    && (!requires_shuffle
                        || node
                            .resource
                            .capabilities
                            .iter()
                            .any(|capability| capability == "network_shuffle"))
            })
        };
        // Order source: the dispatch-order memory when present, else the
        // sorted previous-node set (deterministic across ticks after a Hub
        // restart rebuilt nothing yet).
        let order = {
            let remembered = self
                .placement_order
                .read()
                .await
                .get(job_id)
                .cloned()
                .unwrap_or_default();
            if remembered.is_empty() {
                previous_nodes.iter().cloned().collect::<Vec<_>>()
            } else {
                remembered
            }
        };
        let in_order: BTreeSet<&String> = order.iter().collect();
        let mut replacements: VecDeque<String> = ranked
            .iter()
            .filter(|node_id| !in_order.contains(*node_id) && usable(node_id))
            .cloned()
            .collect();
        let survivors: Vec<String> = order.iter().filter(|node| usable(node)).cloned().collect();
        let mut out = Vec::with_capacity(order.len());
        for slot in &order {
            if usable(slot) {
                out.push(slot.clone());
            } else if let Some(replacement) = replacements.pop_front() {
                out.push(replacement);
            } else {
                // No new candidate: concentrate the slot on the best-ranked
                // surviving node (the ranked list is headroom-ordered).
                let fallback = survivors
                    .iter()
                    .find(|survivor| ranked.contains(survivor))
                    .or_else(|| survivors.first())
                    .cloned();
                if let Some(fallback) = fallback {
                    out.push(fallback);
                }
            }
        }
        if survivors.is_empty() {
            return Vec::new();
        }
        out
    }

    /// Nodes in `targets` whose sustained-pressure streak trips the Job's
    /// opt-in rebalance policy, subject to its cooldown hysteresis. A streak
    /// only counts while the node's gauges are still fresh: a node that
    /// stopped reporting freezes its last streak, and stale data must not
    /// drive relocation. Empty unless rebalancing may proceed this tick;
    /// the caller only evicts while at least one target remains (never into
    /// nothing).
    async fn rebalance_evictions(
        &self,
        job: &JobRecord,
        spec: &arkflow_core::job::JobSpec,
        targets: &[String],
    ) -> BTreeSet<String> {
        let Some(policy) = &spec.rebalance else {
            return BTreeSet::new();
        };
        if policy.mode != arkflow_core::job::RebalanceMode::Auto || !job.node_ids.is_empty() {
            return BTreeSet::new();
        }
        if targets.is_empty() {
            return BTreeSet::new();
        }
        let now = now_ms();
        {
            let operations = self.operations.read().await;
            let mut latest_start_ms: Option<u64> = None;
            for operation_record in operations.values() {
                if operation_record.resource_id != job.job_id
                    || operation_record.operation != AgentOperation::JobStart
                    || operation_record.generation != job.generation
                {
                    continue;
                }
                latest_start_ms = Some(
                    latest_start_ms
                        .unwrap_or(0)
                        .max(operation_record.created_at_ms),
                );
            }
            // Hysteresis: a placement dispatched inside the cooldown window
            // — the initial placement included — is not moved again yet.
            if latest_start_ms.is_some_and(|latest| now.saturating_sub(latest) < policy.cooldown_ms)
            {
                return BTreeSet::new();
            }
        }
        let mut evicted = BTreeSet::new();
        {
            let nodes = self.nodes.read().await;
            for node_id in targets {
                let Some(node) = nodes.get(node_id) else {
                    continue;
                };
                // A streak frozen by a node that stopped reporting is not
                // sustained pressure: ranking and relocation must agree
                // that only fresh gauges drive resource decisions.
                if node.last_report_at_ms == 0
                    || now.saturating_sub(node.last_report_at_ms) > RESOURCE_GAUGE_FRESH_MS
                {
                    continue;
                }
                if node.pressure_streak >= policy.pressure_streak.max(1) {
                    evicted.insert(node_id.clone());
                }
            }
        }
        if evicted.len() >= targets.len() {
            // Nowhere to relocate to (single-node fleet, or every target is
            // pressuring): keep running where it is and retry next tick.
            return BTreeSet::new();
        }
        evicted
    }

    async fn recovery_for_start(
        &self,
        job: &JobRecord,
        spec: &JobSpec,
    ) -> Result<Option<JobCheckpointRecord>, HubError> {
        let records = self.job_checkpoints(&job.job_id).await?;
        // A scheduled round stores its id at dispatch time, before the seal.
        // Losing a participant mid-round must restore the preceding completed
        // cut. Never silently substitute for an explicit, missing, corrupt,
        // upgrade or pause pin. Only the scheduler writes this exact tuple.
        let pin = job.checkpoint_id.as_deref().filter(|id| {
            !(coordinated_split(spec)
                && job.desired_state == "running"
                && job.pause_phase.is_none()
                && spec.recovery == RecoveryPolicy::LatestCheckpoint
                && records.iter().any(|record| {
                    record.checkpoint_id == *id
                        && record.kind == "checkpoint"
                        && record.job_version == job.version
                        && matches!(record.status.as_str(), "pending" | "failed")
                        && record.checkpoint_id
                            == format!(
                                "checkpoint-{}-{}-{}",
                                job.job_id, job.generation, record.created_at_ms
                            )
                }))
        });
        let mut candidates = records
            .into_iter()
            .filter(|record| record.status == "completed")
            .filter(|record| pin.is_none_or(|id| record.checkpoint_id == id))
            .filter(|record| recovery_record_is_compatible(spec, record))
            .filter(|record| match spec.recovery {
                RecoveryPolicy::LatestCheckpoint => record.kind == "checkpoint",
                RecoveryPolicy::LatestSavepoint => record.kind == "savepoint",
                RecoveryPolicy::Fail => false,
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            right
                .created_at_ms
                .cmp(&left.created_at_ms)
                .then_with(|| right.checkpoint_id.cmp(&left.checkpoint_id))
        });
        Ok(candidates
            .into_iter()
            .find(|record| recovery_record_is_valid(spec, record)))
    }

    /// One fenced execution for the whole split Job. Re-dispatching a start
    /// at the same generation is insufficient: a live Agent with unchanged
    /// assignments would acknowledge it without restoring state or cursors.
    async fn restart_split_from_cut(
        &self,
        job: &JobRecord,
        spec: &JobSpec,
    ) -> Result<(), HubError> {
        let Some(cut) = self.recovery_for_start(job, spec).await? else {
            return Err(HubError::Invalid(format!(
                "durable split Job '{}' requires recovery, but no compatible completed checkpoint is available",
                job.job_id
            )));
        };
        let next = job.generation.checked_add(1).ok_or_else(|| {
            HubError::Invalid(format!("Job '{}' exhausted its generations", job.job_id))
        })?;
        // Validate snapshots before taking this short gate. Re-read the
        // pointer under it: a checkpoint could have been selected meanwhile.
        let _gate = self.split_recovery_gate.write().await;
        if self.job(&job.job_id).await?.is_none_or(|current| {
            current.generation != job.generation
                || current.desired_state != "running"
                || current.pause_phase.is_some()
                || current.checkpoint_id != job.checkpoint_id
        }) {
            return Ok(());
        }
        // Reuse the storage CAS for (generation, pause_phase) + recovery
        // pointer. No pause fields or requester are written. A concurrent
        // stop, upgrade, pause or second reconciler wins without being undone.
        if let Some(storage) = &self.storage {
            let update = JobPauseUpdate {
                expected_generation: job.generation,
                bump_generation: true,
                restore_pointer: true,
                restore_checkpoint_id: Some(cut.checkpoint_id.clone()),
                ..Default::default()
            };
            match storage.update_job_pause(&job.job_id, update).await {
                Ok(Some(updated)) => self.cache_job(&updated).await,
                Ok(None)
                | Err(
                    StorageError::GenerationConflict { .. } | StorageError::JobPauseConflict { .. },
                ) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
        } else {
            let mut jobs = self.jobs.write().await;
            let Some(current) = jobs.get_mut(&job.job_id) else {
                return Ok(());
            };
            if current.generation != job.generation
                || current.pause_phase.is_some()
                || current.desired_state != "running"
            {
                return Ok(());
            }
            current.generation = next;
            current.checkpoint_id = Some(cut.checkpoint_id.clone());
            current.convergence = "reconciling".into();
            current.updated_at_ms = now_ms();
        }
        tracing::warn!(
            job_id = %job.job_id,
            previous_generation = job.generation,
            generation = next,
            checkpoint = %cut.checkpoint_id,
            "restarting all durable split participants from one completed cut"
        );
        Ok(())
    }

    pub async fn reconcile_jobs(&self) -> Result<usize, HubError> {
        let job_ids = self
            .jobs()
            .await?
            .into_iter()
            .map(|job| job.job_id)
            .take(MAX_JOB_RECONCILIATIONS_PER_TICK)
            .collect::<Vec<_>>();
        #[cfg(test)]
        Self::pass_test_gate(&self.test_list_gate).await;
        let mut dispatched = 0;
        for job_id in job_ids {
            // Re-read the record WITH its requester. The list snapshot above
            // may predate a concurrent mutation; pairing that older Job with
            // a newer actor would misattribute the deferred dispatch.
            let Some((job, actor)) = self.dispatch_snapshot(&job_id).await? else {
                continue;
            };
            match self
                .reconcile_job_as(&job, actor.as_deref().unwrap_or("system"))
                .await
            {
                Ok(count) => dispatched += count,
                // One Job whose target is at capacity, whose node expired
                // between the online pre-check and the enqueue, or whose
                // persisted spec no longer compiles must not stall the tick
                // for every other Job; the same ordering failure would repeat
                // each tick.
                Err(
                    error @ (HubError::Capacity | HubError::Invalid(_) | HubError::NodeUnavailable),
                ) => {
                    tracing::warn!(
                        job_id = %job.job_id,
                        error = %error,
                        "skipping Job reconciliation this tick"
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(dispatched)
    }

    pub async fn reconcile_job(&self, job: &JobRecord) -> Result<usize, HubError> {
        self.reconcile_job_as(job, "system").await
    }

    pub(crate) async fn reconcile_job_as(
        &self,
        job: &JobRecord,
        actor: &str,
    ) -> Result<usize, HubError> {
        // Atomic-upgrade fence: while an orchestration owns the Job's
        // dispatch state (savepoint, commit, pause) the general reconciler
        // must not touch it — a re-placement here would bump the generation
        // the in-flight savepoint round is keyed to and evict its dispatch
        // targets. The observation phases (verification, rollback) fall
        // through: there, ordinary reconciliation IS the start mechanism.
        if self.job_upgrade_fences_reconciliation(&job.job_id).await {
            return Ok(0);
        }
        let spec: arkflow_core::job::JobSpec = serde_json::from_str(&job.spec_json)
            .map_err(|error| HubError::Invalid(format!("invalid persisted Job spec: {error}")))?;
        let plan = arkflow_core::job::JobPlan::compile(spec.clone())
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        let operation = match job.desired_state.as_str() {
            "running" => AgentOperation::JobStart,
            "stopped" => AgentOperation::JobStop,
            // A paused Job is inert: only the stop of the quiesce sequence is
            // dispatched from here, and only once the capture is durable.
            "paused" => match job.pause_phase.as_deref() {
                Some(super::job_pause::PAUSE_STOPPING) => AgentOperation::JobStop,
                _ => return Ok(0),
            },
            _ => return Ok(0),
        };
        let coordinated = operation == AgentOperation::JobStart
            && job.pause_phase.is_none()
            && coordinated_split(&spec);
        if coordinated
            && self.job(&job.job_id).await?.is_none_or(|current| {
                current.generation != job.generation
                    || current.desired_state != "running"
                    || current.pause_phase.is_some()
            })
        {
            return Ok(0);
        }
        // A durable state directory is not a disposable cache.  Once a Job
        // has successfully run, a restart or a version/generation move must
        // restore a compatible completed checkpoint before any source is
        // started again.  The first start of a brand-new Job is exempt: no
        // prior committed state exists yet.
        let persisted_job_starts = if operation == AgentOperation::JobStart
            && spec.state.as_ref().is_some_and(|state| {
                state.durability == arkflow_core::job::StateDurability::Durable
            })
            && spec.requires_state()
            && spec.checkpoint.is_some()
        {
            let records = match &self.storage {
                Some(storage) => storage
                    .list_job_start_operations(job.job_id.clone())
                    .await
                    .map_err(HubError::from)?,
                None => Vec::new(),
            };
            records
                .into_iter()
                .filter_map(|record| {
                    serde_json::from_str::<HubOperation>(&record.operation_json).ok()
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let recovery_required = if operation == AgentOperation::JobStart
            && spec.state.as_ref().is_some_and(|state| {
                state.durability == arkflow_core::job::StateDurability::Durable
            })
            && spec.requires_state()
            && spec.checkpoint.is_some()
        {
            let operations = self.operations.read().await;
            // A successful start is a durable fact even after the Hub fences
            // that operation because the Agent process was replaced.  The
            // `recovery_required` failure class preserves that fact across
            // the in-memory and SQLite operation histories; a plain
            // NodeUnavailable/TimedOut record is not sufficient because it
            // may represent a command that never reached an Agent.
            let previous_generation_started =
                operations.values().any(|operation_record| {
                    operation_record.resource_id == job.job_id
                        && is_durable_job_start(operation_record)
                        && operation_record.generation < job.generation
                }) || persisted_job_starts.iter().any(|operation_record| {
                    is_durable_job_start(operation_record)
                        && operation_record.generation < job.generation
                });
            let current_generation_requires_recovery =
                operations.values().any(|operation_record| {
                    operation_record.resource_id == job.job_id
                        && operation_record.operation == AgentOperation::JobStart
                        && operation_record.generation == job.generation
                        && (operation_record.failure_class.as_deref() == Some("recovery_required")
                            || (operation_record.state == HubOperationState::Succeeded
                                && matches!(job.observed_state.as_str(), "failed" | "stopped")))
                }) || persisted_job_starts.iter().any(|operation_record| {
                    operation_record.resource_id == job.job_id
                        && operation_record.generation == job.generation
                        && operation_record.failure_class.as_deref() == Some("recovery_required")
                });
            // A checkpoint/savepoint pointer is an explicit recovery request.
            // It must never be silently ignored just because the lifecycle
            // operation at the current generation is still marked Succeeded.
            job.checkpoint_id.is_some()
                || previous_generation_started
                || current_generation_requires_recovery
        } else {
            false
        };
        let candidates = if job.node_ids.is_empty() {
            self.nodes
                .read()
                .await
                .iter()
                .filter(|(_, node)| {
                    node.resource.state == NodeConnectionState::Online
                        && node.resource.lease_expires_at_ms > now_ms()
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>()
        } else {
            job.node_ids.clone()
        };
        let targets = {
            let nodes = self.nodes.read().await;
            candidates
                .into_iter()
                .filter(|node_id| {
                    nodes.get(node_id).is_some_and(|node| {
                        node.resource.state == NodeConnectionState::Online
                            && node.resource.lease_expires_at_ms > now_ms()
                            && node.resource.maintenance_state == NodeMaintenanceState::Active
                    })
                })
                .collect::<Vec<_>>()
        };
        // Resource-aware ordering for unpinned placements: highest headroom
        // first, so a colocated Job lands on the freshest node and split
        // round-robin spreads from the best-ranked set. Pinned node_ids pass
        // through verbatim. The dispatched order is remembered further below
        // (only when this ranked order actually drives the dispatch).
        // One allocation snapshot per reconcile feeds BOTH the ranking and
        // the declared-resource feasibility gate (the recompute walks every
        // running Job's spec, so doing it twice per tick doubles the cost).
        let declared_allocations = if job.node_ids.is_empty() {
            self.declared_node_allocations(&job.job_id).await
        } else {
            NodeAllocations::new()
        };
        let mut targets = targets;
        if job.node_ids.is_empty() {
            let nodes = self.nodes.read().await;
            targets = rank_candidates(targets, &nodes, now_ms(), &declared_allocations);
        }
        // Opt-in pressure rebalance: exclude nodes whose sustained-pressure
        // streak trips the Job's policy. The abandoned-placement fencing
        // below then supersedes their starts and dispatches their stops.
        let evictions = if operation == AgentOperation::JobStart {
            self.rebalance_evictions(job, &spec, &targets).await
        } else {
            BTreeSet::new()
        };
        if !evictions.is_empty() {
            targets.retain(|node_id| !evictions.contains(node_id));
        }
        let historical_nodes = self
            .operations
            .read()
            .await
            .values()
            .filter(|operation_record| {
                operation_record.resource_id == job.job_id
                    && operation_record.operation == AgentOperation::JobStart
                    // Keep starts from older generations in the placement
                    // history: a generation change may move a Job to another
                    // node, and the old node must receive a stop command.
                    && operation_record.generation <= job.generation
            })
            .map(|operation_record| operation_record.node_id.clone())
            .collect::<BTreeSet<_>>();
        // A successful/current operation is used to retain an automatic
        // placement. Historical failed or expired starts are intentionally
        // excluded here: they may never have reached an Agent and must not
        // pin a newly reconciled Job to a dead node. They remain in
        // `historical_nodes` so a partially executed command can still be
        // fenced with a best-effort stop below.
        let previous_nodes = self
            .operations
            .read()
            .await
            .values()
            .filter(|operation_record| {
                operation_record.resource_id == job.job_id
                    && operation_record.operation == AgentOperation::JobStart
                    // A full split recovery is a fresh placement. Abandoned
                    // older owners remain stop targets, not live claimants.
                    && (operation_record.generation == job.generation
                        || (!coordinated && operation_record.generation < job.generation))
                    && !matches!(
                        operation_record.state,
                        HubOperationState::Failed
                            | HubOperationState::TimedOut
                            | HubOperationState::NodeUnavailable
                            | HubOperationState::Cancelled
                            | HubOperationState::Superseded
                    )
            })
            .map(|operation_record| operation_record.node_id.clone())
            .collect::<BTreeSet<_>>();
        let mut previous_nodes_all_online = !previous_nodes.is_empty();
        for node_id in &previous_nodes {
            let online = self.nodes.read().await.get(node_id).is_some_and(|node| {
                node.resource.state == NodeConnectionState::Online
                    && node.resource.lease_expires_at_ms > now_ms()
                    && node.resource.maintenance_state == NodeMaintenanceState::Active
            });
            if !online {
                previous_nodes_all_online = false;
                break;
            }
        }
        let retention_won = operation == AgentOperation::JobStart
            && job.node_ids.is_empty()
            && previous_nodes_all_online
            && evictions.is_empty();
        let targets = if retention_won {
            // Re-dispatch in the placement's original node order: split
            // round-robin and multi-component co-location are order
            // sensitive, and the mapping for a retained placement must not
            // drift between dispatches.
            self.retained_targets_in_dispatch_order(&job.job_id, &previous_nodes)
                .await
        } else if operation == AgentOperation::JobStart
            && job.node_ids.is_empty()
            && !previous_nodes.is_empty()
        {
            // Incremental re-placement (partial node failure): replace only
            // the failed slots of the remembered dispatch order so every
            // surviving node keeps its exact task set and its successful
            // start stays truthful. Falls back to the full ranked placement
            // when nothing of the previous placement survives.
            let requires_shuffle = spec.placement == arkflow_core::job::PlacementStrategy::Split;
            let merged = self
                .incremental_targets(
                    &job.job_id,
                    &previous_nodes,
                    &targets,
                    &evictions,
                    requires_shuffle,
                )
                .await;
            if merged.is_empty() {
                targets
            } else {
                merged
            }
        } else if operation == AgentOperation::JobStop {
            // A stopped Job must reach every node that may still host an
            // older generation. Such a node is not necessarily part of
            // the current explicit placement (for example after a move
            // from A to B), so filtering the already-derived current
            // targets would silently omit A. Include both the durable
            // start history and the current placement, then retain only
            // nodes that can accept a command now.
            let mut target_ids = historical_nodes.clone();
            target_ids.extend(targets.iter().cloned());
            let nodes = self.nodes.read().await;
            target_ids
                .into_iter()
                .filter(|node_id| {
                    nodes.get(node_id).is_some_and(|node| {
                        node.resource.state == NodeConnectionState::Online
                            && node.resource.lease_expires_at_ms > now_ms()
                            && node.resource.maintenance_state == NodeMaintenanceState::Active
                    })
                })
                .collect::<Vec<_>>()
        } else {
            targets
        };
        let target_ids = targets.iter().cloned().collect::<BTreeSet<_>>();
        // Build and validate the assignment BEFORE any fencing: a target set
        // that cannot host the placement (a split side edge across nodes, or
        // a target without the shuffle data plane) must fail the reconcile as
        // a no-op retry — superseding the old placement first would stop the
        // only live runner and leave the Job down while the invalid set
        // persists (for example a pressured node's eviction that leaves a
        // non-shuffle node in the candidate set).
        let assignments = plan
            .assignments_for_nodes(&targets, job.generation)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        // Re-check the complete task→node map at the dispatch boundary.  The
        // planner already validates it, but keeping this guard here prevents a
        // future assignment source or persistence replay from bypassing the
        // side-edge co-location contract.
        plan.validate_side_edge_assignments(&assignments)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        // Declared resource feasibility: fit (allocated + share) into each
        // target's capacity before any fencing or dispatch, so an overloaded
        // fleet surfaces as a retryable error instead of stacking.
        self.enforce_resource_feasibility(&spec, &assignments, &targets, &declared_allocations)
            .await?;
        // Split placement: validate that every target node runs the data
        // plane, then attach the full task→node map and peer data addresses
        // so each node's graph build can wire its remote edges without any
        // further lookup.
        let mut split_payload = None;
        let mut split_edge_context: Option<(BTreeMap<String, String>, BTreeMap<String, String>)> =
            None;
        let mut job_edge_secrets: Option<BTreeMap<(String, String), String>> = None;
        if operation == AgentOperation::JobStop {
            let has_cached_secrets = self
                .job_edge_secrets
                .read()
                .await
                .keys()
                .any(|(job_id, _)| job_id == &job.job_id);
            if has_cached_secrets {
                if let Some(storage) = self.storage.as_ref() {
                    storage
                        .delete_job_edge_secrets(&job.job_id)
                        .await
                        .map_err(HubError::from)?;
                }
                self.job_edge_secrets
                    .write()
                    .await
                    .retain(|(job_id, _), _| job_id != &job.job_id);
            }
        }
        if spec.placement == arkflow_core::job::PlacementStrategy::Split {
            let nodes = self.nodes.read().await;
            let mut node_data_ports = BTreeMap::new();
            for node_id in &targets {
                let Some(record) = nodes.get(node_id) else {
                    return Err(HubError::Invalid(format!(
                        "split placement target node '{node_id}' is not registered"
                    )));
                };
                if !record
                    .resource
                    .capabilities
                    .iter()
                    .any(|capability| capability == "network_shuffle")
                {
                    return Err(HubError::Invalid(format!(
                        "split placement requires node '{node_id}' with the network_shuffle capability"
                    )));
                }
                let Some(address) = &record.resource.data_address else {
                    return Err(HubError::Invalid(format!(
                        "split placement requires node '{node_id}' to advertise a data address"
                    )));
                };
                node_data_ports.insert(node_id.clone(), address.clone());
            }
            drop(nodes);
            let mut task_nodes = BTreeMap::new();
            for assignment in &assignments {
                task_nodes.insert(assignment.task_id.clone(), assignment.node_id.clone());
            }
            // Split admission: a node's inbound cross-node connections
            // (this Job's demand plus every other running split Job's) must
            // stay within its reported data-plane cap, or the placement
            // fails closed here — never as a runtime connection storm.
            if operation == AgentOperation::JobStart {
                let demand = arkflow_core::job::count_remote_edge_quads(&plan, &task_nodes);
                let existing_inbound = self.existing_split_inbound_quads(&job.job_id).await?;
                let nodes = self.nodes.read().await;
                for (node_id, node_demand) in &demand {
                    let limit = nodes
                        .get(node_id)
                        .and_then(|record| record.resource.data_plane_max_connections)
                        .unwrap_or(
                            arkflow_core::executor::remote::NetworkManagerConfig::default()
                                .max_connections,
                        );
                    let existing = existing_inbound.get(node_id).copied().unwrap_or(0);
                    let needed = existing.saturating_add(node_demand.inbound_quads);
                    if needed > limit {
                        return Err(HubError::Invalid(format!(
                            "split placement exceeds data-plane max_connections on node '{node_id}': requires {needed} inbound connections ({} for job '{}' + {existing} existing), limit is {limit}; reduce parallelism, add nodes, or raise ARKFLOW_DATA_PLANE_MAX_CONNECTIONS",
                            node_demand.inbound_quads, job.job_id
                        )));
                    }
                }
            }
            if operation == AgentOperation::JobStart {
                let mut cross_edges: std::collections::BTreeSet<(String, String)> =
                    std::collections::BTreeSet::new();
                for edge in &plan.spec.edges {
                    for src_task in plan
                        .tasks
                        .iter()
                        .filter(|task| task.operator_id == edge.from)
                    {
                        let Some(src_node) = task_nodes.get(&src_task.id) else {
                            continue;
                        };
                        for dst_task in plan.tasks.iter().filter(|task| task.operator_id == edge.to)
                        {
                            let Some(dst_node) = task_nodes.get(&dst_task.id) else {
                                continue;
                            };
                            if src_node != dst_node {
                                cross_edges.insert((src_node.clone(), dst_node.clone()));
                            }
                        }
                    }
                }
                // The submit path and the periodic reconciler can reach the
                // same fresh generation together. Provision and persist one
                // set before either dispatches, otherwise the two endpoints
                // can be started with different keys for the very same edge.
                let mut cache = self.job_edge_secrets.write().await;
                let (stale_generation, needs_persist, secrets_for_gen, persisted_records) = {
                    let newer_cached = cache
                        .keys()
                        .any(|(id, gen)| id == &job.job_id && *gen > job.generation);
                    if newer_cached {
                        (true, false, BTreeMap::new(), Vec::new())
                    } else {
                        let has_older_gen = cache
                            .keys()
                            .any(|(id, gen)| id == &job.job_id && *gen < job.generation);
                        let existing_for_gen = cache.get(&(job.job_id.clone(), job.generation));
                        let mut desired = existing_for_gen.cloned().unwrap_or_default();
                        for edge_pair in &cross_edges {
                            desired.entry(edge_pair.clone()).or_insert_with(|| {
                                use rand::TryRngCore;
                                let mut bytes = [0u8; 32];
                                rand::rngs::OsRng
                                    .try_fill_bytes(&mut bytes)
                                    .expect("OS RNG cannot fail");
                                bytes.iter().map(|byte| format!("{byte:02x}")).collect()
                            });
                        }
                        let changed = existing_for_gen
                            .is_none_or(|existing| existing.len() != desired.len())
                            || has_older_gen;
                        let records = if changed {
                            desired
                                .iter()
                                .map(|((src_node, dst_node), secret_hex)| {
                                    crate::storage::JobEdgeSecretRecord {
                                        job_id: job.job_id.clone(),
                                        generation: job.generation,
                                        src_node: src_node.clone(),
                                        dst_node: dst_node.clone(),
                                        secret_hex: secret_hex.clone(),
                                    }
                                })
                                .collect::<Vec<_>>()
                        } else {
                            Vec::new()
                        };
                        (false, changed, desired, records)
                    }
                };
                if stale_generation {
                    return Ok(0);
                }
                if needs_persist {
                    if let Some(storage) = self.storage.as_ref() {
                        let applied = storage
                            .upsert_job_edge_secrets(&job.job_id, job.generation, persisted_records)
                            .await
                            .map_err(HubError::from)?;
                        if !applied {
                            return Ok(0);
                        }
                    }
                    cache.retain(|(id, gen), _| id != &job.job_id || *gen == job.generation);
                    cache.insert(
                        (job.job_id.clone(), job.generation),
                        secrets_for_gen.clone(),
                    );
                }
                job_edge_secrets = Some(
                    secrets_for_gen
                        .into_iter()
                        .filter(|(edge_pair, _)| cross_edges.contains(edge_pair))
                        .collect(),
                );
            }
            split_payload = Some(serde_json::json!({
                "task_nodes": &task_nodes,
                "node_data_ports": &node_data_ports,
            }));
            split_edge_context = Some((task_nodes, node_data_ports));
        }
        // The dispatch order is only real once the target set validated: a
        // reconcile that fails validation above dispatches nothing, and
        // recording its (never-dispatched) order here would corrupt the
        // retention memory for the still-live placement.
        if operation == AgentOperation::JobStart && job.node_ids.is_empty() && !retention_won {
            self.placement_order
                .write()
                .await
                .insert(job.job_id.clone(), targets.clone());
        }
        if operation == AgentOperation::JobStart {
            // Auto-placement fencing: when the reconciler re-places a Job
            // (its previous placement lost its lease or was partitioned), the
            // abandoned node's Succeeded start at THIS generation still
            // claims the assignment. Without invalidating it, the node is
            // deduped back into the sticky target set on its return and both
            // nodes run the same Job forever. Mark those starts Superseded so
            // the placement history stops claiming them and the nodes receive
            // a stop command when they reappear.
            //
            // The same fencing applies to a Succeeded start still inside the
            // target set whose recorded assignment fingerprint no longer
            // matches the computed assignment (a drifted mapping — e.g. after
            // a Hub restart lost the order memory, or any placement-source
            // change): the stale claim is superseded so the node receives a
            // fresh start with the current assignment.
            let recorded_fingerprints = self.start_dispatch_fingerprints.read().await;
            let abandoned: Vec<HubOperation> = {
                let operations = self.operations.read().await;
                operations
                    .values()
                    .filter(|operation_record| {
                        if operation_record.resource_id != job.job_id
                            || operation_record.operation != AgentOperation::JobStart
                            || operation_record.generation != job.generation
                            || !matches!(
                                operation_record.state,
                                HubOperationState::Succeeded | HubOperationState::Queued
                            )
                        {
                            return false;
                        }
                        if !target_ids.contains(&operation_record.node_id) {
                            return true;
                        }
                        let recorded = recorded_fingerprints
                            .get(&(
                                job.job_id.clone(),
                                operation_record.node_id.clone(),
                                job.generation,
                            ))
                            .copied();
                        // No recorded fingerprint means the Hub cannot prove
                        // assignment continuity (restart wiped the memory):
                        // re-dispatch rather than trust a stale claim.
                        let split_fingerprint_context =
                            split_edge_context
                                .as_ref()
                                .map(
                                    |(task_nodes, node_data_ports)| SplitEdgeFingerprintContext {
                                        plan: &plan,
                                        task_nodes,
                                        node_data_ports,
                                        edge_secrets: job_edge_secrets.as_ref(),
                                    },
                                );
                        recorded.is_none_or(|recorded| {
                            recorded
                                != Self::assignment_fingerprint(
                                    &assignments,
                                    &operation_record.node_id,
                                    split_fingerprint_context,
                                )
                        })
                    })
                    .cloned()
                    .collect()
            };
            let lost_owner = coordinated
                && abandoned.iter().any(|start| {
                    start.state == HubOperationState::Succeeded
                        && (!target_ids.contains(&start.node_id)
                            || recorded_fingerprints.contains_key(&(
                                job.job_id.clone(),
                                start.node_id.clone(),
                                job.generation,
                            )))
                });
            drop(recorded_fingerprints);
            if coordinated {
                // A new boot or reported runtime failure invalidates a
                // successful start even when the endpoint never changed.
                // Inspect both stores: the in-memory ring can evict evidence.
                let lost_kernel = self
                    .operations
                    .read()
                    .await
                    .values()
                    .chain(persisted_job_starts.iter())
                    .any(|start| {
                        start.resource_id == job.job_id
                            && start.operation == AgentOperation::JobStart
                            && start.generation == job.generation
                            && start.failure_class.as_deref() == Some("recovery_required")
                    });
                if lost_kernel || lost_owner {
                    // Do not issue even one replacement on the old graph.
                    // The next tick rebuilds assignments, edges and commands
                    // from the durable new generation and its pinned cut.
                    self.restart_split_from_cut(job, &spec).await?;
                    return Ok(0);
                }
            }
            let mut leased_abandoned_nodes: BTreeSet<String> = BTreeSet::new();
            if !abandoned.is_empty() {
                // Recheck abandoned starts while holding `nodes -> operations`
                // atomically so a `commands()` poll cannot move a Queued start
                // into `leased_commands` between queue pruning and marking it
                // `Superseded`. Already-leased starts stay non-Superseded and
                // are fenced via `JobStop` before any replacement is dispatched.
                let mut superseded = Vec::with_capacity(abandoned.len());
                {
                    let mut nodes = self.nodes.write().await;
                    let mut operations = self.operations.write().await;
                    for candidate in abandoned {
                        let Some(record) = operations.get_mut(&candidate.id) else {
                            continue;
                        };
                        match record.state {
                            HubOperationState::Succeeded => {
                                record.state = HubOperationState::Superseded;
                                record.superseded_generation = Some(job.generation);
                                superseded.push(record.clone());
                            }
                            HubOperationState::Queued => {
                                let unleased_in_queue =
                                    nodes.get(&record.node_id).is_some_and(|node| {
                                        !node.leased_commands.contains_key(&record.command_id)
                                            && node
                                                .commands
                                                .iter()
                                                .any(|cmd| cmd.operation_id == record.id)
                                    });
                                if unleased_in_queue {
                                    if let Some(node) = nodes.get_mut(&record.node_id) {
                                        node.commands.retain(|cmd| cmd.operation_id != record.id);
                                    }
                                    record.state = HubOperationState::Superseded;
                                    record.superseded_generation = Some(job.generation);
                                    superseded.push(record.clone());
                                } else {
                                    leased_abandoned_nodes.insert(record.node_id.clone());
                                }
                            }
                            HubOperationState::Dispatched
                            | HubOperationState::Acknowledged
                            | HubOperationState::Running => {
                                leased_abandoned_nodes.insert(record.node_id.clone());
                            }
                            _ => {}
                        }
                    }
                }
                if let Some(storage) = self.storage.as_ref() {
                    for record in &superseded {
                        persist_operation(storage, record)
                            .await
                            .map_err(HubError::from)?;
                    }
                }
            }
            // A target that is still valid for the new generation does not
            // need a stop/start bounce. Every historical placement outside
            // the desired set is stale and must be fenced, including starts
            // recorded under an older generation or recently leased starts.
            let mut nodes_to_stop: BTreeSet<String> =
                historical_nodes.difference(&target_ids).cloned().collect();
            for node_id in &leased_abandoned_nodes {
                if !target_ids.contains(node_id) {
                    nodes_to_stop.insert(node_id.clone());
                }
            }
            let mut pending_fenced_abandonment = false;
            for node_id in &nodes_to_stop {
                // The same terminal-state memory as the dispatch loop: a
                // Succeeded stop for this (node, job, generation) already
                // fenced the abandoned placement; re-enqueuing it every tick
                // would churn persistent operation rows.
                let stop_settled = self
                    .operations
                    .read()
                    .await
                    .values()
                    .any(|operation_record| {
                        operation_record.node_id == *node_id
                            && operation_record.resource_id == job.job_id
                            && operation_record.operation == AgentOperation::JobStop
                            && operation_record.generation == job.generation
                            && operation_record.state == HubOperationState::Succeeded
                    });
                if stop_settled {
                    continue;
                }
                if leased_abandoned_nodes.contains(node_id) {
                    pending_fenced_abandonment = true;
                }
                let is_online = self.nodes.read().await.get(node_id).is_some_and(|node| {
                    node.resource.state == NodeConnectionState::Online
                        && node.resource.lease_expires_at_ms > now_ms()
                        && node.resource.maintenance_state == NodeMaintenanceState::Active
                });
                if is_online {
                    self.enqueue_with_metadata_as(
                        node_id.clone(),
                        AgentOperation::JobStop,
                        job.job_id.clone(),
                        None,
                        Some(serde_json::json!({"job_id": job.job_id})),
                        job.generation,
                        None,
                        None,
                        None,
                        None,
                        None,
                        actor,
                    )
                    .await?;
                }
            }
            if pending_fenced_abandonment {
                return Ok(0);
            }
        }
        let recovery = self.recovery_for_start(job, &spec).await?.map(|record| {
            serde_json::json!({
                "checkpoint_id": record.checkpoint_id,
                "savepoint": record.kind == "savepoint",
            })
        });
        if recovery_required && recovery.is_none() {
            return Err(HubError::Invalid(format!(
                "durable Job '{}' requires recovery, but no compatible completed checkpoint is available",
                job.job_id
            )));
        }
        let mut dispatched = 0;
        for node_id in targets {
            // Terminal-state memory: a Succeeded lifecycle operation for THIS
            // (node, job, generation) already satisfies the desired state.
            // Without this skip, every reconcile tick re-enqueued the command
            // and a fresh persistent operation row — an unbounded churn loop
            // for stopped Jobs (and for fenced placements) with no retention
            // able to keep up. A generation bump or desired-state change
            // re-dispatches naturally. The skip additionally requires the
            // recorded assignment fingerprint to match the computed
            // assignment: a Succeeded start must not suppress a start for a
            // mapping it was never dispatched with.
            let split_fingerprint_context =
                split_edge_context
                    .as_ref()
                    .map(
                        |(task_nodes, node_data_ports)| SplitEdgeFingerprintContext {
                            plan: &plan,
                            task_nodes,
                            node_data_ports,
                            edge_secrets: job_edge_secrets.as_ref(),
                        },
                    );
            let fingerprint_matches = operation != AgentOperation::JobStart
                || self
                    .start_dispatch_fingerprints
                    .read()
                    .await
                    .get(&(job.job_id.clone(), node_id.clone(), job.generation))
                    .is_some_and(|recorded| {
                        *recorded
                            == Self::assignment_fingerprint(
                                &assignments,
                                node_id.as_str(),
                                split_fingerprint_context,
                            )
                    });
            let already_terminal = fingerprint_matches
                && self
                    .operations
                    .read()
                    .await
                    .values()
                    .any(|operation_record| {
                        operation_record.node_id == node_id
                            && operation_record.resource_id == job.job_id
                            && operation_record.operation == operation
                            && operation_record.generation == job.generation
                            && operation_record.state == HubOperationState::Succeeded
                    });
            if already_terminal {
                continue;
            }
            let node_assignments = assignments
                .iter()
                .filter(|assignment| assignment.node_id == node_id)
                .cloned()
                .collect::<Vec<_>>();
            if operation == AgentOperation::JobStart && node_assignments.is_empty() {
                continue;
            }
            let mut payload_value = serde_json::json!({
                "job_id": job.job_id,
                "spec": spec,
                "plan": plan,
                "assignments": node_assignments,
                "generation": job.generation,
                "recovery": recovery,
                "recovery_required": recovery_required,
            });
            if let (Some(base), Some(extra)) = (
                payload_value.as_object_mut(),
                split_payload.as_ref().and_then(|extra| extra.as_object()),
            ) {
                for (key, value) in extra {
                    base.insert(key.clone(), value.clone());
                }
            }
            if let (Some(base), Some(all_secrets)) =
                (payload_value.as_object_mut(), job_edge_secrets.as_ref())
            {
                let node_secrets: Vec<serde_json::Value> = all_secrets
                    .iter()
                    .filter(|((src, dst), _)| src == &node_id || dst == &node_id)
                    .map(|((src, dst), secret)| {
                        serde_json::json!({
                            "src": src,
                            "dst": dst,
                            "secret": secret,
                        })
                    })
                    .collect();
                if !node_secrets.is_empty() {
                    base.insert(
                        "edge_secrets".to_string(),
                        serde_json::Value::Array(node_secrets),
                    );
                }
            }
            let payload = Some(payload_value);
            let fingerprint = if operation == AgentOperation::JobStart {
                Some((
                    node_id.clone(),
                    Self::assignment_fingerprint(
                        &assignments,
                        node_id.as_str(),
                        split_fingerprint_context,
                    ),
                ))
            } else {
                None
            };
            let (enqueued, created) = self
                .enqueue_with_metadata_checked_as(
                    node_id,
                    operation.clone(),
                    job.job_id.clone(),
                    None,
                    payload.clone(),
                    job.generation,
                    None,
                    None,
                    None,
                    None,
                    None,
                    actor,
                )
                .await?;
            if let Some((node_id, fingerprint)) = fingerprint {
                if created
                    || self
                        .command_payload_matches(&enqueued.node_id, &enqueued.command_id, &payload)
                        .await
                {
                    self.start_dispatch_fingerprints
                        .write()
                        .await
                        .insert((job.job_id.clone(), node_id, job.generation), fingerprint);
                }
            }
            dispatched += 1;
        }
        Ok(dispatched)
    }

    /// Expire queued/dispatched `job_start`/`job_stop` operations whose
    /// delivery window passed. Each expiry increments the retry count; once
    /// the count reaches `MAX_JOB_OPERATION_RETRIES` the operation settles
    /// as terminal `failed`/`expired` and reconciliation stops re-enqueueing
    /// it. The undeliverable command is dropped so a late Agent poll cannot
    /// execute it, and the transition is persisted so a Hub restart sees the
    /// same state. Expiry marks the operation terminal-but-retriable: the
    /// next `reconcile_jobs` tick re-enqueues it with the inherited retry
    /// count. Checkpoint/savepoint triggers are deliberately out of scope:
    /// their retry path is the poll handler's expired-command re-enqueue,
    /// which replays the original payload — expiring them here would drop
    /// the trigger instead.
    pub async fn expire_stale_job_operations(&self) -> Result<usize, HubError> {
        let now = now_ms();
        let expired: Vec<String> = {
            let operations = self.operations.read().await;
            operations
                .values()
                .filter(|record| {
                    matches!(
                        record.operation,
                        AgentOperation::JobStart | AgentOperation::JobStop
                    ) && matches!(
                        record.state,
                        HubOperationState::Queued | HubOperationState::Dispatched
                    ) && record.expires_at_ms.is_some_and(|expires| expires <= now)
                })
                .map(|record| record.id.clone())
                .collect()
        };
        if expired.is_empty() {
            return Ok(0);
        }
        let mut mutated: Vec<HubOperation> = Vec::with_capacity(expired.len());
        {
            let mut operations = self.operations.write().await;
            for id in expired {
                let Some(record) = operations.get_mut(&id) else {
                    continue;
                };
                // Re-check under the write lock: a command result may have
                // settled the operation between the scan and this transition.
                if !matches!(
                    record.state,
                    HubOperationState::Queued | HubOperationState::Dispatched
                ) || !record.expires_at_ms.is_some_and(|expires| expires <= now)
                {
                    continue;
                }
                record.retry_count += 1;
                record.failure_class = Some("expired".into());
                record.next_retry_at_ms = Some(now);
                if record.retry_count >= MAX_JOB_OPERATION_RETRIES {
                    record.state = HubOperationState::Failed;
                } else {
                    record.state = HubOperationState::TimedOut;
                }
                mutated.push(record.clone());
            }
        }
        if mutated.is_empty() {
            return Ok(0);
        }
        // Drop the undeliverable commands. The operations lock must be
        // released first: enqueue takes the nodes lock before the operations
        // lock, so the reverse order here could deadlock against it.
        {
            let mut nodes = self.nodes.write().await;
            for record in &mutated {
                if let Some(node) = nodes.get_mut(&record.node_id) {
                    node.commands
                        .retain(|command| command.operation_id != record.id);
                    node.leased_commands.remove(&record.command_id);
                }
            }
        }
        if let Some(storage) = self.storage.as_ref() {
            for record in &mutated {
                persist_operation(storage, record)
                    .await
                    .map_err(HubError::from)?;
            }
        }
        for record in &mutated {
            self.command_metrics.record_outcome(
                record.operation.as_str(),
                CommandMetrics::outcome_label(record.state).unwrap_or("failed"),
            );
        }
        Ok(mutated.len())
    }

    pub async fn expire_attempts(&self) -> Result<usize, HubError> {
        let Some(storage) = self.storage.as_ref() else {
            return Ok(0);
        };
        storage
            .expire_attempts(now_ms())
            .await
            .map_err(HubError::from)
    }

    /// Consume one durable reconciliation wake-up. If the target node is
    /// offline the outbox row remains unprocessed and its claim lease expires
    /// for a later retry.
    pub async fn reconcile_once(&self, worker_id: &str) -> Result<Option<HubOperation>, HubError> {
        let _gate = self.rollout_gate.read().await;
        let Some(storage) = self.storage.as_ref() else {
            return Ok(None);
        };
        let Some(outbox) = storage
            .claim_outbox(worker_id, now_ms())
            .await
            .map_err(HubError::from)?
        else {
            return Ok(None);
        };
        let Some(stream_id) = outbox.stream_id.clone() else {
            storage
                .mark_outbox_processed(outbox.outbox_id, now_ms())
                .await
                .map_err(HubError::from)?;
            return Ok(None);
        };
        let Some(desired) = storage
            .get_desired(&outbox.node_id, &stream_id)
            .await
            .map_err(HubError::from)?
        else {
            storage
                .mark_outbox_processed(outbox.outbox_id, now_ms())
                .await
                .map_err(HubError::from)?;
            return Ok(None);
        };
        let online = {
            let nodes = self.nodes.read().await;
            nodes.get(&desired.node_id).is_some_and(|node| {
                node.resource.state == NodeConnectionState::Online
                    && node.resource.lease_expires_at_ms > now_ms()
            })
        };
        if !online {
            return Ok(None);
        }
        let Some(mut attempt) = storage
            .claim_attempt(&outbox.intent_id.clone().unwrap_or_default())
            .await
            .map_err(HubError::from)?
        else {
            // No claimable attempt. A terminal/superseded intent can never
            // produce one again: settle the outbox row instead of leaving it
            // at the head of the claim order forever.
            let terminal = match outbox.intent_id.as_deref() {
                Some(intent_id) => storage
                    .get_intent(intent_id)
                    .await
                    .map_err(HubError::from)?
                    .is_none_or(|intent| {
                        matches!(
                            intent.state.as_str(),
                            "converged"
                                | "blocked"
                                | "superseded"
                                | "failed"
                                | "cancelled"
                                | "timed_out"
                        )
                    }),
                None => true,
            };
            if terminal {
                storage
                    .mark_outbox_processed(outbox.outbox_id, now_ms())
                    .await
                    .map_err(HubError::from)?;
            }
            return Ok(None);
        };
        // Transient secret pre-resolution: `${secret:...}` references in
        // configuration payloads resolve against the HUB environment at
        // dispatch time only. Storage keeps the verbatim reference (no
        // plaintext at rest), and retries re-resolve, so secret rotation
        // applies to later attempts. `env:`/`file:` references stay
        // node-local and are left for the agent's own materialization.
        if attempt.operation == "apply_configuration" {
            if let Some(payload) = &attempt.payload_json {
                if payload.contains("secret:") {
                    match super::secret_dispatch::resolve_candidate_payload(payload.clone()) {
                        Ok(Some(resolved)) => attempt.payload_json = Some(resolved),
                        Ok(None) => {}
                        Err(error) => {
                            // A missing secret is a permanent misconfiguration,
                            // not a transient dispatch failure: routing it
                            // through the attempt/intent failure machinery
                            // blocks the intent (rollout target -> failed)
                            // instead of leaving the outbox lease to expire
                            // and re-claim the identical payload forever.
                            tracing::warn!(
                                attempt_id = %attempt.attempt_id,
                                %error,
                                "configuration dispatch pre-resolution failed"
                            );
                            storage
                                .complete_attempt(
                                    &attempt.attempt_id,
                                    "failed",
                                    Some("invalid_config".into()),
                                )
                                .await
                                .map_err(HubError::from)?;
                            storage
                                .mark_outbox_processed(outbox.outbox_id, now_ms())
                                .await
                                .map_err(HubError::from)?;
                            return Ok(None);
                        }
                    }
                }
            }
        }
        let operation = self.enqueue_attempt(attempt).await?;
        storage
            .mark_outbox_processed(outbox.outbox_id, now_ms())
            .await
            .map_err(HubError::from)?;
        Ok(Some(operation))
    }
}

#[cfg(test)]
mod plan_cache_tests {
    fn spec_json(job_id: &str) -> String {
        serde_json::json!({
            "id": job_id,
            "version": 1,
            "parallelism": 1,
            "max_parallelism": 2,
            "operators": [
                {"id": "source", "kind": "source", "stateful": false},
                {"id": "sink", "kind": "sink", "stateful": false}
            ],
            "edges": [{"id": "e1", "from": "source", "to": "sink"}],
            "sources": [{
                "operator_id": "source",
                "input_type": "vec",
                "config": {},
                "time": {"mode": "processing_time"}
            }],
            "sinks": [{"operator_id": "sink", "output_type": "vec", "config": {}}],
        })
        .to_string()
    }

    /// Spec: an unchanged spec hits the cache; a changed spec recompiles; the
    /// capacity bound resets the cache wholesale.
    #[test]
    fn cached_plan_hits_on_same_spec_and_misses_on_change() {
        let hub = crate::hub::Hub::new(crate::hub::HubConfig {
            operator_token: Some("operator".into()),
            node_token: Some("node-secret".into()),
            insecure_local: false,
            lease_ttl_ms: 1000,
            poll_interval_ms: 1000,
            session_ttl_ms: crate::hub::default_session_ttl_ms(),
            approval_required: false,
            approval_ttl_ms: crate::hub::default_approval_ttl_ms(),
        });
        let first = hub.cached_plan(&spec_json("orders")).expect("compiles");
        // Same content again: served from the cache (identical assignments).
        let again = hub.cached_plan(&spec_json("orders")).expect("cached");
        assert_eq!(first.spec.id, again.spec.id);
        // Different spec string: guaranteed miss, fresh compile.
        let other = hub.cached_plan(&spec_json("etl")).expect("compiles");
        assert_ne!(first.spec.id, other.spec.id);
        // Capacity bound: beyond 1024 distinct specs the cache clears
        // wholesale instead of growing without limit.
        for index in 0..=1024 {
            let _ = hub.cached_plan(&spec_json(&format!("job-{index}")));
        }
        let depth = hub.plan_cache.lock().expect("plan cache lock").len();
        assert!(depth <= 1024, "cache must stay bounded: {depth}");
    }

    #[test]
    fn cached_plan_caches_malformed_specs_as_none() {
        let hub = crate::hub::Hub::new(crate::hub::HubConfig {
            operator_token: Some("operator".into()),
            node_token: Some("node-secret".into()),
            insecure_local: false,
            lease_ttl_ms: 1000,
            poll_interval_ms: 1000,
            session_ttl_ms: crate::hub::default_session_ttl_ms(),
            approval_required: false,
            approval_ttl_ms: crate::hub::default_approval_ttl_ms(),
        });
        assert!(hub.cached_plan("not-json").is_none());
        // The failure is cached: the map holds the None verdict.
        assert!(hub
            .plan_cache
            .lock()
            .expect("plan cache lock")
            .values()
            .any(Option::is_none));
    }
}
