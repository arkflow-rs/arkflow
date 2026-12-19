//! Read-only execution evidence for a single Job. The desired state, the
//! result of a command and a kernel's task report are three different facts.
use super::checkpoint::{job_state_format_version, recovery_record_is_compatible};
use super::job_pause::{PAUSE_PAUSED, PAUSE_RESUMING};
use super::operations::is_durable_job_start;
use super::split_recovery::coordinated_split;
use super::{
    now_ms, AgentOperation, Hub, HubError, HubOperation, HubOperationState as State,
    NodeConnectionState, NodeRecord,
};
use crate::storage::{JobCheckpointRecord, JobRecord};
use arkflow_core::job::{JobPlan, RecoveryPolicy, StateDurability};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
#[path = "job_overview_tests.rs"]
mod tests;

use crate::storage::JOB_OVERVIEW_LIMIT as TIMELINE_LIMIT;

/// Deliberately not a flattened JobRecord/HubOperation. Never expose raw
/// errors, actor, result, payload, manifest URI, node credentials or spec.
#[derive(Debug, Serialize)]
pub(crate) struct JobOverview {
    job_id: String,
    version: u64,
    generation: u64,
    desired_state: String,
    as_of_ms: u64,
    status: &'static str,
    reason: &'static str,
    expected_tasks: usize,
    observed_tasks: usize,
    confirmed_tasks: Vec<Task>,
    pending_tasks: Vec<Task>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_confirmation: Option<super::job_stop::StopConfirmation>,
    latest_checkpoint: Option<CompletedCut>,
    timeline: Vec<Event>,
    timeline_truncated: bool,
}

#[derive(Debug, Serialize)]
struct Task {
    task_id: String,
    node_id: Option<String>,
}

#[derive(Debug, Serialize)]
struct CompletedCut {
    checkpoint_id: String,
    kind: String,
    completed_at_ms: u64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum EventState {
    Completed,
    #[serde(untagged)]
    Operation(State),
}

#[derive(Debug, Serialize)]
struct Event {
    id: String,
    at_ms: u64,
    generation: Option<u64>,
    kind: &'static str,
    node_id: Option<String>,
    checkpoint_id: Option<String>,
    state: EventState,
}

// Hub ids are decimal counters: lexicographic ordering puts hop-9 after
// hop-10. The full id is a deterministic last tie-breaker for imported ids.
fn sequence(id: &str) -> u64 {
    id.strip_prefix("hop-")
        .and_then(|id| id.parse().ok())
        .unwrap_or_default()
}

fn start(op: &HubOperation) -> bool {
    matches!(
        op.operation,
        AgentOperation::JobStart | AgentOperation::JobRestart
    )
}

fn recovery_marker(op: &HubOperation) -> bool {
    start(op) && op.failure_class.as_deref() == Some("recovery_required")
}

fn event(op: &HubOperation) -> Option<Event> {
    let kind = match op.operation {
        AgentOperation::JobStart if recovery_marker(op) => "recovery_required",
        AgentOperation::JobStart => "job_start",
        AgentOperation::JobRestart => "job_restart",
        AgentOperation::JobStop => "job_stop",
        _ => return None,
    };
    Some(Event {
        id: op.id.clone(),
        at_ms: op
            .finished_at_ms
            .or(op.acknowledged_at_ms)
            .or(op.dispatched_at_ms)
            .unwrap_or(op.created_at_ms),
        generation: Some(op.generation),
        kind,
        node_id: Some(op.node_id.clone()),
        checkpoint_id: op.checkpoint_id.clone(),
        state: EventState::Operation(op.state),
    })
}

/// Durable checkpoint records don't carry a generation. Use a matching
/// successful capture/commit only when unambiguous, never today's generation
/// or a guess parsed from a user-supplied id. No event for a mere pointer.
fn history(operations: &[HubOperation], cuts: &[JobCheckpointRecord]) -> (Vec<Event>, bool) {
    // Re-using a cut ID must not attribute a new record to a retained
    // operation from an earlier round.
    let windows = cuts
        .iter()
        .map(|cut| {
            (
                (cut.kind.as_str(), cut.checkpoint_id.as_str()),
                (cut.created_at_ms, cut.updated_at_ms),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut generations = BTreeMap::new();
    for op in operations.iter().filter(|o| o.state == State::Succeeded) {
        let kind = match op.operation {
            AgentOperation::JobCheckpoint | AgentOperation::JobCheckpointCommit => "checkpoint",
            AgentOperation::JobSavepoint | AgentOperation::JobSavepointCommit => "savepoint",
            _ => continue,
        };
        if let Some(id) = op.checkpoint_id.as_deref() {
            let Some(&(created, completed)) = windows.get(&(kind, id)) else {
                continue;
            };
            if op.created_at_ms < created
                || op
                    .finished_at_ms
                    .is_none_or(|end| end < op.created_at_ms || end > completed)
            {
                continue;
            }
            generations
                .entry((kind, id))
                .and_modify(|generation| {
                    if *generation != Some(op.generation) {
                        *generation = None;
                    }
                })
                .or_insert(Some(op.generation));
        }
    }
    let mut events: Vec<_> = operations.iter().filter_map(event).collect();
    events.extend(cuts.iter().map(|cut| {
        Event {
            id: format!("{}:{}:{}", cut.kind, cut.job_version, cut.checkpoint_id),
            at_ms: cut.updated_at_ms,
            generation: generations
                .get(&(cut.kind.as_str(), cut.checkpoint_id.as_str()))
                .copied()
                .flatten(),
            kind: if cut.kind == "checkpoint" {
                "checkpoint_completed"
            } else {
                "savepoint_completed"
            },
            node_id: None,
            checkpoint_id: Some(cut.checkpoint_id.clone()),
            state: EventState::Completed,
        }
    }));
    events.sort_unstable_by(|a, b| {
        (b.at_ms, b.generation, sequence(&b.id), &b.id).cmp(&(
            a.at_ms,
            a.generation,
            sequence(&a.id),
            &a.id,
        ))
    });
    let truncated = events.len() > TIMELINE_LIMIT;
    events.truncate(TIMELINE_LIMIT);
    (events, truncated)
}

#[derive(Clone)]
struct CutWindow {
    recent: Vec<JobCheckpointRecord>,
    available: bool,
    retained_restore: Option<String>,
}

fn policy_kind(policy: RecoveryPolicy) -> &'static str {
    match policy {
        RecoveryPolicy::LatestCheckpoint => "checkpoint",
        RecoveryPolicy::LatestSavepoint => "savepoint",
        RecoveryPolicy::Fail => "",
    }
}

impl CutWindow {
    /// Metadata only. Never try to open a manifest or inspect snapshots in
    /// the request path. An explicit pin is not interchangeable with the
    /// latest recorded cut, and a pending scheduler round has a narrow
    /// exception shared with the actual recovery selector.
    fn read(
        job: &JobRecord,
        plan: &JobPlan,
        records: &[JobCheckpointRecord],
        restore: Option<&str>,
    ) -> Self {
        let pin = Hub::recovery_pin(job, &plan.spec, records);
        let mut available = false;
        let mut retained_restore = None;
        let mut recent = BTreeMap::new();
        for record in records {
            if record.job_id != job.job_id
                || record.status != "completed"
                || !matches!(record.kind.as_str(), "checkpoint" | "savepoint")
                || !recovery_record_is_compatible(&plan.spec, record)
            {
                continue;
            }
            available |= pin.is_none_or(|id| record.checkpoint_id == id)
                && record.kind == policy_kind(plan.spec.recovery);
            // Readiness follows the actual restore id, not its current rank
            // among the newest timeline events (or the planner's next pin).
            if restore == Some(&record.checkpoint_id) {
                retained_restore = Some(record.checkpoint_id.clone());
            }
            // Upgrades can restore old compatible savepoints, but the
            // overview never attributes those cuts to the new version.
            if record.job_version == job.version {
                let key = (
                    record.updated_at_ms,
                    record.created_at_ms,
                    &record.checkpoint_id,
                );
                recent.insert(key, record);
                if recent.len() > TIMELINE_LIMIT + 1 {
                    recent.pop_first();
                }
            }
        }
        Self {
            recent: recent
                .into_values()
                .rev()
                .map(|record| JobCheckpointRecord {
                    manifest_uri: None,
                    ..record.clone()
                })
                .collect(),
            available,
            retained_restore,
        }
    }
}

// The storage-less Hub has a per-Job Vec, not a database index. Project
// just one 40+1 window per Job, rebuilt on mutation, not on each UI poll.
#[derive(PartialEq, Eq)]
pub(super) struct WindowKey {
    generation: u64,
    version: u64,
    format: u32,
    policy: RecoveryPolicy,
    desired: String,
    phase: Option<String>,
    pin: Option<String>,
    restore: Option<String>,
    records: usize,
}

pub(super) struct CachedWindow {
    key: WindowKey,
    window: CutWindow,
}

impl Hub {
    // Lock order is always job_checkpoints -> overview_windows. Call while
    // holding the catalog write lock, including same-length replacements.
    pub(super) fn invalidate_overview_window(&self, id: &str) {
        if self.storage.is_none() {
            self.overview_windows
                .lock()
                .expect("overview cache")
                .remove(id);
        }
    }

    async fn overview_cut_window(
        &self,
        job: &JobRecord,
        plan: &JobPlan,
        restore: Option<&str>,
    ) -> Result<CutWindow, HubError> {
        let format = job_state_format_version(&plan.spec);
        if let Some(storage) = &self.storage {
            let records = storage
                .job_overview_cuts(
                    &job.job_id,
                    job.version,
                    format,
                    job.checkpoint_id.clone(),
                    policy_kind(plan.spec.recovery),
                    restore.map(str::to_owned),
                )
                .await?;
            return Ok(CutWindow::read(job, plan, &records, restore));
        }
        let catalogs = self.job_checkpoints.read().await;
        let records = catalogs
            .get(&job.job_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let key = WindowKey {
            generation: job.generation,
            version: job.version,
            format,
            policy: plan.spec.recovery,
            desired: job.desired_state.clone(),
            phase: job.pause_phase.clone(),
            pin: job.checkpoint_id.clone(),
            restore: restore.map(str::to_owned),
            records: records.len(),
        };
        let cached = self
            .overview_windows
            .lock()
            .expect("overview cache")
            .get(&job.job_id)
            .filter(|entry| entry.key == key)
            .map(|entry| entry.window.clone());
        if let Some(window) = cached {
            return Ok(window);
        }
        let window = CutWindow::read(job, plan, records, restore);
        self.overview_windows
            .lock()
            .expect("overview cache")
            .insert(
                job.job_id.clone(),
                CachedWindow {
                    key,
                    window: window.clone(),
                },
            );
        Ok(window)
    }
}

#[derive(Default)]
struct Coverage {
    confirmed: Vec<Task>,
    pending: Vec<Task>,
    expired: bool,
    stale_generation: bool,
    unversioned: bool,
    conflicting: bool,
    missing_node: bool,
    awaiting_report: bool,
    missing_start: bool,
    active_start: bool,
    failed_start: bool,
    invalidated: bool,
    recovery_inputs: BTreeSet<Option<String>>,
}

type Starts<'a> = BTreeMap<&'a str, &'a HubOperation>;

fn latest_starts(operations: &[HubOperation], generation: u64) -> Starts<'_> {
    let mut starts = Starts::new();
    let order = |op: &HubOperation| (op.created_at_ms, sequence(&op.id));
    for op in operations
        .iter()
        .filter(|op| op.generation == generation && start(op))
    {
        starts
            .entry(&op.node_id)
            .and_modify(|previous| {
                if (order(op), &op.id) > (order(previous), &previous.id) {
                    *previous = op;
                }
            })
            .or_insert(op);
    }
    starts
}

fn fresh(node: &NodeRecord, now: u64, ttl: u64) -> bool {
    node.resource.state == NodeConnectionState::Online
        && node.resource.lease_expires_at_ms > now
        && node.session_expires_at_ms > now
        && node.last_report_at_ms > 0
        && node.last_report_at_ms <= now
        && node.last_report_at_ms.saturating_add(ttl) > now
}

impl Coverage {
    fn read(
        job: &JobRecord,
        plan: &JobPlan,
        owners: &BTreeMap<String, String>,
        starts: &Starts<'_>,
        nodes: &BTreeMap<String, NodeRecord>,
        now: u64,
        ttl: u64,
    ) -> Self {
        let mut result = Self::default();
        if job.desired_state != "running" {
            return result;
        }
        // A set deduplicates repeated ids within one report. Never count
        // two owners for the same task, or a report from an unrelated node.
        let mut claims: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        // Include unexpected owners too: a second live kernel claiming a
        // planned task is a conflict even if its start has aged out.
        for (id, node) in nodes {
            if !fresh(node, now, ttl)
                || !node
                    .job_task_identities
                    .get(&job.job_id)
                    .is_some_and(|identity| {
                        identity.generation == job.generation && identity.version == job.version
                    })
                || starts
                    .get(id.as_str())
                    .and_then(|op| op.finished_at_ms)
                    .is_some_and(|end| node.last_report_at_ms <= end)
            {
                continue;
            }
            for task_id in node.job_tasks.get(&job.job_id).into_iter().flatten() {
                claims.entry(task_id).or_default().insert(id);
            }
        }
        for task in &plan.tasks {
            let owner = owners.get(&task.id);
            let entry = Task {
                task_id: task.id.clone(),
                node_id: owner.cloned(),
            };
            let Some(id) = owner else {
                result.pending.push(entry);
                continue;
            };
            let task_claims = claims.get(task.id.as_str());
            let conflict =
                task_claims.is_some_and(|set| set.len() != 1 || !set.contains(id.as_str()));
            result.conflicting |= conflict;
            let Some(op) = starts.get(id.as_str()) else {
                result.missing_start = true;
                result.missing_node |= nodes.get(id).is_none_or(|node| {
                    node.resource.lease_expires_at_ms <= now
                        || node.resource.state != NodeConnectionState::Online
                });
                result.pending.push(entry);
                continue;
            };
            result.recovery_inputs.insert(op.checkpoint_id.clone());
            if recovery_marker(op) {
                result.invalidated = true;
            } else if !op.state.is_terminal() {
                result.active_start = true;
            } else if op.state != State::Succeeded {
                result.failed_start = true;
            } else if let Some(node) = nodes.get(id) {
                if node.last_report_at_ms == 0
                    || op
                        .finished_at_ms
                        .is_none_or(|end| node.last_report_at_ms <= end)
                {
                    result.awaiting_report |= op
                        .finished_at_ms
                        .is_some_and(|end| now < end.saturating_add(ttl));
                } else if !fresh(node, now, ttl) {
                    result.expired = true;
                } else if let Some(identity) = node.job_task_identities.get(&job.job_id) {
                    if identity.generation != job.generation || identity.version != job.version {
                        result.stale_generation = true;
                    } else if !conflict && task_claims.is_some() {
                        result.confirmed.push(entry);
                        continue;
                    }
                } else if node.job_tasks.contains_key(&job.job_id) {
                    result.unversioned = true;
                }
            }
            result.pending.push(entry);
        }
        result
    }

    fn status(
        &self,
        job: &JobRecord,
        plan: &JobPlan,
        starts: &Starts<'_>,
        operations: &[HubOperation],
        window: &CutWindow,
        fenced: bool,
    ) -> (&'static str, &'static str) {
        // A progress result for JobStop can already set observed_state to
        // stopped. Keep the phase non-terminal until the command settles.
        let stopping = operations.iter().any(|op| {
            op.operation == AgentOperation::JobStop
                && op.generation == job.generation
                && !op.state.is_terminal()
        });
        match job.desired_state.as_str() {
            "paused"
                if job.pause_phase.as_deref() == Some(PAUSE_PAUSED)
                    && job.observed_state == "stopped"
                    && !stopping =>
            {
                return ("paused", "pause_confirmed")
            }
            "paused" => return ("pausing", "pause_in_progress"),
            "stopped" if !stopping && !job.stop_requires_confirmation() => {
                return ("stopped", "stop_confirmed");
            }
            "stopped"
                if !stopping
                    && job.observed_state == "failed"
                    && operations.iter().any(|op| {
                        op.operation == AgentOperation::JobStop
                            && op.generation == job.generation
                            && op.state == State::Failed
                    }) =>
            {
                return ("failed", "command_failed")
            }
            "stopped" => return ("stopping", "stop_in_progress"),
            "running" => {}
            _ => return ("unknown", "state_unknown"),
        }
        let restore = self.recovery_inputs.iter().any(Option::is_some)
            || job.pause_phase.as_deref() == Some(PAUSE_RESUMING);
        let previously_executed = operations
            .iter()
            .any(|op| op.generation < job.generation && is_durable_job_start(op));
        let durable = plan.spec.requires_state()
            && plan.spec.checkpoint.is_some()
            && plan
                .spec
                .state
                .as_ref()
                .is_some_and(|s| s.durability == StateDurability::Durable);
        if fenced || self.invalidated || (durable && starts.is_empty() && previously_executed) {
            if durable && !window.available {
                return ("degraded", "recovery_blocked");
            }
            return ("recovering", "recovery_required");
        }
        if !self.active_start && !starts.is_empty() && job.observed_state == "failed" {
            return ("failed", "job_failed");
        }
        if self.failed_start {
            return ("degraded", "command_failed");
        }
        if coordinated_split(&plan.spec) && self.recovery_inputs.len() > 1 {
            return ("degraded", "recovery_blocked");
        }
        if self.conflicting {
            return ("degraded", "conflicting_ownership");
        }
        if self.missing_node && !starts.is_empty() {
            return ("degraded", "node_unavailable");
        }
        if self.active_start || self.awaiting_report {
            return if restore {
                ("recovering", "restoring_checkpoint")
            } else {
                (
                    "starting",
                    if self.active_start {
                        "start_in_progress"
                    } else {
                        "awaiting_task_reports"
                    },
                )
            };
        }
        if self.expired {
            return ("stale", "report_expired");
        }
        if self.stale_generation {
            return ("stale", "generation_mismatch");
        }
        if self.unversioned {
            return ("unknown", "unversioned_report");
        }
        if starts.is_empty() {
            if job.observed_state == "running" && job.convergence == "converged" {
                return ("unknown", "no_task_evidence");
            }
            return if restore
                || job.convergence == "pending_recovery"
                || (job.checkpoint_id.is_some() && job.convergence == "reconciling")
            {
                ("recovering", "recovery_required")
            } else {
                ("accepted", "awaiting_dispatch")
            };
        }
        if self.pending.iter().any(|t| t.node_id.is_none()) {
            return ("unknown", "placement_unknown");
        }
        if self.confirmed.is_empty() {
            return ("unknown", "no_task_evidence");
        }
        if !self.pending.is_empty() || self.missing_start {
            return ("degraded", "incomplete_coverage");
        }
        if job.observed_state != "running" || job.convergence != "converged" {
            return ("unknown", "state_unknown");
        }
        // A same-generation start can be an idempotent acknowledgement
        // by an existing kernel. Do not call that a coordinated recovery.
        if previously_executed && self.recovery_inputs.len() == 1 {
            if let Some(Some(cut)) = self.recovery_inputs.first() {
                let consistent = operations
                    .iter()
                    .filter(|op| op.generation == job.generation && start(op))
                    .all(|op| op.checkpoint_id.as_ref() == Some(cut));
                if consistent && window.retained_restore.as_ref() == Some(cut) {
                    return ("running", "recovery_confirmed");
                }
            }
        }
        ("running", "tasks_confirmed")
    }
}

impl Hub {
    // Raw pins may include unavailable nodes; retained automatic starts may
    // outlive the scheduler's volatile order. Stage exactly the validated
    // dispatch order, avoiding a fresh allocation on every unchanged tick.
    pub(super) async fn stage_overview_dispatch(
        &self,
        job: &JobRecord,
        targets: &[String],
    ) -> Option<Vec<String>> {
        if targets.is_empty() {
            return None;
        }
        self.overview_dispatches
            .read()
            .await
            .get(&job.job_id)
            .is_none_or(|(generation, order)| {
                *generation < job.generation || (*generation == job.generation && order != targets)
            })
            .then(|| targets.to_vec())
    }

    // Only publish after the complete dispatch while the per-Job start lock
    // is held. A delayed reconcile may still carry an older Job snapshot.
    pub(super) async fn publish_overview_dispatch(&self, job: &JobRecord, targets: Vec<String>) {
        #[cfg(test)]
        Self::pass_test_gate(&self.test_owner_publish_gate).await;
        let mut orders = self.overview_dispatches.write().await;
        if orders
            .get(&job.job_id)
            .is_none_or(|(generation, _)| *generation <= job.generation)
        {
            orders.insert(job.job_id.clone(), (job.generation, targets));
        }
    }

    async fn overview_operations(&self, job: &JobRecord) -> Result<Vec<HubOperation>, HubError> {
        // At most 1,024 Hub snapshots + 4,096 starts + 41 recent commands
        // from indexed reads. Active and protected recovery/cohort rows can
        // survive global pruning; job_start_history_sql still applies its
        // limit after ranking, not before. Merge by id (live snapshots win)
        // so old successes never supersede a newer failure or retry.
        let mut by_id = BTreeMap::new();
        if let Some(storage) = &self.storage {
            for (id, raw) in storage.job_overview_commands(&job.job_id).await? {
                if let Ok(op) = serde_json::from_str::<HubOperation>(&raw) {
                    if op.id == id
                        && op.resource_id == job.job_id
                        && op.generation <= job.generation
                        && (start(&op) || op.operation == AgentOperation::JobStop)
                    {
                        by_id.insert(id, op);
                    }
                }
            }
            for row in storage.list_job_start_operations(&job.job_id).await? {
                if let Ok(op) = serde_json::from_str::<HubOperation>(&row.operation_json) {
                    if op.id == row.operation_id
                        && op.resource_id == job.job_id
                        && op.operation == AgentOperation::JobStart
                        && op.generation <= job.generation
                    {
                        by_id.insert(op.id.clone(), op);
                    }
                }
            }
        }
        for op in self.operations.read().await.values().filter(|op| {
            op.resource_id == job.job_id && op.generation <= job.generation && op.operation.is_job()
        }) {
            by_id.insert(op.id.clone(), op.clone());
        }
        Ok(by_id.into_values().collect())
    }

    pub(crate) async fn job_overview(&self, id: &str) -> Result<Option<JobOverview>, HubError> {
        let Some(job) = self.job(id).await? else {
            return Ok(None);
        };
        let plan = self
            .cached_plan(&job.spec_json)
            .filter(|p| p.spec.id.as_str() == id && p.spec.version.0 == job.version)
            .ok_or(HubError::InvalidPersistedJob)?;
        let operations = self.overview_operations(&job).await?;
        let starts = latest_starts(&operations, job.generation);
        // Never re-rank the fleet at read time. Pin to the actual dispatch
        // order, including unassigned slots in an automatic durable split.
        let split = coordinated_split(&plan.spec);
        let targets = if job.node_ids.is_empty() && split && !starts.is_empty() {
            self.recorded_split_cohort(id, job.generation, &operations)
                .await?
                .unwrap_or_default()
        } else if !starts.is_empty() {
            self.overview_dispatches
                .read()
                .await
                .get(id)
                .filter(|(generation, _)| *generation == job.generation)
                .map(|(_, order)| order.clone())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let owners = plan
            .assignments_for_nodes(&targets, job.generation)
            .map_err(|_| HubError::InvalidPersistedJob)?
            .into_iter()
            .map(|a| (a.task_id, a.node_id))
            .collect();
        // One candidate suffices: status() separately requires agreement of
        // every current-generation start before it can certify a recovery.
        let restore = starts.values().find_map(|op| op.checkpoint_id.as_deref());
        let window = self.overview_cut_window(&job, &plan, restore).await?;
        let latest_checkpoint = window.recent.first().map(|cut| CompletedCut {
            checkpoint_id: cut.checkpoint_id.clone(),
            kind: cut.kind.clone(),
            completed_at_ms: cut.updated_at_ms,
        });
        let (timeline, timeline_truncated) = history(&operations, &window.recent);
        let fenced = split
            && (self
                .split_runtime_fences
                .read()
                .await
                .get(id)
                .is_some_and(|fence| fence.generation == job.generation)
                || operations
                    .iter()
                    .any(|op| op.generation == job.generation && recovery_marker(op)));
        let (as_of_ms, coverage) = {
            let nodes = self.nodes.read().await;
            let now = now_ms();
            (
                now,
                Coverage::read(
                    &job,
                    &plan,
                    &owners,
                    &starts,
                    &nodes,
                    now,
                    self.config.lease_ttl_ms,
                ),
            )
        };
        // A generation change while reading storage must not certify the
        // previous owners under the new intent. Request a fresh snapshot.
        let Some(current) = self.job(id).await? else {
            return Ok(None);
        };
        if current.generation != job.generation {
            return Err(HubError::GenerationConflict {
                expected: job.generation,
                current: current.generation,
            });
        }
        if current.node_ids != job.node_ids
            || current.checkpoint_id != job.checkpoint_id
            || current.pause_phase != job.pause_phase
            || current.desired_state != job.desired_state
            || current.version != job.version
            || current.observed_state != job.observed_state
            || current.convergence != job.convergence
        {
            return Err(HubError::OrchestrationPhaseConflict);
        }
        let (status, mut reason) =
            coverage.status(&job, &plan, &starts, &operations, &window, fenced);
        let stop_confirmation =
            if matches!(status, "stopping" | "pausing") && Self::job_is_stopping(&job) {
                self.job_stop_confirmations
                    .read()
                    .await
                    .get(id)
                    .filter(|snapshot| snapshot.generation == job.generation)
                    .cloned()
            } else {
                None
            };
        if status == "stopping"
            && stop_confirmation
                .as_ref()
                .is_some_and(|confirmation| confirmation.waiting_for_node())
        {
            reason = "stop_waiting_for_node";
        }
        Ok(Some(JobOverview {
            job_id: job.job_id,
            version: job.version,
            generation: job.generation,
            desired_state: job.desired_state,
            as_of_ms,
            status,
            reason,
            expected_tasks: coverage.confirmed.len() + coverage.pending.len(),
            observed_tasks: coverage.confirmed.len(),
            confirmed_tasks: coverage.confirmed,
            pending_tasks: coverage.pending,
            stop_confirmation,
            latest_checkpoint,
            timeline,
            timeline_truncated,
        }))
    }
}
