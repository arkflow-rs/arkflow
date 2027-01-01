//! Distributed checkpoint orchestration and retention.

use super::error::HubError;
use super::wire::{AgentOperation, HubOperation, HubOperationState, NodeConnectionState};
use super::{now_ms, Hub};
use crate::agent::delete_checkpoint_artifact;
use crate::storage::{JobCheckpointRecord, JobRecord};
use arkflow_core::job::{JobPlan, TaskAttempt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, OwnedMutexGuard};

/// Keyed synchronization without a fleet-wide critical section.
/// Idle Jobs don't hold a lock allocation.
#[derive(Default)]
pub(super) struct JobLifecycles(Mutex<BTreeMap<String, Weak<Mutex<()>>>>);

impl JobLifecycles {
    pub(super) async fn lock(&self, job_id: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut active = self.0.lock().await;
            if let Some(lock) = active.get(job_id).and_then(Weak::upgrade) {
                lock
            } else {
                active.retain(|_, lock| lock.strong_count() > 0);
                let lock = Arc::new(Mutex::new(()));
                active.insert(job_id.into(), Arc::downgrade(&lock));
                lock
            }
        };
        lock.lock_owned().await
    }
}

#[derive(Clone, Debug)]
pub(super) struct CheckpointStart {
    pub generation: u64,
    pub command_id: String,
    pub succeeded: bool,
}

struct CaptureDispatch {
    targets: Vec<String>,
    assignments: Vec<TaskAttempt>,
    // Scheduled rounds require a positive receipt for each actual owner.
    // Manual artifacts keep the original operator-triggered semantics.
    starts: Option<BTreeMap<String, String>>,
}

fn ready_for_periodic_checkpoint(job: &JobRecord) -> bool {
    job.desired_state == "running"
        && job.observed_state == "running"
        && job.convergence == "converged"
        && job.pause_phase.is_none()
}

fn restoring_split(job: &JobRecord, spec: &arkflow_core::job::JobSpec) -> bool {
    job.desired_state == "running"
        && (job.convergence != "converged" || job.observed_state != "running")
        && super::placement::coordinated_split(spec)
}

pub(crate) fn recovery_record_is_compatible(
    spec: &arkflow_core::job::JobSpec,
    record: &JobCheckpointRecord,
) -> bool {
    // The same version-direction rule the shared recovery evaluator applies
    // for the Agent and the repository: an equal state format permits a
    // TARGET VERSION UPGRADE (a savepoint written by an older Job version
    // restoring into the new one); downgrades and format changes have no
    // migration path and stay rejected on both sides.
    record.format_version == job_state_format_version(spec) && record.job_version <= spec.version.0
}

pub(crate) fn job_state_format_version(spec: &arkflow_core::job::JobSpec) -> u32 {
    spec.state
        .as_ref()
        .map(|state| state.format_version)
        .unwrap_or(1)
}

impl Hub {
    pub async fn record_job_checkpoint(
        &self,
        record: JobCheckpointRecord,
    ) -> Result<Option<JobRecord>, HubError> {
        self.record_job_checkpoint_as(record, "system").await
    }

    pub(crate) async fn record_job_checkpoint_as(
        &self,
        record: JobCheckpointRecord,
        actor: &str,
    ) -> Result<Option<JobRecord>, HubError> {
        self.record_job_checkpoint_for_generation(record, actor, None)
            .await
    }

    pub(super) async fn record_job_checkpoint_for_generation(
        &self,
        record: JobCheckpointRecord,
        actor: &str,
        scheduled_generation: Option<u64>,
    ) -> Result<Option<JobRecord>, HubError> {
        // Match the split-recovery lock order. A same-generation
        // replacement must not interleave target selection and dispatch.
        let _reconcile = if scheduled_generation.is_some() {
            Some(self.start_reconciliations.lock(&record.job_id).await)
        } else {
            None
        };
        let record_for_dispatch = record.clone();
        let lifecycle = self.checkpoint_lifecycles.lock(&record.job_id).await;
        // A checkpoint produced by a different Job deployment (version) must
        // never repoint the live record's recovery pointer: the artifact row
        // is kept for audit, but recovery keeps its current selection.
        // A scheduler tick that read the old generation may not overwrite
        // a newer cut between the check below and the pointer update.
        let split_gate = self.split_recovery_gate.read().await;
        let current_job = self.job(&record.job_id).await?;
        if let Some(generation) = scheduled_generation {
            let Some(job) = current_job.as_ref().filter(|job| {
                job.generation == generation
                    && job.version == record.job_version
                    && ready_for_periodic_checkpoint(job)
            }) else {
                return Ok(None);
            };
            let Some(plan) = self.cached_plan(&job.spec_json) else {
                return Err(HubError::InvalidPersistedJob);
            };
            let Some(dispatch) = self.periodic_dispatch(job, &plan).await? else {
                return Ok(None);
            };
            // Write the pending record before handing out commands. Keep
            // the recovery pin untouched unless every owner is enqueued.
            // Completion also takes this Job's lifecycle lock.
            if let Some(storage) = &self.storage {
                storage.upsert_job_checkpoint(record.clone()).await?;
            }
            if let Err(error) = self
                .dispatch_assignments(job, &record, actor, &plan, dispatch)
                .await
            {
                if let Some(storage) = &self.storage {
                    let mut failed = record;
                    failed.status = "failed".into();
                    failed.updated_at_ms = now_ms();
                    storage.upsert_job_checkpoint(failed).await?;
                }
                return Err(error);
            }
        }
        if record.status == "pending"
            && current_job.as_ref().is_some_and(|job| {
                serde_json::from_str(&job.spec_json).is_ok_and(|spec| restoring_split(job, &spec))
            })
        {
            return Err(HubError::Invalid(format!(
                "split Job '{}' must finish restoring before another checkpoint can start",
                record.job_id
            )));
        }
        let version_matches = current_job
            .as_ref()
            .is_some_and(|job| job.version == record.job_version);
        // While a pause is in progress, only its own capture artifact may
        // move the recovery pointer. An operator checkpoint/savepoint issued
        // during the pause must not replace the artifact that abort/resume
        // will restore, especially when the pause capture later fails.
        let pause_protects_pointer = current_job.as_ref().is_some_and(|job| {
            job.pause_phase.is_some()
                && job.pause_artifact_id.as_deref() != Some(record.checkpoint_id.as_str())
        });
        if let Some(storage) = &self.storage {
            if scheduled_generation.is_none() {
                storage.upsert_job_checkpoint(record.clone()).await?;
            }
            let job = if let Some(generation) = scheduled_generation {
                if !storage
                    .pin_periodic_checkpoint(&record.job_id, generation, &record.checkpoint_id)
                    .await?
                {
                    return Ok(None);
                }
                self.job(&record.job_id).await?
            } else if version_matches && !pause_protects_pointer {
                storage
                    .update_job(
                        &record.job_id,
                        None,
                        None,
                        None,
                        None,
                        Some(record.checkpoint_id.clone()),
                        None,
                    )
                    .await
                    .map_err(HubError::from)?
            } else {
                current_job.clone()
            };
            if let Some(job) = &job {
                self.cache_job(job).await;
                self.job_checkpoints
                    .write()
                    .await
                    .entry(record.job_id.clone())
                    .or_default()
                    .retain(|existing| existing.checkpoint_id != record.checkpoint_id);
                self.job_checkpoints
                    .write()
                    .await
                    .entry(record.job_id.clone())
                    .or_default()
                    .push(record.clone());
                drop(split_gate);
                drop(lifecycle);
                if scheduled_generation.is_none() {
                    self.dispatch_job_artifact(job, &record_for_dispatch, actor)
                        .await?;
                }
                self.enforce_checkpoint_retention_for_job(&record.job_id)
                    .await?;
            }
            return Ok(job);
        }
        let mut jobs = self.jobs.write().await;
        let Some(job) = jobs.get_mut(&record.job_id) else {
            return Ok(None);
        };
        if scheduled_generation.is_some_and(|generation| {
            job.generation != generation || !ready_for_periodic_checkpoint(job)
        }) {
            return Ok(None);
        }
        if version_matches {
            job.checkpoint_id = Some(record.checkpoint_id.clone());
        }
        job.updated_at_ms = now_ms();
        let result = job.clone();
        drop(jobs);
        {
            let mut catalog = self.job_checkpoints.write().await;
            let records = catalog.entry(record.job_id.clone()).or_default();
            records.retain(|existing| existing.checkpoint_id != record.checkpoint_id);
            self.invalidate_overview_window(&record.job_id);
            records.push(record);
        }
        drop(split_gate);
        drop(lifecycle);
        if scheduled_generation.is_none() {
            self.dispatch_job_artifact(&result, &record_for_dispatch, actor)
                .await?;
        }
        self.enforce_checkpoint_retention_for_job(&record_for_dispatch.job_id)
            .await?;
        Ok(Some(result))
    }

    /// A durable success can belong to a previous boot. Registration
    /// reconciles *all* relevant Jobs, not just the periodic 256-Job window;
    /// require the current dispatch's own receipt after Hub/Agent restart.
    async fn periodic_dispatch(
        &self,
        job: &JobRecord,
        plan: &JobPlan,
    ) -> Result<Option<CaptureDispatch>, HubError> {
        let Some(targets) = self
            .overview_dispatches
            .read()
            .await
            .get(&job.job_id)
            .filter(|(generation, _)| *generation == job.generation)
            .map(|(_, order)| order.clone())
        else {
            return Ok(None);
        };
        let split = super::placement::coordinated_split(&plan.spec);
        if split {
            if let Some(storage) = &self.storage {
                for row in storage.list_job_start_operations(&job.job_id).await? {
                    let op: HubOperation = serde_json::from_str(&row.operation_json)
                        .map_err(|_| HubError::InvalidPersistedJob)?;
                    if op.generation == job.generation
                        && (op.failure_class.as_deref() == Some("recovery_required")
                            || (!op.job_start_cohort.is_empty() && op.job_start_cohort != targets))
                    {
                        return Ok(None);
                    }
                }
            }
        }
        let assignments = plan
            .assignments_for_nodes(&targets, job.generation)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        if assignments.is_empty() {
            return Ok(None);
        }
        if !job.node_ids.is_empty() && targets != job.node_ids {
            let expected = plan
                .assignments_for_nodes(&job.node_ids, job.generation)
                .map_err(|error| HubError::Invalid(error.to_string()))?;
            if assignments != expected {
                return Ok(None);
            }
        }
        let nodes = self.nodes.read().await;
        let operations = self.operations.read().await;
        if self
            .split_runtime_fences
            .read()
            .await
            .get(&job.job_id)
            .is_some_and(|fence| fence.generation == job.generation)
            || operations.values().any(|op| {
                op.resource_id == job.job_id
                    && op.generation == job.generation
                    && op.operation == AgentOperation::JobStart
                    && (!op.state.is_terminal()
                        || (split && op.failure_class.as_deref() == Some("recovery_required")))
            })
        {
            return Ok(None);
        }
        let now = now_ms();
        let capabilities = super::nodes::required_capabilities("job_checkpoint");
        let mut starts = BTreeMap::new();
        for owner in assignments
            .iter()
            .map(|a| &a.node_id)
            .collect::<BTreeSet<_>>()
        {
            let Some(node) = nodes.get(owner) else {
                return Ok(None);
            };
            if !super::operations::command_session_is_live(&node.resource, now)
                || node.session_expires_at_ms <= now
                || node.resource.maintenance_state
                    != arkflow_core::control::NodeMaintenanceState::Active
                || node.commands.len() + node.leased_commands.len() >= super::MAX_COMMANDS_PER_NODE
                || (!node.resource.capabilities.is_empty()
                    && !capabilities
                        .iter()
                        .all(|c| node.resource.capabilities.contains(c)))
            {
                return Ok(None);
            }
            let Some(start) = node
                .checkpoint_starts
                .get(&job.job_id)
                .filter(|s| s.generation == job.generation && s.succeeded)
            else {
                return Ok(None);
            };
            starts.insert(owner.clone(), start.command_id.clone());
        }
        Ok(Some(CaptureDispatch {
            targets,
            assignments,
            starts: Some(starts),
        }))
    }

    async fn dispatch_job_artifact(
        &self,
        job: &JobRecord,
        record: &JobCheckpointRecord,
        actor: &str,
    ) -> Result<usize, HubError> {
        let spec: arkflow_core::job::JobSpec = serde_json::from_str(&job.spec_json)
            .map_err(|error| HubError::Invalid(format!("invalid persisted Job spec: {error}")))?;
        let plan = arkflow_core::job::JobPlan::compile(spec.clone())
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        let candidates = if job.node_ids.is_empty() {
            self.operations
                .read()
                .await
                .values()
                .filter(|operation| {
                    operation.resource_id == job.job_id
                        && operation.operation == AgentOperation::JobStart
                        && operation.generation == job.generation
                        && matches!(
                            operation.state,
                            HubOperationState::Queued
                                | HubOperationState::Dispatched
                                | HubOperationState::Acknowledged
                                | HubOperationState::Running
                                | HubOperationState::Succeeded
                        )
                })
                .map(|operation| operation.node_id.clone())
                .collect::<BTreeSet<_>>()
        } else {
            job.node_ids.clone().into_iter().collect::<BTreeSet<_>>()
        };
        // Order the checkpoint targets in the placement's dispatch order so
        // the re-derived split round-robin produces the same task→node
        // mapping as the live placement (the command payload carries the
        // assignments; Agents ignore them today, but they must not lie).
        let candidates = if job.node_ids.is_empty() {
            self.retained_targets_in_dispatch_order(&job.job_id, &candidates)
                .await
        } else {
            candidates.into_iter().collect()
        };
        let nodes = self.nodes.read().await;
        let targets = candidates
            .into_iter()
            .filter(|node_id| {
                nodes.get(node_id).is_some_and(|node| {
                    node.resource.state == NodeConnectionState::Online
                        && node.resource.lease_expires_at_ms > now_ms()
                })
            })
            .collect::<Vec<_>>();
        drop(nodes);
        let assignments = plan
            .assignments_for_nodes(&targets, job.generation)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        self.dispatch_assignments(
            job,
            record,
            actor,
            &plan,
            CaptureDispatch {
                targets,
                assignments,
                starts: None,
            },
        )
        .await
    }

    async fn dispatch_assignments(
        &self,
        job: &JobRecord,
        record: &JobCheckpointRecord,
        actor: &str,
        plan: &JobPlan,
        dispatch: CaptureDispatch,
    ) -> Result<usize, HubError> {
        let operation = if record.kind == "savepoint" {
            AgentOperation::JobSavepoint
        } else {
            AgentOperation::JobCheckpoint
        };
        let mut dispatched = 0;
        for node_id in dispatch.targets {
            let node_assignments = dispatch
                .assignments
                .iter()
                .filter(|assignment| assignment.node_id == node_id)
                .cloned()
                .collect::<Vec<_>>();
            if node_assignments.is_empty() {
                continue;
            }
            let expected_start = dispatch
                .starts
                .as_ref()
                .map(|starts| starts.get(&node_id).ok_or(HubError::NodeUnavailable))
                .transpose()?;
            self.enqueue_with_metadata_checked_as(
                node_id,
                operation.clone(),
                job.job_id.clone(),
                None,
                Some(serde_json::json!({
                    "job_id": job.job_id,
                    "plan": plan,
                    "assignments": node_assignments,
                    "checkpoint_id": record.checkpoint_id,
                })),
                job.generation,
                None,
                None,
                None,
                None,
                None,
                actor,
                expected_start.map(String::as_str),
            )
            .await?;
            dispatched += 1;
        }
        Ok(dispatched)
    }

    pub async fn complete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
        status: &str,
        manifest_uri: Option<String>,
    ) -> Result<(), HubError> {
        let lifecycle = self.checkpoint_lifecycles.lock(job_id).await;
        let kind = if checkpoint_id.starts_with("savepoint-") {
            "savepoint"
        } else {
            "checkpoint"
        };
        let mut record = self
            .job_checkpoints
            .read()
            .await
            .get(job_id)
            .and_then(|records| {
                records
                    .iter()
                    .find(|record| record.checkpoint_id == checkpoint_id)
                    .cloned()
            });
        if record.is_none() {
            if let Some(storage) = &self.storage {
                record = storage
                    .list_job_checkpoints(job_id)
                    .await
                    .map_err(HubError::from)?
                    .into_iter()
                    .find(|record| record.checkpoint_id == checkpoint_id);
            }
        }
        let record = if let Some(mut record) = record {
            record.status = status.into();
            record.manifest_uri = manifest_uri;
            record.updated_at_ms = now_ms();
            record
        } else {
            let job = self.job(job_id).await?;
            let (job_version, format_version) = job
                .as_ref()
                .and_then(|job| {
                    serde_json::from_str::<arkflow_core::job::JobSpec>(&job.spec_json)
                        .ok()
                        .map(|spec| (spec.version.0, job_state_format_version(&spec)))
                })
                .unwrap_or((0, 1));
            JobCheckpointRecord {
                job_id: job_id.into(),
                job_version,
                checkpoint_id: checkpoint_id.into(),
                kind: kind.into(),
                status: status.into(),
                manifest_uri,
                format_version,
                created_at_ms: now_ms(),
                updated_at_ms: now_ms(),
            }
        };
        if let Some(storage) = &self.storage {
            storage
                .upsert_job_checkpoint(record.clone())
                .await
                .map_err(HubError::from)?;
        }
        let mut records = self.job_checkpoints.write().await;
        records
            .entry(job_id.into())
            .or_default()
            .retain(|existing| existing.checkpoint_id != checkpoint_id);
        records.entry(job_id.into()).or_default().push(record);
        self.invalidate_overview_window(job_id);
        drop(records);
        drop(lifecycle);
        self.enforce_checkpoint_retention_for_job(job_id).await?;
        Ok(())
    }

    pub async fn job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, HubError> {
        let Some(storage) = &self.storage else {
            let mut records = self
                .job_checkpoints
                .read()
                .await
                .get(job_id)
                .cloned()
                .unwrap_or_default();
            // Match the durable stores, including their tie-breaker. Completion
            // can move an older record to the end of the in-memory catalog.
            records.sort_unstable_by(|a, b| {
                b.created_at_ms
                    .cmp(&a.created_at_ms)
                    .then_with(|| b.checkpoint_id.cmp(&a.checkpoint_id))
            });
            return Ok(records);
        };
        storage
            .list_job_checkpoints(job_id)
            .await
            .map_err(HubError::from)
    }

    /// Enqueue periodic checkpoints for running Jobs whose configured interval
    /// has elapsed. Scheduling lives in the Hub so the normal checkpoint
    /// aggregation and fencing path is used for every Agent.
    pub async fn schedule_periodic_checkpoints(&self) -> Result<usize, HubError> {
        let now = now_ms();
        let mut scheduled = 0;
        for job in self.jobs().await? {
            if !ready_for_periodic_checkpoint(&job) {
                continue;
            }
            let spec: arkflow_core::job::JobSpec =
                serde_json::from_str(&job.spec_json).map_err(|error| {
                    HubError::Invalid(format!("invalid persisted Job spec: {error}"))
                })?;
            let Some(checkpoint) = spec.checkpoint.as_ref() else {
                continue;
            };
            if checkpoint.interval_ms == 0 {
                continue;
            }
            let records = self.job_checkpoints(&job.job_id).await?;
            let last_attempt = records.iter().map(|record| record.created_at_ms).max();
            if last_attempt
                .is_some_and(|created| now.saturating_sub(created) < checkpoint.interval_ms)
            {
                continue;
            }
            let checkpoint_id = format!("checkpoint-{}-{}-{}", job.job_id, job.generation, now);
            let record = JobCheckpointRecord {
                job_id: job.job_id.clone(),
                job_version: spec.version.0,
                checkpoint_id,
                kind: "checkpoint".into(),
                status: "pending".into(),
                manifest_uri: None,
                format_version: job_state_format_version(&spec),
                created_at_ms: now,
                updated_at_ms: now,
            };
            if self
                .record_job_checkpoint_for_generation(record, "system", Some(job.generation))
                .await?
                .is_some()
            {
                scheduled += 1;
            }
        }
        Ok(scheduled)
    }

    /// Reclaim pending/failed checkpoint attempt records older than the
    /// retention window. Completed records are governed by the per-Job
    /// checkpoint retention policy; pending/failed rows used to accumulate
    /// forever whenever an Agent could not finish a round.
    pub async fn prune_stale_checkpoint_records(&self) -> Result<(), HubError> {
        const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
        let cutoff = now_ms() as i64 - RETENTION_MS;
        if let Some(storage) = &self.storage {
            storage
                .prune_job_checkpoint_records(cutoff)
                .await
                .map_err(HubError::from)?;
        }
        let stale: Vec<(String, String)> = self
            .job_checkpoints
            .read()
            .await
            .iter()
            .flat_map(|(job_id, records)| {
                records
                    .iter()
                    .filter(|record| {
                        (record.updated_at_ms as i64) < cutoff
                            && matches!(record.status.as_str(), "pending" | "failed")
                    })
                    .map(|record| (job_id.clone(), record.checkpoint_id.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        if stale.is_empty() {
            return Ok(());
        }
        let mut checkpoints = self.job_checkpoints.write().await;
        for (job_id, checkpoint_id) in stale {
            if let Some(records) = checkpoints.get_mut(&job_id) {
                records.retain(|record| record.checkpoint_id != checkpoint_id);
                self.invalidate_overview_window(&job_id);
            }
        }
        Ok(())
    }

    async fn enforce_checkpoint_retention(
        &self,
        job: &JobRecord,
        spec: &arkflow_core::job::JobSpec,
    ) -> Result<(), HubError> {
        let retention = spec
            .checkpoint
            .as_ref()
            .map(|checkpoint| checkpoint.retention as usize)
            .unwrap_or(0);
        if retention == 0 {
            return Ok(());
        }
        let mut completed = self
            .job_checkpoints(&job.job_id)
            .await?
            .into_iter()
            .filter(|record| record.kind == "checkpoint" && record.status == "completed")
            .collect::<Vec<_>>();
        completed.sort_by(|left, right| {
            right
                .created_at_ms
                .cmp(&left.created_at_ms)
                .then_with(|| right.checkpoint_id.cmp(&left.checkpoint_id))
        });
        // An active upgrade orchestration restores from its own savepoint on
        // rollback; retention must never delete an artifact it references.
        let mut pinned = self.pinned_job_upgrade_savepoints(&job.job_id).await;
        // An active pause references its capture artifact; retention must not
        // collect it before resume converges (defensive for savepoints, which
        // retention never collects anyway).
        pinned.extend(self.pinned_job_pause_artifacts(&job.job_id).await);
        // Convergence does not release a still-referenced recovery pointer.
        // A late completion must not turn the currently selected cut into a
        // dangling reference, including before the next participant failure.
        if super::placement::coordinated_split(spec) {
            pinned.extend(job.checkpoint_id.iter().cloned());
        }

        // Retention keeps the newest `retention` artifacts that VALIDATE:
        // a missing/corrupt/incompatible newer artifact does not consume the
        // keep budget, so it can never crowd out the last recoverable older
        // point. Rows that fail validation WITHIN the keep horizon stay
        // (they would have been kept positionally before); beyond the
        // horizon everything is collected as before. Validation and deletion
        // address each record's OWN store location — the Job's checkpoint
        // URI may have changed since older artifacts were written, and
        // deleting via the current spec would orphan the old objects.
        let mut valid_keep = 0usize;
        let mut scanned = 0usize;
        let mut delete_candidates: Vec<JobCheckpointRecord> = Vec::new();
        for record in &completed {
            if pinned.contains(&record.checkpoint_id) {
                // Pinned artifacts survive retention and do not consume the
                // keep budget (mirroring the previous skip-and-filter).
                continue;
            }
            scanned += 1;
            if valid_keep >= retention {
                delete_candidates.push(record.clone());
                continue;
            }
            let valid = tokio::task::spawn_blocking({
                let record = record.clone();
                move || crate::agent::checkpoint_record_is_valid_at_own_uri(&record)
            })
            .await
            .map_err(|error| {
                HubError::Invalid(format!("checkpoint retention task failed: {error}"))
            })?;
            if valid {
                valid_keep += 1;
            } else if scanned > retention {
                // Positional debris: the previous sweep would have collected
                // it by position regardless of readability.
                delete_candidates.push(record.clone());
            }
        }
        for record in delete_candidates {
            // A dispatched periodic round can seal even if its conditional
            // pin did not commit. Never collect the cut the Job still names.
            // Check this AFTER budgeting: for a non-split Job a valid newest
            // pin must still count towards retention, not keep an extra cut.
            if job.checkpoint_id.as_deref() == Some(record.checkpoint_id.as_str()) {
                continue;
            }
            // Validation can take time. Re-read durable state before touching
            // the object store; defer a stale sweep to the next completion.
            let Some(current) = self.job(&job.job_id).await? else {
                return Ok(());
            };
            if current.generation != job.generation
                || current.version != job.version
                || current.checkpoint_id != job.checkpoint_id
            {
                return Ok(());
            }
            let artifact = arkflow_core::checkpoint::RecoveryArtifact {
                id: record.checkpoint_id.clone(),
                kind: arkflow_core::checkpoint::RecoveryArtifactKind::Checkpoint,
                manifest_key: arkflow_core::checkpoint::recovery_manifest_key(
                    arkflow_core::checkpoint::RecoveryArtifactKind::Checkpoint,
                    &record.checkpoint_id,
                ),
                job_version: arkflow_core::job::JobVersion(record.job_version),
                format_version: record.format_version,
                created_at_ms: record.created_at_ms,
                status: arkflow_core::checkpoint::CheckpointStatus::Completed,
            };
            // The artifact delete performs blocking object-store I/O; keep it
            // off the async runtime's worker threads (this runs inside
            // reconciliation and request handling). Deletion is BEST-EFFORT:
            // an object that never materialized (or was already removed) is
            // catalog debris, not a retention failure — the row removal below
            // is what keeps the catalog consistent.
            let deletion = match record.manifest_uri.clone() {
                Some(manifest_uri) => tokio::task::spawn_blocking(move || {
                    crate::agent::delete_checkpoint_artifact_at(&manifest_uri, &artifact)
                })
                .await
                .map_err(|error| {
                    HubError::Invalid(format!("checkpoint retention task failed: {error}"))
                })?,
                None => {
                    // Legacy rows without a reported manifest location fall
                    // back to the current spec.
                    let spec_for_delete = spec.clone();
                    tokio::task::spawn_blocking(move || {
                        delete_checkpoint_artifact(&spec_for_delete, &artifact)
                    })
                    .await
                    .map_err(|error| {
                        HubError::Invalid(format!("checkpoint retention task failed: {error}"))
                    })?
                }
            };
            if let Err(error) = deletion {
                tracing::warn!(
                    checkpoint_id = %record.checkpoint_id,
                    %error,
                    "checkpoint artifact delete failed; removing the catalog row only"
                );
            }
            if let Some(storage) = &self.storage {
                storage
                    .delete_job_checkpoint(&record.job_id, &record.checkpoint_id)
                    .await
                    .map_err(HubError::from)?;
            } else {
                let mut catalog = self.job_checkpoints.write().await;
                catalog
                    .entry(record.job_id.clone())
                    .or_default()
                    .retain(|candidate| candidate.checkpoint_id != record.checkpoint_id);
                self.invalidate_overview_window(&record.job_id);
            }
        }
        Ok(())
    }

    async fn enforce_checkpoint_retention_for_job(&self, job_id: &str) -> Result<(), HubError> {
        // Re-read the pointer only AFTER reserving this Job's lifecycle.
        // Concurrent selection cannot validate a manifest being removed.
        let _lifecycle = self.checkpoint_lifecycles.lock(job_id).await;
        let Some(job) = self.job(job_id).await? else {
            return Ok(());
        };
        let spec: arkflow_core::job::JobSpec = serde_json::from_str(&job.spec_json)
            .map_err(|error| HubError::Invalid(format!("invalid persisted Job spec: {error}")))?;
        self.enforce_checkpoint_retention(&job, &spec).await
    }

    /// Resolve the complete node/task scope for one checkpoint round. The
    /// checkpoint operation list contains only nodes that were online when
    /// dispatch ran, so it cannot be used as the expected set by itself: an
    /// offline node would disappear and a partial artifact could be sealed.
    /// Prefer the Job's explicit placement, otherwise retain the nodes from
    /// the generation's active start assignments.
    pub(crate) async fn checkpoint_scope(
        &self,
        operation: &HubOperation,
        fallback_nodes: &BTreeSet<String>,
    ) -> Result<(BTreeSet<String>, Vec<String>), HubError> {
        let Some(job) = self.job(&operation.resource_id).await? else {
            return Ok((fallback_nodes.clone(), Vec::new()));
        };
        let spec: arkflow_core::job::JobSpec = serde_json::from_str(&job.spec_json)
            .map_err(|error| HubError::Invalid(format!("invalid persisted Job spec: {error}")))?;
        let plan = arkflow_core::job::JobPlan::compile(spec)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        let durable_cohort =
            if job.node_ids.is_empty() && super::placement::coordinated_split(&plan.spec) {
                self.recorded_split_cohort(&job.job_id, operation.generation, &[])
                    .await?
            } else {
                None
            };
        // Evicted starts must not shrink the expected set while collecting
        // a checkpoint. Start aggregation itself can precede publication.
        let dispatch =
            if job.node_ids.is_empty() && operation.operation == AgentOperation::JobCheckpoint {
                self.overview_dispatches
                    .read()
                    .await
                    .get(&job.job_id)
                    .filter(|(generation, _)| *generation == operation.generation)
                    .map(|(_, order)| order.clone())
            } else {
                None
            };
        let candidates = if let Some(cohort) = durable_cohort.or(dispatch) {
            cohort
        } else if job.node_ids.is_empty() {
            let nodes = self
                .operations
                .read()
                .await
                .values()
                .filter(|candidate| {
                    candidate.resource_id == operation.resource_id
                        && candidate.operation == AgentOperation::JobStart
                        && candidate.generation == operation.generation
                        && !matches!(
                            candidate.state,
                            HubOperationState::Failed
                                | HubOperationState::TimedOut
                                | HubOperationState::NodeUnavailable
                                | HubOperationState::Cancelled
                                | HubOperationState::Superseded
                        )
                })
                .map(|candidate| candidate.node_id.clone())
                .collect::<BTreeSet<_>>();
            if nodes.is_empty() {
                fallback_nodes.iter().cloned().collect::<Vec<_>>()
            } else {
                // Re-derive in DISPATCH order (the remembered placement
                // order, set members not remembered appended): split
                // placement round-robins by node-list POSITION, so a lexical
                // re-ordering would assign tasks to different nodes than the
                // dispatch that actually ran them — the expected participant
                // set would diverge from the executing one and the
                // aggregation would spuriously mismatch.
                self.retained_targets_in_dispatch_order(&operation.resource_id, &nodes)
                    .await
            }
        } else {
            job.node_ids.clone()
        };
        let assignments = plan
            .assignments_for_nodes(&candidates, operation.generation)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        let expected_nodes = assignments
            .iter()
            .map(|assignment| assignment.node_id.clone())
            .collect::<BTreeSet<_>>();
        let planned_task_ids = plan
            .tasks
            .iter()
            .map(|task| task.id.clone())
            .collect::<Vec<_>>();
        Ok((expected_nodes, planned_task_ids))
    }
}
