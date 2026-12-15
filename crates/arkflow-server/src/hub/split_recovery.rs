//! Recovery-cut selection and coordinated restart for durable split Jobs.

use super::checkpoint::recovery_record_is_compatible;
use super::error::HubError;
use super::wire::{AgentOperation, HubOperation, HubOperationState};
use super::{now_ms, persist_operation, Hub};
use crate::agent::recovery_record_is_valid;
use crate::storage::{JobCheckpointRecord, JobPauseUpdate, JobRecord, StorageError};
use arkflow_core::job::{JobPlan, JobSpec, PlacementStrategy, RecoveryPolicy, StateDurability};
use std::collections::BTreeSet;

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

pub(super) fn current_coordinated_split(job: &JobRecord, generation: u64) -> bool {
    job.generation == generation
        && job.desired_state == "running"
        && job.pause_phase.is_none()
        && serde_json::from_str::<JobSpec>(&job.spec_json)
            .is_ok_and(|spec| coordinated_split(&spec))
}

pub(super) enum SplitCohort {
    New,
    Retained(Vec<String>),
    Waiting,
}

pub(super) struct SplitRuntimeFence {
    pub(super) generation: u64,
    // Some: prove/persist the failure before handling more starts.
    // None: the failure is durable; reconciliation can advance the cut.
    pub(super) pending: Option<SplitRuntimeFailure>,
}

#[derive(Clone, Default)]
pub(super) struct SplitRuntimeFailure {
    // Reports are authenticated and assignment-checked by the caller, so
    // this set is bounded by the owning nodes of this Job generation.
    nodes: BTreeSet<String>,
    // Once a successful start is proven, do not forget it on a write error
    // even if storage history changes before the next reconciliation tick.
    proof: Option<HubOperation>,
}

impl Hub {
    pub(super) async fn split_runtime_failure_pending(
        &self,
        job_id: &str,
        generation: u64,
    ) -> bool {
        self.split_runtime_fences
            .read()
            .await
            .get(job_id)
            .is_some_and(|fence| fence.generation == generation && fence.pending.is_some())
    }

    /// The operation ring can evict a successful start while its Agent
    /// keeps running. Use matching durable success as proof of a failure
    /// after a valid runtime report, not to fabricate one on initial start.
    pub(super) async fn record_uncached_split_runtime_failure(
        &self,
        job_id: &str,
        reported_node: Option<&str>,
        generation: u64,
    ) -> Result<(), HubError> {
        let Some(storage) = &self.storage else {
            return Ok(());
        };
        // Serialize lookups for this Job (not the fleet-wide lease gate).
        let _reconcile = self.split_reconciliations.lock(job_id).await;
        let pending = {
            let jobs = self.jobs.read().await;
            if !jobs
                .get(job_id)
                .is_some_and(|job| current_coordinated_split(job, generation))
            {
                return Ok(());
            }
            let mut fences = self.split_runtime_fences.write().await;
            if fences
                .get(job_id)
                .is_none_or(|fence| fence.generation != generation)
            {
                if reported_node.is_none() {
                    return Ok(());
                }
                fences.insert(
                    job_id.to_owned(),
                    SplitRuntimeFence {
                        generation,
                        pending: Some(SplitRuntimeFailure::default()),
                    },
                );
            }
            let Some(pending) = fences
                .get_mut(job_id)
                .and_then(|fence| fence.pending.as_mut())
            else {
                return Ok(());
            };
            if let Some(node) = reported_node {
                pending.nodes.insert(node.to_owned());
            }
            pending.clone()
        };

        // An error leaves Pending intact. The periodic reconciler can retry
        // independently of Agent delivery, and leases remain deferred.
        let mut proof = pending.proof;
        let mut already_durable = false;
        if proof.is_none() {
            for row in storage.list_job_start_operations(job_id.to_owned()).await? {
                let op: HubOperation =
                    serde_json::from_str(&row.operation_json).map_err(|error| {
                        HubError::Invalid(format!(
                            "invalid persisted Job start '{}': {error}",
                            row.operation_id
                        ))
                    })?;
                if op.resource_id != job_id
                    || op.node_id != row.node_id
                    || op.operation != AgentOperation::JobStart
                    || op.generation != generation
                {
                    continue;
                }
                if op.failure_class.as_deref() == Some("recovery_required") {
                    already_durable = true;
                    break;
                }
                if proof.is_none()
                    && pending.nodes.contains(&op.node_id)
                    && op.state == HubOperationState::Succeeded
                {
                    proof = Some(op);
                }
            }
        }
        let proven = already_durable || proof.is_some();
        if !already_durable {
            if let Some(mut op) = proof {
                op.state = HubOperationState::TimedOut;
                op.failure_class = Some("recovery_required".into());
                op.finished_at_ms = Some(now_ms());
                op.error = Some(
                    "durable successful Job start invalidated by a failed runtime observation"
                        .into(),
                );
                {
                    let mut fences = self.split_runtime_fences.write().await;
                    let Some(current) = fences
                        .get_mut(job_id)
                        .filter(|fence| fence.generation == generation)
                        .and_then(|fence| fence.pending.as_mut())
                    else {
                        return Ok(());
                    };
                    current.proof = Some(op.clone());
                }
                persist_operation(storage, &op).await?;
            }
        }
        let mut fences = self.split_runtime_fences.write().await;
        if let Some(fence) = fences
            .get_mut(job_id)
            .filter(|fence| fence.generation == generation)
        {
            if proven {
                fence.pending = None;
            } else {
                // No matching successful start for any reporting owner:
                // keep the existing retry behavior for an initial failure.
                fences.remove(job_id);
            }
        }
        Ok(())
    }

    pub(super) async fn recorded_split_cohort(
        &self,
        job_id: &str,
        generation: u64,
        persisted: &[HubOperation],
    ) -> Result<Option<Vec<String>>, HubError> {
        let collect = |cohort: &mut Option<Vec<String>>, op: &HubOperation| {
            if op.resource_id == job_id
                && op.operation == AgentOperation::JobStart
                && op.generation == generation
                && !op.job_start_cohort.is_empty()
            {
                if let Some(existing) = cohort {
                    if existing.as_slice() != op.job_start_cohort.as_slice() {
                        return Err(HubError::Invalid(format!(
                            "Job '{job_id}' has conflicting split cohorts at generation {generation}"
                        )));
                    }
                } else {
                    *cohort = Some(op.job_start_cohort.clone());
                }
            }
            Ok(())
        };
        let mut cohort = None;
        for op in self
            .operations
            .read()
            .await
            .values()
            .chain(persisted.iter())
        {
            collect(&mut cohort, op)?;
        }
        if cohort.is_none() && persisted.is_empty() {
            if let Some(storage) = &self.storage {
                for operation in storage
                    .list_job_start_operations(job_id.to_owned())
                    .await
                    .map_err(HubError::from)?
                {
                    if let Ok(op) = serde_json::from_str::<HubOperation>(&operation.operation_json)
                    {
                        collect(&mut cohort, &op)?;
                    }
                }
            }
        }
        Ok(cohort)
    }

    pub(super) async fn retain_split_cohort(
        &self,
        job: &JobRecord,
        plan: &JobPlan,
        eligible: &[String],
        persisted: &[HubOperation],
    ) -> Result<SplitCohort, HubError> {
        let Some(cohort) = self
            .recorded_split_cohort(&job.job_id, job.generation, persisted)
            .await?
        else {
            return Ok(SplitCohort::New);
        };
        let assignments = plan
            .assignments_for_nodes(&cohort, job.generation)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
        let missing = assignments
            .iter()
            .filter(|task| !eligible.contains(&task.node_id))
            .collect::<Vec<_>>();
        if missing.is_empty() {
            return Ok(SplitCohort::Retained(cohort));
        }
        // A cold Hub has its durable layout before Agents have rejoined.
        // Absence from a newly populated registry alone is not node loss.
        let within_rejoin_window = self
            .lifecycle
            .read()
            .await
            .recovered_at_ms
            .is_some_and(|at| now_ms().saturating_sub(at) < self.config.lease_ttl_ms);
        if within_rejoin_window {
            let nodes = self.nodes.read().await;
            if missing
                .iter()
                .any(|task| !nodes.contains_key(&task.node_id))
            {
                return Ok(SplitCohort::Waiting);
            }
        }
        // Assignment members are never silently dropped from this execution
        // when only some of their starts exist. A new layout needs a new
        // generation and its shared cut; without that cut, wait/fail closed.
        self.restart_split_from_cut(job, &plan.spec).await?;
        Ok(SplitCohort::Waiting)
    }

    pub(super) fn recovery_pin<'a>(
        job: &'a JobRecord,
        spec: &JobSpec,
        records: &[JobCheckpointRecord],
    ) -> Option<&'a str> {
        // A scheduled round stores its id at dispatch time, before the seal.
        // Losing a participant mid-round must restore the preceding completed
        // cut. Never silently substitute for an explicit, missing, corrupt,
        // upgrade or pause pin. Only the scheduler writes this exact tuple.
        job.checkpoint_id.as_deref().filter(|id| {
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
        })
    }

    pub(super) async fn recovery_for_start(
        &self,
        job: &JobRecord,
        spec: &JobSpec,
    ) -> Result<Option<JobCheckpointRecord>, HubError> {
        let records = self.job_checkpoints(&job.job_id).await?;
        let pin = Self::recovery_pin(job, spec, &records);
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
    pub(super) async fn restart_split_from_cut(
        &self,
        job: &JobRecord,
        spec: &JobSpec,
    ) -> Result<(), HubError> {
        // Keep the selected artifact live from validation through the
        // generation CAS without holding the fleet-wide gate over I/O.
        let _lifecycle = self.checkpoint_lifecycles.lock(&job.job_id).await;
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
}
