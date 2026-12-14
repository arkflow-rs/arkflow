//! Recovery-cut selection and coordinated restart for durable split Jobs.

use super::checkpoint::recovery_record_is_compatible;
use super::error::HubError;
use super::wire::{AgentOperation, HubOperation};
use super::{now_ms, Hub};
use crate::agent::recovery_record_is_valid;
use crate::storage::{JobCheckpointRecord, JobPauseUpdate, JobRecord, StorageError};
use arkflow_core::job::{JobPlan, JobSpec, PlacementStrategy, RecoveryPolicy, StateDurability};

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

pub(super) enum SplitCohort {
    New,
    Retained(Vec<String>),
    Waiting,
}

impl Hub {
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

    pub(super) async fn recovery_for_start(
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
