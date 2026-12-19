//! Job record store: CRUD, versioned updates, desired-state edits.

use super::error::HubError;
use super::{now_ms, Hub, MAX_HUB_JOBS};
use crate::storage::{JobRecord, JobVersionRecord, StorageError};

impl Hub {
    /// Storage calls can complete out of order. The delivery fence reads
    /// this cache, so a late result must never put an older generation
    /// back in front of the command poller. Same-generation updates keep
    /// their existing semantics. In-memory writes are atomic under jobs.
    pub(super) async fn cache_job(&self, job: &JobRecord) {
        let mut jobs = self.jobs.write().await;
        if jobs
            .get(&job.job_id)
            .is_none_or(|old| old.generation <= job.generation)
        {
            if jobs
                .get(&job.job_id)
                .is_some_and(|old| old.generation < job.generation)
            {
                self.split_runtime_fences.write().await.remove(&job.job_id);
            }
            jobs.insert(job.job_id.clone(), job.clone());
        }
    }

    pub async fn jobs(&self) -> Result<Vec<JobRecord>, HubError> {
        if let Some(storage) = &self.storage {
            return storage.list_jobs().await.map_err(HubError::from);
        }
        Ok(self.jobs.read().await.values().cloned().collect())
    }

    pub async fn job(&self, job_id: &str) -> Result<Option<JobRecord>, HubError> {
        if let Some(storage) = &self.storage {
            return storage.get_job(job_id).await.map_err(HubError::from);
        }
        Ok(self.jobs.read().await.get(job_id).cloned())
    }

    pub async fn upsert_job(&self, job: JobRecord) -> Result<JobRecord, HubError> {
        self.upsert_job_as(job, "system").await
    }

    pub(crate) async fn upsert_job_as(
        &self,
        mut job: JobRecord,
        actor: &str,
    ) -> Result<JobRecord, HubError> {
        // A pinned placement has nothing to relocate to: rebalancing is a
        // scheduler decision over unpinned Jobs, so an explicit pin combined
        // with the auto policy is a configuration contradiction, not a
        // silent no-op.
        if let Ok(spec) = serde_json::from_str::<arkflow_core::job::JobSpec>(&job.spec_json) {
            if spec
                .rebalance
                .is_some_and(|policy| policy.mode == arkflow_core::job::RebalanceMode::Auto)
                && !job.node_ids.is_empty()
            {
                return Err(HubError::Invalid(
                    "rebalance policy 'auto' requires an unpinned placement: remove node_ids"
                        .into(),
                ));
            }
        }
        // New-Job admission is bounded (MAX_HUB_JOBS); an already-existing
        // Job may always be updated, upgraded, paused, or stopped. On the
        // storage-backed path the existence check and the count are separate
        // actor round trips, so concurrent creations of distinct new Jobs can
        // transiently overshoot the bound — it is a safety limit against
        // runaway inventory, not a hard quota (see design.md). The in-memory
        // branch checks and inserts under one write lock, so it is atomic.
        if let Some(storage) = self.storage.as_ref() {
            let is_new_job = storage
                .get_job(job.job_id.clone())
                .await
                .map_err(HubError::from)?
                .is_none();
            if is_new_job
                && storage.list_jobs().await.map_err(HubError::from)?.len() >= MAX_HUB_JOBS
            {
                return Err(HubError::Capacity);
            }
        }
        let version_record = serde_json::from_str::<arkflow_core::job::JobSpec>(&job.spec_json)
            .ok()
            .and_then(|spec| {
                arkflow_core::job::JobPlan::compile(spec)
                    .ok()
                    .and_then(|plan| serde_json::to_string(&plan).ok())
                    .map(|plan_json| JobVersionRecord {
                        job_id: job.job_id.clone(),
                        version: job.version,
                        spec_json: job.spec_json.clone(),
                        plan_json,
                        created_at_ms: now_ms(),
                    })
            });
        if let Some(storage) = &self.storage {
            job = storage
                .upsert_job_attributed(job, Some(actor.to_owned()))
                .await
                .map_err(HubError::from)?;
            if let Some(record) = version_record.clone() {
                storage
                    .upsert_job_version(record)
                    .await
                    .map_err(HubError::from)?;
            }
        } else {
            let mut jobs = self.jobs.write().await;
            // Same bound as the storage path, checked under the write lock
            // that performs the insert so concurrent new-Job creations cannot
            // overshoot the bound.
            if !jobs.contains_key(&job.job_id) && jobs.len() >= MAX_HUB_JOBS {
                return Err(HubError::Capacity);
            }
            if jobs
                .get(&job.job_id)
                .is_some_and(JobRecord::stop_requires_confirmation)
            {
                return Err(HubError::JobStopUnconfirmed);
            }
            job.generation = jobs
                .get(&job.job_id)
                .map(|current| current.generation.saturating_add(1))
                .unwrap_or_else(|| job.generation.max(1));
            jobs.insert(job.job_id.clone(), job.clone());
            // Same critical section as the record: a concurrent mutation must
            // not leave the Job and its requester from different requests.
            #[cfg(test)]
            Self::pass_test_gate(&self.test_write_gate).await;
            self.job_actors
                .write()
                .await
                .insert(job.job_id.clone(), actor.to_owned());
        }
        if let Some(record) = version_record {
            let mut versions = self.job_versions.write().await;
            let entries = versions.entry(record.job_id.clone()).or_default();
            entries.retain(|existing| existing.version != record.version);
            entries.push(record);
            entries.sort_by_key(|entry| std::cmp::Reverse(entry.version));
        }
        if self.storage.is_some() {
            self.cache_job(&job).await;
        }
        if job.desired_state != "stopped" {
            self.reconcile_job_as(&job, actor).await?;
        }
        Ok(job)
    }

    /// Generation-fenced Job record replacement for upgrade and rollback.
    /// The handlers read the Job, await several round trips and then write;
    /// the fence makes a concurrent desired-state change (or reconciler
    /// write) that bumped the generation surface as a conflict instead of
    /// being silently overwritten by the older read.
    pub async fn update_job_with_expected_generation(
        &self,
        job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, HubError> {
        self.update_job_with_expected_generation_as(job, expected_generation, "system")
            .await
    }

    pub(crate) async fn update_job_with_expected_generation_as(
        &self,
        job: JobRecord,
        expected_generation: u64,
        actor: &str,
    ) -> Result<JobRecord, HubError> {
        let version_record = serde_json::from_str::<arkflow_core::job::JobSpec>(&job.spec_json)
            .ok()
            .and_then(|spec| {
                arkflow_core::job::JobPlan::compile(spec)
                    .ok()
                    .and_then(|plan| serde_json::to_string(&plan).ok())
                    .map(|plan_json| JobVersionRecord {
                        job_id: job.job_id.clone(),
                        version: job.version,
                        spec_json: job.spec_json.clone(),
                        plan_json,
                        created_at_ms: now_ms(),
                    })
            });
        let updated = if let Some(storage) = &self.storage {
            let updated = storage
                .update_job_with_expected_generation_attributed(
                    job.clone(),
                    expected_generation,
                    Some(actor.to_owned()),
                )
                .await
                .map_err(HubError::from)?;
            if let Some(record) = version_record.clone() {
                storage
                    .upsert_job_version(record)
                    .await
                    .map_err(HubError::from)?;
            }
            self.cache_job(&updated).await;
            updated
        } else {
            let mut jobs = self.jobs.write().await;
            match jobs.get(&job.job_id) {
                Some(current) if current.generation == expected_generation => {
                    if current.stop_requires_confirmation() {
                        return Err(HubError::JobStopUnconfirmed);
                    }
                    // Same rule as the storage backend: the recovery pointer
                    // belongs to the checkpoint path, which moves it without
                    // bumping the generation, so this write must not copy the
                    // caller's earlier read back over it.
                    let stored_checkpoint = current.checkpoint_id.clone();
                    let mut updated = job;
                    updated.generation = expected_generation.saturating_add(1);
                    if stored_checkpoint.is_some() {
                        updated.checkpoint_id = stored_checkpoint;
                    }
                    jobs.insert(updated.job_id.clone(), updated.clone());
                    // Same critical section as the record, mirroring the
                    // durable `requested_by` write.
                    #[cfg(test)]
                    Self::pass_test_gate(&self.test_write_gate).await;
                    self.job_actors
                        .write()
                        .await
                        .insert(updated.job_id.clone(), actor.to_owned());
                    updated
                }
                Some(current) => {
                    return Err(HubError::from(StorageError::GenerationConflict {
                        expected: expected_generation,
                        current: current.generation,
                    }));
                }
                None => {
                    return Err(HubError::from(StorageError::GenerationConflict {
                        expected: expected_generation,
                        current: 0,
                    }));
                }
            }
        };
        if let Some(record) = version_record {
            let mut versions = self.job_versions.write().await;
            let entries = versions.entry(record.job_id.clone()).or_default();
            entries.retain(|existing| existing.version != record.version);
            entries.push(record);
            entries.sort_by_key(|entry| std::cmp::Reverse(entry.version));
        }
        Ok(updated)
    }

    pub async fn job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, HubError> {
        if let Some(storage) = &self.storage {
            let versions = storage
                .list_job_versions(job_id)
                .await
                .map_err(HubError::from)?;
            if !versions.is_empty() {
                return Ok(versions);
            }
        }
        Ok(self
            .job_versions
            .read()
            .await
            .get(job_id)
            .cloned()
            .unwrap_or_default())
    }

    pub async fn update_job(
        &self,
        job_id: &str,
        desired_state: Option<&str>,
        generation: Option<u64>,
    ) -> Result<Option<JobRecord>, HubError> {
        let updated = if let Some(storage) = &self.storage {
            storage
                .update_job(
                    job_id,
                    desired_state.map(str::to_owned),
                    None,
                    None,
                    generation,
                    None,
                    None,
                )
                .await
                .map_err(HubError::from)?
        } else {
            let mut jobs = self.jobs.write().await;
            let Some(job) = jobs.get_mut(job_id) else {
                return Ok(None);
            };
            if let Some(desired_state) = desired_state {
                job.desired_state = desired_state.into();
            }
            if let Some(generation) = generation {
                job.generation = generation;
            }
            job.updated_at_ms = now_ms();
            Some(job.clone())
        };
        if let Some(job) = &updated {
            // The in-memory branch already wrote through `get_mut` under the
            // write lock; re-inserting the stale clone here would roll a
            // concurrent mutation back (see update_job_desired_state_as).
            if self.storage.is_some() {
                self.cache_job(job).await;
            }
            self.reconcile_job(job).await?;
        }
        Ok(updated)
    }

    pub async fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, HubError> {
        self.update_job_desired_state_as(job_id, desired_state, expected_generation, "system")
            .await
    }

    pub(crate) async fn update_job_desired_state_as(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        actor: &str,
    ) -> Result<Option<JobRecord>, HubError> {
        let updated = if let Some(storage) = &self.storage {
            storage
                .update_job_desired_state_attributed(
                    job_id,
                    desired_state,
                    expected_generation,
                    Some(actor.to_owned()),
                )
                .await
                .map_err(HubError::from)?
        } else {
            let mut jobs = self.jobs.write().await;
            let Some(job) = jobs.get_mut(job_id) else {
                return Ok(None);
            };
            if job.generation != expected_generation {
                return Err(HubError::GenerationConflict {
                    expected: expected_generation,
                    current: job.generation,
                });
            }
            // Same fence as the durable backends: a pause in progress owns
            // the desired state until it settles (pausing does not bump the
            // generation).
            if job.pause_phase.is_some() {
                return Err(HubError::JobPauseConflict);
            }
            if job.stop_requires_confirmation() {
                match desired_state {
                    "running" => return Err(HubError::JobStopUnconfirmed),
                    "stopped" => return Ok(Some(job.clone())),
                    _ => {}
                }
            }
            job.desired_state = desired_state.into();
            job.convergence = "reconciling".into();
            job.generation = expected_generation.saturating_add(1);
            job.updated_at_ms = now_ms();
            let updated = job.clone();
            // Same critical section as the record (see `upsert_job_as`).
            #[cfg(test)]
            Self::pass_test_gate(&self.test_write_gate).await;
            self.job_actors
                .write()
                .await
                .insert(job_id.to_owned(), actor.to_owned());
            Some(updated)
        };
        // A durable repeated Stop returned the same record; it did not
        // create an intent, replace its requester, or need new dispatch.
        if desired_state == "stopped"
            && updated
                .as_ref()
                .is_some_and(|job| job.generation == expected_generation)
        {
            return Ok(updated);
        }
        #[cfg(test)]
        Self::pass_test_gate(&self.test_after_write_gate).await;
        if let Some(job) = &updated {
            // The in-memory branch already cached the record and its actor in
            // one critical section; re-inserting here would let an older
            // record overwrite a newer concurrent mutation.
            if self.storage.is_some() {
                self.cache_job(job).await;
            }
            self.reconcile_job_as(job, actor).await?;
        }
        Ok(updated)
    }

    /// The Job record and its requester from one consistent snapshot. A
    /// deferred dispatch must never pair one mutation's generation with
    /// another mutation's actor.
    pub(crate) async fn dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, HubError> {
        if let Some(storage) = &self.storage {
            return storage
                .job_dispatch_snapshot(job_id.to_owned())
                .await
                .map_err(HubError::from);
        }
        let jobs = self.jobs.read().await;
        let Some(job) = jobs.get(job_id).cloned() else {
            return Ok(None);
        };
        let actor = self.job_actors.read().await.get(job_id).cloned();
        Ok(Some((job, actor)))
    }
}
