//! Stop Job kernels using execution history, not a newly planned layout.
use super::error::HubError;
use super::job_pause::PAUSE_STOPPING;
use super::operations::command_session_is_live;
use super::wire::{AgentOperation, HubOperation, HubOperationState};
use super::{now_ms, Hub};
use crate::storage::JobRecord;
use arkflow_core::job::JobPlan;
use std::collections::{BTreeMap, BTreeSet};

const STOP_NODES_LIMIT: usize = 16;

#[derive(Debug, Clone, Default, serde::Serialize)]
struct StopNodes {
    node_ids: Vec<String>,
    total: usize,
}

impl StopNodes {
    fn record(&mut self, id: &str) {
        self.total += 1;
        if self.node_ids.len() < STOP_NODES_LIMIT {
            self.node_ids.push(id.to_owned());
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub(super) struct StopConfirmation {
    #[serde(skip)]
    pub(super) generation: u64,
    confirmed: StopNodes,
    awaiting_ack: StopNodes,
    awaiting_node: StopNodes,
}

impl StopConfirmation {
    fn record(&mut self, id: &str, stopped: bool, available: bool) {
        if stopped {
            self.confirmed.record(id);
        } else if available {
            self.awaiting_ack.record(id);
        } else {
            self.awaiting_node.record(id);
        }
    }

    pub(super) fn waiting_for_node(&self) -> bool {
        self.awaiting_node.total > 0
    }
}

fn stop_correlation(job: &JobRecord) -> String {
    format!("job-stop:{}:{}", job.job_id, job.generation)
}

impl Hub {
    pub(super) fn job_is_stopping(job: &JobRecord) -> bool {
        job.desired_state == "stopped"
            || (job.desired_state == "paused" && job.pause_phase.as_deref() == Some(PAUSE_STOPPING))
    }

    async fn job_stop_owners(&self, job: &JobRecord) -> Result<BTreeSet<String>, HubError> {
        let mut starts = BTreeMap::<String, u64>::new();
        let mut retired = BTreeMap::<String, u64>::new();
        let mut remember = |op: &HubOperation| {
            if op.resource_id != job.job_id || op.generation > job.generation {
                return;
            }
            let by_node = match op.operation {
                AgentOperation::JobStart | AgentOperation::JobRestart => &mut starts,
                AgentOperation::JobStop
                    if op.generation < job.generation
                        && op.state == HubOperationState::Succeeded
                        && op
                            .result
                            .as_ref()
                            .and_then(|result| result.get("stopped_through_generation"))
                            .and_then(serde_json::Value::as_u64)
                            == Some(op.generation) =>
                {
                    &mut retired
                }
                _ => return,
            };
            by_node
                .entry(op.node_id.clone())
                .and_modify(|generation| *generation = (*generation).max(op.generation))
                .or_insert(op.generation);
        };
        // Start evidence can outlive both the Hub's memory ring and a
        // placement move. A missing lease is not proof a kernel exited.
        if let Some(storage) = &self.storage {
            for row in storage.list_job_start_operations(&job.job_id).await? {
                let op: HubOperation =
                    serde_json::from_str(&row.operation_json).map_err(|error| {
                        HubError::Invalid(format!(
                            "invalid persisted Job start '{}': {error}",
                            row.operation_id
                        ))
                    })?;
                remember(&op);
            }
            // Also read the bounded durable operation window for earlier
            // verified retirements. The runtime replies with a generation
            // fence only AFTER the task has exited, not for an internal
            // same-generation relocation stop. Unknown legacy rows and
            // evicted receipts do not excuse a historical owner.
            for (_, raw) in storage.job_overview_commands(&job.job_id).await? {
                if let Ok(op) = serde_json::from_str::<HubOperation>(&raw) {
                    remember(&op);
                }
            }
        }
        for op in self.operations.read().await.values() {
            remember(op);
        }
        // Dispatch fingerprints outlive the in-memory operation ring.
        // This is assignment evidence, not a bare Agent claim that it
        // belongs to a Job.
        for (id, node, generation) in self.start_dispatch_fingerprints.read().await.keys() {
            if id == &job.job_id && *generation <= job.generation {
                starts
                    .entry(node.clone())
                    .and_modify(|existing| *existing = (*existing).max(*generation))
                    .or_insert(*generation);
            }
        }
        // A legacy Job can predate retained start/report history. A fixed
        // layout is the conservative fallback when there is no evidence at
        // all. Do not make every Agent in an automatic fleet a participant.
        if starts.is_empty() && !job.node_ids.is_empty() {
            let plan = JobPlan::compile(serde_json::from_str(&job.spec_json).map_err(|error| {
                HubError::Invalid(format!("invalid persisted Job spec: {error}"))
            })?)
            .map_err(|error| HubError::Invalid(error.to_string()))?;
            return Ok(plan
                .assignments_for_nodes(&job.node_ids, job.generation)
                .map_err(|error| HubError::Invalid(error.to_string()))?
                .into_iter()
                .map(|task| task.node_id)
                .collect());
        }
        Ok(starts
            .into_iter()
            .filter_map(|(node, generation)| {
                (retired
                    .get(&node)
                    .is_none_or(|stopped| *stopped < generation))
                .then_some(node)
            })
            .collect())
    }

    async fn job_stop_receipts(&self, job: &JobRecord) -> BTreeMap<String, HubOperation> {
        let mut receipts: BTreeMap<String, HubOperation> = BTreeMap::new();
        let correlation = stop_correlation(job);
        for op in self.operations.read().await.values().filter(|op| {
            op.resource_id == job.job_id
                && op.operation == AgentOperation::JobStop
                && op.generation == job.generation
                // Pause stops in the current generation. An abandoned-node
                // fence, even one created in the same millisecond, isn't
                // a receipt for the pause's stop wave.
                && (job.desired_state != "paused"
                    || op.correlation_id.as_deref() == Some(correlation.as_str()))
        }) {
            let key = |op: &HubOperation| {
                (
                    op.created_at_ms,
                    op.id
                        .strip_prefix("hop-")
                        .and_then(|id| id.parse::<u64>().ok())
                        .unwrap_or(0),
                )
            };
            if receipts.get(&op.node_id).is_none_or(|previous| {
                key(op) > key(previous) || (key(op) == key(previous) && op.id > previous.id)
            }) {
                receipts.insert(op.node_id.clone(), op.clone());
            }
        }
        receipts
    }

    async fn settle_job_stop(
        &self,
        job: &JobRecord,
        owners: &BTreeSet<String>,
        receipts: &BTreeMap<String, HubOperation>,
    ) -> Result<(), HubError> {
        // In particular, "Running" is the stop command's lease/progress
        // update, not an acknowledgement that the kernel has shut down.
        if owners.is_empty() {
            // A never-started Job has no kernel to stop. Do not turn
            // missing historical evidence for a running Job into success.
            if job.desired_state == "stopped"
                && matches!(job.observed_state.as_str(), "validated" | "stopped")
            {
                self.observe_job(&job.job_id, job.generation, "stopped", None, None)
                    .await?;
            }
            return Ok(());
        }
        if owners.iter().any(|node| {
            receipts.get(node).is_none_or(|op| {
                !matches!(
                    op.state,
                    HubOperationState::Succeeded
                        | HubOperationState::Failed
                        | HubOperationState::Superseded
                )
            })
        }) {
            return Ok(());
        }
        let failed = owners
            .iter()
            .filter_map(|node| receipts.get(node))
            .find(|op| op.state != HubOperationState::Succeeded);
        let state = if failed.is_some() {
            "failed"
        } else {
            "stopped"
        };
        if job.observed_state != state
            || (state == "stopped"
                && job.desired_state == "stopped"
                && job.convergence != "converged")
        {
            self.observe_job(
                &job.job_id,
                job.generation,
                state,
                None,
                failed.and_then(|op| op.error.as_deref()),
            )
            .await?;
        }
        Ok(())
    }

    pub(super) async fn record_job_stop_result(&self, op: &HubOperation) -> Result<(), HubError> {
        let Some(job) = self.job(&op.resource_id).await? else {
            return Ok(());
        };
        // JobStart reconciliation also uses JobStop to fence abandoned
        // placements. That is not an operator stop of the running Job.
        if job.generation != op.generation || !Self::job_is_stopping(&job) {
            return Ok(());
        }
        let owners = self.job_stop_owners(&job).await?;
        let receipts = self.job_stop_receipts(&job).await;
        self.settle_job_stop(&job, &owners, &receipts).await
    }

    pub(super) async fn reconcile_job_stop(
        &self,
        job: &JobRecord,
        actor: &str,
    ) -> Result<usize, HubError> {
        if job.desired_state == "stopped"
            && job.observed_state == "stopped"
            && job.convergence == "converged"
        {
            self.job_stop_confirmations
                .write()
                .await
                .remove(&job.job_id);
            return Ok(0);
        }
        let owners = self.job_stop_owners(job).await?;
        let receipts = self.job_stop_receipts(job).await;
        // Terminal receipts are persisted before updating the Job. Recheck
        // them on every in-progress stop: a Hub restart between these writes
        // must not require a new command result to complete the stop.
        self.settle_job_stop(job, &owners, &receipts).await?;
        let has_cached_secrets = self
            .job_edge_secrets
            .read()
            .await
            .keys()
            .any(|(job_id, _)| job_id == &job.job_id);
        if has_cached_secrets {
            if let Some(storage) = &self.storage {
                storage.delete_job_edge_secrets(&job.job_id).await?;
            }
            self.job_edge_secrets
                .write()
                .await
                .retain(|(job_id, _), _| job_id != &job.job_id);
        }
        let (available, confirmation) = {
            let now = now_ms();
            let nodes = self.nodes.read().await;
            let mut available = Vec::new();
            let mut confirmation = StopConfirmation {
                generation: job.generation,
                ..Default::default()
            };
            for id in owners {
                let accept_stop = nodes
                    .get(&id)
                    .is_some_and(|node| command_session_is_live(&node.resource, now));
                let stopped = receipts
                    .get(&id)
                    .is_some_and(|op| op.state == HubOperationState::Succeeded);
                confirmation.record(&id, stopped, accept_stop);
                if accept_stop && !stopped {
                    available.push(id);
                }
            }
            (available, confirmation)
        };
        {
            let mut confirmations = self.job_stop_confirmations.write().await;
            if confirmations
                .get(&job.job_id)
                .is_none_or(|previous| previous.generation <= job.generation)
            {
                confirmations.insert(job.job_id.clone(), confirmation);
            }
        }
        let mut dispatched = 0;
        let correlation = stop_correlation(job);
        for node in available {
            // Stop does not require building a new execution plan,
            // recovery selection, resource admission, or shuffle setup.
            let (_, created) = self
                .enqueue_with_metadata_checked_as(
                    node,
                    AgentOperation::JobStop,
                    job.job_id.clone(),
                    Some(correlation.clone()),
                    Some(serde_json::json!({"job_id": job.job_id, "terminal_stop": true})),
                    job.generation,
                    None,
                    None,
                    None,
                    None,
                    None,
                    actor,
                    None,
                )
                .await?;
            dispatched += usize::from(created);
        }
        Ok(dispatched)
    }
}

#[cfg(test)]
mod stop_confirmation_tests {
    use super::*;

    #[test]
    fn unavailable_owner_is_not_a_stop_receipt() {
        let mut confirmation = StopConfirmation {
            generation: 6,
            ..Default::default()
        };
        confirmation.record("A", false, false);
        confirmation.record("B", true, true);
        confirmation.record("C", true, false);
        confirmation.record("D", false, true);
        assert!(confirmation.waiting_for_node());
        assert_eq!(
            serde_json::to_value(&confirmation).unwrap(),
            serde_json::json!({
                "confirmed": {"node_ids": ["B", "C"], "total": 2},
                "awaiting_ack": {"node_ids": ["D"], "total": 1},
                "awaiting_node": {"node_ids": ["A"], "total": 1},
            })
        );
    }

    #[test]
    fn confirmation_summary_keeps_exact_totals_and_bounded_ids() {
        let mut confirmation = StopConfirmation::default();
        for i in 0..40 {
            confirmation.record(&format!("node-{i:02}"), true, true);
        }
        assert!(!confirmation.waiting_for_node());
        assert_eq!(confirmation.confirmed.total, 40);
        assert_eq!(confirmation.confirmed.node_ids.len(), STOP_NODES_LIMIT);
        assert_eq!(confirmation.confirmed.node_ids[0], "node-00");
        assert!(confirmation.awaiting_ack.node_ids.is_empty());
        assert!(confirmation.awaiting_node.node_ids.is_empty());
    }
}
