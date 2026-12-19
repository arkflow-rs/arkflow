//! Command queue: intent/attempt enqueue, results, operation listing.

use super::command_metrics::CommandMetrics;
use super::error::HubError;
use super::nodes::required_capabilities;
use super::wire::{
    AgentAuth, AgentCommand, AgentOperation, CommandResult, HubNode, HubOperation,
    HubOperationState, NodeConnectionState,
};
use super::{now_ms, persist_operation, Hub, HUB_SEQUENCE, MAX_COMMANDS_PER_NODE, MAX_OPERATIONS};
use crate::storage::{AttemptRecord, IntentRecord, JobRecord};
use arkflow_core::control::NodeMaintenanceState;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use subtle::ConstantTimeEq;

pub(super) fn command_session_is_live(node: &HubNode, now_ms: u64) -> bool {
    node.state == NodeConnectionState::Online && node.lease_expires_at_ms > now_ms
}

/// A maintenance node is deliberately unavailable for scheduling/configuration
/// work but can still be running an already assigned Job. A terminal stop is
/// produced only by owner-aware reconciliation and must reach that kernel.
fn permits_terminal_stop_while_in_maintenance(
    operation: &AgentOperation,
    payload: Option<&serde_json::Value>,
) -> bool {
    *operation == AgentOperation::JobStop
        && payload
            .and_then(|payload| payload.get("terminal_stop"))
            .and_then(serde_json::Value::as_bool)
            == Some(true)
}

/// An operation whose (Job, generation, operation) key has been retried this
/// many times by the expiry sweep reaches a terminal failed state and is no
/// longer re-enqueued.
pub(crate) const MAX_JOB_OPERATION_RETRIES: u32 = 3;

#[cfg(test)]
#[path = "job_actor_tests.rs"]
mod job_actor_tests;

fn terminal_intent_operation_state(intent_state: &str) -> Option<HubOperationState> {
    match intent_state {
        "converged" => Some(HubOperationState::Succeeded),
        "blocked" => Some(HubOperationState::Failed),
        "superseded" => Some(HubOperationState::Superseded),
        "cancelled" => Some(HubOperationState::Cancelled),
        _ => None,
    }
}

fn is_terminal_receipt(operation: &HubOperation) -> bool {
    operation.attempt_id.is_some() && operation.state.is_terminal()
}

// A terminal receipt takes priority over a synthetic view of its intent or
// a stale nonterminal view of the exact same attempt, never a different retry.
fn prefer_terminal_receipt(row: &mut HubOperation, other: HubOperation) {
    let synthetic_intent = row.attempt_id.is_none()
        && row.intent_id.is_some()
        && row.operation == AgentOperation::Reconcile;
    let same_attempt = !row.state.is_terminal()
        && row.attempt_id == other.attempt_id
        && row.command_id == other.command_id;
    if is_terminal_receipt(&other)
        && (synthetic_intent || same_attempt)
        && row.id == other.id
        && row.node_id == other.node_id
        && row.resource_id == other.resource_id
        && row.generation == other.generation
        && row.intent_id == other.intent_id
    {
        *row = other;
    }
}

fn apply_intent_metadata(operation: &mut HubOperation, intent: IntentRecord) {
    // The intent can converge, fail, or be withdrawn independently of this
    // command's terminal receipt. Expose both outcomes without conflating them.
    let keep_receipt = is_terminal_receipt(operation);
    let terminal_state = terminal_intent_operation_state(&intent.state);
    operation.intent_id = Some(intent.intent_id);
    operation.generation = intent.generation;
    operation.config_version_id = intent.config_version_id;
    operation.intent_state = Some(intent.state);
    operation.convergence_state = Some(intent.convergence_state);
    operation.retry_count = intent.retry_count;
    operation.next_retry_at_ms = intent.next_retry_at_ms;
    if !keep_receipt {
        operation.failure_class = intent.failure_class;
    }
    operation.superseded_by_intent_id = intent.superseded_by_intent_id;
    operation.superseded_generation = intent.superseded_generation;
    operation.created_at_ms = intent.created_at_ms;
    operation.observed_generation = intent.observed_generation;
    operation.observed_state = intent.observed_state;
    if let Some(state) = terminal_state.filter(|_| !keep_receipt) {
        operation.state = state;
        if state == HubOperationState::Succeeded {
            operation.progress = 100;
        }
    }
}

fn operation_from_intent(intent: IntentRecord) -> HubOperation {
    let intent_id = intent.intent_id.clone();
    let state = terminal_intent_operation_state(&intent.state).unwrap_or(HubOperationState::Queued);
    HubOperation {
        id: intent_id.clone(),
        actor: None,
        intent_id: Some(intent_id.clone()),
        command_id: format!("intent:{intent_id}"),
        node_id: intent.node_id,
        operation: AgentOperation::Reconcile,
        resource_id: intent.stream_id,
        checkpoint_id: None,
        job_start_cohort: Vec::new(),
        generation: intent.generation,
        attempt_id: None,
        config_version_id: intent.config_version_id,
        expires_at_ms: None,
        state,
        progress: if state == HubOperationState::Succeeded {
            100
        } else {
            0
        },
        created_at_ms: intent.created_at_ms,
        dispatched_at_ms: None,
        acknowledged_at_ms: None,
        finished_at_ms: None,
        correlation_id: None,
        error: None,
        failure_class: intent.failure_class,
        intent_state: Some(intent.state),
        convergence_state: Some(intent.convergence_state),
        retry_count: intent.retry_count,
        next_retry_at_ms: intent.next_retry_at_ms,
        superseded_by_intent_id: intent.superseded_by_intent_id,
        superseded_generation: intent.superseded_generation,
        observed_generation: intent.observed_generation,
        observed_state: intent.observed_state,
        result: None,
    }
}

pub(crate) fn is_durable_job_start(operation: &HubOperation) -> bool {
    operation.operation == AgentOperation::JobStart
        && (operation.state == HubOperationState::Succeeded
            || operation.failure_class.as_deref() == Some("recovery_required"))
}

/// A peer success proves the Job once ran; it cannot clear another
/// owner's failure fence for the active execution. Keep one such marker
/// per current generation independently of ordinary operation history.
pub(super) fn current_job_recovery_failure_ids(
    operations: &BTreeMap<String, HubOperation>,
    jobs: &BTreeMap<String, JobRecord>,
) -> BTreeSet<String> {
    let mut latest = BTreeMap::<&str, &HubOperation>::new();
    let key = |op: &HubOperation| {
        (
            op.finished_at_ms.unwrap_or(op.created_at_ms),
            op.created_at_ms,
        )
    };
    for op in operations.values().filter(|op| {
        op.operation == AgentOperation::JobStart
            && op.failure_class.as_deref() == Some("recovery_required")
            && jobs
                .get(&op.resource_id)
                .is_some_and(|job| job.generation == op.generation)
    }) {
        latest
            .entry(&op.resource_id)
            .and_modify(|old| {
                if (key(op), &op.id) > (key(old), &old.id) {
                    *old = op;
                }
            })
            .or_insert(op);
    }
    latest.into_values().map(|op| op.id.clone()).collect()
}

impl Hub {
    pub async fn enqueue(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        correlation_id: Option<String>,
    ) -> Result<HubOperation, HubError> {
        self.enqueue_with_payload(node_id, operation, resource_id, correlation_id, None)
            .await
    }

    pub async fn enqueue_with_payload(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        correlation_id: Option<String>,
        payload: Option<serde_json::Value>,
    ) -> Result<HubOperation, HubError> {
        self.enqueue_with_metadata(
            node_id,
            operation,
            resource_id,
            correlation_id,
            payload,
            0,
            None,
            None,
            None,
            None,
            None,
        )
        .await
    }

    pub async fn enqueue_intent(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        generation: u64,
        action_id: Option<String>,
        correlation_id: Option<String>,
    ) -> Result<HubOperation, HubError> {
        self.enqueue_with_metadata(
            node_id,
            operation,
            resource_id,
            correlation_id,
            None,
            generation,
            action_id,
            None,
            None,
            None,
            None,
        )
        .await
    }

    pub async fn enqueue_attempt(&self, attempt: AttemptRecord) -> Result<HubOperation, HubError> {
        let intent_id = attempt.intent_id.clone();
        let payload = attempt
            .payload_json
            .as_deref()
            .and_then(|value| serde_json::from_str(value).ok());
        let mut operation = self
            .enqueue_with_metadata(
                attempt.node_id,
                AgentOperation::parse(&attempt.operation),
                attempt.stream_id,
                None,
                payload,
                attempt.generation,
                attempt.action_id,
                attempt.config_version_id,
                Some(attempt.intent_id),
                Some(attempt.command_id),
                Some(attempt.attempt_id),
            )
            .await?;
        if let Some(storage) = self.storage.as_ref() {
            if let Some(intent) = storage
                .get_intent(&intent_id)
                .await
                .map_err(HubError::from)?
            {
                apply_intent_metadata(&mut operation, intent);
                self.operations
                    .write()
                    .await
                    .insert(operation.id.clone(), operation.clone());
                persist_operation(storage, &operation)
                    .await
                    .map_err(HubError::from)?;
            }
        }
        Ok(operation)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn enqueue_with_metadata(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        correlation_id: Option<String>,
        payload: Option<serde_json::Value>,
        generation: u64,
        action_id: Option<String>,
        config_version_id: Option<String>,
        operation_id_override: Option<String>,
        command_id_override: Option<String>,
        attempt_id: Option<String>,
    ) -> Result<HubOperation, HubError> {
        self.enqueue_with_metadata_as(
            node_id,
            operation,
            resource_id,
            correlation_id,
            payload,
            generation,
            action_id,
            config_version_id,
            operation_id_override,
            command_id_override,
            attempt_id,
            "system",
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn enqueue_with_metadata_as(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        correlation_id: Option<String>,
        payload: Option<serde_json::Value>,
        generation: u64,
        action_id: Option<String>,
        config_version_id: Option<String>,
        operation_id_override: Option<String>,
        command_id_override: Option<String>,
        attempt_id: Option<String>,
        actor: &str,
    ) -> Result<HubOperation, HubError> {
        let (record, _) = self
            .enqueue_with_metadata_checked_as(
                node_id,
                operation,
                resource_id,
                correlation_id,
                payload,
                generation,
                action_id,
                config_version_id,
                operation_id_override,
                command_id_override,
                attempt_id,
                actor,
                None,
            )
            .await?;
        Ok(record)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn enqueue_with_metadata_checked_as(
        &self,
        node_id: String,
        operation: AgentOperation,
        resource_id: String,
        correlation_id: Option<String>,
        payload: Option<serde_json::Value>,
        generation: u64,
        action_id: Option<String>,
        config_version_id: Option<String>,
        operation_id_override: Option<String>,
        command_id_override: Option<String>,
        attempt_id: Option<String>,
        actor: &str,
        expected_start: Option<&str>,
    ) -> Result<(HubOperation, bool), HubError> {
        let job_start_cohort = if operation == AgentOperation::JobStart {
            payload
                .as_ref()
                .and_then(|payload| payload.get("job_start_cohort"))
                .map(|cohort| {
                    serde_json::from_value::<Vec<String>>(cohort.clone()).map_err(|error| {
                        HubError::Invalid(format!("invalid automatic split cohort: {error}"))
                    })
                })
                .transpose()?
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        if !job_start_cohort.is_empty()
            && (job_start_cohort.len() > super::MAX_NODES
                || !job_start_cohort.contains(&node_id)
                || job_start_cohort.iter().collect::<BTreeSet<_>>().len() != job_start_cohort.len())
        {
            return Err(HubError::Invalid("invalid automatic split cohort".into()));
        }
        let requested_checkpoint_id = payload
            .as_ref()
            .and_then(|payload| payload.get("checkpoint_id"))
            .and_then(serde_json::Value::as_str);
        // A retry belongs to the original mutation, including when placement
        // moves it to another node. Never replace its actor with the caller
        // of a later reconcile tick; historical unattributed rows stay system.
        let actor = if operation.is_job() {
            self.operations
                .read()
                .await
                .values()
                .filter(|existing| {
                    existing.resource_id == resource_id
                        && existing.operation == operation
                        && existing.generation == generation
                        && (existing.checkpoint_id.as_deref() == requested_checkpoint_id
                            || (!operation.as_str().starts_with("job_checkpoint")
                                && !operation.as_str().starts_with("job_savepoint")))
                })
                .min_by(|left, right| {
                    left.created_at_ms
                        .cmp(&right.created_at_ms)
                        .then(left.id.cmp(&right.id))
                })
                .map(|existing| existing.actor.as_deref().unwrap_or("system").to_owned())
                .unwrap_or_else(|| actor.to_owned())
        } else {
            actor.to_owned()
        };
        let now = now_ms();
        let mut nodes = self.nodes.write().await;
        if !nodes.contains_key(&node_id) {
            drop(nodes);
            self.reject_enqueue(
                &actor,
                operation.as_str(),
                &resource_id,
                &node_id,
                correlation_id.as_deref(),
                generation,
                "node_unavailable",
            )
            .await;
            return Err(HubError::NodeUnavailable);
        }
        let node = nodes
            .get_mut(&node_id)
            .expect("node presence checked above");
        // A boot change or a failed observation can race the database
        // write between periodic preflight and enqueue. Recheck that
        // specific receipt under the same lock that publishes the command.
        if let Some(id) = expected_start {
            if node.session_expires_at_ms <= now
                || !node.checkpoint_starts.get(&resource_id).is_some_and(|s| {
                    s.generation == generation && s.succeeded && s.command_id == id
                })
            {
                return Err(HubError::NodeUnavailable);
            }
        }
        let terminal_stop =
            permits_terminal_stop_while_in_maintenance(&operation, payload.as_ref());
        if !command_session_is_live(&node.resource, now)
            || (node.resource.maintenance_state != NodeMaintenanceState::Active && !terminal_stop)
        {
            drop(nodes);
            self.reject_enqueue(
                &actor,
                operation.as_str(),
                &resource_id,
                &node_id,
                correlation_id.as_deref(),
                generation,
                "node_unavailable",
            )
            .await;
            return Err(HubError::NodeUnavailable);
        }
        let required_capabilities = required_capabilities(operation.as_str());
        let rollout_id = if matches!(operation, AgentOperation::ApplyConfiguration)
            && resource_id == "__configuration__"
        {
            // Registration can change between reconciliation and enqueue.
            if let Some(reason) = node.rollout_incompatibility() {
                return Err(HubError::Invalid(reason));
            }
            self.rollouts
                .read()
                .await
                .values()
                .find(|rollout| {
                    config_version_id
                        .as_deref()
                        .is_some_and(|id| rollout.config_version_id == id)
                        && !matches!(
                            rollout.state.as_str(),
                            "converged" | "cancelled" | "rolled_back"
                        )
                })
                .map(|rollout| rollout.rollout_id.clone())
        } else {
            None
        };
        if !node.resource.capabilities.is_empty()
            && required_capabilities.iter().any(|required| {
                !node
                    .resource
                    .capabilities
                    .iter()
                    .any(|capability| capability == required)
            })
        {
            let message = format!("node lacks capability for {operation}");
            drop(nodes);
            self.command_metrics
                .record_outcome(operation.as_str(), "rejected");
            if Self::job_audit_action(operation.as_str()).is_some() {
                self.record_job_operation_audit(
                    &actor,
                    operation.as_str(),
                    &resource_id,
                    Some(&node_id),
                    correlation_id.as_deref(),
                    "rejected",
                    Some("incompatible_capability"),
                    message.clone(),
                )
                .await;
            } else {
                self.record_audit_best_effort(
                    "other",
                    crate::storage::AuditRecord {
                        event_id: 0,
                        actor: None,
                        action: "command.dispatch".into(),
                        resource_type: "stream".into(),
                        resource_id: Some(resource_id),
                        node_id: Some(node_id),
                        stream_id: None,
                        correlation_id,
                        outcome: "rejected".into(),
                        failure_code: Some("incompatible_capability".into()),
                        message: Some(message.clone()),
                        occurred_at_ms: now,
                    },
                )
                .await;
            }
            return Err(HubError::Invalid(message));
        }
        let mut operations = self.operations.write().await;
        if !job_start_cohort.is_empty()
            && operations.values().any(|existing| {
                existing.resource_id == resource_id
                    && existing.operation == AgentOperation::JobStart
                    && existing.generation == generation
                    && !existing.job_start_cohort.is_empty()
                    && existing.job_start_cohort != job_start_cohort
            })
        {
            return Err(HubError::Invalid(format!(
                "Job '{resource_id}' already has a different split cohort at generation {generation}"
            )));
        }
        if let Some(operation_id) = operation_id_override.as_deref() {
            if let Some(existing) = operations.get(operation_id) {
                if existing.generation == generation {
                    // Idempotent replay: an operation still in flight — or one
                    // that terminally SUCCEEDED — returns the existing record.
                    // A terminal FAILURE must not wedge the intent: the
                    // reconciler enqueues retry attempts with fresh command
                    // ids, and the replacement operation below supersedes the
                    // failed record under the same intent id.
                    if matches!(
                        existing.state,
                        HubOperationState::Queued
                            | HubOperationState::Dispatched
                            | HubOperationState::Acknowledged
                            | HubOperationState::Running
                            | HubOperationState::Succeeded
                    ) {
                        return Ok((existing.clone(), false));
                    }
                } else {
                    return Err(HubError::IdempotencyKeyReused);
                }
            }
        } else if let Some(existing) = operations.values().find(|item| {
            item.node_id == node_id
                && item.resource_id == resource_id
                && item.operation == operation
                && item.generation == generation
                && (item.checkpoint_id.as_deref() == requested_checkpoint_id
                    || (!operation.as_str().starts_with("job_checkpoint")
                        && !operation.as_str().starts_with("job_savepoint")))
                && matches!(
                    item.state,
                    HubOperationState::Queued
                        | HubOperationState::Dispatched
                        | HubOperationState::Acknowledged
                        | HubOperationState::Running
                )
        }) {
            return Ok((existing.clone(), false));
        }
        let intent_id = operation_id_override.clone();
        let id = operation_id_override
            .unwrap_or_else(|| format!("hop-{}", HUB_SEQUENCE.fetch_add(1, Ordering::Relaxed)));
        let command_id = command_id_override
            .unwrap_or_else(|| format!("cmd-{}", HUB_SEQUENCE.fetch_add(1, Ordering::Relaxed)));
        if node.commands.len() + node.leased_commands.len() >= MAX_COMMANDS_PER_NODE {
            drop(nodes);
            drop(operations);
            self.reject_enqueue(
                &actor,
                operation.as_str(),
                &resource_id,
                &node_id,
                correlation_id.as_deref(),
                generation,
                "capacity",
            )
            .await;
            return Err(HubError::Capacity);
        }
        // Retry memory across re-enqueues: a replacement for the same
        // (node, resource, operation, generation) inherits the retry count
        // accumulated by its expired predecessors, so the sweep's cap bounds
        // the lifecycle of the logical command, not of one row. Job-scoped by
        // design: stream attempts keep their own reconciler retry semantics
        // and must never hit this cap.
        let inherited_retry_count = if operation.is_job() {
            operations
                .values()
                .filter(|item| {
                    item.node_id == node_id
                        && item.resource_id == resource_id
                        && item.operation == operation
                        && item.generation == generation
                })
                .map(|item| item.retry_count)
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        if inherited_retry_count >= MAX_JOB_OPERATION_RETRIES {
            drop(nodes);
            drop(operations);
            self.reject_enqueue(
                &actor,
                operation.as_str(),
                &resource_id,
                &node_id,
                correlation_id.as_deref(),
                generation,
                "expired",
            )
            .await;
            return Err(HubError::Invalid(format!(
                "operation {operation} for {resource_id} exhausted its retry budget at generation {generation}"
            )));
        }
        let eviction = if operations.len() >= MAX_OPERATIONS {
            let protected = {
                // Same lock order as the JobStart lease fence.
                let jobs = self.jobs.read().await;
                current_job_recovery_failure_ids(&operations, &jobs)
            };
            // Preserve the existing oldest-terminal-first policy among
            // unprotected rows, never evicting the current execution fence.
            let Some(oldest) = operations
                .values()
                .filter(|op| !protected.contains(&op.id))
                .min_by_key(|op| (!op.state.is_terminal(), op.created_at_ms, op.id.as_str()))
            else {
                // All slots contain unresolved Jobs. Reject before queuing
                // rather than remove the only barrier to a stale lease.
                drop(nodes);
                drop(operations);
                self.reject_enqueue(
                    &actor,
                    operation.as_str(),
                    &resource_id,
                    &node_id,
                    correlation_id.as_deref(),
                    generation,
                    "capacity",
                )
                .await;
                return Err(HubError::Capacity);
            };
            Some(oldest.id.clone())
        } else {
            None
        };
        let operation_record = HubOperation {
            id,
            actor: operation.is_job().then(|| actor.clone()),
            intent_id,
            command_id: command_id.clone(),
            node_id: node_id.clone(),
            operation: operation.clone(),
            resource_id: resource_id.clone(),
            // A start's recovery input is nested. Retain its *id* only:
            // the job pointer can later move, and is not proof of which
            // cut a particular generation was asked to restore.
            checkpoint_id: payload
                .as_ref()
                .and_then(|payload| {
                    if operation == AgentOperation::JobStart {
                        payload.pointer("/recovery/checkpoint_id")
                    } else {
                        payload.get("checkpoint_id")
                    }
                })
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            job_start_cohort,
            generation,
            attempt_id: attempt_id.clone(),
            config_version_id: config_version_id.clone(),
            state: HubOperationState::Queued,
            progress: 0,
            created_at_ms: now,
            expires_at_ms: Some(now + self.config.lease_ttl_ms),
            dispatched_at_ms: None,
            acknowledged_at_ms: None,
            finished_at_ms: None,
            correlation_id: correlation_id.clone(),
            error: None,
            failure_class: None,
            intent_state: None,
            convergence_state: None,
            retry_count: inherited_retry_count,
            next_retry_at_ms: None,
            superseded_by_intent_id: None,
            superseded_generation: None,
            observed_generation: None,
            observed_state: None,
            result: None,
        };
        let command = AgentCommand {
            id: command_id.clone(),
            operation_id: operation_record.id.clone(),
            node_id,
            operation,
            resource_id,
            expires_at_ms: now + self.config.lease_ttl_ms,
            generation,
            action_id,
            config_version_id,
            attempt_id: attempt_id.clone(),
            rollout_id,
            correlation_id,
            payload,
            required_capabilities,
        };
        // For automatic split placement, persist the complete roster before
        // any Agent can execute this start. Only the first start needs this
        // ordering; subsequent ones refer to the already-durable cohort.
        let persist_cohort_first = !operation_record.job_start_cohort.is_empty()
            && !operations.values().any(|existing| {
                existing.resource_id == operation_record.resource_id
                    && existing.operation == AgentOperation::JobStart
                    && existing.generation == operation_record.generation
                    && existing.job_start_cohort == operation_record.job_start_cohort
            });
        if persist_cohort_first {
            if let Some(storage) = self.storage.as_ref() {
                persist_operation(storage, &operation_record)
                    .await
                    .map_err(HubError::from)?;
            }
        }
        if matches!(
            command.operation,
            AgentOperation::JobStart | AgentOperation::JobStop | AgentOperation::JobRestart
        ) && self
            .jobs
            .read()
            .await
            .get(&command.resource_id)
            .is_some_and(|job| job.generation == generation)
        {
            // Replace a previous success at enqueue, not only after a
            // replacement result: Running is a pre-start lease renewal.
            if command.operation == AgentOperation::JobStart {
                node.checkpoint_starts.insert(
                    command.resource_id.clone(),
                    super::checkpoint::CheckpointStart {
                        generation,
                        command_id: command.id.clone(),
                        succeeded: false,
                    },
                );
            } else {
                node.checkpoint_starts.remove(&command.resource_id);
            }
        }
        node.commands.push_back(command);
        if let Some(oldest) = eviction {
            let evicted_command = operations
                .remove(&oldest)
                .map(|operation| operation.command_id);
            if let Some(command_id) = evicted_command {
                // The settled marker only needs to outlive its operation;
                // evicting the operation without it leaks one command id per
                // settled command for the whole Hub process lifetime.
                self.settled_commands.write().await.remove(&command_id);
                self.audited_commands.write().await.remove(&command_id);
                self.terminal_audit_credentials
                    .write()
                    .await
                    .remove(&command_id);
            }
        }
        // Audit the logical mutation once: reconciler re-dispatches of the
        // same (resource, operation, generation) are mechanics, not new
        // mutations, and would otherwise write one audit row per tick for a
        // persistently failing Job. Dispatch metrics count every attempt.
        let is_first_dispatch = !operations.values().any(|item| {
            item.resource_id == operation_record.resource_id
                && item.operation == operation_record.operation
                && item.generation == operation_record.generation
        });
        operations.insert(operation_record.id.clone(), operation_record.clone());
        drop(operations);
        drop(nodes);
        if !persist_cohort_first {
            if let Some(storage) = self.storage.as_ref() {
                persist_operation(storage, &operation_record)
                    .await
                    .map_err(HubError::from)?;
            }
        }
        self.command_metrics
            .record_outcome(operation_record.operation.as_str(), "enqueued");
        // Accepted-mutation audits cover the desired-state lifecycle only:
        // checkpoint/savepoint dispatches also flow through this funnel for
        // both operator triggers AND the periodic scheduler, so auditing
        // them here would log scheduler mechanics as operator mutations —
        // the HTTP trigger handler records those instead. Rejections of any
        // Job operation (below) stay audited at dispatch time.
        if is_first_dispatch
            && matches!(
                operation_record.operation.as_str(),
                "job_start" | "job_stop"
            )
        {
            self.record_job_operation_audit(
                operation_record.actor.as_deref().unwrap_or("system"),
                operation_record.operation.as_str(),
                &operation_record.resource_id,
                Some(&operation_record.node_id),
                operation_record.correlation_id.as_deref(),
                "accepted",
                None,
                format!(
                    "{} generation={} queued for {}",
                    operation_record.operation,
                    operation_record.generation,
                    operation_record.node_id
                ),
            )
            .await;
        }
        Ok((operation_record, true))
    }

    pub(crate) async fn command_payload_matches(
        &self,
        node_id: &str,
        command_id: &str,
        expected_payload: &Option<serde_json::Value>,
    ) -> bool {
        self.nodes.read().await.get(node_id).is_some_and(|node| {
            node.leased_commands
                .get(command_id)
                .or_else(|| node.commands.iter().find(|cmd| cmd.id == command_id))
                .is_some_and(|cmd| &cmd.payload == expected_payload)
        })
    }

    /// Account and audit an enqueue that never reached the node's command
    /// queue. Metrics record every command class; the audit trail records
    /// Job lifecycle operations only, per the Actor-aware audit scope.
    #[allow(clippy::too_many_arguments)]
    async fn reject_enqueue(
        &self,
        actor: &str,
        operation: &str,
        resource_id: &str,
        node_id: &str,
        correlation_id: Option<&str>,
        generation: u64,
        failure_code: &str,
    ) {
        self.command_metrics.record_outcome(operation, failure_code);
        self.record_job_operation_audit(
            actor,
            operation,
            resource_id,
            Some(node_id),
            correlation_id,
            "rejected",
            Some(failure_code),
            format!("{operation} generation={generation} rejected: {failure_code}"),
        )
        .await;
    }

    pub async fn command_result(
        &self,
        auth: AgentAuth,
        result: CommandResult,
    ) -> Result<HubOperation, HubError> {
        let mut nodes = self.nodes.write().await;
        let node = nodes.get_mut(&auth.node_id).ok_or(HubError::Unauthorized)?;
        if !bool::from(
            auth.session_token
                .as_bytes()
                .ct_eq(node.session_token.as_bytes()),
        ) || now_ms() > node.session_expires_at_ms
            || node.bootstrap_rotation_pending
        {
            return Err(HubError::Unauthorized);
        }
        node.bootstrap_unconfirmed = false;
        // The command lease settles only with a terminal result: the initial
        // acknowledgement and progress reports must leave it leased so the
        // expiry sweep can still time out a command whose node acknowledged
        // it and then died before executing.
        let mut operations = self.operations.write().await;
        let operation = operations
            .values_mut()
            .find(|item| item.command_id == result.command_id)
            .ok_or(HubError::NotFound)?;
        if operation.node_id != auth.node_id {
            return Err(HubError::Unauthorized);
        }
        if operation.id != result.operation_id {
            // The node is reporting under a command that maps to a different
            // stored operation (a command-id collision or a stale replay).
            // Do not apply the reported state, and do NOT settle the lease:
            // the sweep must still be able to expire this command.
            tracing::warn!(
                node = %auth.node_id,
                command_id = %result.command_id,
                reported_operation_id = %result.operation_id,
                stored_operation_id = %operation.id,
                "command result carries a foreign operation id; state not applied"
            );
            return Ok(operation.clone());
        }
        if operation.generation != result.generation {
            return Ok(operation.clone());
        }
        if operation.state.is_terminal()
            && self
                .settled_commands
                .read()
                .await
                .contains(&operation.command_id)
        {
            // A late result from an in-flight Agent must not resurrect or
            // otherwise rewrite a terminal operation. The settled marker is
            // set only after the storage writes and aggregations completed;
            // an unmarked terminal retry falls through to finish them.
            return Ok(operation.clone());
        }
        let already_terminal = operation.state.is_terminal();
        // A terminal result that CONTRADICTS the recorded terminal state is
        // stale (the operation was settled by the lease sweep or another
        // path). Re-running the checkpoint side effects for it would
        // overwrite an artifact with a late, unrelated outcome — e.g. a
        // timed-out pause capture marked failed after it had completed.
        if already_terminal && operation.state != result.state {
            return Ok(operation.clone());
        }
        if result.state.is_terminal() {
            // A terminal result settles the command lease. The check runs on
            // the validated, applied result — an acknowledged/running report
            // or a foreign-id replay never releases the lease.
            if let Some(node) = nodes.get_mut(&auth.node_id) {
                let leased = node.leased_commands.remove(&result.command_id);
                if leased.is_some()
                    && !already_terminal
                    && operation.operation == AgentOperation::JobStart
                    && result.state == HubOperationState::Succeeded
                    && result.failure_class.is_none()
                    && result
                        .observed_generation
                        .is_none_or(|g| g == operation.generation)
                {
                    if let Some(start) = node.checkpoint_starts.get_mut(&operation.resource_id) {
                        if start.command_id == result.command_id
                            && start.generation == operation.generation
                        {
                            start.succeeded = true;
                        }
                    }
                }
            }
        }
        if !already_terminal {
            operation.state = result.state;
            operation.progress = result.progress;
            operation.error = result.error.clone();
            operation.failure_class = result.failure_class.clone();
            // Terminal payloads carry validation/diff data or an
            // explicit retirement fence acknowledged by the runtime.
            if result.result.is_some() {
                operation.result = result.result.clone();
            }
            if result.state.is_terminal() {
                operation.finished_at_ms = Some(now_ms());
            }
            if matches!(result.state, HubOperationState::Acknowledged) {
                operation.progress = result.progress;
                // A retried/duplicated Acknowledged report must not move the
                // first-confirmation time or count the latency twice.
                if operation.acknowledged_at_ms.is_none() {
                    let now = now_ms();
                    operation.acknowledged_at_ms = Some(now);
                    // Enqueue-to-acknowledgement latency, the metric the spec
                    // commits to; terminal outcomes settle the outcome counters.
                    self.command_metrics.record_latency(
                        operation.operation.as_str(),
                        now.saturating_sub(operation.created_at_ms),
                    );
                    self.command_metrics
                        .record_outcome(operation.operation.as_str(), "acknowledged");
                }
            }
            if matches!(
                result.state,
                HubOperationState::Acknowledged | HubOperationState::Running
            ) {
                // A progress report renews the command lease. The expiry is
                // stamped at enqueue, so without this a JobStart that outlives
                // lease_ttl (connect + checkpoint restore) would be swept as
                // expired, marked TimedOut and dispatched a second time while the
                // agent still runs it. A silent agent stops renewing and still
                // expires, so liveness detection is preserved.
                if let Some(node) = nodes.get_mut(&auth.node_id) {
                    if let Some(command) = node.leased_commands.get_mut(&result.command_id) {
                        command.expires_at_ms = now_ms() + self.config.lease_ttl_ms;
                    }
                }
            }
            if let Some(outcome) = CommandMetrics::outcome_label(result.state) {
                self.command_metrics
                    .record_outcome(operation.operation.as_str(), outcome);
            }
        }
        let updated = operation.clone();
        let attempt_id = operation.attempt_id.clone();
        let newly_terminal = !already_terminal && result.state.is_terminal();
        let node_credential_id = nodes
            .get(&auth.node_id)
            .and_then(|node| node.credential_id.clone());
        drop(operations);
        drop(nodes);
        if newly_terminal {
            self.terminal_audit_credentials
                .write()
                .await
                .entry(updated.command_id.clone())
                .or_insert_with(|| (auth.node_id.clone(), node_credential_id.clone()));
        }
        if let (Some(storage), Some(attempt_id)) = (self.storage.as_ref(), attempt_id) {
            let state = serde_json::to_value(result.state)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_else(|| "failed".into());
            storage
                .complete_attempt(&attempt_id, &state, result.failure_class.clone())
                .await
                .map_err(HubError::from)?;
        }
        if let Some(storage) = self.storage.as_ref() {
            // Persist the CURRENT in-memory record, not the snapshot captured
            // before the locks dropped: the lease-expiry sweep (mark_stale)
            // may have moved this operation to the terminal NodeUnavailable
            // while this result was awaiting storage, and writing the older
            // snapshot would regress the stored row behind memory — a restart
            // would reload the operation as in-flight. The read lock is
            // released before the storage round trip.
            let current = self.operations.read().await.get(&updated.id).cloned();
            if let Some(current) = current {
                persist_operation(storage, &current)
                    .await
                    .map_err(HubError::from)?;
            }
        }
        if updated.state.is_terminal()
            && !self
                .audited_commands
                .read()
                .await
                .contains(&updated.command_id)
        {
            let (audit_node_id, audit_cred_id) = self
                .terminal_audit_credentials
                .read()
                .await
                .get(&updated.command_id)
                .cloned()
                .unwrap_or_else(|| (auth.node_id.clone(), node_credential_id.clone()));
            let outcome = CommandMetrics::outcome_label(updated.state).unwrap_or("terminal");
            let mut message = format!(
                "operation={} resource={} generation={}",
                updated.operation, updated.resource_id, updated.generation
            );
            if let Some(cred_id) = audit_cred_id.as_deref() {
                message.push_str(&format!(" credential={cred_id}"));
            }
            let record = crate::storage::AuditRecord {
                event_id: 0,
                actor: Some(format!("node:{audit_node_id}")),
                action: "agent.command_result".into(),
                resource_type: "operation".into(),
                resource_id: Some(updated.id.clone()),
                node_id: Some(audit_node_id),
                stream_id: (!updated.operation.is_job()).then(|| updated.resource_id.clone()),
                correlation_id: updated.correlation_id.clone(),
                outcome: outcome.to_owned(),
                failure_code: updated.failure_class.clone(),
                message: Some(message),
                occurred_at_ms: now_ms(),
            };
            let recorded = if self.storage.is_none() {
                true
            } else {
                self.record_audit_event_for("node", record).await.is_ok()
            };
            if recorded {
                self.audited_commands
                    .write()
                    .await
                    .insert(updated.command_id.clone());
                self.terminal_audit_credentials
                    .write()
                    .await
                    .remove(&updated.command_id);
            }
        }
        if updated.operation.is_job() {
            if matches!(
                updated.operation,
                AgentOperation::JobCheckpoint | AgentOperation::JobSavepoint
            ) {
                let checkpoint_id = result.observed_checkpoint_id.as_deref();
                let checkpoint_operations = self
                    .operations
                    .read()
                    .await
                    .values()
                    .filter(|operation| {
                        operation.resource_id == updated.resource_id
                            && operation.operation == updated.operation
                            && operation.generation == updated.generation
                            && operation.checkpoint_id.as_deref() == checkpoint_id
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let fallback_nodes = checkpoint_operations
                    .iter()
                    .map(|operation| operation.node_id.clone())
                    .collect::<BTreeSet<_>>();
                let (expected_nodes, planned_task_ids) =
                    self.checkpoint_scope(&updated, &fallback_nodes).await?;
                let succeeded_nodes = checkpoint_operations
                    .iter()
                    .filter(|operation| operation.state == HubOperationState::Succeeded)
                    .map(|operation| operation.node_id.clone())
                    .collect::<BTreeSet<_>>();
                let all_nodes_succeeded = if result.state == HubOperationState::Succeeded
                    && checkpoint_id.is_some()
                    && !expected_nodes.is_empty()
                {
                    expected_nodes == succeeded_nodes
                } else {
                    false
                };
                if all_nodes_succeeded {
                    let completed_operations = checkpoint_operations
                        .iter()
                        .filter(|operation| {
                            operation.state == HubOperationState::Succeeded
                                && expected_nodes.contains(&operation.node_id)
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    let commit_operation =
                        if matches!(updated.operation, AgentOperation::JobSavepoint) {
                            AgentOperation::JobSavepointCommit
                        } else {
                            AgentOperation::JobCheckpointCommit
                        };
                    let commit_exists = self.operations.read().await.values().any(|operation| {
                        operation.resource_id == updated.resource_id
                            && operation.operation == commit_operation
                            && operation.generation == updated.generation
                            && operation.checkpoint_id.as_deref() == checkpoint_id
                            && !matches!(
                                operation.state,
                                HubOperationState::Failed
                                    | HubOperationState::TimedOut
                                    | HubOperationState::NodeUnavailable
                                    | HubOperationState::Cancelled
                                    | HubOperationState::Superseded
                            )
                    });
                    if !commit_exists {
                        let coordinator = completed_operations.first().ok_or_else(|| {
                            HubError::Invalid("checkpoint has no successful agent".into())
                        })?;
                        self.enqueue_with_metadata_as(
                            coordinator.node_id.clone(),
                            commit_operation,
                            updated.resource_id.clone(),
                            updated.correlation_id.clone(),
                            Some(serde_json::json!({
                                "checkpoint_id": checkpoint_id.unwrap_or_default(),
                                "manifest_nodes": completed_operations
                                    .iter()
                                    .map(|operation| operation.node_id.clone())
                                    .collect::<Vec<_>>(),
                                "planned_task_ids": planned_task_ids,
                            })),
                            updated.generation,
                            None,
                            updated.config_version_id.clone(),
                            None,
                            None,
                            None,
                            updated.actor.as_deref().unwrap_or("system"),
                        )
                        .await?;
                    }
                } else if result.state.is_terminal() && result.state != HubOperationState::Succeeded
                {
                    self.complete_job_checkpoint(
                        &updated.resource_id,
                        checkpoint_id.unwrap_or("unknown"),
                        "failed",
                        result.checkpoint_manifest_uri.clone(),
                    )
                    .await?;
                }
            } else if matches!(
                updated.operation.as_str(),
                "job_checkpoint_commit" | "job_savepoint_commit"
            ) && result.observed_checkpoint_id.is_some()
                && result.state.is_terminal()
            {
                // In-flight `running` progress reports must not settle the
                // checkpoint as failed; only the terminal result decides.
                self.complete_job_checkpoint(
                    &updated.resource_id,
                    result
                        .observed_checkpoint_id
                        .as_deref()
                        .unwrap_or("unknown"),
                    if result.state == HubOperationState::Succeeded {
                        "completed"
                    } else {
                        "failed"
                    },
                    result.checkpoint_manifest_uri.clone(),
                )
                .await?;
            }
            if updated.operation == AgentOperation::JobStop && result.state.is_terminal() {
                self.record_job_stop_result(&updated).await?;
            }
            if updated.operation == AgentOperation::JobStart {
                // The complete start assignment, not one Agent's response,
                // drives the Job's observed state.
                match self.aggregate_job_start_state(&updated, &result).await? {
                    Some(observed_state) => {
                        let _ = self
                            .observe_job(
                                &updated.resource_id,
                                updated.generation,
                                &observed_state,
                                None,
                                result.error.as_deref(),
                            )
                            .await?;
                    }
                    None => {
                        // The aggregate is still converging (pending
                        // assignments or retryable degradation): keep the
                        // current observed state and convergence label.
                    }
                }
            }
        }
        if updated.state.is_terminal() {
            self.settled_commands
                .write()
                .await
                .insert(updated.command_id.clone());
        }
        Ok(updated)
    }

    pub async fn operations(&self, node_id: Option<&str>) -> Vec<HubOperation> {
        // Observe withdrawal first, then take the receipt snapshots. A cache
        // snapshot taken before these awaits may still say Running even
        // though the command completed before the operator paused the rollout.
        let (intents, persisted) = if let Some(storage) = self.storage.as_ref() {
            let intents = storage
                .list_intents(node_id.map(str::to_owned))
                .await
                .unwrap_or_default();
            let receipts = storage
                .list_operations(node_id.map(str::to_owned))
                .await
                .unwrap_or_default();
            (intents, receipts)
        } else {
            (Vec::new(), Vec::new())
        };
        let mut operations = self
            .operations
            .read()
            .await
            .values()
            .filter(|operation| node_id.is_none_or(|id| operation.node_id == id))
            .cloned()
            .collect::<Vec<_>>();
        {
            let known: BTreeSet<_> = operations
                .iter()
                .filter_map(|op| op.intent_id.clone())
                .collect();
            let mut by_intent = BTreeMap::new();
            for intent in intents {
                if intent.state != "cancelled" && !known.contains(&intent.intent_id) {
                    operations.push(operation_from_intent(intent.clone()));
                }
                by_intent.insert(intent.intent_id.clone(), intent);
            }
            let known: BTreeMap<_, _> = operations
                .iter()
                .enumerate()
                .map(|(idx, op)| (op.id.clone(), idx))
                .collect();
            for stored in persisted {
                if let Some(&idx) = known.get(&stored.operation_id) {
                    let op = &mut operations[idx];
                    if !is_terminal_receipt(op)
                        && op
                            .intent_id
                            .as_ref()
                            .is_some_and(|id| by_intent.contains_key(id))
                    {
                        if let Ok(receipt) = serde_json::from_str(&stored.operation_json) {
                            prefer_terminal_receipt(op, receipt);
                        }
                    }
                } else if let Ok(op) = serde_json::from_str(&stored.operation_json) {
                    operations.push(op);
                }
            }
            // Keep terminal receipts intact while showing the latest intent.
            // Synthesize cancelled intents only when no receipt represents them.
            let mut represented = BTreeSet::new();
            for operation in &mut operations {
                if let Some(intent) = operation
                    .intent_id
                    .as_ref()
                    .and_then(|id| by_intent.get(id))
                {
                    represented.insert(intent.intent_id.clone());
                    if intent.state == "cancelled" || is_terminal_receipt(operation) {
                        apply_intent_metadata(operation, intent.clone());
                    }
                }
            }
            operations.extend(
                by_intent
                    .into_iter()
                    .filter(|(id, intent)| intent.state == "cancelled" && !represented.contains(id))
                    .map(|(_, intent)| operation_from_intent(intent)),
            );
        }
        operations.sort_by_key(|operation| std::cmp::Reverse(operation.created_at_ms));
        operations.truncate(MAX_OPERATIONS);
        operations
    }

    async fn with_intent_metadata(
        &self,
        mut operation: HubOperation,
        intent: IntentRecord,
    ) -> HubOperation {
        // Read the receipt again after observing a terminal intent, so a
        // pre-completion cached snapshot cannot override a terminal receipt.
        // Release each read guard before waiting for storage or another lock.
        let refresh = terminal_intent_operation_state(&intent.state).is_some();
        if refresh && !is_terminal_receipt(&operation) {
            if let Some(current) = self.operations.read().await.get(&operation.id).cloned() {
                prefer_terminal_receipt(&mut operation, current);
            }
        }
        if refresh && !is_terminal_receipt(&operation) {
            if let Some(storage) = self.storage.as_ref() {
                if let Ok(Some(stored)) = storage.get_operation(operation.id.clone()).await {
                    if let Ok(receipt) = serde_json::from_str(&stored.operation_json) {
                        prefer_terminal_receipt(&mut operation, receipt);
                    }
                }
            }
        }
        apply_intent_metadata(&mut operation, intent);
        operation
    }

    pub async fn operation(&self, id: &str) -> Option<HubOperation> {
        let cached = self.operations.read().await.get(id).cloned();
        if let Some(operation) = cached {
            if let (Some(storage), Some(intent_id)) =
                (self.storage.as_ref(), operation.intent_id.as_deref())
            {
                if let Ok(Some(intent)) = storage.get_intent(intent_id).await {
                    return Some(self.with_intent_metadata(operation, intent).await);
                }
            }
            return Some(operation);
        }
        let storage = self.storage.as_ref()?;
        let intent = storage.get_intent(id.to_owned()).await.ok().flatten();
        let stored: Option<HubOperation> = storage
            .get_operation(id.to_owned())
            .await
            .ok()
            .flatten()
            .and_then(|stored| serde_json::from_str(&stored.operation_json).ok());
        let Some(operation) = stored else {
            return intent.map(operation_from_intent);
        };
        if let Some(intent_id) = operation.intent_id.as_deref() {
            let linked = if intent_id == id {
                intent.clone()
            } else {
                storage.get_intent(intent_id).await.ok().flatten()
            };
            if let Some(linked) = linked {
                if linked.state == "cancelled" || is_terminal_receipt(&operation) {
                    return Some(self.with_intent_metadata(operation, linked).await);
                }
            }
        }
        // Preserve the synthetic view when an ordinary intent has no terminal receipt.
        intent
            .filter(|i| i.state != "cancelled")
            .map(operation_from_intent)
            .or(Some(operation))
    }

    pub async fn cancel_operation(&self, id: &str) -> Option<HubOperation> {
        let mut operations = self.operations.write().await;
        let operation = operations.get_mut(id)?;
        if operation.state.is_terminal() {
            return Some(operation.clone());
        }
        operation.state = HubOperationState::Cancelled;
        operation.finished_at_ms = Some(now_ms());
        let node_id = operation.node_id.clone();
        let command_id = operation.command_id.clone();
        let cancelled = operation.clone();
        drop(operations);

        let mut nodes = self.nodes.write().await;
        if let Some(node) = nodes.get_mut(&node_id) {
            node.commands.retain(|command| command.id != command_id);
            node.leased_commands.remove(&command_id);
        }
        drop(nodes);
        if let Some(storage) = self.storage.as_ref() {
            let _ = persist_operation(storage, &cancelled).await;
        }
        Some(cancelled)
    }
}

#[cfg(test)]
mod maintenance_admission_tests {
    use super::*;

    #[test]
    fn only_a_terminal_job_stop_is_allowed_in_maintenance() {
        let stop = serde_json::json!({"job_id":"orders","terminal_stop":true});
        let recycle = serde_json::json!({"job_id":"orders"});
        assert!(permits_terminal_stop_while_in_maintenance(
            &AgentOperation::JobStop,
            Some(&stop)
        ));
        assert!(!permits_terminal_stop_while_in_maintenance(
            &AgentOperation::JobStop,
            Some(&recycle)
        ));
        assert!(!permits_terminal_stop_while_in_maintenance(
            &AgentOperation::JobStop,
            None
        ));
        assert!(!permits_terminal_stop_while_in_maintenance(
            &AgentOperation::JobStart,
            Some(&stop)
        ));
        assert!(!permits_terminal_stop_while_in_maintenance(
            &AgentOperation::ApplyConfiguration,
            Some(&stop)
        ));
    }
}
