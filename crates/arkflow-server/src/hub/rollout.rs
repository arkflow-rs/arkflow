//! Node configuration rollouts: staged application, pause/resume/rollback.

use super::error::HubError;
use super::wire::{HubOperationState, NodeConnectionState};
use super::{now_ms, persist_operation, Hub, HUB_SEQUENCE, MAX_ROLLOUT_TARGETS};
use crate::storage::{DesiredMutation, RolloutRecord, RolloutTargetRecord, RolloutTargetUpdate};
use arkflow_core::control::NodeMaintenanceState;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

/// The caller holds the node registry read lock through the rollout commit.
fn rollout_observation(
    node: Option<&super::NodeRecord>,
    now: u64,
    max_report_age: u64,
) -> Option<Option<&str>> {
    let node = node?;
    if !matches!(
        node.resource.state,
        NodeConnectionState::Online | NodeConnectionState::Draining
    ) || node.resource.lease_expires_at_ms <= now
    {
        return None;
    }
    let (reported_at, version) = node.configuration_observation.as_ref()?;
    if now.saturating_sub(*reported_at) > max_report_age {
        return None;
    }
    Some(version.as_deref())
}

impl super::NodeRecord {
    pub(super) fn rollout_incompatibility(&self) -> Option<String> {
        (!self.registered_with_boot_id
            || (self.last_report_at_ms != 0 && self.configuration_observation.is_none()))
            .then(|| format!(
                "node '{}': upgrade the Agent and re-register with a stable boot_id and increasing report_seq before rolling out configuration",
                self.resource.id
            ))
    }
}

impl Hub {
    /// Unknown targets are still allowed: a Hub restart may leave a durable
    /// fleet temporarily unregistered. Recheck when reconciling those targets.
    pub(super) async fn validate_rollout_agents(
        &self,
        node_ids: &[String],
    ) -> Result<(), HubError> {
        let nodes = self.nodes.read().await;
        for id in node_ids {
            if let Some(reason) = nodes
                .get(id)
                .and_then(super::NodeRecord::rollout_incompatibility)
            {
                return Err(HubError::Invalid(reason));
            }
        }
        Ok(())
    }

    pub async fn create_rollout(
        &self,
        config_version_id: String,
        node_ids: Vec<String>,
        batch_size: u32,
        actor: Option<String>,
        correlation_id: Option<String>,
    ) -> Result<RolloutRecord, HubError> {
        let batch_size = batch_size.clamp(1, 256);
        if node_ids.is_empty() || node_ids.iter().any(|id| id.trim().is_empty()) {
            return Err(HubError::Invalid("rollout requires nodes".into()));
        }
        let mut unique = std::collections::BTreeSet::new();
        if node_ids.iter().any(|id| !unique.insert(id.clone())) {
            return Err(HubError::Invalid("rollout contains duplicate nodes".into()));
        }
        // Bounded before any storage access: an oversized list is rejected
        // with zero DB I/O, naming the requested count and the maximum.
        if node_ids.len() > MAX_ROLLOUT_TARGETS {
            return Err(HubError::Invalid(format!(
                "rollout target count {} exceeds maximum {}",
                node_ids.len(),
                MAX_ROLLOUT_TARGETS
            )));
        }
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        if storage
            .get_config_version_content(config_version_id.clone())
            .await
            .map_err(HubError::from)?
            .is_none()
        {
            return Err(HubError::Invalid("configuration version not found".into()));
        }
        self.validate_rollout_agents(&node_ids).await?;
        let now = now_ms();
        let rollout = RolloutRecord {
            rollout_id: format!("rollout-{}", HUB_SEQUENCE.fetch_add(1, Ordering::Relaxed)),
            config_version_id,
            state: "pending".into(),
            batch_size,
            current_batch: 0,
            total_targets: node_ids.len() as u32,
            actor: actor.clone(),
            correlation_id: correlation_id.clone(),
            created_at_ms: now,
            updated_at_ms: now,
        };
        let targets = node_ids
            .into_iter()
            .enumerate()
            .map(|(ordinal, node_id)| RolloutTargetRecord {
                rollout_id: rollout.rollout_id.clone(),
                node_id,
                ordinal: ordinal as u32,
                state: "pending".into(),
                attempt_id: None,
                error: None,
                observed_config_version: None,
                updated_at_ms: now,
            })
            .collect::<Vec<_>>();
        storage
            .create_rollout(rollout.clone(), targets)
            .await
            .map_err(HubError::from)?;
        self.record_audit_event_for(
            "rollout",
            crate::storage::AuditRecord {
                event_id: 0,
                actor,
                action: "rollout.create".into(),
                resource_type: "rollout".into(),
                resource_id: Some(rollout.rollout_id.clone()),
                node_id: None,
                stream_id: None,
                correlation_id,
                outcome: "accepted".into(),
                failure_code: None,
                message: None,
                occurred_at_ms: now,
            },
        )
        .await?;
        self.rollouts
            .write()
            .await
            .insert(rollout.rollout_id.clone(), rollout.clone());
        Ok(rollout)
    }

    pub async fn create_rollout_with_content(
        &self,
        config_version_id: String,
        content: String,
        node_ids: Vec<String>,
        batch_size: u32,
        actor: Option<String>,
        correlation_id: Option<String>,
    ) -> Result<RolloutRecord, HubError> {
        let batch_size = batch_size.clamp(1, 256);
        if node_ids.len() != 1 || node_ids.iter().any(|id| id.trim().is_empty()) {
            return Err(HubError::Invalid(
                "single-node rollout requires exactly one node".into(),
            ));
        }
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        self.validate_rollout_agents(&node_ids).await?;
        let now = now_ms();
        let rollout = RolloutRecord {
            rollout_id: format!("rollout-{}", HUB_SEQUENCE.fetch_add(1, Ordering::Relaxed)),
            config_version_id,
            state: "pending".into(),
            batch_size,
            current_batch: 0,
            total_targets: 1,
            actor: actor.clone(),
            correlation_id: correlation_id.clone(),
            created_at_ms: now,
            updated_at_ms: now,
        };
        let targets = vec![RolloutTargetRecord {
            rollout_id: rollout.rollout_id.clone(),
            node_id: node_ids[0].clone(),
            ordinal: 0,
            state: "pending".into(),
            attempt_id: None,
            error: None,
            observed_config_version: None,
            updated_at_ms: now,
        }];
        storage
            .create_rollout_with_content(rollout.clone(), targets, content, actor.clone())
            .await
            .map_err(HubError::from)?;
        self.record_audit_event_for(
            "rollout",
            crate::storage::AuditRecord {
                event_id: 0,
                actor,
                action: "rollout.create".into(),
                resource_type: "rollout".into(),
                resource_id: Some(rollout.rollout_id.clone()),
                node_id: node_ids.into_iter().next(),
                stream_id: None,
                correlation_id,
                outcome: "accepted".into(),
                failure_code: None,
                message: None,
                occurred_at_ms: now,
            },
        )
        .await?;
        self.rollouts
            .write()
            .await
            .insert(rollout.rollout_id.clone(), rollout.clone());
        Ok(rollout)
    }

    pub async fn rollout(
        &self,
        rollout_id: &str,
    ) -> Result<Option<(RolloutRecord, Vec<RolloutTargetRecord>)>, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        let Some(rollout) = storage
            .get_rollout(rollout_id.to_owned())
            .await
            .map_err(HubError::from)?
        else {
            return Ok(None);
        };
        let targets = storage
            .list_rollout_targets(rollout_id.to_owned())
            .await
            .map_err(HubError::from)?;
        Ok(Some((rollout, targets)))
    }

    pub async fn rollouts(&self) -> Result<Vec<RolloutRecord>, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        storage.list_rollouts().await.map_err(HubError::from)
    }

    pub async fn act_rollout(
        &self,
        rollout_id: &str,
        action: &str,
        rollback_config_version: Option<String>,
        actor: Option<String>,
        correlation_id: Option<String>,
    ) -> Result<RolloutRecord, HubError> {
        let _gate = self.rollout_gate.write().await;
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        let Some(rollout) = storage
            .get_rollout(rollout_id.to_owned())
            .await
            .map_err(HubError::from)?
        else {
            return Err(HubError::Invalid("rollout not found".into()));
        };
        let terminal = matches!(
            rollout.state.as_str(),
            "converged" | "cancelled" | "rolled_back"
        );
        if terminal {
            return Err(HubError::Invalid("rollout is already terminal".into()));
        }
        let now = now_ms();
        match action {
            "pause" => {
                self.pause_configuration_delivery(rollout_id, rollout.current_batch, now)
                    .await?;
                self.record_rollout_audit(
                    &rollout,
                    "rollout.pause",
                    actor,
                    correlation_id,
                    "accepted",
                    None,
                )
                .await?;
                Ok(RolloutRecord {
                    state: "paused".into(),
                    updated_at_ms: now,
                    ..rollout
                })
            }
            "resume" => {
                let targets = storage
                    .list_rollout_targets(rollout_id.to_owned())
                    .await
                    .map_err(HubError::from)?;
                let ids = targets
                    .into_iter()
                    .filter(|target| {
                        target.ordinal / rollout.batch_size == rollout.current_batch
                            && matches!(
                                target.state.as_str(),
                                "pending" | "paused" | "failed" | "applying"
                            )
                    })
                    .map(|target| target.node_id)
                    .collect::<Vec<_>>();
                self.validate_rollout_agents(&ids).await?;
                if !storage
                    .resume_rollout(rollout_id, now)
                    .await
                    .map_err(HubError::from)?
                {
                    return Err(HubError::Invalid("only a paused rollout can resume".into()));
                }
                self.record_rollout_audit(
                    &rollout,
                    "rollout.resume",
                    actor,
                    correlation_id,
                    "accepted",
                    None,
                )
                .await?;
                Ok(RolloutRecord {
                    state: "applying".into(),
                    updated_at_ms: now,
                    ..rollout
                })
            }
            "cancel" => {
                let Some(attempt_ids) = storage
                    .cancel_rollout(rollout_id, now)
                    .await
                    .map_err(HubError::from)?
                else {
                    return Err(HubError::Invalid("rollout is already terminal".into()));
                };
                self.retire_rollout_commands(attempt_ids, false, now)
                    .await?;
                if let Some(cached) = self.rollouts.write().await.get_mut(rollout_id) {
                    cached.state = "cancelled".into();
                    cached.updated_at_ms = now;
                }
                self.record_rollout_audit(
                    &rollout,
                    "rollout.cancel",
                    actor,
                    correlation_id,
                    "accepted",
                    None,
                )
                .await?;
                Ok(RolloutRecord {
                    state: "cancelled".into(),
                    updated_at_ms: now,
                    ..rollout
                })
            }
            "rollback" => {
                let Some(config_version_id) = rollback_config_version else {
                    return Err(HubError::Invalid("rollback requires config_version".into()));
                };
                // Under the approval policy a rollback may only target a
                // version that was actually applied to the rollout's nodes:
                // a never-applied version would ride the rollback path
                // around the approval gate. Unverifiable history fails
                // closed.
                if self.config.approval_required {
                    let node_ids = storage
                        .list_rollout_targets(rollout_id.to_owned())
                        .await
                        .map_err(HubError::from)?
                        .into_iter()
                        .map(|target| target.node_id)
                        .collect::<Vec<_>>();
                    if !self
                        .version_was_applied_to(&config_version_id, &node_ids)
                        .await?
                    {
                        return Err(HubError::Invalid(format!(
                            "rollback target '{config_version_id}' was never applied to the \
                             rollout's nodes; under the approval policy only previously \
                             applied versions may roll back — submit new content through \
                             the approval flow"
                        )));
                    }
                }
                let targets = storage
                    .list_rollout_targets(rollout_id.to_owned())
                    .await
                    .map_err(HubError::from)?;
                let rollback = self
                    .create_rollout(
                        config_version_id,
                        targets.into_iter().map(|target| target.node_id).collect(),
                        rollout.batch_size,
                        actor.clone(),
                        correlation_id.clone(),
                    )
                    .await?;
                storage
                    .update_rollout(rollout_id, "rolled_back", rollout.current_batch, now)
                    .await
                    .map_err(HubError::from)?;
                self.record_rollout_audit(
                    &rollout,
                    "rollout.rollback",
                    actor,
                    correlation_id,
                    "accepted",
                    Some(format!("created rollout {}", rollback.rollout_id)),
                )
                .await?;
                Ok(rollback)
            }
            _ => Err(HubError::Invalid(
                "action must be pause, resume, cancel, or rollback".into(),
            )),
        }
    }

    /// Called under the exclusive rollout gate, shared by outbox workers
    /// and Agent polls. A pause/cancel cannot interleave with dispatch.
    async fn retire_rollout_commands(
        &self,
        attempt_ids: Vec<String>,
        paused: bool,
        now: u64,
    ) -> Result<(), HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        let attempt_ids: BTreeSet<_> = attempt_ids.into_iter().collect();
        // An Agent may already have received a leased command. This
        // cannot undo its effects; it stops delivery and re-delivery
        // of any remaining command for the cancelled intents.
        {
            let mut nodes = self.nodes.write().await;
            for node in nodes.values_mut() {
                node.commands.retain(|command| {
                    command
                        .attempt_id
                        .as_ref()
                        .is_none_or(|id| !attempt_ids.contains(id))
                });
                node.leased_commands.retain(|_, command| {
                    command
                        .attempt_id
                        .as_ref()
                        .is_none_or(|id| !attempt_ids.contains(id))
                });
            }
        }
        let mut cancelled = Vec::new();
        {
            let mut operations = self.operations.write().await;
            for op in operations.values_mut() {
                if op.state.is_terminal()
                    || !op
                        .attempt_id
                        .as_ref()
                        .is_some_and(|id| attempt_ids.contains(id))
                {
                    continue;
                }
                let message = match (paused, op.dispatched_at_ms) {
                    (false, _) => "rollout cancelled by operator",
                    (true, None) => "Configuration delivery withdrawn before dispatch because rollout was paused.",
                    (true, Some(_)) => "Rollout paused after dispatch; Agent outcome is not confirmed.",
                };
                op.state = HubOperationState::Cancelled;
                op.finished_at_ms = Some(now);
                op.next_retry_at_ms = None;
                op.error = Some(message.into());
                op.failure_class = Some(
                    if paused {
                        "rollout_paused"
                    } else {
                        "rollout_cancelled"
                    }
                    .into(),
                );
                op.intent_state = Some("cancelled".into());
                cancelled.push(op.clone());
            }
        }
        for operation in cancelled {
            if let Err(error) = persist_operation(storage, &operation).await {
                tracing::warn!(%error, operation_id = %operation.id, "failed to persist cancelled rollout operation");
            }
        }
        Ok(())
    }

    async fn pause_configuration_delivery(
        &self,
        rollout_id: &str,
        batch: u32,
        now: u64,
    ) -> Result<(), HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        let Some(ids) = storage
            .pause_rollout(rollout_id, batch, now)
            .await
            .map_err(HubError::from)?
        else {
            return Err(HubError::Invalid("only an active rollout can pause".into()));
        };
        self.retire_rollout_commands(ids, true, now).await?;
        if let Some(cached) = self.rollouts.write().await.get_mut(rollout_id) {
            cached.state = "paused".into();
            cached.current_batch = batch;
            cached.updated_at_ms = now;
        }
        Ok(())
    }

    async fn record_rollout_audit(
        &self,
        rollout: &RolloutRecord,
        action: &str,
        actor: Option<String>,
        correlation_id: Option<String>,
        outcome: &str,
        message: Option<String>,
    ) -> Result<(), HubError> {
        self.record_audit_event_for(
            "rollout",
            crate::storage::AuditRecord {
                event_id: 0,
                actor,
                action: action.into(),
                resource_type: "rollout".into(),
                resource_id: Some(rollout.rollout_id.clone()),
                node_id: None,
                stream_id: None,
                correlation_id,
                outcome: outcome.into(),
                failure_code: None,
                message: message.map(|value| value.chars().take(256).collect()),
                occurred_at_ms: now_ms(),
            },
        )
        .await
        .map(|_| ())
    }

    pub async fn reconcile_rollouts(&self) -> Result<usize, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        let active = storage.recover_rollouts().await.map_err(HubError::from)?;
        let mut changes = 0;
        for snapshot in active {
            if snapshot.state == "paused" {
                continue;
            }
            let _gate = self.rollout_gate.write().await;
            let Some(rollout) = storage
                .get_rollout(snapshot.rollout_id)
                .await
                .map_err(HubError::from)?
            else {
                continue;
            };
            if !matches!(rollout.state.as_str(), "pending" | "applying") {
                continue;
            }
            let targets = storage
                .list_rollout_targets(rollout.rollout_id.clone())
                .await
                .map_err(HubError::from)?;
            // A previously unknown target may have joined on a legacy Agent,
            // or a target may have downgraded after admission. Pause for an
            // explicit retry rather than waiting for an impossible observation.
            let incompatible = {
                let nodes = self.nodes.read().await;
                targets.iter().find_map(|target| {
                    if target.ordinal / rollout.batch_size != rollout.current_batch
                        || !matches!(target.state.as_str(), "pending" | "applying")
                    {
                        return None;
                    }
                    let reason = nodes.get(&target.node_id)?.rollout_incompatibility()?;
                    Some((target, reason))
                })
            };
            if let Some((target, reason)) = incompatible {
                let now = now_ms();
                storage
                    .update_rollout_target(RolloutTargetUpdate {
                        rollout_id: rollout.rollout_id.clone(),
                        node_id: target.node_id.clone(),
                        state: "failed".into(),
                        attempt_id: target.attempt_id.clone(),
                        error: Some(reason),
                        observed_config_version: None,
                        updated_at_ms: now,
                    })
                    .await
                    .map_err(HubError::from)?;
                self.pause_configuration_delivery(&rollout.rollout_id, rollout.current_batch, now)
                    .await?;
                changes += 2;
                continue;
            }
            let batch_start = rollout.current_batch * rollout.batch_size;
            let batch_end = batch_start + rollout.batch_size;
            let mut batch_failed = false;
            for target in targets
                .iter()
                .filter(|target| target.ordinal >= batch_start && target.ordinal < batch_end)
            {
                match target.state.as_str() {
                    "pending" => {
                        let online =
                            self.nodes
                                .read()
                                .await
                                .get(&target.node_id)
                                .is_some_and(|node| {
                                    node.resource.state == NodeConnectionState::Online
                                        && node.resource.lease_expires_at_ms > now_ms()
                                        && node.resource.maintenance_state
                                            == NodeMaintenanceState::Active
                                });
                        if !online {
                            continue;
                        }
                        let Some(payload_json) = storage
                            .get_config_version_content(rollout.config_version_id.clone())
                            .await
                            .map_err(HubError::from)?
                        else {
                            storage
                                .update_rollout_target(RolloutTargetUpdate {
                                    rollout_id: rollout.rollout_id.clone(),
                                    node_id: target.node_id.clone(),
                                    state: "failed".into(),
                                    attempt_id: None,
                                    error: Some("configuration version content is missing".into()),
                                    observed_config_version: None,
                                    updated_at_ms: now_ms(),
                                })
                                .await
                                .map_err(HubError::from)?;
                            batch_failed = true;
                            changes += 1;
                            continue;
                        };

                        let expected_generation = storage
                            .get_desired(target.node_id.clone(), "__configuration__")
                            .await
                            .map_err(HubError::from)?
                            .map(|desired| desired.generation)
                            .unwrap_or(0);
                        let intent = self
                            .set_desired_state(DesiredMutation {
                                node_id: target.node_id.clone(),
                                stream_id: "__configuration__".into(),
                                desired_state: "configured".into(),
                                config_version_id: Some(rollout.config_version_id.clone()),
                                action_id: None,
                                expected_generation: Some(expected_generation),
                                actor: rollout.actor.clone(),
                                correlation_id: rollout.correlation_id.clone(),
                                // A resumed failure must produce a fresh intent.
                                // Keep the prior intent id on the pending target:
                                // if the process stops after set_desired but before
                                // updating the target, the same key recovers the
                                // new attempt instead of creating it twice.
                                idempotency_key: Some(match target.attempt_id.as_deref() {
                                    Some(previous) => format!(
                                        "{}:{}:retry:{previous}",
                                        rollout.rollout_id, target.node_id
                                    ),
                                    None => format!("{}:{}", rollout.rollout_id, target.node_id),
                                }),
                                intent_type: Some("apply_configuration".into()),
                                payload_json: Some(payload_json),
                            })
                            .await?;
                        storage
                            .update_rollout_target(RolloutTargetUpdate {
                                rollout_id: rollout.rollout_id.clone(),
                                node_id: target.node_id.clone(),
                                state: "applying".into(),
                                attempt_id: Some(intent.intent_id),
                                error: None,
                                observed_config_version: None,
                                updated_at_ms: now_ms(),
                            })
                            .await
                            .map_err(HubError::from)?;
                        changes += 1;
                    }
                    "applying" => {
                        let Some(intent_id) = target.attempt_id.as_deref() else {
                            continue;
                        };
                        let Some(intent) = storage
                            .get_intent(intent_id.to_owned())
                            .await
                            .map_err(HubError::from)?
                        else {
                            continue;
                        };
                        if intent.state == "converged" {
                            storage
                                .update_rollout_target(RolloutTargetUpdate {
                                    rollout_id: rollout.rollout_id.clone(),
                                    node_id: target.node_id.clone(),
                                    state: "succeeded".into(),
                                    attempt_id: target.attempt_id.clone(),
                                    error: None,
                                    observed_config_version: intent.config_version_id.clone(),
                                    updated_at_ms: now_ms(),
                                })
                                .await
                                .map_err(HubError::from)?;
                            changes += 1;
                        } else if matches!(intent.state.as_str(), "blocked" | "superseded") {
                            storage
                                .update_rollout_target(RolloutTargetUpdate {
                                    rollout_id: rollout.rollout_id.clone(),
                                    node_id: target.node_id.clone(),
                                    state: "failed".into(),
                                    attempt_id: target.attempt_id.clone(),
                                    error: intent.failure_class.clone(),
                                    observed_config_version: intent.config_version_id.clone(),
                                    updated_at_ms: now_ms(),
                                })
                                .await
                                .map_err(HubError::from)?;
                            batch_failed = true;
                            changes += 1;
                        }
                    }
                    "failed" => batch_failed = true,
                    _ => {}
                }
            }
            let refreshed = storage
                .list_rollout_targets(rollout.rollout_id.clone())
                .await
                .map_err(HubError::from)?;
            let current_batch = refreshed
                .iter()
                .filter(|target| target.ordinal >= batch_start && target.ordinal < batch_end)
                .collect::<Vec<_>>();
            if batch_failed {
                self.pause_configuration_delivery(
                    &rollout.rollout_id,
                    rollout.current_batch,
                    now_ms(),
                )
                .await?;
            } else if !current_batch.is_empty()
                && current_batch
                    .iter()
                    .all(|target| target.state == "succeeded")
            {
                let next_batch = rollout.current_batch + 1;
                let complete = next_batch * rollout.batch_size >= rollout.total_targets;
                if complete {
                    let nodes = self.nodes.read().await;
                    let now = now_ms();
                    let expected = rollout.config_version_id.as_str();
                    let mut waiting = false;
                    let mut first_drift_batch = None;
                    for target in &refreshed {
                        let batch = target.ordinal / rollout.batch_size;
                        if target.state == "failed" {
                            // The former leader may have recorded drift but
                            // stopped before it saved the rewound batch.
                            first_drift_batch = Some(
                                first_drift_batch.map_or(batch, |first: u32| first.min(batch)),
                            );
                            continue;
                        }
                        if target.state != "succeeded" {
                            waiting = true;
                            continue;
                        }
                        let observed = rollout_observation(
                            nodes.get(&target.node_id),
                            now,
                            self.config.lease_ttl_ms,
                        );
                        match observed {
                            Some(Some(version)) if version == expected => {}
                            None => waiting = true,
                            Some(version) => {
                                first_drift_batch = Some(
                                    first_drift_batch.map_or(batch, |first: u32| first.min(batch)),
                                );
                                storage.update_rollout_target(RolloutTargetUpdate {
                                    rollout_id: rollout.rollout_id.clone(),
                                    node_id: target.node_id.clone(),
                                    state: "failed".into(),
                                    attempt_id: target.attempt_id.clone(),
                                    error: Some("current Agent report does not show the target configuration".into()),
                                    observed_config_version: version.map(str::to_owned),
                                    updated_at_ms: now,
                                }).await.map_err(HubError::from)?;
                                changes += 1;
                            }
                        }
                    }
                    if let Some(batch) = first_drift_batch {
                        drop(nodes);
                        self.pause_configuration_delivery(&rollout.rollout_id, batch, now)
                            .await?;
                        changes += 1;
                    } else if !waiting {
                        // A node re-registration cannot invalidate observations
                        // between the above check and this durable transition.
                        storage
                            .update_rollout(&rollout.rollout_id, "converged", next_batch, now)
                            .await
                            .map_err(HubError::from)?;
                        changes += 1;
                    }
                } else {
                    storage
                        .update_rollout(&rollout.rollout_id, "applying", next_batch, now_ms())
                        .await
                        .map_err(HubError::from)?;
                    changes += 1;
                }
            } else if rollout.state == "pending" {
                storage
                    .update_rollout(
                        &rollout.rollout_id,
                        "applying",
                        rollout.current_batch,
                        now_ms(),
                    )
                    .await
                    .map_err(HubError::from)?;
                changes += 1;
            }
        }
        Ok(changes)
    }
}
