//! Read-side views: streams, events, audit, metrics, pruning.

use super::command_metrics::CommandMetrics;
use super::error::HubError;
use super::nodes::bounded_text;
use super::operations::{current_job_recovery_failure_ids, is_durable_job_start};
use super::wire::{HubEvent, HubNodeMetrics, HubOperationState};
use super::{now_ms, Hub, MAX_EVENTS};
use crate::storage::{StorageActor, StorageError};
use arkflow_core::control::{ControlEvent, StreamStatus};
use std::collections::BTreeMap;
use tokio::sync::broadcast;

/// Write-side audit sampler state: the (action, failure_code) key of the
/// current consecutive failed run, the aggregate row backing it, and how many
/// failures that row stands for. `key: None` means the last write was not a
/// sampled failure.
#[derive(Default)]
pub(crate) struct AuditSampleState {
    key: Option<(String, String)>,
    event_id: i64,
    count: u64,
}

/// Annotate the aggregate row's message with the「同类 N 条」count once more
/// than one consecutive failure collapsed into it (spec-mandated wording).
fn sampled_audit_message(message: Option<String>, count: u64) -> Option<String> {
    if count <= 1 {
        return message;
    }
    let annotation = format!("同类 {count} 条");
    Some(match message {
        Some(base) => format!("{base} · {annotation}"),
        None => annotation,
    })
}

impl Hub {
    /// Prometheus accounting for command dispatch. Counters reset on Hub
    /// restart in line with counter semantics.
    pub fn command_metrics(&self) -> &CommandMetrics {
        &self.command_metrics
    }

    /// Reclaim audit history past the retention window and count bound so
    /// the trail stays bounded without losing recent records.
    pub async fn prune_audit_history(&self) -> Result<(), HubError> {
        const RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;
        const RETENTION_MAX: i64 = 100_000;
        if let Some(storage) = &self.storage {
            storage
                .prune_audit_events(now_ms() as i64 - RETENTION_MS, RETENTION_MAX)
                .await
                .map_err(HubError::from)?;
        }
        Ok(())
    }

    /// Bounded retention for the operation history. The reconciler's
    /// terminal-state memory reads Succeeded/terminal rows, so records are
    /// kept for a grace window and a count bound instead of living forever:
    /// without this, every reconcile tick of a stopped Job (or a fenced
    /// placement) appended a fresh persistent row with no reclaim. Pruning a
    /// terminal record past the window can cause one idempotent
    /// re-dispatch, which is bounded and safe.
    pub async fn prune_operation_history(&self) -> Result<(), HubError> {
        const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
        const RETENTION_MAX: i64 = 4096;
        let cutoff = now_ms() as i64 - RETENTION_MS;
        if let Some(storage) = &self.storage {
            storage
                .prune_operation_history(cutoff, RETENTION_MAX)
                .await
                .map_err(HubError::from)?;
        }
        let mut operations = self.operations.write().await;
        let terminal = |state: &HubOperationState| {
            matches!(
                state,
                HubOperationState::Succeeded
                    | HubOperationState::Failed
                    | HubOperationState::TimedOut
                    | HubOperationState::NodeUnavailable
                    | HubOperationState::Cancelled
                    | HubOperationState::Superseded
            )
        };
        let mut protected_starts = BTreeMap::<String, (u64, u64, String)>::new();
        for (id, record) in operations.iter() {
            if !is_durable_job_start(record) {
                continue;
            }
            let candidate = (record.generation, record.created_at_ms, id.clone());
            let replace = protected_starts
                .get(&record.resource_id)
                .is_none_or(|current| candidate > *current);
            if replace {
                protected_starts.insert(record.resource_id.clone(), candidate);
            }
        }
        let mut protected_ids = {
            let jobs = self.jobs.read().await;
            current_job_recovery_failure_ids(&operations, &jobs)
        };
        protected_ids.extend(protected_starts.into_values().map(|(_, _, id)| id));
        let stale: Vec<(String, String)> = operations
            .iter()
            .filter(|(_, record)| {
                terminal(&record.state)
                    && !protected_ids.contains(&record.id)
                    && ((record.finished_at_ms.unwrap_or(record.created_at_ms)) as i64) < cutoff
            })
            .map(|(id, record)| (id.clone(), record.command_id.clone()))
            .collect();
        let mut evicted_commands = Vec::with_capacity(stale.len());
        for (id, command_id) in stale {
            operations.remove(&id);
            evicted_commands.push(command_id);
        }
        let mut terminal_ids: Vec<(i64, String)> = operations
            .iter()
            .filter(|(_, record)| terminal(&record.state) && !protected_ids.contains(&record.id))
            .map(|(id, record)| {
                (
                    (record.finished_at_ms.unwrap_or(record.created_at_ms)) as i64,
                    id.clone(),
                )
            })
            .collect();
        terminal_ids.sort();
        let excess = terminal_ids.len().saturating_sub(RETENTION_MAX as usize);
        for (_, id) in terminal_ids.into_iter().take(excess) {
            if let Some(record) = operations.remove(&id) {
                evicted_commands.push(record.command_id);
            }
        }
        if !evicted_commands.is_empty() {
            // Keep the settled-command markers bounded with the operations
            // they describe.
            let mut settled = self.settled_commands.write().await;
            for command_id in evicted_commands {
                settled.remove(&command_id);
            }
        }
        Ok(())
    }

    /// Reclaim processed reconciliation outbox rows so the durable outbox
    /// stays bounded under steady reconcile churn. Unprocessed rows — the
    /// outstanding work queue — are never reclaimed, and the
    /// `outbox_pending`/`outbox_claimed` status counters are unaffected.
    pub async fn prune_outbox_history(&self) -> Result<(), HubError> {
        const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
        const RETENTION_MAX: i64 = 4096;
        if let Some(storage) = &self.storage {
            storage
                .prune_processed_outbox(now_ms() as i64 - RETENTION_MS, RETENTION_MAX)
                .await
                .map_err(HubError::from)?;
        }
        Ok(())
    }

    /// Reclaim terminal Attempt records so the durable attempt store stays
    /// bounded under steady dispatch churn. Active attempts are never
    /// reclaimed.
    pub async fn prune_attempt_history(&self) -> Result<(), HubError> {
        const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
        const RETENTION_MAX: i64 = 4096;
        if let Some(storage) = &self.storage {
            storage
                .prune_terminal_attempts(now_ms() as i64 - RETENTION_MS, RETENTION_MAX)
                .await
                .map_err(HubError::from)?;
        }
        Ok(())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<HubEvent> {
        self.updates.subscribe()
    }

    pub async fn streams(&self, node_id: Option<&str>) -> Vec<(String, StreamStatus)> {
        self.nodes
            .read()
            .await
            .values()
            .filter(|node| node_id.is_none_or(|id| node.resource.id == id))
            .flat_map(|node| {
                node.streams
                    .iter()
                    .cloned()
                    .map(|stream| (node.resource.id.clone(), stream))
            })
            .collect()
    }

    pub async fn stream_resource(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<serde_json::Value>, HubError> {
        let observed = self
            .nodes
            .read()
            .await
            .get(node_id)
            .filter(|node| {
                node.resource.lease_expires_at_ms > now_ms() && node.last_report_at_ms > 0
            })
            .and_then(|node| node.streams.iter().find(|stream| stream.id == stream_id))
            .cloned();
        let desired = if let Some(storage) = self.storage.as_ref() {
            storage
                .get_desired(node_id, stream_id)
                .await
                .map_err(HubError::from)?
        } else {
            None
        };
        if observed.is_none() && desired.is_none() {
            return Ok(None);
        }
        let durable_convergence =
            desired.as_ref().map(|desired| {
                let Some(observed) = &observed else {
                    return "unknown";
                };
                use arkflow_core::control::StreamState;
                let state_matches = matches!(
                    (desired.desired_state.as_str(), observed.state),
                    ("running", StreamState::Running) | ("stopped", StreamState::Stopped)
                );
                let config_matches = desired.config_version_id.as_ref().is_none_or(|version| {
                    observed.observed_config_version.as_ref() == Some(version)
                });
                let action_matches = desired.action_id.as_ref().is_none_or(|action| {
                    observed.last_completed_action_id.as_ref() == Some(action)
                });
                if observed.state == StreamState::Failed {
                    "degraded"
                } else if state_matches
                    && config_matches
                    && action_matches
                    && observed.observed_generation == Some(desired.generation)
                {
                    "in_sync"
                } else {
                    "pending"
                }
            });
        let mut resource = observed
            .map(|stream| serde_json::to_value(stream).unwrap_or_default())
            .unwrap_or_else(|| {
                serde_json::json!({
                    "id": stream_id,
                    "state": "unknown",
                    "convergence": "unknown"
                })
            });
        if let Some(object) = resource.as_object_mut() {
            object.insert("node_id".into(), serde_json::Value::String(node_id.into()));
            if let Some(desired) = desired {
                object.insert(
                    "desired".into(),
                    serde_json::json!({
                        "state": desired.desired_state,
                        "generation": desired.generation,
                        "config_version": desired.config_version_id,
                        "action_id": desired.action_id
                    }),
                );
                object.insert(
                    "generation".into(),
                    serde_json::Value::Number(desired.generation.into()),
                );
            }
        }
        if let (Some(convergence), Some(object)) = (durable_convergence, resource.as_object_mut()) {
            object.insert(
                "convergence".into(),
                serde_json::Value::String(convergence.into()),
            );
        }
        Ok(Some(resource))
    }
    pub async fn events(&self, node_id: Option<&str>) -> Vec<HubEvent> {
        let mut events = self
            .events
            .read()
            .await
            .iter()
            .filter(|event| node_id.is_none_or(|id| event.node_id == id))
            .cloned()
            .collect::<Vec<_>>();
        if let Some(storage) = self.storage.as_ref() {
            if let Ok(stored) = storage.list_events(node_id.map(str::to_owned)).await {
                events.extend(stored.into_iter().filter_map(|event| {
                    let node_id = event.node_id?;
                    Some(HubEvent {
                        event_id: Some(event.event_id),
                        node_id,
                        event: ControlEvent {
                            occurred_at_ms: event.occurred_at_ms,
                            event_type: event.event_type,
                            stream_id: event.stream_id,
                            outcome: event.outcome,
                            message: event.message.map(|message| bounded_text(&message, 512)),
                            operation_id: event.intent_id.or(event.attempt_id),
                            correlation_id: event.correlation_id,
                            actor: event.actor,
                        },
                    })
                }));
            }
        }
        events.sort_by_key(|event| std::cmp::Reverse(event.event.occurred_at_ms));
        events.truncate(MAX_EVENTS);
        events
    }

    pub async fn audit(
        &self,
        resource_id: Option<&str>,
    ) -> Result<Vec<crate::storage::AuditRecord>, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        storage
            .list_audit(resource_id.map(str::to_owned))
            .await
            .map_err(HubError::from)
    }

    pub async fn audit_filtered(
        &self,
        filter: crate::storage::AuditFilter,
    ) -> Result<Vec<crate::storage::AuditRecord>, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        storage
            .list_audit_filtered(filter)
            .await
            .map_err(HubError::from)
    }

    /// `GET /audit/summary` backing view: per-(action, outcome, failure_code)
    /// counts inside the window.
    pub async fn audit_summary(
        &self,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> Result<Vec<crate::storage::AuditSummaryRow>, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        storage
            .summarize_audit(from_ms, to_ms)
            .await
            .map_err(HubError::from)
    }

    pub async fn record_audit_event(
        &self,
        record: crate::storage::AuditRecord,
    ) -> Result<i64, HubError> {
        self.record_audit_event_for("other", record).await
    }

    /// Persist an audit event and account for any durable-store failure with a
    /// closed-label metric and structured warning log (never credentials).
    /// A volatile Hub (`storage == None`) returns `StorageUnavailable` without
    /// incrementing the failure counter.
    ///
    /// Consecutive same-(action, failure_code) FAILED writes are sampled into
    /// one aggregate row (see `polish-console-fixes`): the row's message gains
    /// a「同类 N 条」count annotation and its timestamp tracks the latest
    /// failure, so a persistently failing re-dispatch loop cannot flood the
    /// audit trail with identical rows. Any other outcome (or a different
    /// failure key) ends the consecutive run.
    pub(crate) async fn record_audit_event_for(
        &self,
        category: &str,
        record: crate::storage::AuditRecord,
    ) -> Result<i64, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        if record.outcome == "failed" {
            if let Some(failure_code) = record.failure_code.clone() {
                let key = (record.action.clone(), failure_code);
                let mut sample = self.audit_sampler.lock().await;
                if sample.key.as_ref() == Some(&key) {
                    sample.count += 1;
                    let (event_id, count) = (sample.event_id, sample.count);
                    let message = sampled_audit_message(record.message.clone(), count);
                    storage
                        .update_audit_sample(event_id, message, record.occurred_at_ms)
                        .await
                        .map_err(|error| self.audit_write_failure(category, &record, error))?;
                    return Ok(event_id);
                }
                let event_id = self.persist_audit(category, storage, &record).await?;
                *sample = AuditSampleState {
                    key: Some(key),
                    event_id,
                    count: 1,
                };
                return Ok(event_id);
            }
        }
        *self.audit_sampler.lock().await = AuditSampleState::default();
        self.persist_audit(category, storage, &record).await
    }

    async fn persist_audit(
        &self,
        category: &str,
        storage: &StorageActor,
        record: &crate::storage::AuditRecord,
    ) -> Result<i64, HubError> {
        storage
            .record_audit(record.clone())
            .await
            .map_err(|error| self.audit_write_failure(category, record, error))
    }

    fn audit_write_failure(
        &self,
        category: &str,
        record: &crate::storage::AuditRecord,
        error: StorageError,
    ) -> HubError {
        self.command_metrics.record_audit_write_failure(category);
        tracing::warn!(
            category,
            action = %record.action,
            resource_type = %record.resource_type,
            outcome = %record.outcome,
            %error,
            "control-plane audit write failed"
        );
        HubError::from(error)
    }

    /// Best-effort audit persistence for paths whose primary response must not
    /// be altered by audit-store outages (for example `401`/`403` denials or
    /// already-committed mutations). On a Hub with durable storage, failures
    /// are never silent: they increment `arkflow_audit_write_failures_total`
    /// and emit a warning log. Volatile Hubs without durable storage have no
    /// audit store by design and return quietly.
    pub(crate) async fn record_audit_best_effort(
        &self,
        category: &str,
        record: crate::storage::AuditRecord,
    ) {
        if self.storage.is_none() {
            return;
        }
        let _ = self.record_audit_event_for(category, record).await;
    }

    /// Audit action name for a dispatched operation: `job_start` becomes
    /// `job.start`, mirroring the dotted style of the existing audit
    /// vocabulary. Non-Job operations have no Job audit action.
    pub(crate) fn job_audit_action(operation: &str) -> Option<String> {
        operation
            .strip_prefix("job_")
            .map(|verb| format!("job.{verb}"))
    }

    /// Record the acceptance or rejection of a Job lifecycle operation.
    /// The message carries scalar operation metadata only — never the Job
    /// spec or configuration body (`control-plane-identity` MUST NOT).
    /// Best effort: audit failures never fail the mutation itself, but are
    /// counted and logged when durable storage is configured.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn record_job_operation_audit(
        &self,
        actor: &str,
        operation: &str,
        resource_id: &str,
        node_id: Option<&str>,
        correlation_id: Option<&str>,
        outcome: &str,
        failure_code: Option<&str>,
        message: String,
    ) {
        let Some(action) = Self::job_audit_action(operation) else {
            return;
        };
        let record = crate::storage::AuditRecord {
            event_id: 0,
            actor: Some(actor.to_owned()),
            action,
            resource_type: "job".into(),
            resource_id: Some(resource_id.to_owned()),
            node_id: node_id.map(str::to_owned),
            stream_id: None,
            correlation_id: correlation_id.map(str::to_owned),
            outcome: outcome.to_owned(),
            failure_code: failure_code.map(str::to_owned),
            sample_count: 1,
            message: Some(message),
            occurred_at_ms: now_ms(),
        };
        self.record_audit_best_effort("job", record).await;
    }

    pub async fn prune_events(&self, retain: usize) -> Result<usize, HubError> {
        let storage = self.storage.as_ref().ok_or(HubError::StorageUnavailable)?;
        storage.prune_events(retain).await.map_err(HubError::from)
    }

    pub async fn metrics(&self, node_id: Option<&str>) -> BTreeMap<String, f64> {
        let now = now_ms();
        let nodes = self.nodes.read().await;
        let mut aggregate = BTreeMap::new();
        for node in nodes.values().filter(|node| {
            node_id.is_none_or(|id| node.resource.id == id)
                // Expired-lease nodes keep their last counters; exporting
                // them as current is misleading.
                && node.resource.lease_expires_at_ms > now
        }) {
            for (key, value) in &node.metrics {
                // Agent-reported watermark lag, checkpoint duration and mean
                // latency are already node-local maxima; adding them across
                // nodes over-reports (two 1 s lags became 2 s). Counters
                // still sum.
                let is_max_gauge = matches!(
                    key.as_str(),
                    "watermark_lag_ms" | "checkpoint_duration_ms" | "mean_latency_us"
                );
                let entry = aggregate.entry(key.clone()).or_insert(0.0);
                if is_max_gauge {
                    *entry = f64::max(*entry, *value);
                } else {
                    *entry += value;
                }
            }
        }
        aggregate
    }

    /// Per-node, per-Job kernel metric snapshots for the data-plane Prometheus
    /// export. Only Agents with an unexpired lease are included, so an Agent
    /// that stops reporting (expired lease or deregistration) stops being
    /// exported.
    pub async fn job_metrics(
        &self,
    ) -> Vec<(
        String,
        BTreeMap<String, arkflow_core::executor::metrics::KernelMetricsSnapshot>,
    )> {
        let now = now_ms();
        self.nodes
            .read()
            .await
            .values()
            .filter(|node| node.resource.lease_expires_at_ms > now)
            .filter(|node| !node.jobs.is_empty())
            .map(|node| (node.resource.id.clone(), node.jobs.clone()))
            .collect()
    }

    pub async fn metrics_by_node(&self, node_id: Option<&str>) -> Vec<HubNodeMetrics> {
        let now = now_ms();
        self.nodes
            .read()
            .await
            .values()
            .filter(|node| {
                node_id.is_none_or(|id| node.resource.id == id)
                    && node.resource.lease_expires_at_ms > now
            })
            .map(|node| HubNodeMetrics {
                node_id: node.resource.id.clone(),
                metrics: node.metrics.clone(),
            })
            .collect()
    }

    /// Configuration version metadata last reported by a node (never content).
    pub async fn config_versions(
        &self,
        node_id: &str,
    ) -> Vec<arkflow_core::configuration::ConfigVersion> {
        self.nodes
            .read()
            .await
            .get(node_id)
            .map(|node| node.config_versions.clone())
            .unwrap_or_default()
    }

    /// Job-scoped diagnostics for the detail view: aggregates only the
    /// displayed Job's kernel snapshots across nodes with a live lease, and
    /// emits only gauges with a measurement source. Max-valued gauges stay
    /// maxima across nodes (a sum of maxima would over-report lag); failure
    /// counters sum.
    pub async fn job_detail_metrics(&self, job_id: &str) -> serde_json::Value {
        let now = now_ms();
        let mut watermark_lag_ms: u64 = 0;
        let mut checkpoint_duration_ms: u64 = 0;
        let mut checkpoint_failures: u64 = 0;
        let mut reported = false;
        for node in self
            .nodes
            .read()
            .await
            .values()
            .filter(|node| node.resource.lease_expires_at_ms > now)
        {
            let Some(snapshot) = node.jobs.get(job_id) else {
                continue;
            };
            reported = true;
            watermark_lag_ms = watermark_lag_ms.max(snapshot.watermark_lag_ms);
            checkpoint_duration_ms = checkpoint_duration_ms.max(snapshot.checkpoint_duration_ms);
            checkpoint_failures += snapshot.checkpoint_failures;
        }
        if !reported {
            return serde_json::json!({});
        }
        serde_json::json!({
            "watermark_lag_ms": watermark_lag_ms,
            "checkpoint_duration_ms": checkpoint_duration_ms,
            "checkpoint_failures": checkpoint_failures,
        })
    }

    /// Task ids any node currently reports executing for the Job, mapped to
    /// the executing node id. This is the observed runtime state the detail
    /// view merges over the desired placement.
    pub async fn observed_job_tasks(&self, job_id: &str) -> BTreeMap<String, Vec<String>> {
        let now = now_ms();
        let mut observed: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for node in self
            .nodes
            .read()
            .await
            .values()
            .filter(|node| node.resource.lease_expires_at_ms > now)
        {
            for task_id in node
                .job_tasks
                .get(job_id)
                .map(Vec::as_slice)
                .unwrap_or_default()
            {
                // Keep every reporting node: during a placement switch the
                // same task can briefly be reported by both, and last-writer
                // would hide one executor.
                let nodes = observed.entry(task_id.clone()).or_default();
                if !nodes.contains(&node.resource.id) {
                    nodes.push(node.resource.id.clone());
                }
            }
        }
        observed
    }
}
