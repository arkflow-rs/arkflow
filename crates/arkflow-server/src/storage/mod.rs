//! Hub control-plane storage: records, the FIFO storage actor, and the
//! backend contract dispatching between SQLite (default) and PostgreSQL.
pub mod migrate_tool;
pub mod postgres;
pub mod sqlite;
pub mod table_copier;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};

pub use sqlite::SqliteBackend;

/// These aliases are internal SQL identifiers, never request data. Match
/// the compact JSON written by the Hub without a backend-specific migration
/// or requiring JSON functions on existing SQLite installs.
fn current_job_generation_sql(alias: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM cp_jobs AS current_job WHERE current_job.job_id = {alias}.resource_id AND {alias}.operation_json LIKE ('%\"generation\":' || CAST(current_job.generation AS TEXT) || ',%'))"
    )
}

fn current_split_cohort_sql(alias: &str) -> String {
    format!(
        "{alias}.operation = 'job_start' AND {alias}.operation_json LIKE '%\"job_start_cohort\":[%' AND {}",
        current_job_generation_sql(alias),
    )
}

fn current_job_recovery_failure_sql(alias: &str) -> String {
    format!(
        "{alias}.operation = 'job_start' AND {alias}.operation_json LIKE '%\"failure_class\":\"recovery_required\"%' AND {}",
        current_job_generation_sql(alias),
    )
}

// Move only the pin after a complete periodic dispatch. A concurrent
// pause/stop/replacement or failed observation must win this race.
const PIN_PERIODIC_CHECKPOINT: &str = "
UPDATE cp_jobs SET checkpoint_id=?3, updated_at_ms=?4
WHERE job_id=?1 AND generation=?2 AND desired_state='running'
  AND observed_state='running' AND convergence='converged' AND pause_phase IS NULL";

pub(crate) const JOB_OVERVIEW_LIMIT: usize = 40;

// A manual-savepoint history has no retention ceiling. Read at most one
// response window + 1 per kind, plus the pin, actual restore cut and one eligible
// recovery record (older formats/versions must not shadow either). Select
// metadata only: the console query never reads manifest URIs or blobs.
// The per-kind index also supports the final compatible-version lookup.
const JOB_OVERVIEW_CUTS_SQL: &str = "
SELECT * FROM (
    SELECT job_version, checkpoint_id, kind, status, format_version, created_at_ms, updated_at_ms
    FROM cp_job_checkpoints
    WHERE job_id = ?1 AND job_version = ?2 AND format_version = ?3
      AND status = 'completed' AND kind = 'checkpoint'
    ORDER BY updated_at_ms DESC, created_at_ms DESC, checkpoint_id DESC LIMIT ?4
) AS recent_checkpoints
UNION
SELECT * FROM (
    SELECT job_version, checkpoint_id, kind, status, format_version, created_at_ms, updated_at_ms
    FROM cp_job_checkpoints
    WHERE job_id = ?1 AND job_version = ?2 AND format_version = ?3
      AND status = 'completed' AND kind = 'savepoint'
    ORDER BY updated_at_ms DESC, created_at_ms DESC, checkpoint_id DESC LIMIT ?4
) AS recent_savepoints
UNION
SELECT job_version, checkpoint_id, kind, status, format_version, created_at_ms, updated_at_ms
FROM cp_job_checkpoints WHERE job_id = ?1 AND checkpoint_id IN (?5, ?7)
UNION
SELECT * FROM (
    SELECT job_version, checkpoint_id, kind, status, format_version, created_at_ms, updated_at_ms
    FROM cp_job_checkpoints
    WHERE job_id = ?1 AND job_version <= ?2 AND format_version = ?3
      AND status = 'completed' AND kind = ?6
    ORDER BY job_version DESC, updated_at_ms DESC, created_at_ms DESC, checkpoint_id DESC LIMIT 1
) AS compatible";

// The display window must not replace or narrow the separate recovery
// evidence query: a busy Job may have many recent terminal commands.
// Break millisecond ties by the width of a generated decimal Hub counter
// before its text: otherwise LIMIT drops hop-100 in favour of hop-9
// before the timeline can sort them. Other IDs retain their text ordering.
const JOB_OVERVIEW_COMMANDS_SQL: &str = "
SELECT operation_id, operation_json FROM cp_operations
WHERE resource_id = ?1 AND operation IN ('job_start','job_stop','job_restart')
ORDER BY updated_at_ms DESC,
    CASE WHEN substr(operation_id, 1, 4) = 'hop-'
              AND substr(operation_id, 5, 1) BETWEEN '1' AND '9'
              AND ltrim(substr(operation_id, 5), '0123456789') = ''
              AND (length(operation_id) < 24 OR (length(operation_id) = 24
                   AND operation_id <= 'hop-18446744073709551615'))
         THEN length(operation_id) ELSE 0 END DESC,
    operation_id DESC LIMIT ?2";

/// Prefer the unresolved current execution's failure evidence, then its
/// placement roster, before the bounded scan of historical starts.
fn job_start_history_sql() -> String {
    let failed = current_job_recovery_failure_sql("cp_operations");
    let cohort = current_split_cohort_sql("cp_operations");
    format!(
        "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE resource_id = ?1 AND operation = 'job_start' AND (state = 'succeeded' OR operation_json LIKE '%\"failure_class\":\"recovery_required\"%' OR operation_json LIKE '%\"job_start_cohort\":[%') ORDER BY CASE WHEN ({failed}) THEN 0 WHEN ({cohort}) THEN 1 ELSE 2 END, updated_at_ms DESC, operation_id DESC LIMIT 4096"
    )
}

/// Select each independent preservation winner once per delete statement,
/// rather than running a correlated anti-join for every terminal row.
/// Both the predicate and timestamp column are internal SQL fragments.
fn latest_job_starts_sql(predicate: &str, timestamp_column: &str) -> String {
    format!(
        "cp_operations.operation_id IN (
            SELECT operation_id
            FROM (
                SELECT candidate.operation_id, ROW_NUMBER() OVER (
                    PARTITION BY candidate.resource_id
                    ORDER BY candidate.{timestamp_column} DESC, candidate.operation_id DESC
                ) AS preservation_rank
                FROM cp_operations AS candidate
                WHERE candidate.operation = 'job_start' AND ({predicate})
            ) AS ranked_starts
            WHERE preservation_rank = 1
        )"
    )
}

/// Preserve the most recently updated durable start fact, even if a
/// reboot rewrote it as recovery_required. Independently preserve the
/// current generation's failure fence and its newest created roster.
fn protected_job_starts_sql() -> String {
    let durable = latest_job_starts_sql(
        "candidate.state = 'succeeded' OR candidate.operation_json LIKE '%\"failure_class\":\"recovery_required\"%'",
        "updated_at_ms",
    );
    let cohort = latest_job_starts_sql(&current_split_cohort_sql("candidate"), "created_at_ms");
    let failure = latest_job_starts_sql(
        &current_job_recovery_failure_sql("candidate"),
        "updated_at_ms",
    );
    format!("({durable}) OR ({cohort}) OR ({failure})")
}

#[derive(Debug, Clone, Default)]
pub struct DesiredMutation {
    pub node_id: String,
    pub stream_id: String,
    pub desired_state: String,
    pub config_version_id: Option<String>,
    pub action_id: Option<String>,
    pub expected_generation: Option<u64>,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub intent_type: Option<String>,
    pub payload_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NodeMutation {
    pub node_id: String,
    pub version: String,
    pub state: String,
    pub capabilities_json: String,
    pub boot_id: Option<String>,
    pub report_seq: Option<u64>,
    pub last_seen_at_ms: u64,
    pub lease_expires_at_ms: u64,
    pub maintenance_state: Option<String>,
    pub maintenance_updated_at_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct NodeMaintenanceMutation {
    pub node_id: String,
    pub state: String,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
}

/// Node id with its full label map (durable fleet state for selectors).
pub type NodeLabels = (String, BTreeMap<String, String>);

/// Full replacement of a node's label map. Labels are operator-managed fleet
/// state: nothing in the Agent registration path may construct this mutation.
#[derive(Debug, Clone)]
pub struct NodeLabelsMutation {
    pub node_id: String,
    pub labels: BTreeMap<String, String>,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
}

/// Decode a stored `labels_json` column. Corrupt JSON fails loudly rather
/// than silently dropping operator-set labels.
pub(crate) fn decode_node_labels(json: &str) -> Result<BTreeMap<String, String>, StorageError> {
    serde_json::from_str(json)
        .map_err(|error| StorageError::Encoding(format!("decode node labels: {error}")))
}

/// A webhook alerting subscription (see the `webhook-alerting` capability).
/// The signing secret is stored for delivery-time HMAC computation and is
/// never part of any API response representation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WebhookSubscription {
    pub id: String,
    pub url: String,
    /// Event-type prefix filters; an event forwards when its `event_type`
    /// starts with at least one entry.
    pub event_types: Vec<String>,
    pub enabled: bool,
    pub secret: Option<String>,
    pub created_by: Option<String>,
    pub created_at_ms: u64,
}

/// Full replacement of the webhook subscription set. The submitted list
/// becomes the complete set; delivery workers observe the new set on their
/// next refresh tick.
#[derive(Debug, Clone)]
pub struct WebhookSetMutation {
    pub subscriptions: Vec<WebhookSubscription>,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
}

/// Decode a stored `event_types_json` column. Corrupt JSON fails loudly
/// rather than silently disabling a subscription's filters.
pub(crate) fn decode_webhook_event_types(json: &str) -> Result<Vec<String>, StorageError> {
    serde_json::from_str(json)
        .map_err(|error| StorageError::Encoding(format!("decode webhook event types: {error}")))
}

#[derive(Debug, Clone, Default)]
pub struct OperationalAggregates {
    pub node_states: Vec<(String, u64)>,
    pub maintenance_states: Vec<(String, u64)>,
    pub intent_states: Vec<(String, u64)>,
    pub convergence_states: Vec<(String, u64)>,
    pub attempt_states: Vec<(String, u64)>,
    pub failure_classes: Vec<(String, u64)>,
    pub outbox_pending: u64,
    pub outbox_claimed: u64,
    pub stale_nodes: u64,
    pub active_attempts: u64,
    pub non_terminal_intents: u64,
    pub oldest_pending_age_seconds: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct IntentRecord {
    pub intent_id: String,
    pub node_id: String,
    pub stream_id: String,
    pub generation: u64,
    pub state: String,
    pub desired_state: String,
    pub config_version_id: Option<String>,
    pub action_id: Option<String>,
    pub convergence_state: String,
    pub retry_count: u32,
    pub next_retry_at_ms: Option<u64>,
    pub failure_class: Option<String>,
    pub superseded_by_intent_id: Option<String>,
    pub superseded_generation: Option<u64>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub observed_generation: Option<u64>,
    pub observed_state: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DesiredRecord {
    pub node_id: String,
    pub stream_id: String,
    pub generation: u64,
    pub desired_state: String,
    pub config_version_id: Option<String>,
    pub action_id: Option<String>,
    pub correlation_id: Option<String>,
}

/// A consistent read of current lifecycle targets and the last configuration
/// proven applied. Queued/cancelled configurations must not be applied as a
/// side-effect of Agent bootstrap.
pub const MAX_STREAM_STARTUP_ROWS: usize = 4096;
const STREAM_STARTUP_ROWS_SQL: &str = "SELECT stream_id, generation, desired_state, config_version_id, NULL AS content FROM cp_stream_desired WHERE node_id = ?1 AND stream_id <> '__configuration__' UNION ALL SELECT i.stream_id, i.generation, i.desired_state, i.config_version_id, v.content_ref FROM (SELECT stream_id, generation, desired_state, config_version_id FROM cp_intents WHERE node_id = ?1 AND stream_id = '__configuration__' AND intent_type = 'apply_configuration' AND state = 'converged' ORDER BY generation DESC LIMIT 1) i LEFT JOIN cp_config_versions v ON v.config_version_id = i.config_version_id ORDER BY stream_id LIMIT ?2";

// A node report writes its individual Streams before __configuration__.
// Require positive evidence from this very report; a missing generation
// (SQL NULL), a previous boot or an omitted Stream must not count as a match.
const CONFIGURATION_BLOCKERS_SQL: &str = "
    SELECT COUNT(*) FROM cp_stream_desired d
    WHERE d.node_id = ?1 AND d.stream_id <> '__configuration__' AND NOT EXISTS (
        SELECT 1 FROM cp_stream_observed o
        WHERE o.node_id = d.node_id AND o.stream_id = d.stream_id
          AND o.observed_generation = d.generation AND o.observed_state = d.desired_state
          AND o.applied_config_version = ?2 AND o.boot_id = ?3 AND o.report_seq = ?4
          AND o.boot_id <> '' AND o.report_seq > 0
    )";

pub struct StreamStartupRow {
    pub stream_id: String,
    pub generation: u64,
    pub state: String,
    pub config_version: Option<String>,
    pub content: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ObservedMutation {
    pub node_id: String,
    pub stream_id: String,
    pub boot_id: Option<String>,
    pub report_seq: u64,
    pub observed_generation: Option<u64>,
    pub observed_state: String,
    pub config_version_id: Option<String>,
    pub action_id: Option<String>,
    pub snapshot_json: String,
    pub last_error_code: Option<String>,
    pub last_error_message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct AttemptRecord {
    pub attempt_id: String,
    pub intent_id: String,
    pub command_id: String,
    pub state: String,
    pub failure_class: Option<String>,
    pub node_id: String,
    pub stream_id: String,
    pub generation: u64,
    pub operation: String,
    pub action_id: Option<String>,
    pub config_version_id: Option<String>,
    pub payload_json: Option<String>,
}

#[derive(Debug, Clone)]
pub struct OutboxRecord {
    pub outbox_id: i64,
    pub event_key: String,
    pub event_type: String,
    pub node_id: String,
    pub stream_id: Option<String>,
    pub intent_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct StoredEvent {
    pub event_id: i64,
    pub node_id: Option<String>,
    pub stream_id: Option<String>,
    pub intent_id: Option<String>,
    pub attempt_id: Option<String>,
    pub event_type: String,
    pub outcome: String,
    pub failure_class: Option<String>,
    pub message: Option<String>,
    pub generation: Option<u64>,
    pub correlation_id: Option<String>,
    pub occurred_at_ms: u64,
    pub actor: Option<String>,
}

/// Query predicates applied before the bounded audit-history result window.
#[derive(Debug, Clone, Default)]
pub struct AuditFilter {
    pub resource_id: Option<String>,
    pub actor: Option<String>,
    pub action: Option<String>,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuditRecord {
    pub event_id: i64,
    pub actor: Option<String>,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub node_id: Option<String>,
    pub stream_id: Option<String>,
    pub correlation_id: Option<String>,
    pub outcome: String,
    pub failure_code: Option<String>,
    pub message: Option<String>,
    pub occurred_at_ms: u64,
}

/// A version the Hub confirmed on one node. Only metadata is read; this
/// query must never expose stored configuration content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AppliedConfigPublication {
    pub id: String,
    pub applied_at_ms: u64,
}

// History and rollback eligibility must use the same proof. A target can drift
// from succeeded to failed and resume with a different attempt. Walk only its
// linked apply intents, following the retry keys written by reconcile_rollouts.
// Decreasing generations bound the walk even for an inconsistent retry chain.
// A dispatch can converge before its target pointer is persisted. Also check
// the exact key reconcile_rollouts would recover, never a prefix match. For
// retries the pointer must anchor a complete chain back to the original key.
// Older confirmed targets without an intent timestamp retain their own proof.
// Filter the requested version *before* the UI history limit.
const APPLIED_CONFIG_PUBLICATIONS: &str = "
    WITH RECURSIVE targets AS (
        SELECT r.config_version_id, t.state AS target_state, t.attempt_id,
               r.rollout_id || ':' || t.node_id AS apply_key,
               CASE WHEN t.state IN ('succeeded', 'applied', 'converged')
                      AND t.observed_config_version = r.config_version_id
                    THEN t.updated_at_ms END AS confirmed_at_ms
        FROM cp_rollout_targets t
        JOIN cp_rollouts r ON r.rollout_id = t.rollout_id
        JOIN cp_config_versions v ON v.config_version_id = r.config_version_id
        WHERE t.node_id = ?1 AND (?2 IS NULL OR r.config_version_id = ?2)
    ), attempts AS (
        SELECT t.config_version_id, t.apply_key, i.idempotency_key, i.generation,
               i.state, i.converged_at_ms
        FROM targets t JOIN cp_intents i ON i.intent_id = t.attempt_id
        WHERE i.node_id = ?1 AND i.config_version_id = t.config_version_id
          AND i.stream_id = '__configuration__' AND i.intent_type = 'apply_configuration'
          AND i.desired_state = 'configured'
        UNION ALL
        SELECT a.config_version_id, a.apply_key, p.idempotency_key, p.generation,
               p.state, p.converged_at_ms
        FROM attempts a JOIN cp_intents p
          ON p.intent_id = substr(a.idempotency_key, length(a.apply_key || ':retry:') + 1)
         AND a.idempotency_key = a.apply_key || ':retry:' || p.intent_id
         AND p.generation < a.generation
        WHERE p.node_id = ?1 AND p.config_version_id = a.config_version_id
          AND p.stream_id = '__configuration__' AND p.intent_type = 'apply_configuration'
          AND p.desired_state = 'configured'
    ), confirmed AS (
        SELECT apply_key, MAX(converged_at_ms) AS applied_at_ms
        FROM attempts
        WHERE state = 'converged' AND converged_at_ms IS NOT NULL
          AND (idempotency_key = apply_key OR
               substr(idempotency_key, 1, length(apply_key || ':retry:')) = apply_key || ':retry:')
        GROUP BY apply_key
        UNION ALL
        SELECT t.apply_key, i.converged_at_ms
        FROM targets t JOIN cp_intents i
          ON i.idempotency_key = CASE WHEN t.attempt_id IS NULL THEN t.apply_key
                                      ELSE t.apply_key || ':retry:' || t.attempt_id END
        WHERE t.target_state IN ('pending', 'paused', 'cancelled')
          AND i.node_id = ?1 AND i.config_version_id = t.config_version_id
          AND i.stream_id = '__configuration__' AND i.intent_type = 'apply_configuration'
          AND i.desired_state = 'configured' AND i.state = 'converged'
          AND i.convergence_state = 'in_sync' AND i.converged_at_ms IS NOT NULL
          AND (t.attempt_id IS NULL OR EXISTS (
              SELECT 1 FROM attempts a WHERE a.apply_key = t.apply_key
              GROUP BY a.apply_key
              HAVING MAX(a.generation) < i.generation
                 AND COUNT(CASE WHEN a.idempotency_key = a.apply_key THEN 1 END) = 1
          ))
    )
    SELECT t.config_version_id, MAX(COALESCE(c.applied_at_ms, t.confirmed_at_ms)) AS applied_at_ms
    FROM targets t LEFT JOIN confirmed c ON c.apply_key = t.apply_key
    WHERE c.applied_at_ms IS NOT NULL OR t.confirmed_at_ms IS NOT NULL
    GROUP BY t.config_version_id
    ORDER BY applied_at_ms DESC, t.config_version_id DESC
    LIMIT 128";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RolloutRecord {
    pub rollout_id: String,
    pub config_version_id: String,
    pub state: String,
    pub batch_size: u32,
    pub current_batch: u32,
    pub total_targets: u32,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    /// The persisted revision, encoded as decimal to retain precision in JSON.
    /// Only persisted reads populate it; action responses are acknowledgements.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RolloutTargetRecord {
    pub rollout_id: String,
    pub node_id: String,
    pub ordinal: u32,
    pub state: String,
    pub attempt_id: Option<String>,
    pub error: Option<String>,
    pub observed_config_version: Option<String>,
    pub updated_at_ms: u64,
}

/// A sweep never resets an `approving` request that changed within this
/// window: the approval may still be creating its rollout.
pub(crate) const APPROVING_STALL_MS: u64 = 60_000;

/// Lifecycle of one configuration approval request. `Approving` is the
/// crash-safe intermediate state between a decision to approve and the
/// rollout it creates: a request in that state either adopts the rollout its
/// correlation id already produced or returns to `Pending`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigApprovalStatus {
    Pending,
    Approving,
    Approved,
    Rejected,
    Expired,
}

impl ConfigApprovalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approving => "approving",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "approving" => Some(Self::Approving),
            "approved" => Some(Self::Approved),
            "rejected" => Some(Self::Rejected),
            "expired" => Some(Self::Expired),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Approved | Self::Rejected | Self::Expired)
    }
}

/// An immutable publish snapshot awaiting a second principal's decision:
/// `(config_version_id, targets, batch_size)` is fixed at submission; only
/// the decision metadata changes afterwards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigApprovalRequest {
    pub request_id: String,
    pub config_version_id: String,
    pub targets: Vec<String>,
    pub batch_size: u32,
    pub requester_id: String,
    pub status: ConfigApprovalStatus,
    pub approver_id: Option<String>,
    pub decided_at_ms: Option<u64>,
    pub rollout_id: Option<String>,
    /// Links the request to the rollout it creates, so a crash between
    /// rollout creation and approval marking adopts that rollout instead of
    /// creating a second one.
    pub correlation_id: String,
    pub expires_at_ms: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub failure_note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedOperation {
    pub operation_id: String,
    pub node_id: String,
    pub resource_id: String,
    pub operation: String,
    pub state: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub operation_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: String,
    pub version: u64,
    pub spec_json: String,
    pub desired_state: String,
    pub observed_state: String,
    pub convergence: String,
    pub generation: u64,
    pub node_ids: Vec<String>,
    pub checkpoint_id: Option<String>,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
    /// Durable pause state machine phase (`capturing`/`stopping`/`paused`/
    /// `resuming`); `None` for Jobs that were never paused. See the
    /// `job-pause-resume` capability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_phase: Option<String>,
    /// Artifact captured at the pause generation, when one was produced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_artifact_id: Option<String>,
    /// Recovery pointer before the pause captured its artifact; aborting a
    /// pause restores it so a failed capture cannot pin recovery to a
    /// failed artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_prev_checkpoint_id: Option<String>,
    /// Bounded re-dispatch counter for the capture phase.
    #[serde(default)]
    pub pause_retry_count: u32,
    /// When the pause was requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_at_ms: Option<u64>,
    /// Principal id that requested the pause.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_by: Option<String>,
}

impl JobRecord {
    /// A newly validated stopped declaration (generation 1) has not run and
    /// can start immediately. A version staged for recovery also retains its
    /// existing Start contract. A real Stop intent stays fenced until its
    /// terminal convergence; an absent node or failed stop is not evidence.
    pub(crate) fn stop_requires_confirmation(&self) -> bool {
        let settled_or_staged = self.observed_state == "stopped"
            && matches!(self.convergence.as_str(), "converged" | "pending_recovery");
        let not_yet_started = self.generation == 1
            && self.observed_state == "validated"
            && self.convergence == "pending";
        self.desired_state == "stopped" && !settled_or_staged && !not_yet_started
    }
}

// Same fence as JobRecord::stop_requires_confirmation in the CAS itself:
// a competing writer must not start the Job on the older observation, nor
// replace a pending Stop generation (including its receipts) with a retry.
// An in-progress Stop's generation and per-owner receipts are a unit.
// Check the row being modified, not a pre-read from the incoming request.
macro_rules! job_record_can_replace {
    () => {
        "(cp_jobs.desired_state<>'stopped' OR (cp_jobs.observed_state='stopped' AND cp_jobs.convergence IN ('converged','pending_recovery')) OR (cp_jobs.generation=1 AND cp_jobs.observed_state='validated' AND cp_jobs.convergence='pending'))"
    };
}

// A pause phase can advance without changing generation. A stopped report
// may have computed convergence before the stop completed; use the phase
// of the row being written instead of restoring that stale classification.
const UPDATE_JOB_OBSERVATION: &str = "UPDATE cp_jobs SET observed_state=?2, \
    convergence=CASE WHEN desired_state='paused' AND ?2='stopped' THEN \
        CASE WHEN pause_phase='paused' THEN 'converged' ELSE 'reconciling' END \
        ELSE ?3 END, \
    generation=?4, checkpoint_id=COALESCE(?5, checkpoint_id), last_error=?6, \
    updated_at_ms=?7 WHERE job_id=?1 AND generation=?8";

const UPDATE_JOB_DESIRED_STATE: &str = concat!(
    "UPDATE cp_jobs SET desired_state=?2, requested_by=COALESCE(?6, requested_by), convergence='reconciling', generation=?3, updated_at_ms=?4 WHERE job_id=?1 AND generation=?5 AND pause_phase IS NULL AND (?2 NOT IN ('running','stopped') OR ",
    job_record_can_replace!(),
    ")"
);

const UPSERT_JOB_WITH_STOP_FENCE: &str = concat!(
    "INSERT INTO cp_jobs (job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by, requested_by) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18) ON CONFLICT(job_id) DO UPDATE SET version=excluded.version, spec_json=excluded.spec_json, desired_state=excluded.desired_state, observed_state=excluded.observed_state, convergence=excluded.convergence, generation=excluded.generation, node_ids_json=excluded.node_ids_json, checkpoint_id=excluded.checkpoint_id, last_error=excluded.last_error, updated_at_ms=excluded.updated_at_ms, pause_phase=excluded.pause_phase, pause_artifact_id=excluded.pause_artifact_id, pause_prev_checkpoint_id=excluded.pause_prev_checkpoint_id, pause_retry_count=excluded.pause_retry_count, paused_at_ms=excluded.paused_at_ms, paused_by=excluded.paused_by, requested_by=excluded.requested_by WHERE ",
    job_record_can_replace!()
);

const UPDATE_JOB_VERSION_WITH_STOP_FENCE: &str = concat!(
    "UPDATE cp_jobs SET version=?1, spec_json=?2, desired_state=?3, observed_state=?4, convergence=?5, generation=?6, node_ids_json=?7, last_error=?8, updated_at_ms=?9, requested_by=COALESCE(?12, requested_by) WHERE job_id=?10 AND generation=?11 AND ",
    job_record_can_replace!()
);

const SELECT_JOB_FOR_DESIRED_STATE: &str = "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1";

fn resolve_unchanged_job_desired_state(
    current: Option<JobRecord>,
    desired_state: &str,
    expected_generation: u64,
) -> Result<Option<JobRecord>, StorageError> {
    let Some(current) = current else {
        return Ok(None);
    };
    if current.pause_phase.is_some() {
        return Err(StorageError::JobPauseConflict {
            job_id: current.job_id,
            expected: None,
            current: current.pause_phase,
        });
    }
    if current.generation == expected_generation && current.desired_state == "stopped" {
        if desired_state == "stopped" {
            // Repeated Stop (including a confirmation that arrived just
            // after the rejected CAS) reuses the existing generation.
            return Ok(Some(current));
        }
        if desired_state == "running" {
            return Err(StorageError::JobStopUnconfirmed);
        }
    }
    Err(StorageError::GenerationConflict {
        expected: expected_generation,
        current: current.generation,
    })
}

/// Conditional update of a Job's durable pause state machine. The write is a
/// CAS on `(job_id, expected_generation, expected_phase)`; `clear_pause`
/// clears every pause column, and `restore_pointer` replaces the recovery
/// pointer with `restore_checkpoint_id` (which may be `None` to restore "no
/// pointer"). A pause begin deliberately does not bump the generation: the
/// running kernel keeps its generation, so aborting the pause leaves the Job
/// byte-identically running.
#[derive(Debug, Clone, Default)]
pub struct JobPauseUpdate {
    pub expected_generation: u64,
    pub expected_phase: Option<String>,
    /// Optional CAS on the capture retry counter: two callers holding the
    /// same snapshot must not each dispatch a capture round.
    pub expected_retry_count: Option<u32>,
    pub desired_state: Option<String>,
    pub phase: Option<String>,
    pub artifact_id: Option<String>,
    pub prev_checkpoint_id: Option<String>,
    pub retry_count: Option<u32>,
    pub paused_at_ms: Option<u64>,
    pub paused_by: Option<String>,
    /// Principal of the latest accepted desired-state mutation. Survives
    /// pause-phase writes so a dispatch deferred to reconciliation is still
    /// attributed to its requester; `None` falls back to `system`.
    pub requested_by: Option<String>,
    pub clear_pause: bool,
    pub restore_pointer: bool,
    pub restore_checkpoint_id: Option<String>,
    pub bump_generation: bool,
    pub last_error: Option<String>,
}

impl JobPauseUpdate {
    /// Begin a pause at `generation`: desired state becomes `paused`, the
    /// phase is `capturing` (or `stopping` when no artifact is producible),
    /// and the pre-pause recovery pointer is remembered.
    pub fn begin(
        generation: u64,
        phase: &str,
        artifact_id: Option<String>,
        prev_checkpoint_id: Option<String>,
        paused_at_ms: u64,
        paused_by: &str,
    ) -> Self {
        Self {
            expected_generation: generation,
            expected_phase: None,
            desired_state: Some("paused".into()),
            phase: Some(phase.into()),
            artifact_id,
            prev_checkpoint_id,
            retry_count: Some(0),
            paused_at_ms: Some(paused_at_ms),
            paused_by: Some(paused_by.to_owned()),
            requested_by: Some(paused_by.to_owned()),
            ..Default::default()
        }
    }

    /// Advance the phase without touching desired state or generation.
    pub fn advance(generation: u64, from_phase: &str, to_phase: &str) -> Self {
        Self {
            expected_generation: generation,
            expected_phase: Some(from_phase.into()),
            phase: Some(to_phase.into()),
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobVersionRecord {
    pub job_id: String,
    pub version: u64,
    pub spec_json: String,
    pub plan_json: String,
    pub created_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskAssignmentRecord {
    pub job_id: String,
    pub generation: u64,
    pub task_id: String,
    pub node_id: String,
    pub attempt_id: String,
    pub state: String,
    pub updated_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobCheckpointRecord {
    pub job_id: String,
    /// Job version that produced this artifact. Recovery must never reuse a
    /// checkpoint from a prior deployment of the same logical Job id.
    pub job_version: u64,
    pub checkpoint_id: String,
    pub kind: String,
    pub status: String,
    pub manifest_uri: Option<String>,
    pub format_version: u32,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobObservationRecord {
    pub job_id: String,
    pub node_id: String,
    pub boot_id: Option<String>,
    pub report_seq: u64,
    pub generation: u64,
    pub state: String,
    pub convergence: String,
    pub checkpoint_id: Option<String>,
    pub snapshot_json: String,
    pub observed_at_ms: u64,
}

/// A control-plane operator directory entry (`cp_users`). Managed identities
/// replace the single static credential with per-user credentials and a
/// per-user token invalidation threshold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserRecord {
    pub user_id: String,
    pub display_name: String,
    /// `admin` | `operator` | `viewer` (one role per user, matching the
    /// principal model).
    pub role: String,
    /// JSON array of `{resource_type, resource_id}` scopes.
    pub scopes_json: String,
    pub disabled: bool,
    /// Bound OIDC subject (unique when present).
    pub oidc_subject: Option<String>,
    /// Federated tokens with an `iat` older than this are rejected.
    pub tokens_valid_after_ms: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// A managed operator credential (`cp_credentials`). Only the hash is stored;
/// the plaintext token is returned once at creation/rotation time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRecord {
    pub credential_id: String,
    pub user_id: String,
    pub secret_hash: String,
    pub label: String,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub last_used_at_ms: Option<u64>,
    pub revoked_at_ms: Option<u64>,
}

/// A durable per-node credential (`cp_node_credentials`). Only the hash is
/// stored; the plaintext token (`arkn_<credential_id>_<secret>`) is returned
/// once at issuance, rotation, or initial bootstrap enrollment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCredentialRecord {
    pub credential_id: String,
    pub node_id: String,
    pub secret_hash: String,
    pub label: String,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub last_used_at_ms: Option<u64>,
    pub revoked_at_ms: Option<u64>,
}

/// Durable per-(job, generation, src_node, dst_node) data-plane shuffle secret
/// (`cp_job_edge_secrets`) so Hub restarts preserve active edge keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobEdgeSecretRecord {
    pub job_id: String,
    pub generation: u64,
    pub src_node: String,
    pub dst_node: String,
    pub secret_hex: String,
}

/// A persisted browser session (`cp_sessions`): the cookie carries the random
/// session id, the row carries its hash plus the principal snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    pub session_hash: String,
    pub user_id: Option<String>,
    /// Serialized `OperatorPrincipal` snapshot at login time.
    pub principal_json: String,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub revoked_at_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct RolloutTargetUpdate {
    pub rollout_id: String,
    pub node_id: String,
    pub state: String,
    pub attempt_id: Option<String>,
    pub error: Option<String>,
    pub observed_config_version: Option<String>,
    pub updated_at_ms: u64,
}

/// Durable record of one atomic job-upgrade orchestration (see
/// `hub/job_orchestration.rs`). `phase` is a plain string validated at use
/// sites, matching the rollout state convention. `target_spec_json` is the
/// persisted new spec (with `recovery = LatestSavepoint` forced) so a Hub
/// restart can resume the commit without re-deriving it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobUpgradeRecord {
    pub upgrade_id: String,
    pub job_id: String,
    pub from_version: u64,
    pub to_version: u64,
    pub phase: String,
    /// The savepoint this orchestration dispatched; `None` while the next
    /// round has not been dispatched yet (retry or fresh start).
    pub savepoint_id: Option<String>,
    pub target_spec_json: String,
    /// Wall-clock deadline of the current phase; re-armed on transitions.
    pub phase_deadline_at_ms: u64,
    pub savepoint_retries: u32,
    /// Request-supplied verification timeout override (0 = default).
    pub verify_timeout_ms: u64,
    pub actor: Option<String>,
    pub correlation_id: Option<String>,
    pub last_error: Option<String>,
    /// The phase an operator pause interrupted; resume re-enters it.
    pub paused_from: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

impl JobUpgradeRecord {
    /// Terminal phases release the reconciler fence and the retention pin.
    pub fn phase_is_terminal(&self) -> bool {
        matches!(
            self.phase.as_str(),
            "succeeded" | "aborted" | "failed" | "rolled_back" | "cancelled"
        )
    }
}

/// The same terminal-phase set as [`JobUpgradeRecord::phase_is_terminal`], in
/// SQL list form. The recovery/prune queries in both backends interpolate
/// this constant so the set exists in exactly one place per language.
pub(crate) const TERMINAL_JOB_UPGRADE_PHASES_SQL: &str =
    "('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')";

/// Storage-neutral contract used by Hub/Reconciler code.
///
/// Implementations must keep each method's state transition atomic. Network
/// dispatch is intentionally absent; callers claim an Attempt, commit, then
/// talk to the Agent outside the storage transaction.
pub trait ControlPlaneRepository: Send + Sync {
    fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError>;
    fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError>;
    fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError>;
    fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError>;
    fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError>;
    fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError>;
    fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError>;
    fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError>;
    fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError>;
    fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError>;
    fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError>;
    fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError>;
    fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError>;
    fn operational_aggregates(&self, now_ms: u64) -> Result<OperationalAggregates, StorageError>;
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("storage mutex poisoned")]
    Poisoned,
    #[error("operation id {0} already belongs to a different operation")]
    OperationIdCollision(String),
    #[error("storage actor is closed")]
    ActorClosed,
    #[error("desired state generation conflict: expected {expected}, current {current}")]
    GenerationConflict { expected: u64, current: u64 },
    #[error("job {job_id} pause phase conflict: expected {expected:?}, current {current:?}")]
    JobPauseConflict {
        job_id: String,
        expected: Option<String>,
        current: Option<String>,
    },
    #[error("job {job_id} already has a non-terminal upgrade orchestration")]
    JobUpgradeActiveConflict { job_id: String },
    #[error("previous Job stop is still awaiting execution-node confirmation")]
    JobStopUnconfirmed,
    #[error("idempotency key was already used for a different mutation")]
    IdempotencyKeyReused,
    #[error("unsupported backend operation: {0}")]
    Unsupported(&'static str),
    #[error("storage encoding error: {0}")]
    Encoding(String),
    #[error("stale leader: claimed epoch {claimed_epoch}, current lease epoch {current_epoch}")]
    StaleLeader {
        claimed_epoch: u64,
        current_epoch: u64,
    },
    #[error("postgres pool error: {0}")]
    Pool(#[from] sqlx::Error),
    #[error(
        "database schema version {database} is newer than this binary supports ({binary}); \
         upgrade arkflow-server before pointing it at this database"
    )]
    SchemaTooNew { database: u32, binary: u32 },
    #[error(
        "restore target is not empty: tables {tables:?} already contain rows; \
         restore requires an empty control-plane database"
    )]
    NonEmptyTarget { tables: Vec<String> },
    #[error("row count mismatch for {table} after copy: expected {expected}, got {actual}")]
    RowCountMismatch {
        table: String,
        expected: usize,
        actual: usize,
    },
    #[error("restore target is busy: {0}; stop every Hub instance against the target database and retry")]
    TargetBusy(String),
    #[error("unsupported column type in store copy: {0}")]
    ColumnType(String),
    #[error("user already exists")]
    UserAlreadyExists,
    #[error("OIDC subject is already bound to another user")]
    OidcSubjectConflict,
}

/// Whether a stored session's `principal_json` belongs to the given OIDC
/// subject (used to clean up unbound sessions when a subject is bound,
/// disabled, deleted, or revoked).
pub(crate) fn session_principal_matches_subject(principal_json: &str, oidc_subject: &str) -> bool {
    serde_json::from_str::<crate::api_contract::OperatorPrincipal>(principal_json)
        .ok()
        .is_some_and(|principal| principal.id == oidc_subject)
}

/// Schema version this binary's DDL understands. Each backend stamps it
/// into the database during initialization and refuses to start when the
/// stored stamp is newer (an older binary must not operate a newer schema).
pub const SCHEMA_VERSION: u32 = 7;

// A hop id is a freshly minted operation. Intent-backed operations may be
// re-dispatched under the same id, but cannot change their resource identity.
const UPSERT_OPERATION: &str = "INSERT INTO cp_operations (operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT(operation_id) DO UPDATE SET state = excluded.state, updated_at_ms = excluded.updated_at_ms, operation_json = excluded.operation_json WHERE cp_operations.node_id = excluded.node_id AND cp_operations.resource_id = excluded.resource_id AND cp_operations.operation = excluded.operation AND (cp_operations.operation_id NOT LIKE 'hop-%' OR cp_operations.created_at_ms = excluded.created_at_ms)";

pub type RolloutSnapshot = (RolloutRecord, Vec<RolloutTargetRecord>);

/// A single SQL statement keeps the rollout and all its targets on one snapshot.
const READ_ROLLOUT_SNAPSHOT: &str = "SELECT r.rollout_id, r.config_version_id, r.state,
    r.batch_size, r.current_batch, r.total_targets, r.actor, r.correlation_id,
    r.created_at_ms, r.updated_at_ms, CAST(r.revision AS TEXT),
    t.node_id, t.ordinal, t.state, t.attempt_id, t.error,
    t.observed_config_version, t.updated_at_ms
    FROM cp_rollouts r LEFT JOIN cp_rollout_targets t ON t.rollout_id = r.rollout_id
    WHERE r.rollout_id = ?1 ORDER BY t.ordinal, t.node_id";

// Take the parent row lock first, matching batched parent/target updates.
const ADVANCE_ROLLOUT_TARGET_REVISION: &str = "UPDATE cp_rollouts SET revision = revision + 1
    WHERE rollout_id = ?1 AND EXISTS (
        SELECT 1 FROM cp_rollout_targets WHERE rollout_id = ?1 AND node_id = ?2
    )";

fn collect_rollout_snapshot(
    rows: Vec<(RolloutRecord, Option<RolloutTargetRecord>)>,
) -> Option<RolloutSnapshot> {
    let mut rows = rows.into_iter();
    let (rollout, first) = rows.next()?;
    let targets = first
        .into_iter()
        .chain(rows.filter_map(|(_, target)| target))
        .collect();
    Some((rollout, targets))
}

const RESUME_ROLLOUT_PARENT: &str = "UPDATE cp_rollouts SET revision = revision + 1, state = 'applying', updated_at_ms = ?2 WHERE rollout_id = ?1 AND state = 'paused'";
const RESUME_ROLLOUT_TARGETS: &str = "UPDATE cp_rollout_targets SET state = 'pending', error = NULL, updated_at_ms = ?2 WHERE rollout_id = ?1 AND state IN ('paused', 'failed')";
// Retiring a configuration delivery stops future Hub dispatch. It never
// asserts that an already-delivered Agent change was undone.
const PAUSE_ROLLOUT_PARENT: &str = "UPDATE cp_rollouts SET revision = revision + 1, state = 'paused', current_batch = ?3, updated_at_ms = ?2 WHERE rollout_id = ?1 AND state IN ('pending', 'applying', 'paused')";
const PAUSE_ROLLOUT_TARGETS: &str = "UPDATE cp_rollout_targets SET
    state = CASE WHEN state = 'failed' THEN 'failed' ELSE 'paused' END,
    error = CASE WHEN state = 'failed' THEN error ELSE 'Rollout paused; further delivery stopped. Check the observed version for previously dispatched work.' END,
    attempt_id = COALESCE((SELECT i.intent_id FROM cp_intents i WHERE i.intent_type = 'apply_configuration'
        AND i.node_id = cp_rollout_targets.node_id AND substr(i.idempotency_key, 1, length(?1) + 1) = ?1 || ':'
        ORDER BY i.generation DESC LIMIT 1), attempt_id),
    updated_at_ms = ?2 WHERE rollout_id = ?1 AND state IN ('pending', 'applying', 'paused', 'failed')";
const CANCEL_ROLLOUT_PARENT: &str = "UPDATE cp_rollouts SET revision = revision + 1, state = 'cancelled', updated_at_ms = ?2 WHERE rollout_id = ?1 AND state NOT IN ('converged', 'cancelled', 'rolled_back')";
// Both the original apply key ("<rollout>:<node>") and a resumed target's
// per-failure key start with the same rollout id and separator. Use the key
// rather than cp_rollout_targets.attempt_id: a process can die after creating
// its durable intent but before storing the link on the target.
const ROLLOUT_ATTEMPT_IDS: &str = "SELECT a.attempt_id FROM cp_attempts a JOIN cp_intents i ON a.intent_id = i.intent_id WHERE i.intent_type = 'apply_configuration' AND substr(i.idempotency_key, 1, length(?1) + 1) = ?1 || ':'";
const RETIRE_ROLLOUT_OUTBOX: &str = "UPDATE cp_outbox SET processed_at_ms = ?2 WHERE processed_at_ms IS NULL AND intent_id IN (SELECT intent_id FROM cp_intents WHERE intent_type = 'apply_configuration' AND substr(idempotency_key, 1, length(?1) + 1) = ?1 || ':')";
const RETIRE_ROLLOUT_ATTEMPTS: &str = "UPDATE cp_attempts SET state = 'cancelled', failure_class = ?3, finished_at_ms = ?2 WHERE state = 'queued' AND intent_id IN (SELECT intent_id FROM cp_intents WHERE intent_type = 'apply_configuration' AND substr(idempotency_key, 1, length(?1) + 1) = ?1 || ':')";
const RETIRE_ROLLOUT_INTENTS: &str = "UPDATE cp_intents SET state = 'cancelled', convergence_state = 'degraded', next_retry_at_ms = NULL, last_failure_class = ?3, updated_at_ms = ?2 WHERE state IN ('accepted', 'converging', 'retrying') AND intent_type = 'apply_configuration' AND substr(idempotency_key, 1, length(?1) + 1) = ?1 || ':'";
const CANCEL_ROLLOUT_TARGETS: &str = "UPDATE cp_rollout_targets SET state = 'cancelled', error = 'rollout cancelled by operator', updated_at_ms = ?2 WHERE rollout_id = ?1 AND state IN ('pending', 'paused', 'applying')";

/// Outcome of `begin_write_fence`: a lock held until `end_write_fence`
/// (`Held`) or a verified passthrough with nothing to release.
#[derive(Debug, PartialEq, Eq)]
pub enum WriteFence {
    Held,
    Passthrough,
}

/// Leadership-claim value meaning "HA disabled: do not fence". Distinct
/// from `0`, which means "HA enabled, standby claim" (fenced while a lease
/// row exists).
pub const UNFENCED: u64 = u64::MAX;

/// Declarative table for the storage actor's command plumbing.
///
/// One entry per storage operation generates the layers that used to be
/// hand-written (and had to be edited in lockstep): the `StorageCommand`
/// variant, its `nack`/`label` arms, its `dispatch` arm, and the actor
/// proxy method. The `StorageBackend for ControlPlaneStore` delegation stays
/// hand-written: `#[async_trait]` does not process methods emitted by
/// nested macro invocations, so generating that layer here would have to
/// re-implement async-trait's desugaring verbatim.
///
/// Entry shape:
/// ```text
/// ("snake_label", VariantName, method_name) fenced|plain ReturnType {
///     field: FieldType as s|o|q|v,
/// }
/// ```
/// Field passing modes (the conventions the hand-written code already
/// followed everywhere):
/// - `s` — `String` field; dispatch passes `&field`, the proxy takes
///   `impl Into<String>` and converts with `.into()`.
/// - `o` — `Option<String>` field; dispatch passes `field.as_deref()`, the
///   proxy takes `Option<String>` by value.
/// - `q` — like `o`, but the proxy takes `Option<impl Into<String>>` and
///   maps it (query-side ergonomics; bare `None` stays inferrable on `o`).
/// - `v` — any other type, moved through every layer unchanged.
///
/// `fenced` routes through the write-fence envelope (change-class
/// commands); `plain` sends bare (queries, and the lease lifecycle which
/// must bypass the fence it administrates).
macro_rules! storage_ops {
    {
        $(
            $(#[$meta:meta])*
            ($label:literal, $variant:ident, $method:ident) $mode:ident $ret:ty {
                $($field:ident : $field_ty:ty as $pass:ident),* $(,)?
            }
        ),* $(,)?
    } => {
        enum StorageCommand {
            $(
                $(#[$meta])*
                $variant {
                    $($field: $field_ty,)*
                    response: oneshot::Sender<Result<$ret, StorageError>>,
                }
            ),*,
            /// Write-fencing envelope: execute the inner command only when the
            /// caller's claimed lease epoch (captured at send time) still matches
            /// the lease row's current epoch at execution time.
            Fenced {
                claimed_epoch: u64,
                command: Box<StorageCommand>,
            },
        }

        impl StorageCommand {
            /// Deliver a terminal error to the command's response channel WITHOUT
            /// executing it (stale-leader fencing). Every command variant carries a
            /// `response` oneshot; a missing arm is a compile error, which forces
            /// new variants to decide their fencing classification.
            fn nack(self, error: StorageError) {
                match self {
                    $(
                        StorageCommand::$variant { response, .. } => {
                            let _ = response.send(Err(error));
                        }
                    )*
                    StorageCommand::Fenced { command, .. } => command.nack(error),
                }
            }

            /// Stable, low-cardinality command name for dispatch tracing.
            fn label(&self) -> &'static str {
                match self {
                    $(StorageCommand::$variant { .. } => $label,)*
                    StorageCommand::Fenced { .. } => "fenced",
                }
            }
        }

        /// Execute one storage command. The `Fenced` envelope verifies the caller's
        /// claimed lease epoch against the lease row BEFORE the inner command runs:
        /// a superseded leader's mutations are rejected with `StaleLeader` and
        /// produce no durable side effect. No lease row (HA disabled) passes
        /// through unchanged.
        async fn dispatch(store: &ControlPlaneStore, command: StorageCommand) {
            match command {
                // Fenced mutations run inside a takeover-serialized fence: the
                // claim is verified AND held locked across the write, so a
                // competing Hub's takeover cannot commit between the check and
                // the mutation. A stale claim is nack'd with no side effects.
                StorageCommand::Fenced {
                    claimed_epoch,
                    command: inner,
                } => {
                    match store.begin_write_fence(claimed_epoch).await {
                        Ok(WriteFence::Held) => {
                            Box::pin(dispatch(store, *inner)).await;
                            if let Err(error) = store.end_write_fence().await {
                                // The mutation already reported success; a fence
                                // commit failure is a durability incident, logged
                                // loudly rather than dropped.
                                tracing::error!(
                                    %error,
                                    "write-fence commit failed after a fenced mutation"
                                );
                            }
                        }
                        // Nothing to fence against (no lease row): run bare.
                        Ok(WriteFence::Passthrough) => {
                            Box::pin(dispatch(store, *inner)).await;
                        }
                        Err(error) => inner.nack(error),
                    }
                }
                $(
                    StorageCommand::$variant { $($field,)* response } => {
                        let _ = response.send(
                            store
                                .$method($(storage_ops!(@dispatch_arg $pass $field),)*)
                                .await,
                        );
                    }
                )*
            }
        }

        impl StorageActor {
            $(
                storage_ops!(@proxy [$($meta)*] $method $variant $mode $ret
                    () () $($field : $field_ty as $pass,)*);
            )*
        }
    };

    // ---------- dispatch argument forwarding (expression position) ----------
    (@dispatch_arg s $field:ident) => { &$field };
    (@dispatch_arg o $field:ident) => { $field.as_deref() };
    (@dispatch_arg q $field:ident) => { $field.as_deref() };
    (@dispatch_arg v $field:ident) => { $field };

    // ---------- actor proxy methods (tt-munched per field) ----------
    // Function signatures cannot contain macro invocations, so each method is
    // built by accumulating parameter and field-construction token lists one
    // field at a time; the base rule emits the finished method.
    (@proxy [$($doc:tt)*] $method:ident $variant:ident $mode:ident $ret:tt
        ($($p:tt)*) ($($c:tt)*)
    ) => {
        $(#[$doc])*
        #[allow(clippy::too_many_arguments)]
        pub async fn $method(&self, $($p)*) -> Result<$ret, StorageError> {
            let (response, receiver) = oneshot::channel();
            let command = StorageCommand::$variant {
                $($c)*
                response,
            };
            storage_ops!(@send $mode self command)
                .await
                .map_err(|_| StorageError::ActorClosed)?;
            receiver.await.map_err(|_| StorageError::ActorClosed)?
        }
    };
    (@proxy [$($doc:tt)*] $method:ident $variant:ident $mode:ident $ret:tt
        ($($p:tt)*) ($($c:tt)*)
        $field:ident : $ty:ty as s, $($rest:tt)*
    ) => {
        storage_ops!(@proxy [$($doc)*] $method $variant $mode $ret
            ($($p)* $field: impl Into<String>,)
            ($($c)* $field: $field.into(),)
            $($rest)*);
    };
    (@proxy [$($doc:tt)*] $method:ident $variant:ident $mode:ident $ret:tt
        ($($p:tt)*) ($($c:tt)*)
        $field:ident : $ty:ty as o, $($rest:tt)*
    ) => {
        storage_ops!(@proxy [$($doc)*] $method $variant $mode $ret
            ($($p)* $field: Option<String>,)
            ($($c)* $field: $field,)
            $($rest)*);
    };
    (@proxy [$($doc:tt)*] $method:ident $variant:ident $mode:ident $ret:tt
        ($($p:tt)*) ($($c:tt)*)
        $field:ident : $ty:ty as q, $($rest:tt)*
    ) => {
        storage_ops!(@proxy [$($doc)*] $method $variant $mode $ret
            ($($p)* $field: Option<impl Into<String>>,)
            ($($c)* $field: $field.map(Into::into),)
            $($rest)*);
    };
    (@proxy [$($doc:tt)*] $method:ident $variant:ident $mode:ident $ret:tt
        ($($p:tt)*) ($($c:tt)*)
        $field:ident : $ty:ty as v, $($rest:tt)*
    ) => {
        storage_ops!(@proxy [$($doc)*] $method $variant $mode $ret
            ($($p)* $field: $ty,)
            ($($c)* $field: $field,)
            $($rest)*);
    };

    (@send fenced $self:ident $command:ident) => { $self.send_fenced($command) };
    (@send plain $self:ident $command:ident) => { $self.sender.send($command) };
}

storage_ops! {
    ("upsert_job", UpsertJob, upsert_job) fenced JobRecord {
        job: JobRecord as v,
    },
    ("upsert_job_attributed", UpsertJobAttributed, upsert_job_attributed) fenced JobRecord {
        job: JobRecord as v,
        requested_by: Option<String> as o,
    },
    ("update_job_with_expected_generation", UpdateJobWithExpectedGeneration, update_job_with_expected_generation) fenced JobRecord {
        job: JobRecord as v,
        expected_generation: u64 as v,
    },
    ("update_job_with_expected_generation_attributed", UpdateJobWithExpectedGenerationAttributed, update_job_with_expected_generation_attributed) fenced JobRecord {
        job: JobRecord as v,
        expected_generation: u64 as v,
        requested_by: Option<String> as o,
    },
    ("get_job", GetJob, get_job) plain Option<JobRecord> {
        job_id: String as s,
    },
    ("job_requested_by", JobRequestedBy, job_requested_by) plain Option<String> {
        job_id: String as s,
    },
    ("job_dispatch_snapshot", JobDispatchSnapshot, job_dispatch_snapshot) plain Option<(JobRecord, Option<String>)> {
        job_id: String as s,
    },
    ("list_jobs", ListJobs, list_jobs) plain Vec<JobRecord> {},
    ("upsert_job_version", UpsertJobVersion, upsert_job_version) fenced () {
        record: JobVersionRecord as v,
    },
    ("list_job_versions", ListJobVersions, list_job_versions) plain Vec<JobVersionRecord> {
        job_id: String as s,
    },
    ("update_job", UpdateJob, update_job) fenced Option<JobRecord> {
        job_id: String as s,
        desired_state: Option<String> as o,
        observed_state: Option<String> as o,
        convergence: Option<String> as o,
        generation: Option<u64> as v,
        checkpoint_id: Option<String> as o,
        last_error: Option<String> as o,
    },
    ("update_job_observation", UpdateJobObservation, update_job_observation) fenced Option<JobRecord> {
        job_id: String as s,
        observed_state: String as s,
        convergence: String as s,
        generation: u64 as v,
        expected_generation: u64 as v,
        checkpoint_id: Option<String> as o,
        last_error: Option<String> as o,
    },
    ("update_job_desired_state", UpdateJobDesiredState, update_job_desired_state) fenced Option<JobRecord> {
        job_id: String as s,
        desired_state: String as s,
        expected_generation: u64 as v,
    },
    ("update_job_desired_state_attributed", UpdateJobDesiredStateAttributed, update_job_desired_state_attributed) fenced Option<JobRecord> {
        job_id: String as s,
        desired_state: String as s,
        expected_generation: u64 as v,
        requested_by: Option<String> as o,
    },
    ("update_job_pause", UpdateJobPause, update_job_pause) fenced Option<JobRecord> {
        job_id: String as s,
        update: JobPauseUpdate as v,
    },
    ("list_users", ListUsers, list_users) plain Vec<UserRecord> {},
    ("get_user", GetUser, get_user) plain Option<UserRecord> {
        user_id: String as s,
    },
    ("get_user_by_oidc_subject", GetUserByOidcSubject, get_user_by_oidc_subject) plain Option<UserRecord> {
        oidc_subject: String as s,
    },
    ("create_user", CreateUser, create_user) fenced UserRecord {
        user: UserRecord as v,
    },
    ("upsert_user", UpsertUser, upsert_user) fenced UserRecord {
        user: UserRecord as v,
    },
    ("delete_user", DeleteUser, delete_user) fenced bool {
        user_id: String as s,
    },
    ("bump_user_tokens_valid_after", BumpUserTokensValidAfter, bump_user_tokens_valid_after) fenced Option<UserRecord> {
        user_id: String as s,
        valid_after_ms: u64 as v,
    },
    ("list_credentials", ListCredentials, list_credentials) plain Vec<CredentialRecord> {
        user_id: String as s,
    },
    ("get_credential", GetCredential, get_credential) plain Option<CredentialRecord> {
        credential_id: String as s,
    },
    ("create_credential", CreateCredential, create_credential) fenced bool {
        record: CredentialRecord as v,
    },
    ("revoke_credential", RevokeCredential, revoke_credential) fenced bool {
        credential_id: String as s,
        revoked_at_ms: u64 as v,
    },
    ("rotate_credential", RotateCredential, rotate_credential) fenced bool {
        record: CredentialRecord as v,
        previous_credential_id: String as s,
        revoked_at_ms: u64 as v,
    },
    ("list_node_credentials", ListNodeCredentials, list_node_credentials) plain Vec<NodeCredentialRecord> {
        node_id: String as s,
    },
    ("get_node_credential", GetNodeCredential, get_node_credential) plain Option<NodeCredentialRecord> {
        credential_id: String as s,
    },
    ("count_active_node_credentials", CountActiveNodeCredentials, count_active_node_credentials) plain usize {
        node_id: String as s,
        now_ms: u64 as v,
    },
    ("create_node_credential", CreateNodeCredential, create_node_credential) fenced bool {
        record: NodeCredentialRecord as v,
    },
    ("revoke_node_credential", RevokeNodeCredential, revoke_node_credential) fenced Option<(NodeCredentialRecord, bool)> {
        credential_id: String as s,
        revoked_at_ms: u64 as v,
    },
    ("rotate_node_credential", RotateNodeCredential, rotate_node_credential) fenced bool {
        record: NodeCredentialRecord as v,
        previous_credential_id: String as s,
        revoked_at_ms: u64 as v,
    },
    ("list_job_edge_secrets", ListJobEdgeSecrets, list_job_edge_secrets) plain Vec<JobEdgeSecretRecord> {},
    ("upsert_job_edge_secrets", UpsertJobEdgeSecrets, upsert_job_edge_secrets) fenced bool {
        job_id: String as s,
        generation: u64 as v,
        records: Vec<JobEdgeSecretRecord> as v,
    },
    ("delete_job_edge_secrets", DeleteJobEdgeSecrets, delete_job_edge_secrets) fenced () {
        job_id: String as s,
    },
    ("get_session", GetSession, get_session) plain Option<SessionRecord> {
        session_hash: String as s,
    },
    ("upsert_session", UpsertSession, upsert_session) fenced bool {
        record: SessionRecord as v,
    },
    ("delete_session", DeleteSession, delete_session) fenced bool {
        session_hash: String as s,
    },
    ("delete_user_sessions", DeleteUserSessions, delete_user_sessions) fenced usize {
        user_id: String as s,
    },
    ("delete_sessions_by_oidc_subject", DeleteSessionsByOidcSubject, delete_sessions_by_oidc_subject) fenced usize {
        oidc_subject: String as s,
    },
    ("prune_sessions", PruneSessions, prune_sessions) fenced usize {
        now_ms: u64 as v,
    },
    ("upsert_job_checkpoint", UpsertJobCheckpoint, upsert_job_checkpoint) fenced () {
        record: JobCheckpointRecord as v,
    },
    ("pin_periodic_checkpoint", PinPeriodicCheckpoint, pin_periodic_checkpoint) fenced bool {
        job_id: String as s,
        generation: u64 as v,
        checkpoint_id: String as s,
    },
    ("list_job_checkpoints", ListJobCheckpoints, list_job_checkpoints) plain Vec<JobCheckpointRecord> {
        job_id: String as s,
    },
    ("job_overview_cuts", JobOverviewCuts, job_overview_cuts) plain Vec<JobCheckpointRecord> {
        job_id: String as s,
        version: u64 as v,
        format: u32 as v,
        pin: Option<String> as o,
        policy_kind: String as s,
        restore: Option<String> as o,
    },
    ("job_overview_commands", JobOverviewCommands, job_overview_commands) plain Vec<(String, String)> {
        job_id: String as s,
    },
    ("delete_job_checkpoint", DeleteJobCheckpoint, delete_job_checkpoint) fenced () {
        job_id: String as s,
        checkpoint_id: String as s,
    },
    ("upsert_node", UpsertNode, upsert_node) fenced () {
        mutation: NodeMutation as v,
    },
    ("reset_observed_cursors", ResetObservedCursors, reset_observed_cursors) fenced () {
        node_id: String as s,
    },
    ("set_desired", SetDesired, set_desired) fenced IntentRecord {
        mutation: DesiredMutation as v,
    },
    ("get_desired", GetDesired, get_desired) plain Option<DesiredRecord> {
        node_id: String as s,
        stream_id: String as s,
    },
    ("stream_startup_rows", StreamStartupRows, stream_startup_rows) plain Vec<StreamStartupRow> {
        node_id: String as s,
    },
    ("get_intent", GetIntent, get_intent) plain Option<IntentRecord> {
        intent_id: String as s,
    },
    ("list_intents", ListIntents, list_intents) plain Vec<IntentRecord> {
        node_id: Option<String> as q,
    },
    ("recover_reconciliation", RecoverReconciliation, recover_reconciliation) fenced () {
        now_ms: u64 as v,
    },
    ("wake_node", WakeNode, wake_node) fenced () {
        node_id: String as s,
        now_ms: u64 as v,
    },
    ("list_events", ListEvents, list_events) plain Vec<StoredEvent> {
        node_id: Option<String> as q,
    },
    ("prune_events", PruneEvents, prune_events) fenced usize {
        retain: usize as v,
    },
    /// Bounded retention for the durable operation history: terminal
    /// operation rows older than `older_than_ms` are deleted, and beyond
    /// `max_retained` the oldest terminal rows are dropped. Active rows are
    /// never touched.
    ("prune_operation_history", PruneOperationHistory, prune_operation_history) fenced usize {
        older_than_ms: i64 as v,
        max_retained: i64 as v,
    },
    /// Reclaim pending/failed checkpoint attempt records older than
    /// `older_than_ms`; completed records are managed by the checkpoint
    /// retention policy instead.
    ("prune_job_checkpoint_records", PruneJobCheckpointRecords, prune_job_checkpoint_records) fenced usize {
        older_than_ms: i64 as v,
    },
    ("prune_audit_events", PruneAuditEvents, prune_audit_events) fenced usize {
        older_than_ms: i64 as v,
        max_retained: i64 as v,
    },
    /// Reclaim processed reconciliation outbox rows by age and count bound.
    /// Unprocessed rows — pending or claimed — are the outstanding work queue
    /// and are never touched.
    ("prune_processed_outbox", PruneProcessedOutbox, prune_processed_outbox) fenced usize {
        older_than_ms: i64 as v,
        max_retained: i64 as v,
    },
    /// Reclaim terminal Attempt records by age and count bound. Active
    /// attempts (queued/dispatched/acknowledged/running) are never touched;
    /// the `cp_one_active_attempt` unique index relies on their presence.
    ("prune_terminal_attempts", PruneTerminalAttempts, prune_terminal_attempts) fenced usize {
        older_than_ms: i64 as v,
        max_retained: i64 as v,
    },
    ("claim_attempt", ClaimAttempt, claim_attempt) fenced Option<AttemptRecord> {
        intent_id: String as s,
    },
    ("mark_attempt_dispatched", MarkAttemptDispatched, mark_attempt_dispatched) fenced () {
        attempt_id: String as s,
        expires_at_ms: u64 as v,
    },
    ("expire_attempts", ExpireAttempts, expire_attempts) fenced usize {
        now_ms: u64 as v,
    },
    ("complete_attempt", CompleteAttempt, complete_attempt) fenced () {
        attempt_id: String as s,
        state: String as s,
        failure_class: Option<String> as o,
    },
    ("record_observed", RecordObserved, record_observed) fenced () {
        mutation: ObservedMutation as v,
    },
    ("claim_outbox", ClaimOutbox, claim_outbox) fenced Option<OutboxRecord> {
        worker_id: String as s,
        now_ms: u64 as v,
    },
    ("mark_outbox_processed", MarkOutboxProcessed, mark_outbox_processed) fenced () {
        outbox_id: i64 as v,
        now_ms: u64 as v,
    },
    ("set_node_maintenance", SetNodeMaintenance, set_node_maintenance) fenced bool {
        mutation: NodeMaintenanceMutation as v,
        now_ms: u64 as v,
    },
    ("id_sequence_floor", IdSequenceFloor, id_sequence_floor) plain u64 {},
    ("intent_counter_floor", IntentCounterFloor, intent_counter_floor) plain u64 {},
    ("get_node_maintenance", GetNodeMaintenance, get_node_maintenance) plain Option<String> {
        node_id: String as s,
    },
    ("replace_node_labels", ReplaceNodeLabels, replace_node_labels) fenced Option<BTreeMap<String, String>> {
        mutation: NodeLabelsMutation as v,
        now_ms: u64 as v,
    },
    ("get_node_labels", GetNodeLabels, get_node_labels) plain Option<BTreeMap<String, String>> {
        node_id: String as s,
    },
    ("list_node_labels", ListNodeLabels, list_node_labels) plain Vec<NodeLabels> {},
    /// Full replacement of the webhook subscription set. Returns the ids
    /// whose subscriptions transitioned disabled→enabled (each already
    /// persisted as a `webhook.resumed` event) so the Hub can broadcast
    /// them to live subscribers.
    ("replace_webhooks", ReplaceWebhooks, replace_webhooks) fenced Vec<String> {
        mutation: WebhookSetMutation as v,
        now_ms: u64 as v,
    },
    ("list_webhooks", ListWebhooks, list_webhooks) plain Vec<WebhookSubscription> {},
    /// Auto-pause a subscription after sustained delivery failure: flips
    /// `enabled` to false and persists a `webhook.paused` event plus a
    /// system-actor audit row in the same transaction. Returns whether the
    /// subscription actually transitioned.
    ("pause_webhook", PauseWebhook, pause_webhook) fenced bool {
        webhook_id: String as s,
        reason: String as s,
        now_ms: u64 as v,
    },
    ("operational_aggregates", OperationalAggregates, operational_aggregates) plain OperationalAggregates {
        now_ms: u64 as v,
    },
    ("record_audit", RecordAudit, record_audit) fenced i64 {
        record: AuditRecord as v,
    },
    ("list_audit", ListAudit, list_audit) plain Vec<AuditRecord> {
        resource_id: Option<String> as q,
    },
    ("list_audit_filtered", ListAuditFiltered, list_audit_filtered) plain Vec<AuditRecord> {
        filter: AuditFilter as v,
    },
    ("create_rollout", CreateRollout, create_rollout) fenced () {
        rollout: RolloutRecord as v,
        targets: Vec<RolloutTargetRecord> as v,
    },
    ("create_rollout_with_content", CreateRolloutWithContent, create_rollout_with_content) fenced () {
        rollout: RolloutRecord as v,
        targets: Vec<RolloutTargetRecord> as v,
        content: String as s,
        created_by: Option<String> as o,
    },
    ("get_rollout", GetRollout, get_rollout) plain Option<RolloutRecord> {
        rollout_id: String as s,
    },
    ("get_rollout_snapshot", GetRolloutSnapshot, get_rollout_snapshot) plain Option<RolloutSnapshot> {
        rollout_id: String as s,
    },
    ("list_rollout_targets", ListRolloutTargets, list_rollout_targets) plain Vec<RolloutTargetRecord> {
        rollout_id: String as s,
    },
    ("applied_config_publications", AppliedConfigPublications, matching_config_publications) plain Vec<AppliedConfigPublication> {
        node_id: String as s,
        version_id: Option<String> as o,
    },
    ("update_rollout", UpdateRollout, update_rollout) fenced () {
        rollout_id: String as s,
        state: String as s,
        current_batch: u32 as v,
        updated_at_ms: u64 as v,
    },
    ("resume_rollout", ResumeRollout, resume_rollout) fenced bool {
        rollout_id: String as s,
        now_ms: u64 as v,
    },
    ("pause_rollout", PauseRollout, pause_rollout) fenced Option<Vec<String>> {
        rollout_id: String as s,
        batch: u32 as v,
        now_ms: u64 as v,
    },
    ("cancel_rollout", CancelRollout, cancel_rollout) fenced Option<Vec<String>> {
        rollout_id: String as s,
        now_ms: u64 as v,
    },
    ("update_rollout_target", UpdateRolloutTarget, update_rollout_target) fenced () {
        update: RolloutTargetUpdate as v,
    },
    ("get_config_version_content", GetConfigVersionContent, get_config_version_content) plain Option<String> {
        config_version_id: String as s,
    },
    ("recover_rollouts", RecoverRollouts, recover_rollouts) fenced Vec<RolloutRecord> {},
    ("list_rollouts", ListRollouts, list_rollouts) plain Vec<RolloutRecord> {},
    ("create_config_approval_request", CreateConfigApprovalRequest, create_config_approval_request) fenced () {
        request: ConfigApprovalRequest as v,
    },
    ("get_config_approval_request", GetConfigApprovalRequest, get_config_approval_request) plain Option<ConfigApprovalRequest> {
        request_id: String as s,
    },
    ("list_config_approval_requests", ListConfigApprovalRequests, list_config_approval_requests) plain Vec<ConfigApprovalRequest> {
        status: Option<String> as q,
    },
    ("begin_decide_config_approval_request", BeginDecideConfigApprovalRequest, begin_decide_config_approval_request) fenced bool {
        request_id: String as s,
        status: String as s,
        approver_id: String as s,
        decided_at_ms: u64 as v,
        updated_at_ms: u64 as v,
    },
    ("complete_config_approval_request", CompleteConfigApprovalRequest, complete_config_approval_request) fenced bool {
        request_id: String as s,
        rollout_id: String as s,
        updated_at_ms: u64 as v,
    },
    ("reset_config_approval_request", ResetConfigApprovalRequest, reset_config_approval_request) fenced bool {
        request_id: String as s,
        failure_note: String as s,
        updated_at_ms: u64 as v,
    },
    ("find_rollout_by_correlation", FindRolloutByCorrelation, find_rollout_by_correlation) plain Option<RolloutRecord> {
        correlation_id: String as s,
    },
    ("sweep_config_approval_requests", SweepConfigApprovalRequests, sweep_config_approval_requests) fenced usize {
        now_ms: u64 as v,
        terminal_older_than_ms: u64 as v,
        max_retained: usize as v,
    },
    ("count_config_approval_requests", CountConfigApprovalRequests, count_config_approval_requests) plain usize {
        status: String as s,
    },
    ("upsert_job_upgrade", UpsertJobUpgrade, upsert_job_upgrade) fenced () {
        record: JobUpgradeRecord as v,
    },
    ("transition_job_upgrade", TransitionJobUpgrade, transition_job_upgrade) fenced bool {
        record: JobUpgradeRecord as v,
        expected_phase: String as s,
    },
    ("get_job_upgrade", GetJobUpgrade, get_job_upgrade) plain Option<JobUpgradeRecord> {
        upgrade_id: String as s,
    },
    ("recover_job_upgrades", RecoverJobUpgrades, recover_job_upgrades) fenced Vec<JobUpgradeRecord> {},
    ("list_job_upgrades", ListJobUpgrades, list_job_upgrades) plain Vec<JobUpgradeRecord> {
        job_id: String as s,
    },
    ("prune_job_upgrades", PruneJobUpgrades, prune_job_upgrades) fenced usize {
        older_than_ms: i64 as v,
        max_retained: i64 as v,
    },
    ("upsert_operation", UpsertOperation, upsert_operation) fenced () {
        operation: PersistedOperation as v,
    },
    ("get_operation", GetOperation, get_operation) plain Option<PersistedOperation> {
        operation_id: String as s,
    },
    ("list_operations", ListOperations, list_operations) plain Vec<PersistedOperation> {
        node_id: Option<String> as q,
    },
    ("list_job_start_operations", ListJobStartOperations, list_job_start_operations) plain Vec<PersistedOperation> {
        resource_id: String as s,
    },
    ("try_acquire_hub_lease", TryAcquireHubLease, try_acquire_hub_lease) plain HubLeaseAcquire {
        holder: String as s,
        advertise_url: Option<String> as o,
        ttl_ms: u64 as v,
        now_ms: u64 as v,
    },
    ("renew_hub_lease", RenewHubLease, renew_hub_lease) plain HubLeaseRenew {
        holder: String as s,
        advertise_url: Option<String> as o,
        ttl_ms: u64 as v,
        now_ms: u64 as v,
    },
    /// Current lease row for the standby `leader_url` hint; `None` when the
    /// table is empty (HA disabled). Read-only, exempt from write fencing.
    ("read_hub_lease_snapshot", ReadHubLeaseSnapshot, hub_lease_snapshot) plain Option<HubLeaseSnapshot> {},
    ("release_hub_lease", ReleaseHubLease, release_hub_lease) plain bool {
        holder: String as s,
        now_ms: u64 as v,
    },
    /// Offline SQLite-source backup: `VACUUM INTO` a consistent snapshot
    /// file on the actor's serialized connection (no concurrent command can
    /// interleave), then strip the lease row and verify per-table counts.
    /// Plain (non-fenced): reads need no epoch fence. PostgreSQL sources
    /// take the transactional copy path instead and never send this.
    ("backup_sqlite", BackupSqlite, backup_sqlite) plain table_copier::CopyReport {
        to_path: String as s,
    },
}

/// Snapshot of the singleton control-plane lease row (`cp_hub_lease`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubLeaseSnapshot {
    pub holder: String,
    pub epoch: u64,
    pub expires_at_ms: u64,
    /// Leader's advertised API base URL (hub-ha stage 3): written by
    /// acquire/renew, mirrored by the standby 503 as the `leader_url` hint.
    pub advertise_url: Option<String>,
}

/// Outcome of `try_acquire_hub_lease`: either the caller now holds the lease
/// (a takeover bumped the fencing epoch; a self-acquire keeps it) or another
/// live holder owns it and nothing was modified.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HubLeaseAcquire {
    Acquired { epoch: u64 },
    HeldByOther(HubLeaseSnapshot),
}

/// Outcome of `renew_hub_lease`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubLeaseRenew {
    Renewed { epoch: u64 },
    Lost,
}

#[derive(Clone)]
pub struct StorageActor {
    sender: mpsc::Sender<StorageCommand>,
    /// The process's current leadership claim (lease epoch while leader,
    /// 0 otherwise). Fenced senders capture this at send time; the actor
    /// verifies it against the lease row at execution time.
    leadership_epoch: Arc<AtomicU64>,
}

/// Current queue depth of the process's storage actor (buffered commands
/// plus the one in flight), exported as `arkflow_storage_queue_depth`.
pub(crate) static STORAGE_QUEUE_DEPTH: AtomicU64 = AtomicU64::new(0);

fn update_storage_queue_depth(probe: &mpsc::Sender<StorageCommand>) {
    let depth = probe.max_capacity().saturating_sub(probe.capacity());
    STORAGE_QUEUE_DEPTH.store(depth as u64, std::sync::atomic::Ordering::Relaxed);
}

impl StorageActor {
    pub async fn applied_config_publications(
        &self,
        node_id: impl Into<String>,
    ) -> Result<Vec<AppliedConfigPublication>, StorageError> {
        self.matching_config_publications(node_id, None).await
    }

    pub fn start(store: ControlPlaneStore, capacity: usize) -> Self {
        let (sender, mut receiver) = mpsc::channel(capacity.max(1));
        let leadership_epoch = Arc::new(AtomicU64::new(UNFENCED));
        // A sender clone probes the queue depth without instrumenting every
        // call site; the gauge lags by at most one dispatch.
        let depth_probe = sender.clone();
        let runtime = tokio::runtime::Handle::current();
        tokio::spawn(async move {
            while let Some(command) = receiver.recv().await {
                update_storage_queue_depth(&depth_probe);
                let label = command.label();
                let started = std::time::Instant::now();
                // The SQLite backend's methods are synchronous rusqlite
                // calls (busy_timeout can block for seconds); running them
                // on the async driver would park a tokio worker and
                // head-of-line block the whole actor. Drive the unchanged
                // dispatch future from the blocking pool instead — FIFO
                // execution and the Postgres (true-async) path are
                // unaffected.
                let store = store.clone();
                let runtime = runtime.clone();
                let outcome = tokio::task::spawn_blocking(move || {
                    runtime.block_on(dispatch(&store, command))
                })
                .await;
                if let Err(error) = outcome {
                    tracing::error!(%error, "storage actor command panicked");
                }
                tracing::debug!(
                    command = label,
                    duration_ms = started.elapsed().as_millis() as u64,
                    "storage command dispatched"
                );
                update_storage_queue_depth(&depth_probe);
            }
        });
        Self {
            sender,
            leadership_epoch,
        }
    }
}

impl StorageActor {
    /// The current leadership claim, for the election loop to keep in sync
    /// (lease epoch while leader, 0 on losing/never-holding the lease).
    pub fn leadership_epoch(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.leadership_epoch)
    }

    /// Send one mutating command behind the write-fencing envelope: the
    /// claimed epoch is captured NOW, the actor checks it against the
    /// lease row when the command executes. A send failure means the actor
    /// is gone; the unsent command is dropped (callers cannot replay it).
    async fn send_fenced(&self, command: StorageCommand) -> Result<(), StorageError> {
        let claimed_epoch = self
            .leadership_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        if claimed_epoch == UNFENCED {
            // HA disabled: fencing must not depend on the absence of a
            // lease row — a leftover row from an earlier HA deployment
            // would otherwise reject every write.
            return self
                .sender
                .send(command)
                .await
                .map_err(|_| StorageError::ActorClosed);
        }
        self.sender
            .send(StorageCommand::Fenced {
                claimed_epoch,
                command: Box::new(command),
            })
            .await
            .map_err(|_| StorageError::ActorClosed)
    }
}

/// Storage contract shared by every backend. One method per storage command;
/// signatures match the former synchronous `ControlPlaneStore` API verbatim.
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    async fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError>;
    async fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError>;
    async fn reset_observed_cursors(&self, node_id: &str) -> Result<(), StorageError>;
    async fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError>;
    async fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError>;
    /// The highest retained numeric suffix in the shared control-plane
    /// id namespaces (`hop-N` operations, `cmd-N` commands, `attempt-N`
    /// attempts). A restarting process seeds its id sequence above this
    /// floor — reusing a durable primary key either fails the insert or
    /// overwrites an older record.
    async fn id_sequence_floor(&self) -> Result<u64, StorageError>;
    /// The highest counter segment ever persisted in an
    /// `intent-{generation}-{counter}` id, so the intent counter can be
    /// seeded above it on restart.
    async fn intent_counter_floor(&self) -> Result<u64, StorageError>;
    /// Replace a node's full label map. Returns the previous labels when the
    /// node row exists, `None` for an unknown node. Labels are never part of
    /// `upsert_node`: registration/report persistence must not touch them.
    async fn replace_node_labels(
        &self,
        mutation: NodeLabelsMutation,
        now_ms: u64,
    ) -> Result<Option<BTreeMap<String, String>>, StorageError>;
    /// Current labels for a node, `None` for an unknown node. Corrupt JSON
    /// fails loudly rather than silently dropping operator-set labels.
    async fn get_node_labels(
        &self,
        node_id: &str,
    ) -> Result<Option<BTreeMap<String, String>>, StorageError>;
    /// Every persisted node with its label map, in storage order. Selector
    /// resolution matches these durable records so a node that has not
    /// re-registered since a Hub restart still resolves.
    async fn list_node_labels(
        &self,
    ) -> Result<Vec<(String, BTreeMap<String, String>)>, StorageError>;
    /// Full replacement of the webhook subscription set, audited in the same
    /// transaction. Returns the ids that transitioned disabled→enabled
    /// (each persisted as a `webhook.resumed` event).
    async fn replace_webhooks(
        &self,
        mutation: WebhookSetMutation,
        now_ms: u64,
    ) -> Result<Vec<String>, StorageError>;
    /// Every stored webhook subscription, ordered by id.
    async fn list_webhooks(&self) -> Result<Vec<WebhookSubscription>, StorageError>;
    /// Flip a subscription to disabled after sustained delivery failure,
    /// persisting a `webhook.paused` event and a system-actor audit row in
    /// the same transaction. Returns whether it transitioned.
    async fn pause_webhook(
        &self,
        webhook_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<bool, StorageError>;
    async fn operational_aggregates(
        &self,
        now_ms: u64,
    ) -> Result<OperationalAggregates, StorageError>;
    async fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError>;
    async fn get_desired(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<DesiredRecord>, StorageError>;
    async fn stream_startup_rows(
        &self,
        node_id: &str,
    ) -> Result<Vec<StreamStartupRow>, StorageError>;
    async fn get_intent(&self, intent_id: &str) -> Result<Option<IntentRecord>, StorageError>;
    async fn list_intents(&self, node_id: Option<&str>) -> Result<Vec<IntentRecord>, StorageError>;
    async fn recover_reconciliation(&self, now_ms: u64) -> Result<(), StorageError>;
    async fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError>;
    async fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError>;
    async fn prune_events(&self, retain: usize) -> Result<usize, StorageError>;
    async fn prune_operation_history(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError>;
    async fn prune_job_checkpoint_records(&self, older_than_ms: i64)
        -> Result<usize, StorageError>;
    async fn prune_audit_events(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError>;
    async fn prune_processed_outbox(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError>;
    async fn prune_terminal_attempts(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError>;
    async fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError>;
    async fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError>;
    async fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError>;
    async fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError>;
    async fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError>;
    async fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError>;
    async fn record_audit(&self, record: AuditRecord) -> Result<i64, StorageError>;
    async fn list_audit(&self, resource_id: Option<&str>)
        -> Result<Vec<AuditRecord>, StorageError>;
    async fn list_audit_filtered(
        &self,
        filter: AuditFilter,
    ) -> Result<Vec<AuditRecord>, StorageError>;
    async fn create_rollout(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
    ) -> Result<(), StorageError>;
    async fn create_rollout_with_content(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
        content: &str,
        created_by: Option<&str>,
    ) -> Result<(), StorageError>;
    async fn get_rollout(&self, rollout_id: &str) -> Result<Option<RolloutRecord>, StorageError>;
    async fn get_rollout_snapshot(
        &self,
        rollout_id: &str,
    ) -> Result<Option<RolloutSnapshot>, StorageError>;
    async fn list_rollout_targets(
        &self,
        rollout_id: &str,
    ) -> Result<Vec<RolloutTargetRecord>, StorageError>;
    async fn matching_config_publications(
        &self,
        node_id: &str,
        version_id: Option<&str>,
    ) -> Result<Vec<AppliedConfigPublication>, StorageError>;
    async fn update_rollout(
        &self,
        rollout_id: &str,
        state: &str,
        current_batch: u32,
        updated_at_ms: u64,
    ) -> Result<(), StorageError>;
    async fn resume_rollout(&self, rollout_id: &str, now_ms: u64) -> Result<bool, StorageError>;
    async fn pause_rollout(
        &self,
        _rollout_id: &str,
        _batch: u32,
        _now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        Err(StorageError::Unsupported("atomic rollout pause"))
    }

    /// Atomically retire the rollout and unsent work. Return its attempt ids
    /// so the Hub can also discard any commands buffered in memory.
    async fn cancel_rollout(
        &self,
        rollout_id: &str,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError>;
    async fn update_rollout_target(&self, update: RolloutTargetUpdate) -> Result<(), StorageError>;
    async fn get_config_version_content(
        &self,
        config_version_id: &str,
    ) -> Result<Option<String>, StorageError>;
    async fn recover_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError>;
    async fn list_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError>;
    async fn create_config_approval_request(
        &self,
        request: ConfigApprovalRequest,
    ) -> Result<(), StorageError>;
    async fn get_config_approval_request(
        &self,
        request_id: &str,
    ) -> Result<Option<ConfigApprovalRequest>, StorageError>;
    async fn list_config_approval_requests(
        &self,
        status: Option<&str>,
    ) -> Result<Vec<ConfigApprovalRequest>, StorageError>;
    /// Optimistic CAS reserving the decision: applies only while the request
    /// is still `pending`. Returns false on a lost race (decision already
    /// taken or the request expired out of `pending`).
    async fn begin_decide_config_approval_request(
        &self,
        request_id: &str,
        status: &str,
        approver_id: &str,
        decided_at_ms: u64,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError>;
    /// `approving` → `approved`, recording the rollout the approval created.
    async fn complete_config_approval_request(
        &self,
        request_id: &str,
        rollout_id: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError>;
    /// `approving` → `pending` after a failed rollout creation; the request
    /// stays retryable and the failure reason is recorded.
    async fn reset_config_approval_request(
        &self,
        request_id: &str,
        failure_note: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError>;
    /// The rollout an approval already created for this correlation id, if
    /// any — the adoption lookup that keeps a crash from creating two.
    async fn find_rollout_by_correlation(
        &self,
        correlation_id: &str,
    ) -> Result<Option<RolloutRecord>, StorageError>;
    /// Expire overdue pending requests, resolve stuck `approving` rows, and
    /// prune terminal requests under age/count bounds. Never removes
    /// pending or approving rows. Returns the number of rows written.
    async fn sweep_config_approval_requests(
        &self,
        now_ms: u64,
        terminal_older_than_ms: u64,
        max_retained: usize,
    ) -> Result<usize, StorageError>;
    async fn count_config_approval_requests(&self, status: &str) -> Result<usize, StorageError>;
    async fn upsert_job_upgrade(&self, record: JobUpgradeRecord) -> Result<(), StorageError>;
    /// Optimistically-concurrent mutation of an existing orchestration row:
    /// the mutable columns apply only while the row still holds
    /// `expected_phase`. Returns false (no error) when the phase moved, so
    /// the caller can treat it as a lost race instead of a storage fault.
    async fn transition_job_upgrade(
        &self,
        record: JobUpgradeRecord,
        expected_phase: &str,
    ) -> Result<bool, StorageError>;
    async fn get_job_upgrade(
        &self,
        upgrade_id: &str,
    ) -> Result<Option<JobUpgradeRecord>, StorageError>;
    async fn recover_job_upgrades(&self) -> Result<Vec<JobUpgradeRecord>, StorageError>;
    async fn list_job_upgrades(&self, job_id: &str) -> Result<Vec<JobUpgradeRecord>, StorageError>;
    async fn prune_job_upgrades(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError>;
    async fn upsert_operation(&self, operation: PersistedOperation) -> Result<(), StorageError>;
    async fn get_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<PersistedOperation>, StorageError>;
    async fn list_operations(
        &self,
        node_id: Option<&str>,
    ) -> Result<Vec<PersistedOperation>, StorageError>;
    async fn list_job_start_operations(
        &self,
        resource_id: &str,
    ) -> Result<Vec<PersistedOperation>, StorageError>;
    async fn upsert_job(&self, mut job: JobRecord) -> Result<JobRecord, StorageError>;
    /// Upsert with the initiating principal of this mutation, persisted so a
    /// dispatch deferred to reconciliation keeps its attribution.
    async fn upsert_job_attributed(
        &self,
        job: JobRecord,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError>;
    async fn update_job_with_expected_generation(
        &self,
        mut job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, StorageError>;
    /// Generation-fenced replacement that also records the mutation's actor,
    /// so the generation this write creates is never dispatched under an
    /// earlier requester.
    async fn update_job_with_expected_generation_attributed(
        &self,
        job: JobRecord,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError>;
    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StorageError>;
    /// Initiating principal of the Job's latest accepted desired-state
    /// mutation, used to attribute dispatch deferred to reconciliation.
    async fn job_requested_by(&self, job_id: &str) -> Result<Option<String>, StorageError>;
    /// The Job record and its requester from one atomic read, so a deferred
    /// dispatch can never pair a generation with another mutation's actor.
    async fn job_dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, StorageError>;
    async fn upsert_job_version(&self, record: JobVersionRecord) -> Result<(), StorageError>;
    async fn list_job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, StorageError>;
    async fn list_jobs(&self) -> Result<Vec<JobRecord>, StorageError>;
    #[allow(clippy::too_many_arguments)]
    async fn update_job(
        &self,
        job_id: &str,
        desired_state: Option<&str>,
        observed_state: Option<&str>,
        convergence: Option<&str>,
        generation: Option<u64>,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError>;
    #[allow(clippy::too_many_arguments)]
    async fn update_job_observation(
        &self,
        job_id: &str,
        observed_state: &str,
        convergence: &str,
        generation: u64,
        expected_generation: u64,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError>;
    async fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, StorageError>;
    async fn update_job_desired_state_attributed(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError>;
    /// CAS-guarded mutation of the durable pause state machine: guarded by
    /// `(expected_generation, expected_phase)`, optionally bumping the
    /// generation. Returns `None` when the Job does not exist,
    /// `GenerationConflict`/`JobPauseConflict` when the guard did not match.
    async fn update_job_pause(
        &self,
        job_id: &str,
        update: JobPauseUpdate,
    ) -> Result<Option<JobRecord>, StorageError>;

    // ---- managed identity (cp_users / cp_credentials / cp_sessions) ----
    async fn list_users(&self) -> Result<Vec<UserRecord>, StorageError>;
    async fn get_user(&self, user_id: &str) -> Result<Option<UserRecord>, StorageError>;
    async fn get_user_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<Option<UserRecord>, StorageError>;
    async fn create_user(&self, user: UserRecord) -> Result<UserRecord, StorageError>;
    async fn upsert_user(&self, user: UserRecord) -> Result<UserRecord, StorageError>;
    async fn delete_user(&self, user_id: &str) -> Result<bool, StorageError>;
    async fn bump_user_tokens_valid_after(
        &self,
        user_id: &str,
        valid_after_ms: u64,
    ) -> Result<Option<UserRecord>, StorageError>;
    async fn list_credentials(&self, user_id: &str) -> Result<Vec<CredentialRecord>, StorageError>;
    async fn get_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialRecord>, StorageError>;
    async fn create_credential(&self, record: CredentialRecord) -> Result<bool, StorageError>;
    async fn revoke_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError>;
    /// Atomically create `record` and revoke the previous credential.
    async fn rotate_credential(
        &self,
        record: CredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError>;
    async fn list_node_credentials(
        &self,
        node_id: &str,
    ) -> Result<Vec<NodeCredentialRecord>, StorageError>;
    async fn get_node_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<NodeCredentialRecord>, StorageError>;
    async fn count_active_node_credentials(
        &self,
        node_id: &str,
        now_ms: u64,
    ) -> Result<usize, StorageError>;
    async fn create_node_credential(
        &self,
        record: NodeCredentialRecord,
    ) -> Result<bool, StorageError>;
    async fn revoke_node_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<Option<(NodeCredentialRecord, bool)>, StorageError>;
    async fn rotate_node_credential(
        &self,
        record: NodeCredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError>;
    async fn list_job_edge_secrets(&self) -> Result<Vec<JobEdgeSecretRecord>, StorageError>;
    async fn upsert_job_edge_secrets(
        &self,
        job_id: &str,
        generation: u64,
        records: Vec<JobEdgeSecretRecord>,
    ) -> Result<bool, StorageError>;
    async fn delete_job_edge_secrets(&self, job_id: &str) -> Result<(), StorageError>;
    async fn get_session(&self, session_hash: &str) -> Result<Option<SessionRecord>, StorageError>;
    async fn upsert_session(&self, record: SessionRecord) -> Result<bool, StorageError>;
    async fn delete_session(&self, session_hash: &str) -> Result<bool, StorageError>;
    async fn delete_user_sessions(&self, user_id: &str) -> Result<usize, StorageError>;
    async fn delete_sessions_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<usize, StorageError>;
    async fn prune_sessions(&self, now_ms: u64) -> Result<usize, StorageError>;
    async fn upsert_job_checkpoint(&self, record: JobCheckpointRecord) -> Result<(), StorageError>;
    async fn list_job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError>;
    async fn delete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
    ) -> Result<(), StorageError>;
    async fn try_acquire_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseAcquire, StorageError>;
    async fn renew_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseRenew, StorageError>;
    async fn release_hub_lease(&self, holder: &str, now_ms: u64) -> Result<bool, StorageError>;
    /// Full lease row; `None` when no row exists (HA disabled).
    async fn hub_lease_snapshot(&self) -> Result<Option<HubLeaseSnapshot>, StorageError>;
    /// Current lease epoch for write fencing. `None` = no lease row (HA
    /// disabled): fenced commands pass through unchanged.
    async fn current_lease_epoch(&self) -> Result<Option<u64>, StorageError>;
    /// Begin a write fence for `claimed_epoch`, serialized against lease
    /// takeovers for the duration of the fenced mutation: PostgreSQL holds
    /// a `FOR SHARE` row lock on the lease until `end_write_fence`;
    /// SQLite holds an open `BEGIN IMMEDIATE` transaction. A stale claim
    /// errors without side effects; no lease row passes without holding a
    /// lock. This closes the check-then-write window a competing Hub
    /// process could otherwise interleave a takeover through.
    async fn begin_write_fence(&self, claimed_epoch: u64) -> Result<WriteFence, StorageError>;
    /// Commit/release the fence begun by `begin_write_fence`.
    async fn end_write_fence(&self) -> Result<(), StorageError>;
}

#[derive(Clone)]
pub enum ControlPlaneStore {
    Sqlite(SqliteBackend),
    Postgres(postgres::PostgresBackend),
}

impl ControlPlaneStore {
    async fn pin_periodic_checkpoint(
        &self,
        job_id: &str,
        generation: u64,
        checkpoint_id: &str,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.with_connection(|connection| {
                Ok(connection.execute(
                    PIN_PERIODIC_CHECKPOINT,
                    rusqlite::params![job_id, generation, checkpoint_id, now_ms()],
                )? == 1)
            }),
            Self::Postgres(backend) => {
                backend
                    .pin_periodic_checkpoint(job_id, generation, checkpoint_id)
                    .await
            }
        }
    }

    async fn job_overview_commands(
        &self,
        job_id: &str,
    ) -> Result<Vec<(String, String)>, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.job_overview_commands(job_id),
            Self::Postgres(backend) => backend.job_overview_commands(job_id).await,
        }
    }

    async fn job_overview_cuts(
        &self,
        job_id: &str,
        version: u64,
        format: u32,
        pin: Option<&str>,
        policy_kind: &str,
        restore: Option<&str>,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                backend.job_overview_cuts(job_id, version, format, pin, policy_kind, restore)
            }
            Self::Postgres(backend) => {
                backend
                    .job_overview_cuts(job_id, version, format, pin, policy_kind, restore)
                    .await
            }
        }
    }

    pub fn in_memory() -> Result<Self, StorageError> {
        Ok(Self::Sqlite(SqliteBackend::in_memory()?))
    }

    /// Contract-test backend selector: SQLite in-memory normally; when
    /// `ARKFLOW_TEST_POSTGRES_URL` points at a live server, the label gets a
    /// dedicated database (dropped and recreated) so parallel contract tests
    /// stay isolated while exercising the Postgres code paths.
    #[cfg(test)]
    pub async fn contract(label: &str) -> ControlPlaneStore {
        match std::env::var("ARKFLOW_TEST_POSTGRES_URL") {
            Ok(_) => ControlPlaneStore::open(&contract_database_url(label).await)
                .await
                .unwrap(),
            Err(_) => ControlPlaneStore::in_memory().unwrap(),
        }
    }
}

/// Create (or recreate) a dedicated Postgres database for a contract test
/// and return the full URL to it. Panics without a live server: callers are
/// gated on `ARKFLOW_TEST_POSTGRES_URL` first.
#[cfg(test)]
#[allow(clippy::await_holding_lock)] // the admin lock intentionally spans the awaits (test helper)
pub(crate) async fn contract_database_url(label: &str) -> String {
    use sqlx::Connection as _;
    // CREATE/DROP DATABASE cannot run while other sessions touch template1;
    // serialize the admin phase process-wide so parallel tests queue here.
    // The guard intentionally spans the awaits: holding the lock across the
    // admin session's lifetime is exactly the serialization we need (test
    // helper only; the pool size is one admin connection at a time).
    static ADMIN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = ADMIN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // A label can be requested more than once per test run (a fixture
    // helper plus the test body); each request gets its own database so a
    // recreate never drops a database another holder still uses.
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let base = std::env::var("ARKFLOW_TEST_POSTGRES_URL").unwrap();
    let suffix: String = label
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(50)
        .collect();
    let db = format!("ct_{suffix}_{sequence}");
    let mut admin = sqlx::PgConnection::connect(&base).await.unwrap();
    // FORCE drops concurrent connections from a previously aborted run.
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {db} WITH (FORCE)"
    )))
    .execute(&mut admin)
    .await;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db}")))
        .execute(&mut admin)
        .await
        .unwrap();
    drop(admin);
    // Swap the database name in "scheme://authority/dbname".
    let pos = base.find("://").map(|p| p + 3).unwrap_or(0);
    let after = &base[pos..];
    match after.find('/') {
        Some(i) => format!("{}{}/{db}", &base[..pos], &after[..i]),
        None => format!("{}/{db}", base.trim_end_matches('/')),
    }
}

impl ControlPlaneStore {
    /// Open a backend by storage value: `postgres://` / `postgresql://` URLs
    /// select PostgreSQL (with a startup connectivity probe); anything else
    /// is treated as a SQLite file path exactly as before.
    pub async fn open(value: impl AsRef<str>) -> Result<Self, StorageError> {
        let value = value.as_ref();
        if let Some(rest) = value
            .strip_prefix("postgres://")
            .or_else(|| value.strip_prefix("postgresql://"))
        {
            let url = format!("postgres://{rest}");
            Ok(Self::Postgres(postgres::PostgresBackend::open(&url).await?))
        } else {
            Ok(Self::Sqlite(SqliteBackend::open(value)?))
        }
    }

    /// SQLite-only introspection helper used by tests to seed and inspect
    /// schema state directly.
    pub fn with_connection<T>(
        &self,
        operation: impl FnOnce(&rusqlite::Connection) -> Result<T, rusqlite::Error>,
    ) -> Result<T, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.with_connection(operation),
            Self::Postgres(_) => Err(StorageError::Unsupported(
                "with_connection is SQLite-only; use the storage contract",
            )),
        }
    }

    /// SQLite-only schema introspection used by tests.
    pub fn table_exists(&self, name: &str) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.table_exists(name),
            Self::Postgres(_) => Ok(true),
        }
    }

    /// SQLite-only schema introspection used by tests.
    pub fn index_exists(&self, name: &str) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.index_exists(name),
            Self::Postgres(_) => Ok(true),
        }
    }

    /// SQLite-only transaction helper used by tests to stage multi-statement
    /// fixture writes atomically.
    pub fn immediate_transaction<T>(
        &self,
        operation: impl FnOnce(&rusqlite::Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        match self {
            Self::Sqlite(backend) => backend.immediate_transaction(operation),
            Self::Postgres(_) => Err(StorageError::Unsupported(
                "immediate_transaction is SQLite-only; use the storage contract",
            )),
        }
    }

    /// SQLite-source backup: `VACUUM INTO` a consistent single-file snapshot
    /// through the storage actor (the caller sends this as an actor command,
    /// so no other command can interleave), then strip the lease row and
    /// verify the per-table counts captured in the same lock window.
    /// PostgreSQL sources never send this command — they take the
    /// transactional copy path (`table_copier::backup_postgres_to_sqlite`).
    pub async fn backup_sqlite(
        &self,
        to_path: &str,
    ) -> Result<table_copier::CopyReport, StorageError> {
        let backend = match self {
            Self::Sqlite(backend) => backend,
            Self::Postgres(_) => {
                return Err(StorageError::Unsupported(
                    "SQLite-source backup runs on the storage actor; PostgreSQL sources use the transactional copy path",
                ));
            }
        };
        // One lock window holds the source counts and the VACUUM INTO: the
        // actor serializes every command, so no in-process write can
        // interleave between capturing the counts and copying the database.
        // (A separate process writing the same file is possible for a
        // cross-process backup against a live Hub; the verification then
        // fails closed and the operator retries while writes are quiesced.)
        // Cleanup only ever removes a file THIS call created: the method is
        // public, so a caller may pass a pre-existing path it does not want
        // deleted on failure.
        let pre_existing = std::path::Path::new(to_path).exists();
        let outcome = backend.with_connection(|connection| {
            let mut expected = Vec::new();
            for table in table_copier::TABLE_ORDER {
                let count: i64 =
                    connection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })?;
                expected.push((table.to_string(), count as usize));
            }
            connection.execute("VACUUM INTO ?1", [to_path])?;
            Ok(expected)
        });
        let result =
            outcome.and_then(|expected| table_copier::finalize_sqlite_snapshot(to_path, expected));
        match result {
            Ok(report) => Ok(report),
            Err(error) => {
                if !pre_existing {
                    // A failed backup must not leave a partial snapshot
                    // behind that a retry would then refuse to overwrite.
                    let _ = std::fs::remove_file(to_path);
                }
                Err(error)
            }
        }
    }
}

#[async_trait]
impl StorageBackend for ControlPlaneStore {
    async fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::set_desired(backend, mutation).await,
            Self::Postgres(backend) => StorageBackend::set_desired(backend, mutation).await,
        }
    }
    async fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_node(backend, mutation).await,
            Self::Postgres(backend) => StorageBackend::upsert_node(backend, mutation).await,
        }
    }
    async fn reset_observed_cursors(&self, node_id: &str) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::reset_observed_cursors(backend, node_id).await,
            Self::Postgres(backend) => {
                StorageBackend::reset_observed_cursors(backend, node_id).await
            }
        }
    }
    async fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::set_node_maintenance(backend, mutation, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::set_node_maintenance(backend, mutation, now_ms).await
            }
        }
    }
    async fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_node_maintenance(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::get_node_maintenance(backend, node_id).await,
        }
    }
    async fn id_sequence_floor(&self) -> Result<u64, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::id_sequence_floor(backend).await,
            Self::Postgres(backend) => StorageBackend::id_sequence_floor(backend).await,
        }
    }
    async fn intent_counter_floor(&self) -> Result<u64, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::intent_counter_floor(backend).await,
            Self::Postgres(backend) => StorageBackend::intent_counter_floor(backend).await,
        }
    }
    async fn replace_node_labels(
        &self,
        mutation: NodeLabelsMutation,
        now_ms: u64,
    ) -> Result<Option<BTreeMap<String, String>>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::replace_node_labels(backend, mutation, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::replace_node_labels(backend, mutation, now_ms).await
            }
        }
    }
    async fn get_node_labels(
        &self,
        node_id: &str,
    ) -> Result<Option<BTreeMap<String, String>>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_node_labels(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::get_node_labels(backend, node_id).await,
        }
    }
    async fn list_node_labels(
        &self,
    ) -> Result<Vec<(String, std::collections::BTreeMap<String, String>)>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_node_labels(backend).await,
            Self::Postgres(backend) => StorageBackend::list_node_labels(backend).await,
        }
    }
    async fn replace_webhooks(
        &self,
        mutation: WebhookSetMutation,
        now_ms: u64,
    ) -> Result<Vec<String>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::replace_webhooks(backend, mutation, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::replace_webhooks(backend, mutation, now_ms).await
            }
        }
    }
    async fn list_webhooks(&self) -> Result<Vec<WebhookSubscription>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_webhooks(backend).await,
            Self::Postgres(backend) => StorageBackend::list_webhooks(backend).await,
        }
    }
    async fn pause_webhook(
        &self,
        webhook_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::pause_webhook(backend, webhook_id, reason, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::pause_webhook(backend, webhook_id, reason, now_ms).await
            }
        }
    }
    async fn operational_aggregates(
        &self,
        now_ms: u64,
    ) -> Result<OperationalAggregates, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::operational_aggregates(backend, now_ms).await,
            Self::Postgres(backend) => {
                StorageBackend::operational_aggregates(backend, now_ms).await
            }
        }
    }
    async fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::claim_outbox(backend, worker_id, now_ms).await,
            Self::Postgres(backend) => {
                StorageBackend::claim_outbox(backend, worker_id, now_ms).await
            }
        }
    }
    async fn get_desired(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<DesiredRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_desired(backend, node_id, stream_id).await,
            Self::Postgres(backend) => {
                StorageBackend::get_desired(backend, node_id, stream_id).await
            }
        }
    }
    async fn stream_startup_rows(
        &self,
        node_id: &str,
    ) -> Result<Vec<StreamStartupRow>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::stream_startup_rows(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::stream_startup_rows(backend, node_id).await,
        }
    }
    async fn get_intent(&self, intent_id: &str) -> Result<Option<IntentRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_intent(backend, intent_id).await,
            Self::Postgres(backend) => StorageBackend::get_intent(backend, intent_id).await,
        }
    }
    async fn list_intents(&self, node_id: Option<&str>) -> Result<Vec<IntentRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_intents(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::list_intents(backend, node_id).await,
        }
    }
    async fn recover_reconciliation(&self, now_ms: u64) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::recover_reconciliation(backend, now_ms).await,
            Self::Postgres(backend) => {
                StorageBackend::recover_reconciliation(backend, now_ms).await
            }
        }
    }
    async fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::wake_node(backend, node_id, now_ms).await,
            Self::Postgres(backend) => StorageBackend::wake_node(backend, node_id, now_ms).await,
        }
    }
    async fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_events(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::list_events(backend, node_id).await,
        }
    }
    async fn prune_events(&self, retain: usize) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::prune_events(backend, retain).await,
            Self::Postgres(backend) => StorageBackend::prune_events(backend, retain).await,
        }
    }
    async fn prune_operation_history(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_operation_history(backend, older_than_ms, max_retained).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_operation_history(backend, older_than_ms, max_retained).await
            }
        }
    }
    async fn prune_job_checkpoint_records(
        &self,
        older_than_ms: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_job_checkpoint_records(backend, older_than_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_job_checkpoint_records(backend, older_than_ms).await
            }
        }
    }
    async fn prune_audit_events(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_audit_events(backend, older_than_ms, max_retained).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_audit_events(backend, older_than_ms, max_retained).await
            }
        }
    }
    async fn prune_processed_outbox(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_processed_outbox(backend, older_than_ms, max_retained).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_processed_outbox(backend, older_than_ms, max_retained).await
            }
        }
    }
    async fn prune_terminal_attempts(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_terminal_attempts(backend, older_than_ms, max_retained).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_terminal_attempts(backend, older_than_ms, max_retained).await
            }
        }
    }
    async fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::claim_attempt(backend, intent_id).await,
            Self::Postgres(backend) => StorageBackend::claim_attempt(backend, intent_id).await,
        }
    }
    async fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::complete_attempt(backend, attempt_id, state, failure_class).await
            }
            Self::Postgres(backend) => {
                StorageBackend::complete_attempt(backend, attempt_id, state, failure_class).await
            }
        }
    }
    async fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::mark_attempt_dispatched(backend, attempt_id, expires_at_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::mark_attempt_dispatched(backend, attempt_id, expires_at_ms).await
            }
        }
    }
    async fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::expire_attempts(backend, now_ms).await,
            Self::Postgres(backend) => StorageBackend::expire_attempts(backend, now_ms).await,
        }
    }
    async fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::record_observed(backend, mutation).await,
            Self::Postgres(backend) => StorageBackend::record_observed(backend, mutation).await,
        }
    }
    async fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::mark_outbox_processed(backend, outbox_id, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::mark_outbox_processed(backend, outbox_id, now_ms).await
            }
        }
    }
    async fn record_audit(&self, record: AuditRecord) -> Result<i64, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::record_audit(backend, record).await,
            Self::Postgres(backend) => StorageBackend::record_audit(backend, record).await,
        }
    }
    async fn list_audit(
        &self,
        resource_id: Option<&str>,
    ) -> Result<Vec<AuditRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_audit(backend, resource_id).await,
            Self::Postgres(backend) => StorageBackend::list_audit(backend, resource_id).await,
        }
    }
    async fn list_audit_filtered(
        &self,
        filter: AuditFilter,
    ) -> Result<Vec<AuditRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_audit_filtered(backend, filter).await,
            Self::Postgres(backend) => StorageBackend::list_audit_filtered(backend, filter).await,
        }
    }
    async fn create_rollout(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::create_rollout(backend, rollout, targets).await
            }
            Self::Postgres(backend) => {
                StorageBackend::create_rollout(backend, rollout, targets).await
            }
        }
    }
    async fn create_rollout_with_content(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
        content: &str,
        created_by: Option<&str>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::create_rollout_with_content(
                    backend, rollout, targets, content, created_by,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::create_rollout_with_content(
                    backend, rollout, targets, content, created_by,
                )
                .await
            }
        }
    }
    async fn get_rollout(&self, rollout_id: &str) -> Result<Option<RolloutRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_rollout(backend, rollout_id).await,
            Self::Postgres(backend) => StorageBackend::get_rollout(backend, rollout_id).await,
        }
    }
    async fn get_rollout_snapshot(
        &self,
        rollout_id: &str,
    ) -> Result<Option<RolloutSnapshot>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::get_rollout_snapshot(backend, rollout_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::get_rollout_snapshot(backend, rollout_id).await
            }
        }
    }
    async fn list_rollout_targets(
        &self,
        rollout_id: &str,
    ) -> Result<Vec<RolloutTargetRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::list_rollout_targets(backend, rollout_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::list_rollout_targets(backend, rollout_id).await
            }
        }
    }
    async fn matching_config_publications(
        &self,
        node_id: &str,
        version_id: Option<&str>,
    ) -> Result<Vec<AppliedConfigPublication>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::matching_config_publications(backend, node_id, version_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::matching_config_publications(backend, node_id, version_id).await
            }
        }
    }
    async fn update_rollout(
        &self,
        rollout_id: &str,
        state: &str,
        current_batch: u32,
        updated_at_ms: u64,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_rollout(
                    backend,
                    rollout_id,
                    state,
                    current_batch,
                    updated_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_rollout(
                    backend,
                    rollout_id,
                    state,
                    current_batch,
                    updated_at_ms,
                )
                .await
            }
        }
    }
    async fn resume_rollout(&self, rollout_id: &str, now_ms: u64) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::resume_rollout(backend, rollout_id, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::resume_rollout(backend, rollout_id, now_ms).await
            }
        }
    }
    async fn pause_rollout(
        &self,
        rollout_id: &str,
        batch: u32,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::pause_rollout(backend, rollout_id, batch, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::pause_rollout(backend, rollout_id, batch, now_ms).await
            }
        }
    }
    async fn cancel_rollout(
        &self,
        rollout_id: &str,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::cancel_rollout(backend, rollout_id, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::cancel_rollout(backend, rollout_id, now_ms).await
            }
        }
    }
    async fn update_rollout_target(&self, update: RolloutTargetUpdate) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::update_rollout_target(backend, update).await,
            Self::Postgres(backend) => StorageBackend::update_rollout_target(backend, update).await,
        }
    }
    async fn get_config_version_content(
        &self,
        config_version_id: &str,
    ) -> Result<Option<String>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::get_config_version_content(backend, config_version_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::get_config_version_content(backend, config_version_id).await
            }
        }
    }
    async fn recover_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::recover_rollouts(backend).await,
            Self::Postgres(backend) => StorageBackend::recover_rollouts(backend).await,
        }
    }
    async fn list_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_rollouts(backend).await,
            Self::Postgres(backend) => StorageBackend::list_rollouts(backend).await,
        }
    }
    async fn create_config_approval_request(
        &self,
        request: ConfigApprovalRequest,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::create_config_approval_request(backend, request).await
            }
            Self::Postgres(backend) => {
                StorageBackend::create_config_approval_request(backend, request).await
            }
        }
    }
    async fn get_config_approval_request(
        &self,
        request_id: &str,
    ) -> Result<Option<ConfigApprovalRequest>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::get_config_approval_request(backend, request_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::get_config_approval_request(backend, request_id).await
            }
        }
    }
    async fn list_config_approval_requests(
        &self,
        status: Option<&str>,
    ) -> Result<Vec<ConfigApprovalRequest>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::list_config_approval_requests(backend, status).await
            }
            Self::Postgres(backend) => {
                StorageBackend::list_config_approval_requests(backend, status).await
            }
        }
    }
    async fn begin_decide_config_approval_request(
        &self,
        request_id: &str,
        status: &str,
        approver_id: &str,
        decided_at_ms: u64,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::begin_decide_config_approval_request(
                    backend,
                    request_id,
                    status,
                    approver_id,
                    decided_at_ms,
                    updated_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::begin_decide_config_approval_request(
                    backend,
                    request_id,
                    status,
                    approver_id,
                    decided_at_ms,
                    updated_at_ms,
                )
                .await
            }
        }
    }
    async fn complete_config_approval_request(
        &self,
        request_id: &str,
        rollout_id: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::complete_config_approval_request(
                    backend,
                    request_id,
                    rollout_id,
                    updated_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::complete_config_approval_request(
                    backend,
                    request_id,
                    rollout_id,
                    updated_at_ms,
                )
                .await
            }
        }
    }
    async fn reset_config_approval_request(
        &self,
        request_id: &str,
        failure_note: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::reset_config_approval_request(
                    backend,
                    request_id,
                    failure_note,
                    updated_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::reset_config_approval_request(
                    backend,
                    request_id,
                    failure_note,
                    updated_at_ms,
                )
                .await
            }
        }
    }
    async fn find_rollout_by_correlation(
        &self,
        correlation_id: &str,
    ) -> Result<Option<RolloutRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::find_rollout_by_correlation(backend, correlation_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::find_rollout_by_correlation(backend, correlation_id).await
            }
        }
    }
    async fn sweep_config_approval_requests(
        &self,
        now_ms: u64,
        terminal_older_than_ms: u64,
        max_retained: usize,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::sweep_config_approval_requests(
                    backend,
                    now_ms,
                    terminal_older_than_ms,
                    max_retained,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::sweep_config_approval_requests(
                    backend,
                    now_ms,
                    terminal_older_than_ms,
                    max_retained,
                )
                .await
            }
        }
    }
    async fn count_config_approval_requests(&self, status: &str) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::count_config_approval_requests(backend, status).await
            }
            Self::Postgres(backend) => {
                StorageBackend::count_config_approval_requests(backend, status).await
            }
        }
    }
    async fn upsert_job_upgrade(&self, record: JobUpgradeRecord) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_job_upgrade(backend, record).await,
            Self::Postgres(backend) => StorageBackend::upsert_job_upgrade(backend, record).await,
        }
    }
    async fn transition_job_upgrade(
        &self,
        record: JobUpgradeRecord,
        expected_phase: &str,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::transition_job_upgrade(backend, record, expected_phase).await
            }
            Self::Postgres(backend) => {
                StorageBackend::transition_job_upgrade(backend, record, expected_phase).await
            }
        }
    }
    async fn get_job_upgrade(
        &self,
        upgrade_id: &str,
    ) -> Result<Option<JobUpgradeRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_job_upgrade(backend, upgrade_id).await,
            Self::Postgres(backend) => StorageBackend::get_job_upgrade(backend, upgrade_id).await,
        }
    }
    async fn recover_job_upgrades(&self) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::recover_job_upgrades(backend).await,
            Self::Postgres(backend) => StorageBackend::recover_job_upgrades(backend).await,
        }
    }
    async fn list_job_upgrades(&self, job_id: &str) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_job_upgrades(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::list_job_upgrades(backend, job_id).await,
        }
    }
    async fn prune_job_upgrades(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::prune_job_upgrades(backend, older_than_ms, max_retained).await
            }
            Self::Postgres(backend) => {
                StorageBackend::prune_job_upgrades(backend, older_than_ms, max_retained).await
            }
        }
    }
    async fn upsert_operation(&self, operation: PersistedOperation) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_operation(backend, operation).await,
            Self::Postgres(backend) => StorageBackend::upsert_operation(backend, operation).await,
        }
    }
    async fn get_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<PersistedOperation>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_operation(backend, operation_id).await,
            Self::Postgres(backend) => StorageBackend::get_operation(backend, operation_id).await,
        }
    }
    async fn list_operations(
        &self,
        node_id: Option<&str>,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_operations(backend, node_id).await,
            Self::Postgres(backend) => StorageBackend::list_operations(backend, node_id).await,
        }
    }
    async fn list_job_start_operations(
        &self,
        resource_id: &str,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::list_job_start_operations(backend, resource_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::list_job_start_operations(backend, resource_id).await
            }
        }
    }
    async fn upsert_job(&self, job: JobRecord) -> Result<JobRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_job(backend, job).await,
            Self::Postgres(backend) => StorageBackend::upsert_job(backend, job).await,
        }
    }
    async fn upsert_job_attributed(
        &self,
        job: JobRecord,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::upsert_job_attributed(backend, job, requested_by).await
            }
            Self::Postgres(backend) => {
                StorageBackend::upsert_job_attributed(backend, job, requested_by).await
            }
        }
    }
    async fn update_job_with_expected_generation(
        &self,
        job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_with_expected_generation(
                    backend,
                    job,
                    expected_generation,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_with_expected_generation(
                    backend,
                    job,
                    expected_generation,
                )
                .await
            }
        }
    }
    async fn update_job_with_expected_generation_attributed(
        &self,
        job: JobRecord,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_with_expected_generation_attributed(
                    backend,
                    job,
                    expected_generation,
                    requested_by,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_with_expected_generation_attributed(
                    backend,
                    job,
                    expected_generation,
                    requested_by,
                )
                .await
            }
        }
    }
    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_job(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::get_job(backend, job_id).await,
        }
    }
    async fn job_requested_by(&self, job_id: &str) -> Result<Option<String>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::job_requested_by(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::job_requested_by(backend, job_id).await,
        }
    }
    async fn job_dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::job_dispatch_snapshot(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::job_dispatch_snapshot(backend, job_id).await,
        }
    }
    async fn upsert_job_version(&self, record: JobVersionRecord) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_job_version(backend, record).await,
            Self::Postgres(backend) => StorageBackend::upsert_job_version(backend, record).await,
        }
    }
    async fn list_job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_job_versions(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::list_job_versions(backend, job_id).await,
        }
    }
    async fn list_jobs(&self) -> Result<Vec<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_jobs(backend).await,
            Self::Postgres(backend) => StorageBackend::list_jobs(backend).await,
        }
    }
    async fn update_job(
        &self,
        job_id: &str,
        desired_state: Option<&str>,
        observed_state: Option<&str>,
        convergence: Option<&str>,
        generation: Option<u64>,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job(
                    backend,
                    job_id,
                    desired_state,
                    observed_state,
                    convergence,
                    generation,
                    checkpoint_id,
                    last_error,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job(
                    backend,
                    job_id,
                    desired_state,
                    observed_state,
                    convergence,
                    generation,
                    checkpoint_id,
                    last_error,
                )
                .await
            }
        }
    }
    async fn update_job_observation(
        &self,
        job_id: &str,
        observed_state: &str,
        convergence: &str,
        generation: u64,
        expected_generation: u64,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_observation(
                    backend,
                    job_id,
                    observed_state,
                    convergence,
                    generation,
                    expected_generation,
                    checkpoint_id,
                    last_error,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_observation(
                    backend,
                    job_id,
                    observed_state,
                    convergence,
                    generation,
                    expected_generation,
                    checkpoint_id,
                    last_error,
                )
                .await
            }
        }
    }
    async fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_desired_state(
                    backend,
                    job_id,
                    desired_state,
                    expected_generation,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_desired_state(
                    backend,
                    job_id,
                    desired_state,
                    expected_generation,
                )
                .await
            }
        }
    }
    async fn update_job_desired_state_attributed(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_desired_state_attributed(
                    backend,
                    job_id,
                    desired_state,
                    expected_generation,
                    requested_by,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_desired_state_attributed(
                    backend,
                    job_id,
                    desired_state,
                    expected_generation,
                    requested_by,
                )
                .await
            }
        }
    }
    async fn update_job_pause(
        &self,
        job_id: &str,
        update: JobPauseUpdate,
    ) -> Result<Option<JobRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::update_job_pause(backend, job_id, update).await
            }
            Self::Postgres(backend) => {
                StorageBackend::update_job_pause(backend, job_id, update).await
            }
        }
    }

    async fn list_users(&self) -> Result<Vec<UserRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_users(backend).await,
            Self::Postgres(backend) => StorageBackend::list_users(backend).await,
        }
    }
    async fn get_user(&self, user_id: &str) -> Result<Option<UserRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_user(backend, user_id).await,
            Self::Postgres(backend) => StorageBackend::get_user(backend, user_id).await,
        }
    }
    async fn get_user_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<Option<UserRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::get_user_by_oidc_subject(backend, oidc_subject).await
            }
            Self::Postgres(backend) => {
                StorageBackend::get_user_by_oidc_subject(backend, oidc_subject).await
            }
        }
    }
    async fn create_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::create_user(backend, user).await,
            Self::Postgres(backend) => StorageBackend::create_user(backend, user).await,
        }
    }
    async fn upsert_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_user(backend, user).await,
            Self::Postgres(backend) => StorageBackend::upsert_user(backend, user).await,
        }
    }
    async fn delete_user(&self, user_id: &str) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::delete_user(backend, user_id).await,
            Self::Postgres(backend) => StorageBackend::delete_user(backend, user_id).await,
        }
    }
    async fn bump_user_tokens_valid_after(
        &self,
        user_id: &str,
        valid_after_ms: u64,
    ) -> Result<Option<UserRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::bump_user_tokens_valid_after(backend, user_id, valid_after_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::bump_user_tokens_valid_after(backend, user_id, valid_after_ms).await
            }
        }
    }
    async fn list_credentials(&self, user_id: &str) -> Result<Vec<CredentialRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_credentials(backend, user_id).await,
            Self::Postgres(backend) => StorageBackend::list_credentials(backend, user_id).await,
        }
    }
    async fn get_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_credential(backend, credential_id).await,
            Self::Postgres(backend) => StorageBackend::get_credential(backend, credential_id).await,
        }
    }
    async fn create_credential(&self, record: CredentialRecord) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::create_credential(backend, record).await,
            Self::Postgres(backend) => StorageBackend::create_credential(backend, record).await,
        }
    }
    async fn revoke_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::revoke_credential(backend, credential_id, revoked_at_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::revoke_credential(backend, credential_id, revoked_at_ms).await
            }
        }
    }
    async fn rotate_credential(
        &self,
        record: CredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::rotate_credential(
                    backend,
                    record,
                    previous_credential_id,
                    revoked_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::rotate_credential(
                    backend,
                    record,
                    previous_credential_id,
                    revoked_at_ms,
                )
                .await
            }
        }
    }
    async fn list_node_credentials(
        &self,
        node_id: &str,
    ) -> Result<Vec<NodeCredentialRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_node_credentials(backend, node_id).await,
            Self::Postgres(backend) => {
                StorageBackend::list_node_credentials(backend, node_id).await
            }
        }
    }
    async fn get_node_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<NodeCredentialRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::get_node_credential(backend, credential_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::get_node_credential(backend, credential_id).await
            }
        }
    }
    async fn count_active_node_credentials(
        &self,
        node_id: &str,
        now_ms: u64,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::count_active_node_credentials(backend, node_id, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::count_active_node_credentials(backend, node_id, now_ms).await
            }
        }
    }
    async fn create_node_credential(
        &self,
        record: NodeCredentialRecord,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::create_node_credential(backend, record).await,
            Self::Postgres(backend) => {
                StorageBackend::create_node_credential(backend, record).await
            }
        }
    }
    async fn revoke_node_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<Option<(NodeCredentialRecord, bool)>, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::revoke_node_credential(backend, credential_id, revoked_at_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::revoke_node_credential(backend, credential_id, revoked_at_ms).await
            }
        }
    }
    async fn rotate_node_credential(
        &self,
        record: NodeCredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::rotate_node_credential(
                    backend,
                    record,
                    previous_credential_id,
                    revoked_at_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::rotate_node_credential(
                    backend,
                    record,
                    previous_credential_id,
                    revoked_at_ms,
                )
                .await
            }
        }
    }
    async fn list_job_edge_secrets(&self) -> Result<Vec<JobEdgeSecretRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_job_edge_secrets(backend).await,
            Self::Postgres(backend) => StorageBackend::list_job_edge_secrets(backend).await,
        }
    }
    async fn upsert_job_edge_secrets(
        &self,
        job_id: &str,
        generation: u64,
        records: Vec<JobEdgeSecretRecord>,
    ) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::upsert_job_edge_secrets(backend, job_id, generation, records).await
            }
            Self::Postgres(backend) => {
                StorageBackend::upsert_job_edge_secrets(backend, job_id, generation, records).await
            }
        }
    }
    async fn delete_job_edge_secrets(&self, job_id: &str) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::delete_job_edge_secrets(backend, job_id).await,
            Self::Postgres(backend) => {
                StorageBackend::delete_job_edge_secrets(backend, job_id).await
            }
        }
    }
    async fn get_session(&self, session_hash: &str) -> Result<Option<SessionRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::get_session(backend, session_hash).await,
            Self::Postgres(backend) => StorageBackend::get_session(backend, session_hash).await,
        }
    }
    async fn upsert_session(&self, record: SessionRecord) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_session(backend, record).await,
            Self::Postgres(backend) => StorageBackend::upsert_session(backend, record).await,
        }
    }
    async fn delete_session(&self, session_hash: &str) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::delete_session(backend, session_hash).await,
            Self::Postgres(backend) => StorageBackend::delete_session(backend, session_hash).await,
        }
    }
    async fn delete_user_sessions(&self, user_id: &str) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::delete_user_sessions(backend, user_id).await,
            Self::Postgres(backend) => StorageBackend::delete_user_sessions(backend, user_id).await,
        }
    }
    async fn delete_sessions_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::delete_sessions_by_oidc_subject(backend, oidc_subject).await
            }
            Self::Postgres(backend) => {
                StorageBackend::delete_sessions_by_oidc_subject(backend, oidc_subject).await
            }
        }
    }
    async fn prune_sessions(&self, now_ms: u64) -> Result<usize, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::prune_sessions(backend, now_ms).await,
            Self::Postgres(backend) => StorageBackend::prune_sessions(backend, now_ms).await,
        }
    }
    async fn upsert_job_checkpoint(&self, record: JobCheckpointRecord) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::upsert_job_checkpoint(backend, record).await,
            Self::Postgres(backend) => StorageBackend::upsert_job_checkpoint(backend, record).await,
        }
    }
    async fn list_job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::list_job_checkpoints(backend, job_id).await,
            Self::Postgres(backend) => StorageBackend::list_job_checkpoints(backend, job_id).await,
        }
    }
    async fn delete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
    ) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::delete_job_checkpoint(backend, job_id, checkpoint_id).await
            }
            Self::Postgres(backend) => {
                StorageBackend::delete_job_checkpoint(backend, job_id, checkpoint_id).await
            }
        }
    }
    async fn try_acquire_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseAcquire, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::try_acquire_hub_lease(
                    backend,
                    holder,
                    advertise_url,
                    ttl_ms,
                    now_ms,
                )
                .await
            }
            Self::Postgres(backend) => {
                StorageBackend::try_acquire_hub_lease(
                    backend,
                    holder,
                    advertise_url,
                    ttl_ms,
                    now_ms,
                )
                .await
            }
        }
    }
    async fn renew_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseRenew, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::renew_hub_lease(backend, holder, advertise_url, ttl_ms, now_ms)
                    .await
            }
            Self::Postgres(backend) => {
                StorageBackend::renew_hub_lease(backend, holder, advertise_url, ttl_ms, now_ms)
                    .await
            }
        }
    }
    async fn hub_lease_snapshot(&self) -> Result<Option<HubLeaseSnapshot>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::hub_lease_snapshot(backend).await,
            Self::Postgres(backend) => StorageBackend::hub_lease_snapshot(backend).await,
        }
    }
    async fn release_hub_lease(&self, holder: &str, now_ms: u64) -> Result<bool, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::release_hub_lease(backend, holder, now_ms).await
            }
            Self::Postgres(backend) => {
                StorageBackend::release_hub_lease(backend, holder, now_ms).await
            }
        }
    }
    async fn current_lease_epoch(&self) -> Result<Option<u64>, StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::current_lease_epoch(backend).await,
            Self::Postgres(backend) => StorageBackend::current_lease_epoch(backend).await,
        }
    }
    async fn begin_write_fence(&self, claimed_epoch: u64) -> Result<WriteFence, StorageError> {
        match self {
            Self::Sqlite(backend) => {
                StorageBackend::begin_write_fence(backend, claimed_epoch).await
            }
            Self::Postgres(backend) => {
                StorageBackend::begin_write_fence(backend, claimed_epoch).await
            }
        }
    }
    async fn end_write_fence(&self) -> Result<(), StorageError> {
        match self {
            Self::Sqlite(backend) => StorageBackend::end_write_fence(backend).await,
            Self::Postgres(backend) => StorageBackend::end_write_fence(backend).await,
        }
    }
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Seed the intent counter above every `intent-{generation}-{counter}` id a
/// previous process persisted: the counter is global, so a fresh stream
/// generation can never collide with an existing durable row. Idempotent.
pub(crate) fn seed_intent_counter(floor: u64) {
    NEXT_ID.fetch_max(floor.saturating_add(1), Ordering::Relaxed);
}

fn now_ms() -> u64 {
    crate::hub::now_ms()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tests_upgrades;

#[cfg(test)]
mod job_storage_tests;
