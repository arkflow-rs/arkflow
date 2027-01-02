//! Shared control-plane data types.
//!
//! This module intentionally contains serializable snapshots and command
//! results only. Runtime supervision remains separate so the HTTP layer can
//! consume stable data without owning Stream internals.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Operator-controlled mode for a compute node.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeMaintenanceState {
    #[default]
    Active,
    Draining,
    Maintenance,
}

/// Bounded health of the Hub's reconciliation loop.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReconciliationHealth {
    pub state: String,
    pub runs_total: u64,
    pub failures_total: u64,
    pub last_success_at_ms: Option<u64>,
    pub last_error_at_ms: Option<u64>,
    pub last_duration_ms: Option<u64>,
    pub last_failure_class: Option<String>,
}

/// Safe operational snapshot used by JSON diagnostics and metric rendering.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OperationalStatus {
    pub status: String,
    pub ready: bool,
    pub recovered: bool,
    pub storage_ready: bool,
    pub reconciliation: ReconciliationHealth,
    pub node_states: BTreeMap<String, u64>,
    pub maintenance_states: BTreeMap<String, u64>,
    pub intent_states: BTreeMap<String, u64>,
    pub convergence_states: BTreeMap<String, u64>,
    pub attempt_states: BTreeMap<String, u64>,
    pub failure_classes: BTreeMap<String, u64>,
    pub outbox_pending: u64,
    pub outbox_claimed: u64,
    pub stale_nodes: u64,
    pub active_attempts: u64,
    pub non_terminal_intents: u64,
    pub oldest_pending_age_seconds: Option<u64>,
}

/// Lifecycle state of a configured Stream runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamState {
    Created,
    Starting,
    Running,
    Stopping,
    Stopped,
    Failed,
    Restarting,
}

/// A bounded recent runtime error.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeErrorEvent {
    pub occurred_at_ms: u64,
    pub stage: String,
    pub message: String,
}

/// Runtime counters exposed by the control API and metrics endpoint.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StreamMetricsSnapshot {
    pub input_batches: u64,
    pub input_messages: u64,
    pub processing_errors: u64,
    pub output_batches: u64,
    pub output_messages: u64,
    pub input_errors: u64,
    pub input_reconnects: u64,
    pub output_errors: u64,
    pub restarts: u64,
    #[serde(default)]
    pub kernel_chains: BTreeMap<String, crate::executor::metrics::ChainMetricsSnapshot>,
    #[serde(default)]
    pub in_flight: u64,
    #[serde(default)]
    pub mean_latency_us: u64,
    #[serde(default)]
    pub checkpoint_duration_ms: u64,
    #[serde(default)]
    pub checkpoint_failures: u64,
    #[serde(default)]
    pub watermark_lag_ms: u64,
    #[serde(default)]
    pub late_events: u64,
    /// Error-sink write retries taken under the DLQ retry budget.
    /// `serde(default)` keeps older control-plane payloads decodable.
    #[serde(default)]
    pub dlq_sink_retries: u64,
    /// Cumulative background-flush failures of the Stream's input WAL
    /// (0 when durability is disabled). `serde(default)` keeps older
    /// control-plane payloads decodable.
    #[serde(default)]
    pub wal_flush_failures: u64,
    /// Aggregated logical AI calls across `kernel_chains`.
    #[serde(default)]
    pub ai_requests_total: u64,
    /// Aggregated terminal AI call failures across `kernel_chains`.
    #[serde(default)]
    pub ai_errors_total: u64,
    /// Aggregated input tokens consumed by AI calls across `kernel_chains`.
    #[serde(default)]
    pub ai_tokens_in_total: u64,
    /// Aggregated output tokens produced by AI calls across `kernel_chains`.
    #[serde(default)]
    pub ai_tokens_out_total: u64,
    /// Aggregated end-to-end AI call latency in microseconds across `kernel_chains`.
    #[serde(default)]
    pub ai_latency_us_total: u64,
    /// Mean end-to-end AI call latency in microseconds (`ai_latency_us_total / ai_requests_total`, 0 when no requests).
    #[serde(default)]
    pub ai_mean_latency_us: u64,
    /// Aggregated AI rate-limit / token-budget wait time in microseconds across `kernel_chains`.
    #[serde(default)]
    pub ai_rate_limit_wait_us_total: u64,
    /// Aggregated AI circuit-breaker rejections across `kernel_chains`.
    #[serde(default)]
    pub ai_circuit_rejected_total: u64,
}

/// Public snapshot for one Stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamStatus {
    pub id: String,
    pub state: StreamState,
    #[serde(default)]
    pub desired_state: Option<DesiredState>,
    #[serde(default)]
    pub desired_generation: u64,
    #[serde(default)]
    pub desired_config_version: Option<String>,
    #[serde(default)]
    pub observed_generation: Option<u64>,
    #[serde(default)]
    pub observed_config_version: Option<String>,
    #[serde(default)]
    pub convergence: ConvergenceState,
    #[serde(default)]
    pub intent_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub last_completed_action_id: Option<String>,
    #[serde(default)]
    pub retry_count: u32,
    #[serde(default)]
    pub next_retry_at_ms: Option<u64>,
    #[serde(default)]
    pub transition_started_at_ms: Option<u64>,
    #[serde(default)]
    pub active_operation_id: Option<String>,
    #[serde(default)]
    pub node_id: Option<String>,
    pub started_at_ms: Option<u64>,
    pub last_error: Option<RuntimeErrorEvent>,
    pub metrics: StreamMetricsSnapshot,
}

/// State requested by an operator or configuration reconciliation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    Running,
    #[default]
    Stopped,
}

/// Whether a resource's observed state has converged to its desired state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConvergenceState {
    #[default]
    Unknown,
    Pending,
    Applying,
    InSync,
    Degraded,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub page: usize,
    pub page_size: usize,
    pub total: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeResource {
    pub id: String,
    pub role: String,
    pub version: String,
    pub state: String,
    pub uptime_seconds: u64,
    pub capabilities: Vec<String>,
    pub streams_total: usize,
    pub streams_running: usize,
    pub streams_failed: usize,
    #[serde(default)]
    pub maintenance_state: NodeMaintenanceState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemResource {
    pub id: String,
    pub version: String,
    pub state: String,
    pub node_count: usize,
    pub stream_count: usize,
    pub active_operations: usize,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    TimedOut,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationRecord {
    pub id: String,
    pub operation: String,
    pub resource_type: String,
    pub resource_id: String,
    pub state: OperationState,
    pub progress: u8,
    pub created_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub finished_at_ms: Option<u64>,
    pub correlation_id: Option<String>,
    pub error: Option<String>,
    pub result: Option<BTreeMap<String, String>>,
}

/// Process-level control-plane status.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineStatus {
    pub version: String,
    pub state: String,
    pub uptime_seconds: u64,
    pub streams_total: usize,
    pub streams_running: usize,
    pub streams_failed: usize,
    /// Whether the configuration approval gate is enabled on this Hub (see
    /// `configuration-approval`); absent (false) on older binaries. The
    /// Console uses it to switch the publish flow to submit-for-approval.
    #[serde(default)]
    pub approval_required: bool,
}

/// Standard JSON error payload for control-plane routes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// Lifecycle or operational event retained for console polling.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlEvent {
    pub occurred_at_ms: u64,
    pub event_type: String,
    pub stream_id: Option<String>,
    pub outcome: String,
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_types_use_stable_wire_names() {
        assert_eq!(
            serde_json::to_string(&StreamState::Restarting).unwrap(),
            "\"restarting\""
        );

        let error = ApiError {
            code: "not_found".into(),
            message: "missing".into(),
            field: None,
            stream_id: Some("orders".into()),
            correlation_id: None,
            details: None,
        };
        let value = serde_json::to_value(error).unwrap();
        assert_eq!(value["stream_id"], "orders");
        assert!(value.get("field").is_none());
    }
}
