//! Component schemas for `docs/reference/openapi.json`, hand-derived from
//! the Rust request/response types (red line: never invented — every field
//! mirrors the serde struct it describes; see the reconciliation test).
//!
//! Reused shapes live here so operation entries can `$ref` them; the names
//! surface as the docs-site workbench schema tree (`components.schemas`).

use serde_json::{json, Value};

/// `$ref` helper into `#/components/schemas`.
pub(super) fn sref(name: &str) -> Value {
    json!({"$ref": format!("#/components/schemas/{name}")})
}

/// `Page<T>` envelope (arkflow_core::control::Page) with a concrete item type.
pub(super) fn page(item: &str) -> Value {
    json!({
        "type": "object",
        "required": ["items", "page", "page_size", "total"],
        "properties": {
            "items": {"type": "array", "items": sref(item)},
            "page": {"type": "integer", "minimum": 1},
            "page_size": {"type": "integer", "minimum": 1, "maximum": 100},
            "total": {"type": "integer", "minimum": 0},
        }
    })
}

/// The standard error envelope (`arkflow_core::control::ApiError`). Optional
/// fields are omitted from responses when unset (`skip_serializing_if`).
pub(super) fn api_error() -> Value {
    json!({
        "type": "object",
        "required": ["code", "message"],
        "properties": {
            "code": {"type": "string", "description": "Stable machine-readable error code (snake_case)."},
            "message": {"type": "string", "description": "Human-readable cause; internal error-chain prefixes are stripped before output."},
            "field": {"type": "string", "description": "Offending field name, when the error is field-scoped."},
            "stream_id": {"type": "string"},
            "correlation_id": {"type": "string", "description": "Echoed from the x-correlation-id request header (or generated)."},
            "details": {"type": "object", "additionalProperties": true, "description": "Structured extras (e.g. generation conflicts)."}
        }
    })
}

/// The `principal` echo embedded in `/system` (`OperatorPrincipalEcho`).
fn principal_echo() -> Value {
    json!({
        "type": "object",
        "required": ["id", "roles", "actions"],
        "properties": {
            "id": {"type": "string"},
            "roles": {"type": "array", "items": {"type": "string"}},
            "actions": {"type": "array", "items": {"type": "string"}},
        }
    })
}

/// All component schemas, keyed by schema name. The reconciliation test
/// renders this map verbatim into `components.schemas`.
pub(super) fn components() -> Vec<(&'static str, Value)> {
    vec![
        ("ApiError", api_error()),
        ("OperatorPrincipalEcho", principal_echo()),
        (
            "SystemResource",
            // Local `SystemResource` + the `principal` echo the HTTP layer adds.
            json!({
                "type": "object",
                "required": ["id", "version", "state", "node_count", "stream_count", "active_operations", "capabilities"],
                "properties": {
                    "id": {"type": "string"},
                    "version": {"type": "string"},
                    "state": {"type": "string"},
                    "node_count": {"type": "integer"},
                    "stream_count": {"type": "integer"},
                    "active_operations": {"type": "integer"},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "principal": principal_echo(),
                }
            }),
        ),
        (
            "HubSystemResponse",
            // Hub `/system`: identity echo + conditional fleet visibility.
            json!({
                "type": "object",
                "required": ["id", "version", "state", "capabilities", "principal"],
                "properties": {
                    "id": {"type": "string", "const": "arkflow-control-hub"},
                    "version": {"type": "string"},
                    "state": {"type": "string"},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "principal": {"anyOf": [principal_echo(), {"type": "null"}]},
                    "node_count": {"type": "integer", "description": "Present when the principal can read nodes."},
                    "online_nodes": {"type": "integer", "description": "Present when the principal can read nodes."},
                    "ha": {"type": "object", "description": "Leadership summary, present when the principal can read nodes.",
                        "properties": {
                            "enabled": {"type": "boolean"},
                            "role": {"type": "string"},
                            "epoch": {"type": "integer"},
                            "transitions": {"type": "integer"},
                        }},
                }
            }),
        ),
        (
            "EngineStatus",
            json!({
                "type": "object",
                "required": ["version", "state", "uptime_seconds", "streams_total", "streams_running", "streams_failed", "approval_required"],
                "properties": {
                    "version": {"type": "string"},
                    "state": {"type": "string"},
                    "uptime_seconds": {"type": "integer"},
                    "streams_total": {"type": "integer"},
                    "streams_running": {"type": "integer"},
                    "streams_failed": {"type": "integer"},
                    "approval_required": {"type": "boolean"},
                }
            }),
        ),
        (
            "OperationalStatus",
            json!({
                "type": "object",
                "required": ["status", "ready", "recovered", "storage_ready", "reconciliation", "node_states", "maintenance_states", "intent_states", "convergence_states", "attempt_states", "failure_classes", "outbox_pending", "outbox_claimed", "stale_nodes", "active_attempts", "non_terminal_intents", "oldest_pending_age_seconds"],
                "properties": {
                    "status": {"type": "string"},
                    "ready": {"type": "boolean"},
                    "recovered": {"type": "boolean"},
                    "storage_ready": {"type": "boolean"},
                    "reconciliation": {"type": "object", "properties": {
                        "state": {"type": "string"},
                        "runs_total": {"type": "integer"},
                        "failures_total": {"type": "integer"},
                        "last_success_at_ms": {"type": ["integer", "null"]},
                        "last_error_at_ms": {"type": ["integer", "null"]},
                        "last_duration_ms": {"type": ["integer", "null"]},
                        "last_failure_class": {"type": ["string", "null"]},
                    }},
                    "node_states": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "maintenance_states": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "intent_states": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "convergence_states": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "attempt_states": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "failure_classes": {"type": "object", "additionalProperties": {"type": "integer"}},
                    "outbox_pending": {"type": "integer"},
                    "outbox_claimed": {"type": "integer"},
                    "stale_nodes": {"type": "integer"},
                    "active_attempts": {"type": "integer"},
                    "non_terminal_intents": {"type": "integer"},
                    "oldest_pending_age_seconds": {"type": ["integer", "null"]},
                }
            }),
        ),
        (
            "NodeResource",
            json!({
                "type": "object",
                "required": ["id", "role", "version", "state", "uptime_seconds", "capabilities", "streams_total", "streams_running", "streams_failed", "maintenance_state"],
                "properties": {
                    "id": {"type": "string"},
                    "role": {"type": "string"},
                    "version": {"type": "string"},
                    "state": {"type": "string"},
                    "uptime_seconds": {"type": "integer"},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "streams_total": {"type": "integer"},
                    "streams_running": {"type": "integer"},
                    "streams_failed": {"type": "integer"},
                    "maintenance_state": {"type": "string", "enum": ["active", "draining", "maintenance"]},
                }
            }),
        ),
        (
            "HubNode",
            json!({
                "type": "object",
                "required": ["id", "protocol_version", "version", "state", "capabilities", "last_seen_at_ms", "lease_expires_at_ms", "report_seq", "streams_total", "streams_running", "streams_failed", "maintenance_state", "labels"],
                "properties": {
                    "id": {"type": "string"},
                    "protocol_version": {"type": "string"},
                    "version": {"type": "string"},
                    "state": {"type": "string", "enum": ["online", "stale", "offline", "draining"]},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "last_seen_at_ms": {"type": "integer"},
                    "lease_expires_at_ms": {"type": "integer"},
                    "report_seq": {"type": "integer"},
                    "streams_total": {"type": "integer"},
                    "streams_running": {"type": "integer"},
                    "streams_failed": {"type": "integer"},
                    "maintenance_state": {"type": "string", "enum": ["active", "draining", "maintenance"]},
                    "data_address": {"type": "string"},
                    "data_plane_max_connections": {"type": "integer", "minimum": 0},
                    "labels": {"type": "object", "additionalProperties": {"type": "string"}},
                }
            }),
        ),
        (
            "StreamStatus",
            json!({
                "type": "object",
                "required": ["id", "state", "convergence", "retry_count", "started_at_ms", "last_error", "metrics"],
                "properties": {
                    "id": {"type": "string"},
                    "state": {"type": "string", "enum": ["created", "starting", "running", "stopping", "stopped", "failed", "restarting"]},
                    "desired_state": {"type": ["string", "null"], "enum": ["running", "stopped", null]},
                    "desired_generation": {"type": "integer"},
                    "desired_config_version": {"type": ["string", "null"]},
                    "observed_generation": {"type": ["integer", "null"]},
                    "observed_config_version": {"type": ["string", "null"]},
                    "convergence": {"type": "string", "enum": ["unknown", "pending", "applying", "in_sync", "degraded", "blocked"]},
                    "intent_id": {"type": ["string", "null"]},
                    "attempt_id": {"type": ["string", "null"]},
                    "last_completed_action_id": {"type": ["string", "null"]},
                    "retry_count": {"type": "integer"},
                    "next_retry_at_ms": {"type": ["integer", "null"]},
                    "transition_started_at_ms": {"type": ["integer", "null"]},
                    "active_operation_id": {"type": ["string", "null"]},
                    "node_id": {"type": ["string", "null"], "description": "Present on Hub-plane listings; injected per node report."},
                    "started_at_ms": {"type": ["integer", "null"]},
                    "last_error": {"anyOf": [sref("RuntimeErrorEvent"), {"type": "null"}]},
                    "metrics": sref("StreamMetricsSnapshot"),
                }
            }),
        ),
        (
            "RuntimeErrorEvent",
            json!({
                "type": "object",
                "required": ["occurred_at_ms", "stage", "message"],
                "properties": {
                    "occurred_at_ms": {"type": "integer"},
                    "stage": {"type": "string"},
                    "message": {"type": "string"},
                }
            }),
        ),
        (
            "StreamMetricsSnapshot",
            json!({
                "type": "object",
                "required": ["input_batches", "input_messages", "processing_errors", "output_batches", "output_messages", "input_errors", "input_reconnects", "output_errors", "restarts", "in_flight", "mean_latency_us", "checkpoint_duration_ms", "checkpoint_failures", "watermark_lag_ms", "late_events", "wal_flush_failures"],
                "properties": {
                    "input_batches": {"type": "integer"},
                    "input_messages": {"type": "integer"},
                    "processing_errors": {"type": "integer"},
                    "output_batches": {"type": "integer"},
                    "output_messages": {"type": "integer"},
                    "input_errors": {"type": "integer"},
                    "input_reconnects": {"type": "integer"},
                    "output_errors": {"type": "integer"},
                    "restarts": {"type": "integer"},
                    "kernel_chains": {"type": "object", "additionalProperties": {"type": "object"}},
                    "in_flight": {"type": "integer"},
                    "mean_latency_us": {"type": "integer"},
                    "checkpoint_duration_ms": {"type": "integer"},
                    "checkpoint_failures": {"type": "integer"},
                    "watermark_lag_ms": {"type": "integer"},
                    "late_events": {"type": "integer"},
                    "wal_flush_failures": {"type": "integer"},
                    "ai_requests_total": {"type": "integer"},
                    "ai_errors_total": {"type": "integer"},
                    "ai_tokens_in_total": {"type": "integer"},
                    "ai_tokens_out_total": {"type": "integer"},
                    "ai_latency_us_total": {"type": "integer"},
                    "ai_mean_latency_us": {"type": "integer"},
                    "ai_rate_limit_wait_us_total": {"type": "integer"},
                    "ai_circuit_rejected_total": {"type": "integer"},
                }
            }),
        ),
        (
            "OperationRecord",
            json!({
                "type": "object",
                "required": ["id", "operation", "resource_type", "resource_id", "state", "progress", "created_at_ms", "started_at_ms", "finished_at_ms", "correlation_id", "error", "result"],
                "properties": {
                    "id": {"type": "string"},
                    "operation": {"type": "string"},
                    "resource_type": {"type": "string"},
                    "resource_id": {"type": "string"},
                    "state": {"type": "string", "enum": ["queued", "running", "succeeded", "failed", "cancelled", "timed_out"]},
                    "progress": {"type": "integer", "minimum": 0, "maximum": 100},
                    "created_at_ms": {"type": "integer"},
                    "started_at_ms": {"type": ["integer", "null"]},
                    "finished_at_ms": {"type": ["integer", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "error": {"type": ["string", "null"]},
                    "result": {"type": ["object", "null"], "additionalProperties": {"type": "string"}},
                }
            }),
        ),
        (
            "HubOperation",
            json!({
                "type": "object",
                "required": ["id", "command_id", "node_id", "operation", "resource_id", "state", "progress", "created_at_ms"],
                "properties": {
                    "id": {"type": "string", "description": "Hub operation id (`hop-N`)."},
                    "actor": {"type": "string"},
                    "intent_id": {"type": "string"},
                    "command_id": {"type": "string"},
                    "node_id": {"type": "string"},
                    "operation": {"type": "string", "description": "Agent operation name (start, stop, restart, apply_configuration, job_checkpoint, ...)."},
                    "resource_id": {"type": "string"},
                    "checkpoint_id": {"type": ["string", "null"]},
                    "generation": {"type": "integer"},
                    "attempt_id": {"type": ["string", "null"]},
                    "config_version_id": {"type": ["string", "null"]},
                    "state": {"type": "string", "enum": ["queued", "dispatched", "acknowledged", "running", "succeeded", "failed", "timed_out", "node_unavailable", "cancelled", "superseded"]},
                    "progress": {"type": "integer", "minimum": 0, "maximum": 100},
                    "created_at_ms": {"type": "integer"},
                    "expires_at_ms": {"type": ["integer", "null"], "minimum": 0},
                    "dispatched_at_ms": {"type": ["integer", "null"]},
                    "acknowledged_at_ms": {"type": ["integer", "null"]},
                    "finished_at_ms": {"type": ["integer", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "error": {"type": ["string", "null"]},
                    "failure_class": {"type": ["string", "null"]},
                    "intent_state": {"type": ["string", "null"]},
                    "convergence_state": {"type": ["string", "null"]},
                    "retry_count": {"type": "integer"},
                    "next_retry_at_ms": {"type": ["integer", "null"]},
                    "superseded_by_intent_id": {"type": ["string", "null"]},
                    "superseded_generation": {"type": ["integer", "null"]},
                    "observed_generation": {"type": ["integer", "null"]},
                    "observed_state": {"type": ["string", "null"]},
                    "result": {"type": "object", "additionalProperties": true, "description": "Report payload of a read-only command (validation/diff)."},
                }
            }),
        ),
        (
            "ControlEvent",
            json!({
                "type": "object",
                "required": ["occurred_at_ms", "event_type", "stream_id", "outcome"],
                "properties": {
                    "occurred_at_ms": {"type": "integer"},
                    "event_type": {"type": "string"},
                    "stream_id": {"type": ["string", "null"]},
                    "outcome": {"type": "string"},
                    "message": {"type": ["string", "null"]},
                    "operation_id": {"type": "string"},
                    "correlation_id": {"type": "string"},
                    "actor": {"type": "string"},
                }
            }),
        ),
        (
            "HubEvent",
            json!({
                "type": "object",
                "required": ["node_id", "occurred_at_ms", "event_type", "stream_id", "outcome"],
                "properties": {
                    "event_id": {"type": "integer", "description": "Persisted replay cursor; absent on live-only events."},
                    "node_id": {"type": "string"},
                    "occurred_at_ms": {"type": "integer"},
                    "event_type": {"type": "string"},
                    "stream_id": {"type": ["string", "null"]},
                    "outcome": {"type": "string"},
                    "message": {"type": ["string", "null"]},
                    "operation_id": {"type": "string"},
                    "correlation_id": {"type": "string"},
                    "actor": {"type": "string"},
                }
            }),
        ),
        (
            "AuditRecord",
            json!({
                "type": "object",
                "required": ["event_id", "action", "resource_type", "outcome", "occurred_at_ms"],
                "properties": {
                    "event_id": {"type": "integer"},
                    "actor": {"type": ["string", "null"]},
                    "action": {"type": "string"},
                    "resource_type": {"type": "string"},
                    "resource_id": {"type": ["string", "null"]},
                    "node_id": {"type": ["string", "null"]},
                    "stream_id": {"type": ["string", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "outcome": {"type": "string"},
                    "failure_code": {"type": ["string", "null"]},
                    "message": {"type": ["string", "null"]},
                    "occurred_at_ms": {"type": "integer"},
                }
            }),
        ),
        (
            "ConfigVersion",
            json!({
                "type": "object",
                "required": ["id", "created_at_ms", "format"],
                "properties": {
                    "id": {"type": "string"},
                    "created_at_ms": {"type": "integer"},
                    "format": {"type": "string", "enum": ["yaml", "json", "toml"]},
                    "parent_id": {"type": "string"},
                }
            }),
        ),
        (
            "ConfigCandidate",
            json!({
                "type": "object",
                "required": ["format", "content"],
                "properties": {
                    "format": {"type": "string", "enum": ["yaml", "json", "toml"], "description": "Source format of `content`."},
                    "content": {"type": "string", "description": "The engine configuration document."},
                    "content_verbatim": {"type": "string", "description": "Hub dispatch only: pre-resolution text persisted by version storage (secret references stay verbatim)."}
                }
            }),
        ),
        (
            "ConfigValidationReport",
            json!({
                "type": "object",
                "required": ["valid", "errors"],
                "properties": {
                    "valid": {"type": "boolean"},
                    "errors": {"type": "array", "items": {"type": "object", "properties": {
                        "component": {"type": "string"},
                        "field": {"type": "string"},
                        "message": {"type": "string"},
                    }}},
                }
            }),
        ),
        (
            "ConfigurationDiffResponse",
            json!({
                "type": "object",
                "required": ["from", "to", "changed", "from_format", "to_format"],
                "properties": {
                    "from": {"type": "string", "description": "Base version id."},
                    "to": {"type": "string", "description": "Target version id."},
                    "changed": {"type": "boolean"},
                    "from_format": {"type": "string", "enum": ["yaml", "json", "toml"]},
                    "to_format": {"type": "string", "enum": ["yaml", "json", "toml"]},
                }
            }),
        ),
        (
            "ConfigurationApplyResponse",
            json!({
                "type": "object",
                "required": ["version", "affected_streams"],
                "properties": {
                    "version": sref("ConfigVersion"),
                    "affected_streams": {"type": "array", "items": {"type": "string"}, "description": "Stream ids hot-reconciled by the apply."},
                }
            }),
        ),
        (
            "ConfigurationRollbackResponse",
            json!({
                "type": "object",
                "required": ["rollback_from", "version", "affected_streams"],
                "properties": {
                    "rollback_from": {"type": "string"},
                    "version": sref("ConfigVersion"),
                    "affected_streams": {"type": "array", "items": {"type": "string"}},
                }
            }),
        ),
        (
            "SingleNodeRolloutResponse",
            // configuration.rs::single_node_rollout_response — the Hub's
            // single-target rollout shape for node configuration apply/rollback.
            json!({
                "type": "object",
                "required": ["rollout_id", "config_version_id", "config_version", "state", "batch_size", "current_batch", "total_targets", "created_at_ms", "updated_at_ms", "resource_type", "resource_id", "node_id", "intent_id", "generation", "desired_state", "convergence_state"],
                "properties": {
                    "rollout_id": {"type": "string"},
                    "config_version_id": {"type": "string"},
                    "config_version": {"type": "string"},
                    "state": {"type": "string"},
                    "batch_size": {"type": "integer"},
                    "current_batch": {"type": "integer"},
                    "total_targets": {"type": "integer"},
                    "actor": {"type": "string"},
                    "correlation_id": {"type": "string"},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                    "resource_type": {"type": "string", "const": "configuration"},
                    "resource_id": {"type": "string", "const": "__configuration__"},
                    "node_id": {"type": "string"},
                    "intent_id": {"type": "string"},
                    "generation": {"type": "integer"},
                    "desired_state": {"type": "string"},
                    "convergence_state": {"type": "string"},
                }
            }),
        ),
        (
            "RolloutRecord",
            json!({
                "type": "object",
                "required": ["rollout_id", "config_version_id", "state", "batch_size", "current_batch", "total_targets", "created_at_ms", "updated_at_ms"],
                "properties": {
                    "rollout_id": {"type": "string"},
                    "config_version_id": {"type": "string"},
                    "state": {"type": "string"},
                    "batch_size": {"type": "integer"},
                    "current_batch": {"type": "integer"},
                    "total_targets": {"type": "integer"},
                    "actor": {"type": ["string", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                    "revision": {"type": "string", "pattern": "^[0-9]+$", "description": "Monotonic revision of the persisted rollout and its targets; present on reads."},
                }
            }),
        ),
        (
            "RolloutTargetRecord",
            json!({
                "type": "object",
                "required": ["rollout_id", "node_id", "ordinal", "state", "updated_at_ms"],
                "properties": {
                    "rollout_id": {"type": "string"},
                    "node_id": {"type": "string"},
                    "ordinal": {"type": "integer"},
                    "state": {"type": "string"},
                    "attempt_id": {"type": ["string", "null"]},
                    "error": {"type": ["string", "null"]},
                    "observed_config_version": {"type": ["string", "null"]},
                    "updated_at_ms": {"type": "integer"},
                }
            }),
        ),
        (
            "ConfigApprovalRequest",
            json!({
                "type": "object",
                "required": ["request_id", "config_version_id", "targets", "batch_size", "requester_id", "status", "correlation_id", "expires_at_ms", "created_at_ms", "updated_at_ms"],
                "properties": {
                    "request_id": {"type": "string"},
                    "config_version_id": {"type": "string"},
                    "targets": {"type": "array", "items": {"type": "string"}},
                    "batch_size": {"type": "integer"},
                    "requester_id": {"type": "string"},
                    "status": {"type": "string", "enum": ["pending", "approving", "approved", "rejected", "expired"]},
                    "approver_id": {"type": ["string", "null"]},
                    "decided_at_ms": {"type": ["integer", "null"]},
                    "rollout_id": {"type": ["string", "null"]},
                    "correlation_id": {"type": "string"},
                    "expires_at_ms": {"type": "integer"},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                    "failure_note": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "JobRecord",
            // storage::JobRecord — secret fields inside spec_json are
            // redacted before any response leaves the Hub.
            json!({
                "type": "object",
                "required": ["job_id", "version", "spec_json", "desired_state", "observed_state", "convergence", "generation", "node_ids", "checkpoint_id", "last_error", "updated_at_ms"],
                "properties": {
                    "job_id": {"type": "string"},
                    "version": {"type": "integer", "description": "Monotonic Job version."},
                    "spec_json": {"type": "string", "description": "Persisted Job spec (secrets redacted on responses)."},
                    "desired_state": {"type": "string"},
                    "observed_state": {"type": "string"},
                    "convergence": {"type": "string"},
                    "generation": {"type": "integer", "description": "Optimistic-concurrency fence; mutations may pin it via If-Match."},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                    "checkpoint_id": {"type": ["string", "null"]},
                    "last_error": {"type": ["string", "null"]},
                    "updated_at_ms": {"type": "integer"},
                    "pause_phase": {"type": "string", "enum": ["capturing", "stopping", "paused", "resuming"]},
                    "pause_artifact_id": {"type": "string"},
                    "pause_prev_checkpoint_id": {"type": "string"},
                    "pause_retry_count": {"type": "integer"},
                    "paused_at_ms": {"type": "integer"},
                    "paused_by": {"type": "string"},
                }
            }),
        ),
        (
            "JobCheckpointRecord",
            json!({
                "type": "object",
                "required": ["job_id", "job_version", "checkpoint_id", "kind", "status", "format_version", "created_at_ms", "updated_at_ms"],
                "properties": {
                    "job_id": {"type": "string"},
                    "job_version": {"type": "integer"},
                    "checkpoint_id": {"type": "string"},
                    "kind": {"type": "string", "enum": ["checkpoint", "savepoint"]},
                    "status": {"type": "string"},
                    "manifest_uri": {"type": ["string", "null"]},
                    "format_version": {"type": "integer"},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                }
            }),
        ),
        (
            "JobUpgradeRecord",
            json!({
                "type": "object",
                "required": ["upgrade_id", "job_id", "from_version", "to_version", "phase", "phase_deadline_at_ms", "savepoint_retries", "verify_timeout_ms", "created_at_ms", "updated_at_ms"],
                "properties": {
                    "upgrade_id": {"type": "string"},
                    "job_id": {"type": "string"},
                    "from_version": {"type": "integer"},
                    "to_version": {"type": "integer"},
                    "phase": {"type": "string"},
                    "savepoint_id": {"type": ["string", "null"]},
                    "target_spec_json": {"type": "string", "description": "Persisted new spec (secrets redacted on responses)."},
                    "phase_deadline_at_ms": {"type": "integer"},
                    "savepoint_retries": {"type": "integer"},
                    "verify_timeout_ms": {"type": "integer"},
                    "actor": {"type": ["string", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "last_error": {"type": ["string", "null"]},
                    "paused_from": {"type": ["string", "null"]},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                }
            }),
        ),
        (
            "ValidateJobResponse",
            // jobs.rs::hub_validate_job response.
            json!({
                "type": "object",
                "required": ["valid", "plan", "required_capabilities", "nodes", "warnings"],
                "properties": {
                    "valid": {"type": "boolean"},
                    "plan": {"type": "object", "additionalProperties": true, "description": "Compiled JobPlan (redacted)."},
                    "required_capabilities": {"type": "array", "items": {"type": "string"}},
                    "nodes": {"type": "array", "items": {"type": "object", "required": ["node_id", "state", "capabilities", "compatible", "missing_capabilities"], "properties": {
                        "node_id": {"type": "string"},
                        "state": {"type": "string"},
                        "capabilities": {"type": "array", "items": {"type": "string"}},
                        "compatible": {"type": "boolean"},
                        "missing_capabilities": {"type": "array", "items": {"type": "string"}},
                    }}},
                    "warnings": {"type": "array", "items": {"type": "string"}},
                }
            }),
        ),
        (
            "JobOverviewTask",
            json!({
                "type": "object", "required": ["task_id", "node_id"],
                "properties": {
                    "task_id": {"type": "string"},
                    "node_id": {"type": ["string", "null"], "description": "Expected owner. Null if placement is not established."}
                }
            }),
        ),
        (
            "JobStopNodeGroup",
            json!({
                "type":"object", "required":["node_ids","total"],
                "properties":{
                    "node_ids":{"type":"array","items":{"type":"string"},"maxItems":16},
                    "total":{"type":"integer","minimum":0}
                }
            }),
        ),
        (
            "JobOverview",
            json!({
                "type": "object",
                "required": ["job_id", "version", "generation", "desired_state", "as_of_ms", "status", "reason", "expected_tasks", "observed_tasks", "confirmed_tasks", "pending_tasks", "latest_checkpoint", "timeline", "timeline_truncated"],
                "properties": {
                    "job_id": {"type":"string"}, "version":{"type":"integer"}, "generation":{"type":"integer"},
                    "desired_state": {"type":"string"}, "as_of_ms": {"type":"integer"},
                    "status": {"type":"string", "enum":["accepted","starting","recovering","running","unknown","stale","degraded","failed","stopping","stopped","pausing","paused"], "description":"Running requires fresh, uniquely owned, versioned task reports after successful current starts; zero traffic is valid. A heartbeat alone cannot renew this evidence."},
                    "reason": {"type":"string", "description":"Stable explanation code, not a raw Agent error. recovery_confirmed means task coverage after starts targeting the same cut, not output reconciliation or delivery guarantees.", "enum":["awaiting_dispatch","start_in_progress","awaiting_task_reports","recovery_required","restoring_checkpoint","tasks_confirmed","recovery_confirmed","no_task_evidence","unversioned_report","placement_unknown","state_unknown","report_expired","generation_mismatch","incomplete_coverage","conflicting_ownership","node_unavailable","command_failed","recovery_blocked","job_failed","stop_in_progress","stop_waiting_for_node","stop_confirmed","pause_in_progress","pause_confirmed"]},
                    "expected_tasks": {"type":"integer","minimum":0},
                    "observed_tasks": {"type":"integer","minimum":0},
                    "confirmed_tasks": {"type":"array","items":sref("JobOverviewTask")},
                    "pending_tasks": {"type":"array","items":sref("JobOverviewTask")},
                    "stop_confirmation": {
                        "type":"object",
                        "description":"Optional stop receipts and unconfirmed execution nodes from reconciliation. Lease expiry is not a stop receipt.",
                        "required":["confirmed","awaiting_ack","awaiting_node"],
                        "properties":{
                            "confirmed":sref("JobStopNodeGroup"),
                            "awaiting_ack":sref("JobStopNodeGroup"),
                            "awaiting_node":sref("JobStopNodeGroup")
                        }
                    },
                    "latest_checkpoint": {
                        "type":["object","null"], "description":"Latest completed compatible record of this Job version. Not a guarantee that its backing files remain accessible.",
                        "required":["checkpoint_id","kind","completed_at_ms"],
                        "properties":{"checkpoint_id":{"type":"string"},"kind":{"type":"string","enum":["checkpoint","savepoint"]},"completed_at_ms":{"type":"integer"}}
                    },
                    "timeline_truncated": {"type":"boolean", "description":"Additional retained items were omitted by the response limit. History can also age out at the source."},
                    "timeline": {
                        "type":"array", "maxItems":40,
                        "description":"Newest first. Retained command snapshots, recovery fences and completed cuts, not a complete transition log. An empty list means no such records remain.",
                        "items": {
                            "type":"object", "required":["id","at_ms","generation","kind","node_id","checkpoint_id","state"],
                            "properties":{
                                "id":{"type":"string"}, "at_ms":{"type":"integer"},
                                "generation":{"type":["integer","null"],"description":"Null when a completed cut has no unambiguous retained generation."},
                                "kind":{"type":"string","enum":["job_start","job_restart","job_stop","recovery_required","checkpoint_completed","savepoint_completed"]},
                                "node_id":{"type":["string","null"]}, "checkpoint_id":{"type":["string","null"]},
                                "state":{"type":"string","enum":["queued","dispatched","acknowledged","running","succeeded","failed","timed_out","node_unavailable","cancelled","superseded","completed"]}
                            }
                        }
                    }
                }
            }),
        ),
        (
            "JobDetailResponse",
            // jobs.rs::hub_job_detail payload.
            json!({
                "type": "object",
                "required": ["job", "plan", "tasks", "nodes", "operations", "checkpoints", "active_upgrade", "metrics"],
                "properties": {
                    "job": sref("JobRecord"),
                    "plan": {"type": "object", "additionalProperties": true, "description": "Compiled JobPlan (redacted)."},
                    "tasks": {"type": "array", "items": {"type": "object", "additionalProperties": true}},
                    "nodes": {"type": "array", "items": sref("HubNode")},
                    "operations": {"type": "array", "items": sref("HubOperation")},
                    "checkpoints": {"type": "array", "items": sref("JobCheckpointRecord")},
                    "active_upgrade": {"anyOf": [sref("JobUpgradeRecord"), {"type": "null"}], "description": "The running orchestration with target_spec_json omitted."},
                    "metrics": {"type": "object", "additionalProperties": true},
                }
            }),
        ),
        (
            "JobUpgradeResponse",
            // jobs.rs accepted-upgrade payload (stopped and atomic modes).
            json!({
                "type": "object",
                "required": ["upgrade_id", "state", "savepoint_id", "job"],
                "properties": {
                    "upgrade_id": {"type": "string"},
                    "state": {"type": "string", "description": "Orchestration phase (e.g. pending_recovery)."},
                    "savepoint_id": {"type": ["string", "null"]},
                    "job": sref("JobRecord"),
                }
            }),
        ),
        (
            "JobPlanResponse",
            json!({
                "type": "object",
                "required": ["job_id", "version", "plan"],
                "properties": {
                    "job_id": {"type": "string"},
                    "version": {"type": "integer"},
                    "plan": {"type": "object", "additionalProperties": true, "description": "Compiled JobPlan (redacted)."},
                }
            }),
        ),
        (
            "UserResponse",
            json!({
                "type": "object",
                "required": ["user_id", "display_name", "role", "scopes", "disabled", "tokens_valid_after_ms", "created_at_ms", "updated_at_ms"],
                "properties": {
                    "user_id": {"type": "string"},
                    "display_name": {"type": "string"},
                    "role": {"type": "string"},
                    "scopes": {"type": "array", "items": {"type": "object", "required": ["resource_type"], "properties": {
                        "resource_type": {"type": "string"},
                        "resource_id": {"type": "string"},
                        "actions": {"type": "array", "items": {"type": "string"}},
                    }}},
                    "disabled": {"type": "boolean"},
                    "oidc_subject": {"type": ["string", "null"]},
                    "tokens_valid_after_ms": {"type": "integer"},
                    "created_at_ms": {"type": "integer"},
                    "updated_at_ms": {"type": "integer"},
                }
            }),
        ),
        (
            "CredentialView",
            json!({
                "type": "object",
                "required": ["credential_id", "label", "created_at_ms"],
                "properties": {
                    "credential_id": {"type": "string"},
                    "label": {"type": "string"},
                    "created_at_ms": {"type": "integer"},
                    "expires_at_ms": {"type": ["integer", "null"], "minimum": 0},
                    "last_used_at_ms": {"type": ["integer", "null"]},
                    "revoked_at_ms": {"type": ["integer", "null"]},
                }
            }),
        ),
        (
            "IssuedCredentialResponse",
            json!({
                "type": "object",
                "required": ["credential", "token"],
                "properties": {
                    "credential": sref("CredentialView"),
                    "token": {"type": "string", "description": "Plaintext token; returned exactly once at issuance/rotation."},
                }
            }),
        ),
        (
            "NodeCredentialView",
            json!({
                "type": "object",
                "required": ["credential_id", "node_id", "label", "created_at_ms"],
                "properties": {
                    "credential_id": {"type": "string"},
                    "node_id": {"type": "string"},
                    "label": {"type": "string"},
                    "created_at_ms": {"type": "integer"},
                    "expires_at_ms": {"type": ["integer", "null"], "minimum": 0},
                    "last_used_at_ms": {"type": ["integer", "null"]},
                    "revoked_at_ms": {"type": ["integer", "null"]},
                }
            }),
        ),
        (
            "IssuedNodeCredentialResponse",
            json!({
                "type": "object",
                "required": ["credential", "token"],
                "properties": {
                    "credential": sref("NodeCredentialView"),
                    "token": {"type": "string", "description": "Plaintext per-node token (arkn_<credential_id>_<secret>); returned exactly once."},
                }
            }),
        ),
        (
            "WebhookSubscriptionResponse",
            json!({
                "type": "object",
                "required": ["id", "url", "event_types", "enabled", "created_at_ms", "has_secret"],
                "properties": {
                    "id": {"type": "string"},
                    "url": {"type": "string"},
                    "event_types": {"type": "array", "items": {"type": "string"}},
                    "enabled": {"type": "boolean"},
                    "created_by": {"type": ["string", "null"]},
                    "created_at_ms": {"type": "integer"},
                    "has_secret": {"type": "boolean", "description": "True when a signing secret is configured; the value itself never leaves the Hub."},
                }
            }),
        ),
        (
            "WebhookTestOutcome",
            json!({
                "type": "object",
                "required": ["delivered"],
                "properties": {
                    "delivered": {"type": "boolean"},
                    "status": {"type": "integer", "description": "HTTP status of the delivery attempt, when it completed."},
                    "error": {"type": "string"},
                }
            }),
        ),
        (
            "AcceptedIntentResponse",
            json!({
                "type": "object",
                "required": ["operation_id", "intent_id", "node_id", "stream_id", "generation", "desired_state", "intent_state", "convergence"],
                "properties": {
                    "operation_id": {"type": "string"},
                    "intent_id": {"type": "string"},
                    "node_id": {"type": "string"},
                    "stream_id": {"type": "string"},
                    "generation": {"type": "integer"},
                    "desired_state": {"type": "string"},
                    "config_version": {"type": ["string", "null"]},
                    "action_id": {"type": ["string", "null"]},
                    "intent_state": {"type": "string"},
                    "convergence": {"type": "string"},
                }
            }),
        ),
        (
            "AgentCommand",
            json!({
                "type": "object",
                "required": ["id", "operation_id", "node_id", "operation", "resource_id", "expires_at_ms", "required_capabilities"],
                "properties": {
                    "id": {"type": "string"},
                    "operation_id": {"type": "string"},
                    "node_id": {"type": "string"},
                    "operation": {"type": "string"},
                    "resource_id": {"type": "string"},
                    "expires_at_ms": {"type": "integer"},
                    "generation": {"type": "integer"},
                    "action_id": {"type": ["string", "null"]},
                    "config_version_id": {"type": ["string", "null"]},
                    "attempt_id": {"type": ["string", "null"]},
                    "rollout_id": {"type": ["string", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "payload": {"type": ["object", "null"], "additionalProperties": true},
                    "required_capabilities": {"type": "array", "items": {"type": "string"}},
                }
            }),
        ),
        (
            "RegisterRequest",
            json!({
                "type": "object",
                "required": ["node_id", "node_token"],
                "properties": {
                    "node_id": {"type": "string"},
                    "node_token": {"type": "string", "description": "Shared bootstrap credential (or per-node credential once enrolled)."},
                    "protocol_version": {"type": "string"},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "boot_id": {"type": ["string", "null"]},
                    "data_address": {"type": ["string", "null"]},
                    "data_plane_max_connections": {"type": "integer", "minimum": 0},
                }
            }),
        ),
        (
            "RegisterResponse",
            json!({
                "type": "object",
                "required": ["node_id", "session_token", "lease_ttl_ms", "poll_interval_ms", "protocol_version"],
                "properties": {
                    "node_id": {"type": "string"},
                    "session_token": {"type": "string"},
                    "session_ttl_ms": {"type": "integer"},
                    "lease_ttl_ms": {"type": "integer"},
                    "poll_interval_ms": {"type": "integer"},
                    "protocol_version": {"type": "string"},
                    "node_credential": {"type": "string", "description": "Minted once during initial bootstrap enrollment on a durable Hub."},
                    "stream_startup": {
                        "type": "object",
                        "description": "Durable startup baseline, present only for a cold Agent advertising managed_stream_startup. Response must not be cached.",
                        "properties": {
                            "configuration": {"type": ["object", "null"]},
                            "targets": {"type": "object", "additionalProperties": {"type": "object"}}
                        }
                    },
                }
            }),
        ),
        (
            "HeartbeatRequest",
            json!({
                "type": "object",
                "required": ["node_id", "session_token", "state"],
                "properties": {
                    "node_id": {"type": "string"},
                    "session_token": {"type": "string"},
                    "state": {"type": "string"},
                    "protocol_version": {"type": ["string", "null"]},
                    "software_version": {"type": ["string", "null"]},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "rollout_id": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "JobObservationRequest",
            json!({
                "type": "object",
                "required": ["node_id", "session_token", "job_id", "generation", "state"],
                "properties": {
                    "node_id": {"type": "string"},
                    "session_token": {"type": "string"},
                    "job_id": {"type": "string"},
                    "generation": {"type": "integer"},
                    "state": {"type": "string"},
                    "error": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "NodeReport",
            json!({
                "type": "object",
                "required": ["node_id", "session_token", "version", "state"],
                "properties": {
                    "node_id": {"type": "string"},
                    "session_token": {"type": "string"},
                    "version": {"type": "string"},
                    "state": {"type": "string"},
                    "capabilities": {"type": "array", "items": {"type": "string"}},
                    "streams": {"type": "array", "items": sref("StreamStatus")},
                    "operations": {"type": "array", "items": sref("OperationRecord")},
                    "events": {"type": "array", "items": sref("ControlEvent")},
                    "metrics": {"type": "object", "additionalProperties": {"type": "number"}},
                    "jobs": {"type": "object", "additionalProperties": {"type": "object"}, "description": "Per-Job kernel metric snapshots."},
                    "configuration": {"type": ["object", "null"], "additionalProperties": true},
                    "configuration_version": {"type": ["string", "null"]},
                    "config_versions": {"type": "array", "items": sref("ConfigVersion")},
                    "job_tasks": {"type": "object", "additionalProperties": {"type": "array", "items": {"type": "string"}}},
                    "job_task_identities": {
                        "description": "Optional job id to live execution identity for the exact reported task set. Only sequenced reports from the active boot can confirm readiness.",
                        "type": "object",
                        "additionalProperties": {
                            "type": "object", "required": ["version", "generation"],
                            "properties": {"version": {"type": "integer", "minimum": 0}, "generation": {"type": "integer", "minimum": 0}}
                        }
                    },
                    "boot_id": {"type": ["string", "null"]},
                    "report_seq": {"type": "integer"},
                    "connected_hub": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "CommandResult",
            json!({
                "type": "object",
                "required": ["command_id", "operation_id", "state", "progress"],
                "properties": {
                    "command_id": {"type": "string"},
                    "operation_id": {"type": "string"},
                    "state": {"type": "string", "enum": ["queued", "dispatched", "acknowledged", "running", "succeeded", "failed", "timed_out", "node_unavailable", "cancelled", "superseded"]},
                    "progress": {"type": "integer", "minimum": 0, "maximum": 100},
                    "error": {"type": ["string", "null"]},
                    "correlation_id": {"type": ["string", "null"]},
                    "generation": {"type": "integer"},
                    "observed_generation": {"type": ["integer", "null"]},
                    "action_id": {"type": ["string", "null"]},
                    "failure_class": {"type": ["string", "null"]},
                    "config_version_id": {"type": ["string", "null"]},
                    "rollout_id": {"type": ["string", "null"]},
                    "observed_checkpoint_id": {"type": ["string", "null"]},
                    "checkpoint_manifest_uri": {"type": ["string", "null"]},
                    "result": {"type": "object", "additionalProperties": true, "description": "Read-only command report (validation/diff)."},
                }
            }),
        ),
        (
            "AiChatRequest",
            json!({
                "type": "object",
                "required": ["messages"],
                "properties": {
                    "messages": {"type": "array", "items": {"type": "object", "required": ["role", "content"], "properties": {
                        "role": {"type": "string"},
                        "content": {"type": "string"},
                    }}},
                    "context": {"type": ["object", "null"], "properties": {
                        "page": {"type": ["string", "null"]},
                        "node_id": {"type": ["string", "null"]},
                        "job_id": {"type": ["string", "null"]},
                        "stream_id": {"type": ["string", "null"]},
                        "draft_format": {"type": ["string", "null"]},
                        "draft_content": {"type": ["string", "null"]},
                        "error_summary": {"type": ["string", "null"]},
                    }},
                }
            }),
        ),
        (
            "OidcStatusResponse",
            // diagnostics.rs hub_oidc_status payload.
            json!({
                "type": "object",
                "required": ["login_enabled", "authenticated"],
                "properties": {
                    "login_enabled": {"type": "boolean"},
                    "authenticated": {"type": "boolean"},
                    "principal": {"anyOf": [{"type": "object", "properties": {
                        "id": {"type": "string"},
                        "roles": {"type": "array", "items": {"type": "string"}},
                    }}, {"type": "null"}]},
                }
            }),
        ),
        (
            "NodeLabelsResponse",
            json!({
                "type": "object",
                "required": ["node_id", "labels"],
                "properties": {
                    "node_id": {"type": "string"},
                    "labels": {"type": "object", "additionalProperties": {"type": "string"}},
                }
            }),
        ),
        (
            "RevokedResponse",
            json!({"type": "object", "required": ["revoked"], "properties": {"revoked": {"type": "boolean"}}}),
        ),
        (
            "RevokedTokensResponse",
            json!({
                "type": "object",
                "required": ["revoked_sessions"],
                "properties": {"revoked_sessions": {"type": "integer"}}
            }),
        ),
        // ---- request types referenced by operation bodies ----
        (
            "CreateJobRequest",
            json!({
                "type": "object",
                "required": ["spec"],
                "properties": {
                    "spec": {"type": "object", "additionalProperties": true, "description": "The JobSpec document."},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                    "desired_state": {"type": "string", "enum": ["running", "stopped"], "default": "stopped"},
                }
            }),
        ),
        (
            "ValidateJobRequest",
            json!({
                "type": "object",
                "required": ["spec"],
                "properties": {
                    "spec": {"type": "object", "additionalProperties": true, "description": "The JobSpec document."},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                }
            }),
        ),
        (
            "JobUpgradeRequest",
            json!({
                "type": "object",
                "required": ["spec", "expected_generation"],
                "properties": {
                    "spec": {"type": "object", "additionalProperties": true},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                    "expected_generation": {"type": "integer", "minimum": 0, "description": "Optimistic-concurrency fence read from the Job."},
                    "mode": {"type": ["string", "null"], "enum": ["stopped", "atomic", null]},
                    "savepoint_id": {"type": ["string", "null"], "description": "Required for the stopped mode; the atomic mode takes its own savepoint."},
                    "verify_timeout_ms": {"type": "integer", "minimum": 0, "default": 0, "description": "0 selects the default verification timeout."},
                }
            }),
        ),
        (
            "JobUpgradeActionRequest",
            json!({
                "type": "object",
                "required": ["action"],
                "properties": {"action": {"type": "string", "enum": ["pause", "resume", "cancel", "rollback"]}}
            }),
        ),
        (
            "JobDesiredStateRequest",
            json!({
                "type": "object",
                "required": ["state"],
                "properties": {"state": {"type": "string", "enum": ["running", "stopped", "paused"]}}
            }),
        ),
        (
            "DesiredStateRequest",
            json!({
                "type": "object",
                "required": ["state"],
                "properties": {
                    "state": {"type": "string", "enum": ["running", "stopped"]},
                    "config_version": {"type": ["string", "null"]},
                    "action_id": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "RestartActionRequest",
            json!({
                "type": "object",
                "properties": {"action_id": {"type": "string"}}
            }),
        ),
        (
            "CreateRolloutRequest",
            json!({
                "type": "object",
                "required": ["config_version"],
                "properties": {
                    "config_version": {"type": "string"},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                    "batch_size": {"type": "integer", "minimum": 0, "default": 1},
                    "target_selector": {"type": ["object", "null"], "additionalProperties": {"type": "string"}, "description": "Label selector resolved once at request time; mutually exclusive with node_ids."},
                }
            }),
        ),
        (
            "SubmitApprovalRequest",
            json!({
                "type": "object",
                "required": ["config_version"],
                "properties": {
                    "config_version": {"type": "string"},
                    "node_ids": {"type": "array", "items": {"type": "string"}},
                    "batch_size": {"type": "integer", "minimum": 0, "default": 1},
                    "target_selector": {"type": ["object", "null"], "additionalProperties": {"type": "string"}},
                }
            }),
        ),
        (
            "ApprovalDecisionRequest",
            json!({
                "type": "object",
                "required": ["decision"],
                "properties": {
                    "decision": {"type": "string", "enum": ["approve", "reject"]},
                    "note": {"type": "string"},
                }
            }),
        ),
        (
            "RolloutActionRequest",
            json!({
                "type": "object",
                "required": ["action"],
                "properties": {
                    "action": {"type": "string", "description": "pause, resume, cancel, or rollback (rollback requires config_version)."},
                    "config_version": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "CreateUserRequest",
            json!({
                "type": "object",
                "required": ["user_id", "role"],
                "properties": {
                    "user_id": {"type": "string"},
                    "display_name": {"type": "string"},
                    "role": {"type": "string"},
                    "scopes": {"type": "array", "items": {"type": "object", "required": ["resource_type"], "properties": {
                        "resource_type": {"type": "string"},
                        "resource_id": {"type": "string"},
                        "actions": {"type": "array", "items": {"type": "string"}},
                    }}},
                    "oidc_subject": {"type": "string"},
                }
            }),
        ),
        (
            "UpdateUserRequest",
            json!({
                "type": "object",
                "description": "At least one field must be provided; an empty oidc_subject clears the binding.",
                "properties": {
                    "display_name": {"type": ["string", "null"]},
                    "role": {"type": ["string", "null"]},
                    "scopes": {"type": ["array", "null"], "items": {"type": "object", "required": ["resource_type"], "properties": {
                        "resource_type": {"type": "string"},
                        "resource_id": {"type": "string"},
                        "actions": {"type": "array", "items": {"type": "string"}},
                    }}},
                    "disabled": {"type": ["boolean", "null"]},
                    "oidc_subject": {"type": ["string", "null"]},
                }
            }),
        ),
        (
            "CreateCredentialRequest",
            json!({
                "type": "object",
                "properties": {
                    "label": {"type": ["string", "null"]},
                    "expires_at_ms": {"type": ["integer", "null"], "minimum": 0},
                }
            }),
        ),
        (
            "CreateNodeCredentialRequest",
            json!({
                "type": "object",
                "properties": {
                    "label": {"type": ["string", "null"]},
                    "expires_at_ms": {"type": ["integer", "null"], "minimum": 0},
                }
            }),
        ),
        (
            "ReplaceLabelsRequest",
            json!({
                "type": "object",
                "required": ["labels"],
                "properties": {"labels": {"type": "object", "additionalProperties": {"type": "string"}, "description": "The submitted map becomes the node's complete label set."}}
            }),
        ),
        (
            "ReplaceWebhooksRequest",
            json!({
                "type": "object",
                "properties": {
                    "subscriptions": {"type": "array", "items": {"type": "object", "required": ["id", "url"], "properties": {
                        "id": {"type": "string"},
                        "url": {"type": "string"},
                        "event_types": {"type": "array", "items": {"type": "string"}},
                        "enabled": {"type": "boolean"},
                        "secret": {"type": "string", "description": "Write-only: responses never echo it."},
                    }}},
                }
            }),
        ),
        (
            "WebhookSubscriptionsResponse",
            json!({
                "type": "object",
                "required": ["subscriptions"],
                "properties": {"subscriptions": {"type": "array", "items": sref("WebhookSubscriptionResponse")}}
            }),
        ),
        (
            "HubMetricsResponse",
            // diagnostics.rs hub_metrics payload.
            json!({
                "type": "object",
                "required": ["items", "aggregate"],
                "properties": {
                    "items": {"type": "array", "items": {"type": "object", "properties": {
                        "node_id": {"type": "string"},
                        "metrics": {"type": "object", "additionalProperties": {"type": "number"}},
                    }}},
                    "aggregate": {"type": "object", "additionalProperties": {"type": "number"}},
                }
            }),
        ),
    ]
}
