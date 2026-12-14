//! The per-operation OpenAPI registry: real request/response schemas and
//! examples for every versioned control-plane operation, hand-derived from
//! the Rust handler types (see `openapi_schemas.rs` for shared components).
//!
//! This replaces the retired source-scraping generator: `docs/reference/
//! openapi.json` is rendered from THIS module by the reconciliation test,
//! which also proves the operation set matches the real axum routers
//! bidirectionally. Adding a route without adding its registry entry fails
//! CI (`ci-hygiene-gates`).
//!
//! Red lines: schemas mirror the actual serde types; examples are real,
//! runnable shapes; `See the reference page` placeholders are forbidden.

use serde_json::{json, Value};

use super::openapi_schemas::{api_error, components, page, sref};

/// Which plane serves an operation. An operation can be reachable on both
/// planes (`/system`, `/streams`, ...); the docs tag follows the retired
/// generator's rule (agent → agent, hub-serving → operator, else local).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Plane {
    Local,
    Hub,
}

pub(crate) struct Operation {
    pub path: &'static str,
    pub method: &'static str,
    pub planes: &'static [Plane],
    /// OpenAPI operation object (summary/parameters/requestBody/responses),
    /// without the computed `tags`.
    pub op: Value,
}

// ---------------------------------------------------------------------------
// shared fragments
// ---------------------------------------------------------------------------

/// Every operation carries the standard error envelope as its default
/// response (auth failures, validation, conflicts, server faults).
pub(super) fn default_error() -> Value {
    json!({
        "description": "Standard error envelope (auth failure, validation, conflict, or server fault).",
        "content": {"application/json": {
            "schema": api_error(),
            "example": {"code": "unauthorized", "message": "A valid operator token is required", "correlation_id": "req-7"},
        }},
    })
}

pub(super) fn json_response(description: &str, schema: Value, example: Value) -> Value {
    json!({
        "description": description,
        "content": {"application/json": {"schema": schema, "example": example}},
    })
}

pub(super) fn json_request(schema: Value, example: Value) -> Value {
    json!({
        "required": true,
        "content": {"application/json": {"schema": schema, "example": example}},
    })
}

pub(super) fn page_param() -> Value {
    json!({
        "name": "page", "in": "query", "required": false,
        "schema": {"type": "integer", "minimum": 1, "default": 1},
        "example": 1,
    })
}

pub(super) fn page_size_param() -> Value {
    json!({
        "name": "page_size", "in": "query", "required": false,
        "schema": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50},
        "example": 50,
    })
}

pub(super) fn query_param(name: &str, schema: Value, example: impl Into<Value>) -> Value {
    json!({"name": name, "in": "query", "required": false, "schema": schema, "example": example.into()})
}

pub(super) fn stream_status_example(node_id: Option<&str>) -> Value {
    let mut value = json!({
        "id": "orders",
        "state": "running",
        "desired_state": "running",
        "desired_generation": 3,
        "desired_config_version": "cfg-1734100000000-42",
        "observed_generation": 3,
        "observed_config_version": "cfg-1734100000000-42",
        "convergence": "in_sync",
        "intent_id": "intent-1734100000123",
        "attempt_id": "attempt-1734100000456",
        "last_completed_action_id": "action-1",
        "retry_count": 0,
        "transition_started_at_ms": null,
        "active_operation_id": null,
        "started_at_ms": 1734100001000i64,
        "last_error": null,
        "metrics": {
            "input_batches": 1024,
            "input_messages": 20480,
            "processing_errors": 0,
            "output_batches": 1024,
            "output_messages": 20480,
            "input_errors": 0,
            "input_reconnects": 1,
            "output_errors": 0,
            "restarts": 0,
            "kernel_chains": {},
            "in_flight": 12,
            "mean_latency_us": 340,
            "checkpoint_duration_ms": 45,
            "checkpoint_failures": 0,
            "watermark_lag_ms": 120,
            "late_events": 0,
            "wal_flush_failures": 0
        }
    });
    if let Some(node_id) = node_id {
        value["node_id"] = json!(node_id);
    }
    value
}

pub(super) fn job_record_example() -> Value {
    json!({
        "job_id": "sensor-window-job",
        "version": 2,
        "spec_json": "{\"id\":\"sensor-window-job\",\"version\":2,\"operators\":[...]}",
        "desired_state": "running",
        "observed_state": "running",
        "convergence": "in_sync",
        "generation": 4,
        "node_ids": ["node-a"],
        "checkpoint_id": "checkpoint-3-1734100000000",
        "last_error": null,
        "updated_at_ms": 1734100001000i64
    })
}

pub(super) fn hub_operation_example() -> Value {
    json!({
        "id": "hop-42",
        "actor": "operator",
        "intent_id": "intent-1734100000123",
        "command_id": "cmd-1734100000120",
        "node_id": "node-a",
        "operation": "start",
        "resource_id": "orders",
        "generation": 3,
        "attempt_id": "attempt-1734100000456",
        "config_version_id": null,
        "state": "succeeded",
        "progress": 100,
        "created_at_ms": 1734100000000i64,
        "expires_at_ms": 1734100060000i64,
        "dispatched_at_ms": 1734100000100i64,
        "acknowledged_at_ms": 1734100000200i64,
        "finished_at_ms": 1734100000500i64,
        "correlation_id": "req-7",
        "error": null,
        "failure_class": null,
        "intent_state": "succeeded",
        "convergence_state": "in_sync",
        "retry_count": 0,
        "next_retry_at_ms": null,
        "observed_generation": 3,
        "observed_state": "running"
    })
}

pub(super) fn rollout_example() -> Value {
    json!({
        "rollout_id": "ro-1734100000000",
        "config_version_id": "cfg-1734099000000-7",
        "state": "running",
        "batch_size": 2,
        "current_batch": 1,
        "total_targets": 3,
        "actor": "operator",
        "correlation_id": "req-9",
        "created_at_ms": 1734100000000i64,
        "updated_at_ms": 1734100000500i64
    })
}

pub(super) fn config_version_example() -> Value {
    json!({
        "id": "cfg-1734100000000-42",
        "created_at_ms": 1734100000000i64,
        "format": "yaml",
        "parent_id": "cfg-1734099000000-7"
    })
}

pub(super) fn audit_record_example() -> Value {
    json!({
        "event_id": 1042,
        "actor": "operator",
        "action": "operator.configure",
        "resource_type": "job",
        "resource_id": "sensor-window-job",
        "node_id": null,
        "stream_id": null,
        "correlation_id": "req-11",
        "outcome": "accepted",
        "failure_code": null,
        "message": null,
        "occurred_at_ms": 1734100000000i64
    })
}

pub(super) fn user_response_example() -> Value {
    json!({
        "user_id": "alice",
        "display_name": "Alice",
        "role": "operator",
        "scopes": [{"resource_type": "node", "resource_id": "node-a", "actions": ["read", "operate"]}],
        "disabled": false,
        "oidc_subject": null,
        "tokens_valid_after_ms": 0,
        "created_at_ms": 1734100000000i64,
        "updated_at_ms": 1734100000000i64
    })
}

pub(super) fn credential_view_example() -> Value {
    json!({
        "credential_id": "cred-1734100000000",
        "label": "console session",
        "created_at_ms": 1734100000000i64,
        "expires_at_ms": null,
        "last_used_at_ms": 1734100009000i64,
        "revoked_at_ms": null
    })
}

/// Minimal real engine configuration used in body examples: the same shape
/// `examples/*.yaml` validate with (`node` defaults omitted is NOT valid, so
/// the example carries an explicit node id).
pub(super) fn config_candidate_example() -> Value {
    json!({
        "format": "yaml",
        "content": "node:\n  id: node-1\nstreams: []\njobs: []\n"
    })
}

pub(super) fn job_spec_example() -> Value {
    json!({
        "id": "sensor-window-job",
        "version": 1,
        "parallelism": 1,
        "max_parallelism": 128,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "e1", "from": "source", "to": "sink", "partitioned": true}],
        "sources": [{
            "operator_id": "source",
            "input_type": "generate",
            "config": {"type": "generate", "context": "{ \"sensor\": \"temp_1\", \"value\": 10, \"ts\": 1757000000000 }", "interval": "100ms", "batch_size": 10},
            "codec": {"type": "json"},
            "time": {
                "mode": "event_time",
                "timestamp_field": "ts",
                "watermark": {"strategy": "bounded_out_of_orderness", "out_of_orderness_ms": 2000, "idle_timeout_ms": 60000},
                "allowed_lateness_ms": 5000,
                "late_event_policy": "update"
            }
        }],
        "sinks": [{"operator_id": "sink", "output_type": "stdout"}],
        "state": {"backend": "embedded_kv", "ttl_ms": 3600000, "format_version": 1},
        "checkpoint": {"interval_ms": 30000, "retention": 3, "object_store_uri": "file://./data/checkpoints"},
        "recovery": "latest_checkpoint"
    })
}

// ---------------------------------------------------------------------------
// the registry
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_lines)]
pub(crate) fn operations() -> Vec<Operation> {
    let mut operations = local_operations();
    operations.extend(super::openapi_registry_hub::hub_operations());
    operations
}

/// Local-plane (and shared dual-plane) operation entries.
#[allow(clippy::too_many_lines)]
pub(crate) fn local_operations() -> Vec<Operation> {
    vec![
        // -----------------------------------------------------------------
        // shared: system / status / nodes / streams (both planes)
        // -----------------------------------------------------------------
        Operation {
            path: "/system",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Engine identity and capability snapshot.",
                "parameters": [],
                "responses": {
                    "200": json_response(
                        "Process identity. The local plane echoes the legacy admin principal; the Hub adds fleet counters and HA leadership when the caller may read nodes.",
                        json!({"anyOf": [sref("SystemResource"), sref("HubSystemResponse")]}),
                        json!({
                            "id": "arkflow-control-hub",
                            "version": "0.6.0",
                            "state": "running",
                            "capabilities": ["node_registry", "command_dispatch", "fleet_aggregation"],
                            "principal": {"id": "operator", "roles": ["admin"], "actions": ["read", "operate", "configure", "manage_nodes", "manage_rollouts", "manage_webhooks", "approve_rollouts", "read_audit", "manage_users"]},
                            "node_count": 3,
                            "online_nodes": 2,
                            "ha": {"enabled": false, "role": "leader", "epoch": 1, "transitions": 0}
                        }),
                    ),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/status",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Fleet-aggregated engine status.",
                "responses": {
                    "200": json_response(
                        "Engine status; on the Hub this aggregates every connected node.",
                        sref("EngineStatus"),
                        json!({
                            "version": "0.6.0",
                            "state": "running",
                            "uptime_seconds": 86400,
                            "streams_total": 12,
                            "streams_running": 10,
                            "streams_failed": 0,
                            "approval_required": false
                        }),
                    ),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "List compute nodes (paginated).",
                "parameters": [page_param(), page_size_param()],
                "responses": {
                    "200": json_response("Page of node snapshots (local: NodeResource; Hub: HubNode).", json!({"anyOf": [page("NodeResource"), page("HubNode")]}), json!({
                        "items": [{
                            "id": "node-a",
                            "protocol_version": "v1",
                            "version": "0.6.0",
                            "state": "online",
                            "capabilities": ["job_runtime", "state_backend"],
                            "last_seen_at_ms": 1734100000000i64,
                            "lease_expires_at_ms": 1734100015000i64,
                            "report_seq": 91,
                            "streams_total": 4,
                            "streams_running": 4,
                            "streams_failed": 0,
                            "maintenance_state": "active",
                            "labels": {"region": "eu-1"}
                        }],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/node",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "This engine's own node snapshot (local plane).",
                "responses": {
                    "200": json_response("The single local node.", sref("NodeResource"), json!({
                        "id": "node-1",
                        "role": "standalone",
                        "version": "0.6.0",
                        "state": "running",
                        "uptime_seconds": 3600,
                        "capabilities": ["kernel"],
                        "streams_total": 2,
                        "streams_running": 2,
                        "streams_failed": 0,
                        "maintenance_state": "active"
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/streams",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "List streams (paginated).",
                "parameters": [page_param(), page_size_param()],
                "responses": {
                    "200": json_response("Page of stream snapshots; Hub listings annotate each item with its `node_id`.", page("StreamStatus"), json!({
                        "items": [stream_status_example(Some("node-a"))],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // local plane: stream lifecycle
        // -----------------------------------------------------------------
        Operation {
            path: "/streams/{id}",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Read one stream snapshot (local plane).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"})],
                "responses": {
                    "200": json_response("Stream snapshot.", sref("StreamStatus"), stream_status_example(None)),
                    "404": json_response("Unknown stream.", api_error(), json!({"code": "stream_not_found", "message": "Unknown Stream: orders", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/streams/{id}/start",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Start a stream (local plane).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"})],
                "requestBody": json_request(json!({"type": ["object", "null"]}), json!(null)),
                "responses": {
                    "202": json_response("Lifecycle operation accepted.", sref("OperationRecord"), json!({
                        "id": "op-1734100000000",
                        "operation": "start",
                        "resource_type": "stream",
                        "resource_id": "orders",
                        "state": "queued",
                        "progress": 0,
                        "created_at_ms": 1734100000000i64,
                        "started_at_ms": null,
                        "finished_at_ms": null,
                        "correlation_id": "req-7",
                        "error": null,
                        "result": null
                    })),
                    "404": json_response("Unknown stream.", api_error(), json!({"code": "stream_not_found", "message": "Unknown stream runtime: orders", "correlation_id": "req-7"})),
                    "409": json_response("A lifecycle operation is already active.", api_error(), json!({"code": "operation_conflict", "message": "Stream orders is already starting", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/streams/{id}/stop",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Stop a stream (local plane).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"})],
                "requestBody": json_request(json!({"type": ["object", "null"]}), json!(null)),
                "responses": {
                    "202": json_response("Lifecycle operation accepted.", sref("OperationRecord"), json!({
                        "id": "op-1734100000100",
                        "operation": "stop",
                        "resource_type": "stream",
                        "resource_id": "orders",
                        "state": "queued",
                        "progress": 0,
                        "created_at_ms": 1734100000100i64,
                        "started_at_ms": null,
                        "finished_at_ms": null,
                        "correlation_id": "req-8",
                        "error": null,
                        "result": null
                    })),
                    "404": json_response("Unknown stream.", api_error(), json!({"code": "stream_not_found", "message": "Unknown stream runtime: orders", "correlation_id": "req-8"})),
                    "409": json_response("A lifecycle operation is already active.", api_error(), json!({"code": "operation_conflict", "message": "Stream orders is already stopping", "correlation_id": "req-8"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/streams/{id}/restart",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Restart a stream (local plane).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"})],
                "requestBody": json_request(json!({"type": ["object", "null"]}), json!(null)),
                "responses": {
                    "202": json_response("Lifecycle operation accepted.", sref("OperationRecord"), json!({
                        "id": "op-1734100000200",
                        "operation": "restart",
                        "resource_type": "stream",
                        "resource_id": "orders",
                        "state": "queued",
                        "progress": 0,
                        "created_at_ms": 1734100000200i64,
                        "started_at_ms": null,
                        "finished_at_ms": null,
                        "correlation_id": "req-9",
                        "error": null,
                        "result": null
                    })),
                    "404": json_response("Unknown stream.", api_error(), json!({"code": "stream_not_found", "message": "Unknown stream runtime: orders", "correlation_id": "req-9"})),
                    "409": json_response("A lifecycle operation is already active.", api_error(), json!({"code": "operation_conflict", "message": "Stream orders is already restarting", "correlation_id": "req-9"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // operations / events
        // -----------------------------------------------------------------
        Operation {
            path: "/operations",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "List operations (paginated, filterable).",
                "parameters": [
                    page_param(),
                    page_size_param(),
                    query_param("node_id", json!({"type": "string"}), "node-a"),
                    query_param("resource_id", json!({"type": "string"}), "orders"),
                    query_param("operation", json!({"type": "string"}), "start"),
                    query_param("state", json!({"type": "string", "enum": ["queued", "running", "succeeded", "failed", "cancelled", "timed_out"]}), "succeeded"),
                    query_param("correlation_id", json!({"type": "string"}), "req-7"),
                ],
                "responses": {
                    "200": json_response("Page of operations: local `OperationRecord`s or Hub `HubOperation`s.", json!({"anyOf": [page("OperationRecord"), page("HubOperation")]}), json!({
                        "items": [{
                            "id": "op-1734100000000",
                            "operation": "start",
                            "resource_type": "stream",
                            "resource_id": "orders",
                            "state": "succeeded",
                            "progress": 100,
                            "created_at_ms": 1734100000000i64,
                            "started_at_ms": 1734100000100i64,
                            "finished_at_ms": 1734100000500i64,
                            "correlation_id": "req-7",
                            "error": null,
                            "result": null
                        }],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/operations/{id}",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Read one operation.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "op-1734100000000"})],
                "responses": {
                    "200": json_response("Operation record (local `OperationRecord` or Hub `HubOperation`).", json!({"anyOf": [sref("OperationRecord"), sref("HubOperation")]}), json!({
                        "id": "op-1734100000000",
                        "operation": "start",
                        "resource_type": "stream",
                        "resource_id": "orders",
                        "state": "succeeded",
                        "progress": 100,
                        "created_at_ms": 1734100000000i64,
                        "started_at_ms": 1734100000100i64,
                        "finished_at_ms": 1734100000500i64,
                        "correlation_id": "req-7",
                        "error": null,
                        "result": null
                    })),
                    "404": json_response("Unknown operation.", api_error(), json!({"code": "operation_not_found", "message": "Unknown operation: op-1734100000000", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/operations/{id}",
            method: "delete",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Cancel a running operation.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "op-1734100000000"})],
                "responses": {
                    "200": json_response("The cancelled operation record (local `OperationRecord` or Hub `HubOperation`).", json!({"anyOf": [sref("OperationRecord"), sref("HubOperation")]}), json!({
                        "id": "op-1734100000000",
                        "operation": "start",
                        "resource_type": "stream",
                        "resource_id": "orders",
                        "state": "cancelled",
                        "progress": 40,
                        "created_at_ms": 1734100000000i64,
                        "started_at_ms": 1734100000100i64,
                        "finished_at_ms": 1734100000300i64,
                        "correlation_id": "req-7",
                        "error": null,
                        "result": null
                    })),
                    "404": json_response("Unknown operation.", api_error(), json!({"code": "operation_not_found", "message": "Unknown operation: op-1734100000000", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/events",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "List lifecycle/operational events (paginated).",
                "parameters": [
                    page_param(),
                    page_size_param(),
                    query_param("node_id", json!({"type": "string"}), "node-a"),
                    query_param("event_type", json!({"type": "string"}), "stream_started"),
                    query_param("stream_id", json!({"type": "string"}), "orders"),
                    query_param("correlation_id", json!({"type": "string"}), "req-7"),
                ],
                "responses": {
                    "200": json_response("Page of events (Hub events additionally carry `node_id` and the persisted `event_id` cursor).", json!({"anyOf": [page("ControlEvent"), page("HubEvent")]}), json!({
                        "items": [{
                            "occurred_at_ms": 1734100000500i64,
                            "event_type": "stream_started",
                            "stream_id": "orders",
                            "outcome": "succeeded",
                            "message": null,
                            "operation_id": "op-1734100000000",
                            "correlation_id": "req-7",
                            "actor": "operator"
                        }],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // local plane: configuration family (long aliases)
        // -----------------------------------------------------------------
        Operation {
            path: "/configuration",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Read the running engine configuration (secrets redacted).",
                "responses": {
                    "200": json_response("The redacted configuration document (shape mirrors the engine YAML).", json!({"type": "object", "additionalProperties": true}), json!({
                        "node": {"id": "node-1"},
                        "streams": [],
                        "jobs": []
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/validate",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Validate a configuration candidate without applying it.",
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "200": json_response("Structured validation report (200 even when invalid).", sref("ConfigValidationReport"), json!({
                        "valid": true,
                        "errors": []
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/draft",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Read the stored configuration draft.",
                "responses": {
                    "200": json_response("The stored draft candidate.", sref("ConfigCandidate"), config_candidate_example()),
                    "204": {"description": "No draft is stored."},
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/draft",
            method: "put",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Store (replace) the configuration draft.",
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "200": json_response("The stored draft candidate, echoed back.", sref("ConfigCandidate"), config_candidate_example()),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/diff",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Compare two stored configuration versions.",
                "parameters": [
                    json!({"name": "from", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"}),
                    json!({"name": "to", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734100000000-42"}),
                ],
                "responses": {
                    "200": json_response("Diff summary.", sref("ConfigurationDiffResponse"), json!({
                        "from": "cfg-1734099000000-7",
                        "to": "cfg-1734100000000-42",
                        "changed": true,
                        "from_format": "yaml",
                        "to_format": "yaml"
                    })),
                    "404": json_response("A referenced version does not exist.", api_error(), json!({"code": "configuration_version_not_found", "message": "Configuration version 'cfg-unknown' does not exist", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/versions",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "List stored configuration versions (newest first).",
                "responses": {
                    "200": json_response("Version metadata list.", json!({"type": "array", "items": sref("ConfigVersion")}), json!([config_version_example()])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/versions/{id}/content",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Read a stored version's full configuration content, redacted (safe-display rules) and normalized to pretty JSON for the console-side unified diff (polish-console-fixes D2).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"})],
                "responses": {
                    "200": json_response("Redacted normalized version content.", json!({"type": "object"}), json!({
                        "id": "cfg-1734099000000-7",
                        "format": "json",
                        "content": "{\n  \"streams\": [\n    {\n      \"id\": \"orders\",\n      \"input\": {\"type\": \"kafka\", \"config\": {\"password\": \"******\"}}\n    }\n  ]\n}"
                    })),
                    "404": json_response("A referenced version does not exist.", api_error(), json!({"code": "configuration_version_not_found", "message": "Configuration version 'cfg-unknown' does not exist", "correlation_id": "req-7"})),
                    "422": json_response("The stored version no longer parses, so no redacted view can be derived.", api_error(), json!({"code": "configuration_content_unavailable", "message": "unknown input no-such-input", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/apply",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Apply a configuration candidate: validate, store a version, hot-reconcile streams.",
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "202": json_response("Accepted: the stored version and the streams reconciled.", sref("ConfigurationApplyResponse"), json!({
                        "version": config_version_example(),
                        "affected_streams": ["orders", "billing"]
                    })),
                    "422": json_response("Validation failed or the change cannot be hot-applied.", api_error(), json!({"code": "configuration_apply_failed", "message": "jobs cannot be hot-applied; restart the engine with the new configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/configuration/rollback/{id}",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Roll back to a stored configuration version.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"})],
                "requestBody": json_request(json!({"type": ["object", "null"]}), json!(null)),
                "responses": {
                    "202": json_response("Rollback accepted: the re-derived version and the streams reconciled.", sref("ConfigurationRollbackResponse"), json!({
                        "rollback_from": "cfg-1734099000000-7",
                        "version": {
                            "id": "cfg-1734100001000-43",
                            "created_at_ms": 1734100001000i64,
                            "format": "yaml",
                            "parent_id": "cfg-1734099000000-7"
                        },
                        "affected_streams": ["orders"]
                    })),
                    "404": json_response("The version does not exist (message carries no internal error detail).", api_error(), json!({"code": "configuration_version_not_found", "message": "Configuration version 'cfg-1734099000000-7' does not exist", "correlation_id": "req-7"})),
                    "422": json_response("The target version exists but the rollback failed.", api_error(), json!({"code": "configuration_rollback_failed", "message": "jobs cannot be hot-applied by rollback; restart the engine with the target configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // local plane: /config short aliases
        // -----------------------------------------------------------------
        Operation {
            path: "/config",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of GET /configuration.",
                "responses": {
                    "200": json_response("The redacted configuration document.", json!({"type": "object", "additionalProperties": true}), json!({
                        "node": {"id": "node-1"},
                        "streams": [],
                        "jobs": []
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config/validate",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of POST /configuration/validate.",
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "200": json_response("Structured validation report.", sref("ConfigValidationReport"), json!({"valid": true, "errors": []})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config/versions",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of GET /configuration/versions.",
                "responses": {
                    "200": json_response("Version metadata list.", json!({"type": "array", "items": sref("ConfigVersion")}), json!([config_version_example()])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config/diff",
            method: "get",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of GET /configuration/diff.",
                "parameters": [
                    json!({"name": "from", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"}),
                    json!({"name": "to", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734100000000-42"}),
                ],
                "responses": {
                    "200": json_response("Diff summary.", sref("ConfigurationDiffResponse"), json!({
                        "from": "cfg-1734099000000-7",
                        "to": "cfg-1734100000000-42",
                        "changed": true,
                        "from_format": "yaml",
                        "to_format": "yaml"
                    })),
                    "404": json_response("A referenced version does not exist.", api_error(), json!({"code": "configuration_version_not_found", "message": "Configuration version 'cfg-unknown' does not exist", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config/apply",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of POST /configuration/apply.",
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "202": json_response("Accepted: the stored version and the streams reconciled.", sref("ConfigurationApplyResponse"), json!({
                        "version": config_version_example(),
                        "affected_streams": ["orders"]
                    })),
                    "422": json_response("Validation failed or the change cannot be hot-applied.", api_error(), json!({"code": "configuration_apply_failed", "message": "jobs cannot be hot-applied; restart the engine with the new configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config/rollback/{id}",
            method: "post",
            planes: &[Plane::Local],
            op: json!({
                "summary": "Short alias of POST /configuration/rollback/{id}.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"})],
                "requestBody": json_request(json!({"type": ["object", "null"]}), json!(null)),
                "responses": {
                    "202": json_response("Rollback accepted.", sref("ConfigurationRollbackResponse"), json!({
                        "rollback_from": "cfg-1734099000000-7",
                        "version": {
                            "id": "cfg-1734100001000-43",
                            "created_at_ms": 1734100001000i64,
                            "format": "yaml",
                            "parent_id": "cfg-1734099000000-7"
                        },
                        "affected_streams": ["orders"]
                    })),
                    "404": json_response("The version does not exist.", api_error(), json!({"code": "configuration_version_not_found", "message": "Configuration version 'cfg-1734099000000-7' does not exist", "correlation_id": "req-7"})),
                    "422": json_response("The target version exists but the rollback failed.", api_error(), json!({"code": "configuration_rollback_failed", "message": "jobs cannot be hot-applied by rollback; restart the engine with the target configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // shared: component catalog / schema / metrics
        // -----------------------------------------------------------------
        Operation {
            path: "/components",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "List the registered component catalog (kinds, schemas, examples).",
                "responses": {
                    "200": json_response("Catalog entries.", json!({"type": "array", "items": {"type": "object", "required": ["kind", "name", "description", "schema", "example"], "properties": {
                        "kind": {"type": "string"},
                        "name": {"type": "string"},
                        "description": {"type": "string"},
                        "schema": {"type": "object", "additionalProperties": true},
                        "example": {"type": "object", "additionalProperties": true},
                    }}}), json!([{
                        "kind": "input",
                        "name": "generate",
                        "description": "Generate test messages from a context template.",
                        "schema": {"type": "object", "properties": {"context": {"type": "string"}, "interval": {"type": "string"}, "batch_size": {"type": "integer"}}},
                        "example": {"type": "generate", "context": "{ \"value\": 1 }", "interval": "1s", "batch_size": 1}
                    }])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/components/{kind}/{name}",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Read one component's schema and example.",
                "parameters": [
                    json!({"name": "kind", "in": "path", "required": true, "schema": {"type": "string", "enum": ["input", "output", "processor", "buffer", "codec"]}, "example": "input"}),
                    json!({"name": "name", "in": "path", "required": true, "schema": {"type": "string"}, "example": "generate"}),
                ],
                "responses": {
                    "200": json_response("Component metadata.", json!({"type": "object", "required": ["kind", "name", "description", "schema", "example"], "properties": {
                        "kind": {"type": "string"},
                        "name": {"type": "string"},
                        "description": {"type": "string"},
                        "schema": {"type": "object", "additionalProperties": true},
                        "example": {"type": "object", "additionalProperties": true},
                    }}), json!({
                        "kind": "input",
                        "name": "generate",
                        "description": "Generate test messages from a context template.",
                        "schema": {"type": "object", "properties": {"context": {"type": "string"}, "interval": {"type": "string"}, "batch_size": {"type": "integer"}}},
                        "example": {"type": "generate", "context": "{ \"value\": 1 }", "interval": "1s", "batch_size": 1}
                    })),
                    "404": json_response("Unknown component.", api_error(), json!({"code": "component_not_found", "message": "Unknown component: input/generate", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/schema",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "JSON Schema of the engine configuration document.",
                "responses": {
                    "200": json_response("JSON Schema document.", json!({"type": "object", "additionalProperties": true}), json!({
                        "$schema": "http://json-schema.org/draft-07/schema#",
                        "type": "object",
                        "properties": {"streams": {"type": "array"}, "jobs": {"type": "array"}}
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/metrics",
            method: "get",
            planes: &[Plane::Local, Plane::Hub],
            op: json!({
                "summary": "Metrics export: Prometheus text on the local plane, fleet JSON on the Hub.",
                "parameters": [query_param("node_id", json!({"type": "string"}), "node-a")],
                "responses": {
                    "200": {
                        "description": "Local plane: Prometheus text exposition of engine and stream metrics. Hub plane: per-node metric maps plus the fleet aggregate.",
                        "content": {
                            "text/plain": {
                                "schema": {"type": "string"},
                                "example": "arkflow_input_messages_total{stream=\"orders\"} 20480\n"
                            },
                            "application/json": {
                                "schema": sref("HubMetricsResponse"),
                                "example": {
                                    "items": [{"node_id": "node-a", "metrics": {"input_messages": 20480, "output_messages": 20480}}],
                                    "aggregate": {"input_messages": 40960, "output_messages": 40960}
                                }
                            }
                        },
                    },
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
    ]
}

/// Tag for an operation, matching the retired generator's rule so the docs
/// workbench plane groups stay stable: agent routes first, then Hub-serving
/// routes as `operator`, local-only as `local`.
fn tag_for(path: &str, planes: &[Plane]) -> &'static str {
    if path.starts_with("/agent/") {
        "agent"
    } else if planes.contains(&Plane::Hub) {
        "operator"
    } else {
        "local"
    }
}

/// Render the full OpenAPI document. Deterministic: paths sorted
/// lexicographically, methods in a fixed order per path, keys of every
/// object in insertion order (serde_json preserves it).
pub(crate) fn render_openapi() -> Value {
    let mut paths: std::collections::BTreeMap<&str, Value> = std::collections::BTreeMap::new();
    for Operation {
        path,
        method,
        planes,
        op,
    } in operations()
    {
        let mut entry = op.clone();
        entry["tags"] = json!([tag_for(path, planes)]);
        // Non-standard extension consumed by the docs generator: which
        // plane(s) serve this operation (the docs route-inventory table
        // renders it as the Plane column).
        let planes_list: Vec<&str> = planes
            .iter()
            .map(|plane| match plane {
                Plane::Local => "local",
                Plane::Hub => "hub",
            })
            .collect();
        entry["x-planes"] = json!(planes_list);
        let path_entry = paths.entry(path).or_insert_with(|| json!({}));
        path_entry[method] = entry;
    }
    let mut schemas = serde_json::Map::new();
    for (name, schema) in components() {
        schemas.insert(name.to_owned(), schema);
    }
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "ArkFlow control-plane API",
            "version": "v1",
            "description": "Real request/response schemas and examples for the versioned control-plane API, derived from the Rust handler types and reconciled against the live axum routers by crates/arkflow-server (see openspec ci-hygiene-gates). Served under the configured api_prefix (default /api/v1). Schemas use JSON Schema (OpenAPI 3.1); nullable fields are typed [T, null].",
        },
        "servers": [{"url": "/api/v1"}],
        "paths": paths,
        "components": {"schemas": Value::Object(schemas)},
    })
}
