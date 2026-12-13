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
fn default_error() -> Value {
    json!({
        "description": "Standard error envelope (auth failure, validation, conflict, or server fault).",
        "content": {"application/json": {
            "schema": api_error(),
            "example": {"code": "unauthorized", "message": "A valid operator token is required", "correlation_id": "req-7"},
        }},
    })
}

fn json_response(description: &str, schema: Value, example: Value) -> Value {
    json!({
        "description": description,
        "content": {"application/json": {"schema": schema, "example": example}},
    })
}

fn json_request(schema: Value, example: Value) -> Value {
    json!({
        "required": true,
        "content": {"application/json": {"schema": schema, "example": example}},
    })
}

fn page_param() -> Value {
    json!({
        "name": "page", "in": "query", "required": false,
        "schema": {"type": "integer", "minimum": 1, "default": 1},
        "example": 1,
    })
}

fn page_size_param() -> Value {
    json!({
        "name": "page_size", "in": "query", "required": false,
        "schema": {"type": "integer", "minimum": 1, "maximum": 100, "default": 50},
        "example": 50,
    })
}

fn query_param(name: &str, schema: Value, example: impl Into<Value>) -> Value {
    json!({"name": name, "in": "query", "required": false, "schema": schema, "example": example.into()})
}

fn stream_status_example(node_id: Option<&str>) -> Value {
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

fn job_record_example() -> Value {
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

fn hub_operation_example() -> Value {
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

fn rollout_example() -> Value {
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

fn config_version_example() -> Value {
    json!({
        "id": "cfg-1734100000000-42",
        "created_at_ms": 1734100000000i64,
        "format": "yaml",
        "parent_id": "cfg-1734099000000-7"
    })
}

fn audit_record_example() -> Value {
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

fn user_response_example() -> Value {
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

fn credential_view_example() -> Value {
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
fn config_candidate_example() -> Value {
    json!({
        "format": "yaml",
        "content": "node:\n  id: node-1\nstreams: []\njobs: []\n"
    })
}

fn job_spec_example() -> Value {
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
                        sref("HubSystemResponse"),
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
                    "200": json_response("Page of node snapshots.", page("HubNode"), json!({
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
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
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
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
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
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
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
                    "200": json_response("Page of operations: local `OperationRecord`s or Hub `HubOperation`s.", page("OperationRecord"), json!({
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
                    "200": json_response("Operation record.", sref("OperationRecord"), json!({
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
                    "200": json_response("The cancelled operation record.", sref("OperationRecord"), json!({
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
                    "200": json_response("Page of events (Hub events additionally carry `node_id` and the persisted `event_id` cursor).", page("ControlEvent"), json!({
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
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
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
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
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
        // Hub: jobs
        // -----------------------------------------------------------------
        Operation {
            path: "/jobs",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List Jobs (paginated).",
                "parameters": [page_param(), page_size_param()],
                "responses": {
                    "200": json_response("Page of Job records.", page("JobRecord"), json!({
                        "items": [job_record_example()],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Submit a new Job (optionally pinned to nodes).",
                "requestBody": json_request(sref("CreateJobRequest"), json!({
                    "spec": job_spec_example(),
                    "node_ids": ["node-a"],
                    "desired_state": "running"
                })),
                "responses": {
                    "202": json_response("Job accepted.", sref("JobRecord"), job_record_example()),
                    "422": json_response("The spec is invalid.", api_error(), json!({"code": "invalid_job_spec", "message": "Job id must be unique", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/validate",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Deep-validate a Job spec and check node capability fit.",
                "requestBody": json_request(sref("ValidateJobRequest"), json!({
                    "spec": job_spec_example(),
                    "node_ids": ["node-a"]
                })),
                "responses": {
                    "200": json_response("Validation plan and per-node compatibility.", sref("ValidateJobResponse"), json!({
                        "valid": true,
                        "plan": {"job_id": "sensor-window-job", "tasks": ["source", "sink"]},
                        "required_capabilities": ["job_runtime", "state_backend"],
                        "nodes": [{"node_id": "node-a", "state": "online", "capabilities": ["job_runtime", "state_backend"], "compatible": true, "missing_capabilities": []}],
                        "warnings": []
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one Job.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Job record.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/detail",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Orchestration detail view for one Job.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Job, plan, task attempts, nodes, operations, checkpoints, active upgrade, and metrics.", sref("JobDetailResponse"), json!({
                        "job": job_record_example(),
                        "plan": {"job_id": "sensor-window-job", "tasks": ["source", "sink"]},
                        "tasks": [{"task_id": "source", "node_id": "node-a", "state": "running", "observed": true, "observed_node_id": "node-a", "observed_node_ids": ["node-a"]}],
                        "nodes": [{"id": "node-a", "protocol_version": "v1", "version": "0.6.0", "state": "online", "capabilities": ["job_runtime", "state_backend"], "last_seen_at_ms": 1734100000000i64, "lease_expires_at_ms": 1734100015000i64, "report_seq": 91, "streams_total": 0, "streams_running": 0, "streams_failed": 0, "maintenance_state": "active", "labels": {}}],
                        "operations": [],
                        "checkpoints": [],
                        "active_upgrade": null,
                        "metrics": {}
                    })),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/versions",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List a Job's stored versions.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Version records, oldest to newest.", json!({"type": "array", "items": sref("JobRecord")}), json!([job_record_example()])),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/upgrades",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Upgrade a Job: stopped mode (pre-captured savepoint) or atomic mode (orchestrated cutover).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "requestBody": json_request(sref("JobUpgradeRequest"), json!({
                    "spec": job_spec_example(),
                    "node_ids": ["node-a"],
                    "expected_generation": 4,
                    "mode": "stopped",
                    "savepoint_id": "savepoint-4-1734099000000"
                })),
                "responses": {
                    "202": json_response("Upgrade accepted.", sref("JobUpgradeResponse"), json!({
                        "upgrade_id": "upgrade-1734100000000",
                        "state": "pending_recovery",
                        "savepoint_id": "savepoint-4-1734099000000",
                        "job": job_record_example()
                    })),
                    "409": json_response("State conflict (job paused, must be stopped/running, orchestration in progress, or savepoint not ready).", api_error(), json!({"code": "job_paused", "message": "Resume or stop the paused Job before upgrading it", "correlation_id": "req-7"})),
                    "412": json_response("Generation conflict.", api_error(), json!({"code": "generation_conflict", "message": "Expected generation 4, current generation 5", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/upgrades/{upgrade_id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one Job upgrade orchestration.",
                "parameters": [
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"}),
                    json!({"name": "upgrade_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "upgrade-1734100000000"}),
                ],
                "responses": {
                    "200": json_response("Upgrade record.", sref("JobUpgradeRecord"), json!({
                        "upgrade_id": "upgrade-1734100000000",
                        "job_id": "sensor-window-job",
                        "from_version": 1,
                        "to_version": 2,
                        "phase": "recovery_started",
                        "savepoint_id": "savepoint-4-1734099000000",
                        "target_spec_json": "{\"id\":\"sensor-window-job\",\"version\":2}",
                        "phase_deadline_at_ms": 1734100060000i64,
                        "savepoint_retries": 0,
                        "verify_timeout_ms": 0,
                        "actor": "operator",
                        "correlation_id": "req-7",
                        "last_error": null,
                        "paused_from": null,
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100000500i64
                    })),
                    "404": json_response("Unknown upgrade for this Job.", api_error(), json!({"code": "job_upgrade_not_found", "message": "Unknown upgrade upgrade-1734100000000 for Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/upgrades/{upgrade_id}/actions",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Act on an upgrade orchestration (pause, resume, cancel, rollback).",
                "parameters": [
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"}),
                    json!({"name": "upgrade_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "upgrade-1734100000000"}),
                ],
                "requestBody": json_request(sref("JobUpgradeActionRequest"), json!({"action": "pause"})),
                "responses": {
                    "200": json_response("The updated upgrade record.", sref("JobUpgradeRecord"), json!({
                        "upgrade_id": "upgrade-1734100000000",
                        "job_id": "sensor-window-job",
                        "from_version": 1,
                        "to_version": 2,
                        "phase": "paused",
                        "savepoint_id": "savepoint-4-1734099000000",
                        "target_spec_json": "{\"id\":\"sensor-window-job\",\"version\":2}",
                        "phase_deadline_at_ms": 1734100060000i64,
                        "savepoint_retries": 0,
                        "verify_timeout_ms": 0,
                        "actor": "operator",
                        "correlation_id": "req-7",
                        "last_error": null,
                        "paused_from": "recovery_started",
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100001000i64
                    })),
                    "404": json_response("Unknown upgrade for this Job.", api_error(), json!({"code": "job_upgrade_not_found", "message": "Unknown upgrade upgrade-1734100000000 for Job sensor-window-job", "correlation_id": "req-7"})),
                    "409": json_response("The phase changed while the action applied, or the action is invalid in the current phase.", api_error(), json!({"code": "orchestration_conflict", "message": "The upgrade phase changed while the action was being applied; retry against the fresh phase", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/upgrades/{upgrade_id}/rollback",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Roll a Job back to a previous version (restore-v{N} or the immediately previous one).",
                "parameters": [
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"}),
                    json!({"name": "upgrade_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "restore-v1"}),
                ],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Restored Job record (state stopped, convergence pending_recovery).", sref("JobRecord"), job_record_example()),
                    "409": json_response("No restorable version or incompatible state format.", api_error(), json!({"code": "no_previous_job_version", "message": "Job sensor-window-job has no restorable version 1 below the current version 2", "correlation_id": "req-7"})),
                    "422": json_response("The restored spec failed validation.", api_error(), json!({"code": "invalid_job_plan", "message": "operator graph must have exactly one source", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/plan",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Compile the Job's stored spec and return the plan (redacted).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Compiled plan.", sref("JobPlanResponse"), json!({
                        "job_id": "sensor-window-job",
                        "version": 2,
                        "plan": {"job_id": "sensor-window-job", "tasks": ["source", "sink"]}
                    })),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/status",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Alias of GET /jobs/{id} (console compatibility).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Job record.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/checkpoints",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List a Job's checkpoints and savepoints.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Checkpoint records.", json!({"type": "array", "items": sref("JobCheckpointRecord")}), json!([{
                        "job_id": "sensor-window-job",
                        "job_version": 2,
                        "checkpoint_id": "checkpoint-4-1734100000000",
                        "kind": "checkpoint",
                        "status": "completed",
                        "manifest_uri": "file://./data/checkpoints/checkpoint-4-1734100000000/manifest.json",
                        "format_version": 1,
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100000200i64
                    }])),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/checkpoints",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Trigger a checkpoint for the Job's current generation.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Accepted; the Job's checkpoint pointer is staged.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/savepoints",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List a Job's savepoints.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "responses": {
                    "200": json_response("Savepoint records.", json!({"type": "array", "items": sref("JobCheckpointRecord")}), json!([{
                        "job_id": "sensor-window-job",
                        "job_version": 2,
                        "checkpoint_id": "savepoint-4-1734099000000",
                        "kind": "savepoint",
                        "status": "completed",
                        "manifest_uri": "file://./data/checkpoints/savepoint-4-1734099000000/manifest.json",
                        "format_version": 1,
                        "created_at_ms": 1734099000000i64,
                        "updated_at_ms": 1734099000200i64
                    }])),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/savepoints",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Trigger a savepoint for the Job's current generation.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Accepted; the Job's savepoint pointer is staged.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/desired-state",
            method: "put",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Set a Job's desired state (running or stopped).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"})],
                "requestBody": json_request(sref("JobDesiredStateRequest"), json!({"state": "running"})),
                "responses": {
                    "202": json_response("Desired state stored; reconciliation converges the Job.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "422": json_response("Invalid desired state.", api_error(), json!({"code": "invalid_desired_state", "message": "state must be running or stopped", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/jobs/{id}/actions/{action}",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Dispatch a Job lifecycle action (start, stop, restart, pause, resume).",
                "parameters": [
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "sensor-window-job"}),
                    json!({"name": "action", "in": "path", "required": true, "schema": {"type": "string", "enum": ["start", "stop", "restart", "pause", "resume"]}, "example": "pause"}),
                ],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Action accepted; the Job record reflects the requested transition.", sref("JobRecord"), job_record_example()),
                    "404": json_response("Unknown Job or action.", api_error(), json!({"code": "job_not_found", "message": "Unknown Job sensor-window-job", "correlation_id": "req-7"})),
                    "409": json_response("Action conflicts with the current state.", api_error(), json!({"code": "job_paused", "message": "Resume or stop the paused Job before upgrading it", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: users / credentials
        // -----------------------------------------------------------------
        Operation {
            path: "/users",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List managed users (admin only).",
                "responses": {
                    "200": json_response("User directory.", json!({"type": "array", "items": sref("UserResponse")}), json!([user_response_example()])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Create a managed user (admin only).",
                "requestBody": json_request(sref("CreateUserRequest"), json!({
                    "user_id": "alice",
                    "display_name": "Alice",
                    "role": "operator",
                    "scopes": [{"resource_type": "node", "resource_id": "node-a", "actions": ["read", "operate"]}]
                })),
                "responses": {
                    "201": json_response("Created user.", sref("UserResponse"), user_response_example()),
                    "409": json_response("User limit reached, user already exists, or OIDC subject conflict.", api_error(), json!({"code": "user_already_exists", "message": "User 'alice' already exists", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one managed user.",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "responses": {
                    "200": json_response("User record.", sref("UserResponse"), user_response_example()),
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}",
            method: "patch",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Update one managed user (at least one field required).",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "requestBody": json_request(sref("UpdateUserRequest"), json!({"disabled": false, "display_name": "Alice A."})),
                "responses": {
                    "200": json_response("Updated user.", sref("UserResponse"), user_response_example()),
                    "400": json_response("Invalid update (no fields, invalid role or scopes).", api_error(), json!({"code": "invalid_user", "message": "at least one field must be provided", "correlation_id": "req-7"})),
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}",
            method: "delete",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Delete one managed user (last admin is protected).",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "responses": {
                    "204": {"description": "Deleted."},
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "409": json_response("The last admin cannot be deleted.", api_error(), json!({"code": "last_admin_required", "message": "cannot delete the last admin", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}/credentials",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List one user's credentials (metadata only).",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "responses": {
                    "200": json_response("Credential views.", json!({"type": "array", "items": sref("CredentialView")}), json!([credential_view_example()])),
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}/credentials",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Issue a credential for a user; the plaintext token is returned exactly once.",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "requestBody": json_request(sref("CreateCredentialRequest"), json!({"label": "console session", "expires_at_ms": null})),
                "responses": {
                    "201": json_response("Issued credential and token.", sref("IssuedCredentialResponse"), json!({
                        "credential": credential_view_example(),
                        "token": "arkflow_9f2c..."
                    })),
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "409": json_response("Credential limit reached.", api_error(), json!({"code": "credential_limit", "message": "credential limit reached", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/users/{user_id}/revoke-tokens",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Revoke every active session for a user.",
                "parameters": [json!({"name": "user_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "alice"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("Number of revoked sessions.", sref("RevokedTokensResponse"), json!({"revoked_sessions": 2})),
                    "404": json_response("Unknown user.", api_error(), json!({"code": "user_not_found", "message": "No user 'alice'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/credentials/{credential_id}",
            method: "delete",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Revoke one credential.",
                "parameters": [json!({"name": "credential_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cred-1734100000000"})],
                "responses": {
                    "200": json_response("Whether the credential was revoked by this call.", sref("RevokedResponse"), json!({"revoked": true})),
                    "404": json_response("Unknown credential.", api_error(), json!({"code": "credential_not_found", "message": "No credential 'cred-1734100000000'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/credentials/{credential_id}/rotate",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Rotate a credential; the new plaintext token is returned exactly once.",
                "parameters": [json!({"name": "credential_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cred-1734100000000"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("Rotated credential and token.", sref("IssuedCredentialResponse"), json!({
                        "credential": credential_view_example(),
                        "token": "arkflow_5e1a..."
                    })),
                    "404": json_response("Unknown credential.", api_error(), json!({"code": "credential_not_found", "message": "No credential 'cred-1734100000000'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: node-scoped streams / configuration
        // -----------------------------------------------------------------
        Operation {
            path: "/nodes/{node_id}/streams/{id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one stream as reported by one node.",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"}),
                ],
                "responses": {
                    "200": json_response("Stream snapshot.", sref("StreamStatus"), stream_status_example(None)),
                    "404": json_response("Unknown node/stream or the node has not reported it.", api_error(), json!({"code": "stream_not_found", "message": "Unknown stream node-a/orders", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read the configuration a node last reported.",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "responses": {
                    "200": json_response("The node's reported configuration document (secrets redacted).", json!({"type": "object", "additionalProperties": true}), json!({
                        "node": {"id": "node-a"},
                        "streams": [],
                        "jobs": []
                    })),
                    "404": json_response("The node has not reported configuration.", api_error(), json!({"code": "node_configuration_unavailable", "message": "Node has not reported configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration/versions",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List the configuration versions a node reports.",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "responses": {
                    "200": json_response("Version metadata from the node's report.", json!({"type": "array", "items": sref("ConfigVersion")}), json!([config_version_example()])),
                    "404": json_response("The node has not reported configuration.", api_error(), json!({"code": "node_configuration_unavailable", "message": "Node has not reported configuration", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration/validate",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Dispatch a validation command to a node; the report rides the terminal command result.",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "202": json_response("Dispatch accepted; poll GET /operations/{id} for the report.", sref("HubOperation"), hub_operation_example()),
                    "409": json_response("Target node is stale or offline.", api_error(), json!({"code": "node_unavailable", "message": "Target node is stale or offline", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration/diff",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Dispatch a diff command between two versions known to the node.",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "from", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"}),
                    json!({"name": "to", "in": "query", "required": true, "schema": {"type": "string"}, "example": "cfg-1734100000000-42"}),
                ],
                "responses": {
                    "202": json_response("Dispatch accepted; poll GET /operations/{id} for the report.", sref("HubOperation"), hub_operation_example()),
                    "409": json_response("Target node is stale or offline.", api_error(), json!({"code": "node_unavailable", "message": "Target node is stale or offline", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration/apply",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Apply a configuration to one node through a single-target rollout (durable Hubs; approval gate may apply).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(sref("ConfigCandidate"), config_candidate_example()),
                "responses": {
                    "202": json_response("Rollout created for the single target.", sref("SingleNodeRolloutResponse"), json!({
                        "rollout_id": "ro-1734100000000",
                        "config_version_id": "cfg-1734100000000-42",
                        "config_version": "cfg-1734100000000-42",
                        "state": "pending",
                        "batch_size": 1,
                        "current_batch": 0,
                        "total_targets": 1,
                        "actor": "operator",
                        "correlation_id": "req-7",
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100000000i64,
                        "resource_type": "configuration",
                        "resource_id": "__configuration__",
                        "node_id": "node-a",
                        "intent_id": "ro-1734100000000",
                        "generation": 1,
                        "desired_state": "configured",
                        "convergence_state": "pending"
                    })),
                    "400": json_response("Invalid configuration content.", api_error(), json!({"code": "invalid_configuration", "message": "unknown component kind: input/typo", "correlation_id": "req-7"})),
                    "422": json_response("The approval policy blocks unapproved content.", api_error(), json!({"code": "approval_required", "message": "configuration rollouts require an approved request; submit through the approval flow", "correlation_id": "req-7"})),
                    "503": json_response("Durable storage unavailable.", api_error(), json!({"code": "repository_unavailable", "message": "Durable control-plane storage is unavailable", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/configuration/rollback/{version}",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Roll one node back to a previously applied configuration version (durable Hubs).",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "version", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cfg-1734099000000-7"}),
                ],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Rollback rollout created for the single target.", sref("SingleNodeRolloutResponse"), json!({
                        "rollout_id": "ro-1734100001000",
                        "config_version_id": "cfg-1734099000000-7",
                        "config_version": "cfg-1734099000000-7",
                        "state": "pending",
                        "batch_size": 1,
                        "current_batch": 0,
                        "total_targets": 1,
                        "actor": "operator",
                        "correlation_id": "req-7",
                        "created_at_ms": 1734100001000i64,
                        "updated_at_ms": 1734100001000i64,
                        "resource_type": "configuration",
                        "resource_id": "__configuration__",
                        "node_id": "node-a",
                        "intent_id": "ro-1734100001000",
                        "generation": 1,
                        "desired_state": "configured",
                        "convergence_state": "pending"
                    })),
                    "422": json_response("The approval policy blocks rollback of a version that was never applied, or the rollout was rejected.", api_error(), json!({"code": "approval_required", "message": "rollback target 'cfg-1734099000000-7' was never applied to node 'node-a'; under the approval policy only previously applied versions may roll back — submit new content through the approval flow", "correlation_id": "req-7"})),
                    "503": json_response("Durable storage unavailable.", api_error(), json!({"code": "repository_unavailable", "message": "Durable control-plane storage is unavailable", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/streams/{id}/{action}",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Dispatch a stream lifecycle command (start/stop/restart) to one node.",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"}),
                    json!({"name": "action", "in": "path", "required": true, "schema": {"type": "string", "enum": ["start", "stop", "restart"]}, "example": "restart"}),
                ],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "202": json_response("Durable Hubs answer with the accepted intent; volatile Hubs answer with the enqueued operation.", json!({"oneOf": [sref("AcceptedIntentResponse"), sref("HubOperation")]}), json!({
                        "operation_id": "intent-1734100000123",
                        "intent_id": "intent-1734100000123",
                        "node_id": "node-a",
                        "stream_id": "orders",
                        "generation": 3,
                        "desired_state": "running",
                        "config_version": null,
                        "action_id": "restart-1734100000000-42",
                        "intent_state": "accepted",
                        "convergence": "pending"
                    })),
                    "400": json_response("Unsupported node operation.", api_error(), json!({"code": "invalid_operation", "message": "Unsupported node operation", "correlation_id": "req-7"})),
                    "409": json_response("Target node is stale or offline.", api_error(), json!({"code": "node_unavailable", "message": "Target node is stale or offline", "correlation_id": "req-7"})),
                    "412": json_response("If-Match generation conflict.", api_error(), json!({"code": "generation_conflict", "message": "Expected generation 3, current generation 4", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/streams/{id}/desired-state",
            method: "put",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Set a stream's desired state on one node (durable convergence).",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"}),
                ],
                "requestBody": json_request(sref("DesiredStateRequest"), json!({"state": "running", "config_version": null, "action_id": null})),
                "responses": {
                    "202": json_response("Desired state stored; the response carries the accepted intent (volatile Hubs answer with the enqueued operation).", json!({"oneOf": [sref("AcceptedIntentResponse"), sref("HubOperation")]}), json!({
                        "operation_id": "intent-1734100000123",
                        "intent_id": "intent-1734100000123",
                        "node_id": "node-a",
                        "stream_id": "orders",
                        "generation": 3,
                        "desired_state": "running",
                        "config_version": "cfg-1734100000000-42",
                        "action_id": null,
                        "intent_state": "accepted",
                        "convergence": "pending"
                    })),
                    "412": json_response("If-Match generation conflict.", api_error(), json!({"code": "generation_conflict", "message": "Expected generation 3, current generation 4", "correlation_id": "req-7"})),
                    "409": json_response("Idempotency key reused for a different mutation.", api_error(), json!({"code": "idempotency_key_reused", "message": "Idempotency-Key was already used for a different mutation", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/streams/{id}/actions/restart",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Restart a stream on one node with an explicit action id (idempotent retry window).",
                "parameters": [
                    json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "orders"}),
                ],
                "requestBody": json_request(sref("RestartActionRequest"), json!({"action_id": "restart-1734100000000-42"})),
                "responses": {
                    "202": json_response("Restart intent accepted (volatile Hubs answer with the enqueued operation).", json!({"oneOf": [sref("AcceptedIntentResponse"), sref("HubOperation")]}), json!({
                        "operation_id": "intent-1734100000123",
                        "intent_id": "intent-1734100000123",
                        "node_id": "node-a",
                        "stream_id": "orders",
                        "generation": 3,
                        "desired_state": "running",
                        "config_version": null,
                        "action_id": "restart-1734100000000-42",
                        "intent_state": "accepted",
                        "convergence": "pending"
                    })),
                    "422": json_response("The action id is not a valid header value.", api_error(), json!({"code": "validation_failed", "message": "action_id must be a valid header value", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: fleet maintenance / node credentials
        // -----------------------------------------------------------------
        Operation {
            path: "/nodes/{node_id}/drain",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Set a node to draining (no new placements; existing work converges elsewhere).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("The updated node snapshot.", sref("HubNode"), json!({
                        "id": "node-a",
                        "protocol_version": "v1",
                        "version": "0.6.0",
                        "state": "draining",
                        "capabilities": ["job_runtime", "state_backend"],
                        "last_seen_at_ms": 1734100000000i64,
                        "lease_expires_at_ms": 1734100015000i64,
                        "report_seq": 91,
                        "streams_total": 4,
                        "streams_running": 2,
                        "streams_failed": 0,
                        "maintenance_state": "draining",
                        "labels": {}
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/maintenance",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Put a node into maintenance (no new placements, no reconciliation churn).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("The updated node snapshot.", sref("HubNode"), json!({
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
                        "maintenance_state": "maintenance",
                        "labels": {}
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/maintenance",
            method: "delete",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Resume a node (clear draining/maintenance).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("The updated node snapshot.", sref("HubNode"), json!({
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
                        "labels": {}
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/labels",
            method: "put",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Replace a node's label map (the submitted map becomes the full set).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(sref("ReplaceLabelsRequest"), json!({"labels": {"region": "eu-1", "tier": "gold"}})),
                "responses": {
                    "200": json_response("The node's new labels.", sref("NodeLabelsResponse"), json!({"node_id": "node-a", "labels": {"region": "eu-1", "tier": "gold"}})),
                    "400": json_response("Invalid label key/value.", api_error(), json!({"code": "invalid_labels", "message": "label keys must match [a-z0-9-]", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/credentials",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List a node's enrollment credentials (metadata only).",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "responses": {
                    "200": json_response("Credential views.", json!({"type": "array", "items": sref("NodeCredentialView")}), json!([{
                        "credential_id": "nc-1734100000000",
                        "node_id": "node-a",
                        "label": "rack-7 enroll",
                        "created_at_ms": 1734100000000i64,
                        "expires_at_ms": null,
                        "last_used_at_ms": 1734100009000i64,
                        "revoked_at_ms": null
                    }])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/nodes/{node_id}/credentials",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Mint a per-node enrollment credential; the token is returned exactly once.",
                "parameters": [json!({"name": "node_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "node-a"})],
                "requestBody": json_request(sref("CreateNodeCredentialRequest"), json!({"label": "rack-7 enroll", "expires_at_ms": null})),
                "responses": {
                    "201": json_response("Issued node credential and token.", sref("IssuedNodeCredentialResponse"), json!({
                        "credential": {"credential_id": "nc-1734100000000", "node_id": "node-a", "label": "rack-7 enroll", "created_at_ms": 1734100000000i64, "expires_at_ms": null, "last_used_at_ms": null, "revoked_at_ms": null},
                        "token": "arkn_nc-1734100000000_9f2c..."
                    })),
                    "409": json_response("Credential limit reached.", api_error(), json!({"code": "credential_limit", "message": "credential limit reached", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/node-credentials/{credential_id}/rotate",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Rotate a node credential; the new token is returned exactly once.",
                "parameters": [json!({"name": "credential_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "nc-1734100000000"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("Rotated node credential and token.", sref("IssuedNodeCredentialResponse"), json!({
                        "credential": {"credential_id": "nc-1734100000000", "node_id": "node-a", "label": "rack-7 enroll", "created_at_ms": 1734100000000i64, "expires_at_ms": null, "last_used_at_ms": null, "revoked_at_ms": null},
                        "token": "arkn_nc-1734100000000_5e1a..."
                    })),
                    "404": json_response("Unknown credential.", api_error(), json!({"code": "credential_not_found", "message": "No node credential 'nc-1734100000000'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/node-credentials/{credential_id}",
            method: "delete",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Revoke a node credential.",
                "parameters": [json!({"name": "credential_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "nc-1734100000000"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("Whether the credential was revoked by this call.", sref("RevokedResponse"), json!({"revoked": true})),
                    "404": json_response("Unknown credential.", api_error(), json!({"code": "credential_not_found", "message": "No node credential 'nc-1734100000000'", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: operations / events / audit / rollouts / approvals / webhooks
        // -----------------------------------------------------------------
        Operation {
            path: "/operations/status",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Hub reconciliation and queue health aggregates.",
                "responses": {
                    "200": json_response("Operational status snapshot.", sref("OperationalStatus"), json!({
                        "status": "healthy",
                        "ready": true,
                        "recovered": true,
                        "storage_ready": true,
                        "reconciliation": {"state": "healthy", "runs_total": 86400, "failures_total": 0, "last_success_at_ms": 1734100000000i64, "last_error_at_ms": null, "last_duration_ms": 12, "last_failure_class": null},
                        "node_states": {"online": 3},
                        "maintenance_states": {"active": 3},
                        "intent_states": {"succeeded": 1204},
                        "convergence_states": {"in_sync": 12},
                        "attempt_states": {"succeeded": 1204},
                        "failure_classes": {},
                        "outbox_pending": 0,
                        "outbox_claimed": 0,
                        "stale_nodes": 0,
                        "active_attempts": 12,
                        "non_terminal_intents": 0,
                        "oldest_pending_age_seconds": null
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/audit",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Query the Hub audit trail.",
                "parameters": [
                    page_param(),
                    page_size_param(),
                    query_param("resource_id", json!({"type": "string"}), "sensor-window-job"),
                    query_param("actor", json!({"type": "string"}), "operator"),
                    query_param("action", json!({"type": "string"}), "operator.configure"),
                    json!({"name": "from_ms", "in": "query", "required": false, "schema": {"type": "integer"}, "example": 1734000000000i64}),
                    json!({"name": "to_ms", "in": "query", "required": false, "schema": {"type": "integer"}, "example": 1734100000000i64}),
                ],
                "responses": {
                    "200": json_response("Page of audit records.", page("AuditRecord"), json!({
                        "items": [audit_record_example()],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "400": json_response("from_ms greater than to_ms.", api_error(), json!({"code": "invalid_audit_query", "message": "from_ms must not be greater than to_ms", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/events/stream",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Server-sent events stream of Hub events (Last-Event-ID replay).",
                "parameters": [
                    query_param("node_id", json!({"type": "string"}), "node-a"),
                    query_param("event_type", json!({"type": "string"}), "stream_started"),
                    query_param("stream_id", json!({"type": "string"}), "orders"),
                    query_param("correlation_id", json!({"type": "string"}), "req-7"),
                ],
                "responses": {
                    "200": {
                        "description": "SSE stream; each event's `event:` is the event type and `data:` is the HubEvent JSON.",
                        "content": {"text/event-stream": {"schema": {"type": "string"}, "example": "event: stream_started\ndata: {\"event_id\":1042,\"node_id\":\"node-a\",\"occurred_at_ms\":1734100000500,\"event_type\":\"stream_started\",\"stream_id\":\"orders\",\"outcome\":\"succeeded\"}\n\n"}},
                    },
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/rollouts",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List configuration rollouts (paginated).",
                "parameters": [page_param(), page_size_param()],
                "responses": {
                    "200": json_response("Page of rollouts.", page("RolloutRecord"), json!({
                        "items": [rollout_example()],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/rollouts",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Create a configuration rollout (explicit nodes XOR label selector).",
                "requestBody": json_request(sref("CreateRolloutRequest"), json!({
                    "config_version": "cfg-1734100000000-42",
                    "node_ids": ["node-a", "node-b"],
                    "batch_size": 2
                })),
                "responses": {
                    "202": json_response("Rollout created.", sref("RolloutRecord"), rollout_example()),
                    "400": json_response("Invalid rollout (unknown version, bad target selection).", api_error(), json!({"code": "invalid_rollout", "message": "unknown configuration version", "correlation_id": "req-7"})),
                    "422": json_response("The approval policy blocks unapproved rollouts.", api_error(), json!({"code": "approval_required", "message": "configuration rollouts require an approved request; submit through the approval flow", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/rollouts/{id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one rollout with its per-node targets.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "ro-1734100000000"})],
                "responses": {
                    "200": json_response("Rollout and targets.", json!({"type": "object", "required": ["rollout", "targets"], "properties": {"rollout": sref("RolloutRecord"), "targets": {"type": "array", "items": sref("RolloutTargetRecord")}}}), json!({
                        "rollout": rollout_example(),
                        "targets": [{
                            "rollout_id": "ro-1734100000000",
                            "node_id": "node-a",
                            "ordinal": 0,
                            "state": "succeeded",
                            "attempt_id": "attempt-1734100000456",
                            "error": null,
                            "observed_config_version": "cfg-1734100000000-42",
                            "updated_at_ms": 1734100000500i64
                        }]
                    })),
                    "404": json_response("Unknown rollout.", api_error(), json!({"code": "not_found", "message": "Rollout not found", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/rollouts/{id}/actions",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Act on a rollout (pause, resume, cancel, abort).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "ro-1734100000000"})],
                "requestBody": json_request(sref("RolloutActionRequest"), json!({"action": "pause"})),
                "responses": {
                    "202": json_response("The updated rollout.", sref("RolloutRecord"), rollout_example()),
                    "422": json_response("The action is invalid in the current rollout state.", api_error(), json!({"code": "invalid_rollout_action", "message": "rollout already completed", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config-approvals",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List configuration approval requests.",
                "parameters": [
                    page_param(),
                    page_size_param(),
                    query_param("status", json!({"type": "string", "enum": ["pending", "approving", "approved", "rejected", "expired"]}), "pending"),
                ],
                "responses": {
                    "200": json_response("Page of approval requests.", page("ConfigApprovalRequest"), json!({
                        "items": [{
                            "request_id": "apr-1734100000000",
                            "config_version_id": "cfg-1734100000000-42",
                            "targets": ["node-a", "node-b"],
                            "batch_size": 2,
                            "requester_id": "operator",
                            "status": "pending",
                            "approver_id": null,
                            "decided_at_ms": null,
                            "rollout_id": null,
                            "correlation_id": "apr-1734100000000",
                            "expires_at_ms": 1734186400000i64,
                            "created_at_ms": 1734100000000i64,
                            "updated_at_ms": 1734100000000i64,
                            "failure_note": null
                        }],
                        "page": 1,
                        "page_size": 50,
                        "total": 1
                    })),
                    "400": json_response("Unknown status filter.", api_error(), json!({"code": "invalid_status", "message": "unknown status 'queued'; expected one of pending, approving, approved, rejected, expired", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config-approvals",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Submit a configuration publish for a second principal's approval.",
                "requestBody": json_request(sref("SubmitApprovalRequest"), json!({
                    "config_version": "cfg-1734100000000-42",
                    "node_ids": ["node-a", "node-b"],
                    "batch_size": 2
                })),
                "responses": {
                    "201": json_response("The submitted approval request.", sref("ConfigApprovalRequest"), json!({
                        "request_id": "apr-1734100000000",
                        "config_version_id": "cfg-1734100000000-42",
                        "targets": ["node-a", "node-b"],
                        "batch_size": 2,
                        "requester_id": "operator",
                        "status": "pending",
                        "approver_id": null,
                        "decided_at_ms": null,
                        "rollout_id": null,
                        "correlation_id": "apr-1734100000000",
                        "expires_at_ms": 1734186400000i64,
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100000000i64,
                        "failure_note": null
                    })),
                    "400": json_response("Invalid request.", api_error(), json!({"code": "invalid_approval_request", "message": "unknown configuration version", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config-approvals/{id}",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Read one approval request.",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "apr-1734100000000"})],
                "responses": {
                    "200": json_response("The approval request.", sref("ConfigApprovalRequest"), json!({
                        "request_id": "apr-1734100000000",
                        "config_version_id": "cfg-1734100000000-42",
                        "targets": ["node-a", "node-b"],
                        "batch_size": 2,
                        "requester_id": "operator",
                        "status": "approved",
                        "approver_id": "admin",
                        "decided_at_ms": 1734100001000i64,
                        "rollout_id": "ro-1734100001000",
                        "correlation_id": "apr-1734100000000",
                        "expires_at_ms": 1734186400000i64,
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100001000i64,
                        "failure_note": null
                    })),
                    "404": json_response("Unknown approval request.", api_error(), json!({"code": "not_found", "message": "Approval request not found", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/config-approvals/{id}/decide",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Approve or reject an approval request (approving needs the second principal).",
                "parameters": [json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "apr-1734100000000"})],
                "requestBody": json_request(sref("ApprovalDecisionRequest"), json!({"decision": "approve", "note": "reviewed off-peak window"})),
                "responses": {
                    "202": json_response("The decided approval request (approving creates the rollout).", sref("ConfigApprovalRequest"), json!({
                        "request_id": "apr-1734100000000",
                        "config_version_id": "cfg-1734100000000-42",
                        "targets": ["node-a", "node-b"],
                        "batch_size": 2,
                        "requester_id": "operator",
                        "status": "approving",
                        "approver_id": "admin",
                        "decided_at_ms": 1734100001000i64,
                        "rollout_id": null,
                        "correlation_id": "apr-1734100000000",
                        "expires_at_ms": 1734186400000i64,
                        "created_at_ms": 1734100000000i64,
                        "updated_at_ms": 1734100001000i64,
                        "failure_note": null
                    })),
                    "400": json_response("Unknown decision.", api_error(), json!({"code": "invalid_decision", "message": "unknown decision 'maybe'; expected approve or reject", "correlation_id": "req-7"})),
                    "422": json_response("The decision conflicts with the request state.", api_error(), json!({"code": "invalid_decision", "message": "request already approved", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/webhooks",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "List webhook subscriptions (secrets never echoed).",
                "responses": {
                    "200": json_response("Subscription set.", sref("WebhookSubscriptionsResponse"), json!({
                        "subscriptions": [{
                            "id": "ops-slack",
                            "url": "https://hooks.example/arkflow",
                            "event_types": ["rollout.", "job.failed"],
                            "enabled": true,
                            "created_by": "operator",
                            "created_at_ms": 1734100000000i64,
                            "has_secret": true
                        }]
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/webhooks",
            method: "put",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Replace the full webhook subscription set.",
                "requestBody": json_request(sref("ReplaceWebhooksRequest"), json!({
                    "subscriptions": [{
                        "id": "ops-slack",
                        "url": "https://hooks.example/arkflow",
                        "event_types": ["rollout.", "job.failed"],
                        "enabled": true,
                        "secret": "whsec_..."
                    }]
                })),
                "responses": {
                    "200": json_response("The stored subscription set.", sref("WebhookSubscriptionsResponse"), json!({
                        "subscriptions": [{
                            "id": "ops-slack",
                            "url": "https://hooks.example/arkflow",
                            "event_types": ["rollout.", "job.failed"],
                            "enabled": true,
                            "created_by": "operator",
                            "created_at_ms": 1734100000000i64,
                            "has_secret": true
                        }]
                    })),
                    "400": json_response("Invalid subscriptions.", api_error(), json!({"code": "invalid_webhooks", "message": "subscription url must be https", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/webhooks/{webhook_id}/test",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Fire one synchronous signed test delivery.",
                "parameters": [json!({"name": "webhook_id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "ops-slack"})],
                "requestBody": json_request(json!({"type": "object", "nullable": true}), json!(null)),
                "responses": {
                    "200": json_response("Delivery outcome.", sref("WebhookTestOutcome"), json!({"delivered": true, "status": 200, "error": null})),
                    "404": json_response("Unknown subscription.", api_error(), json!({"code": "webhook_not_found", "message": "no webhook subscription named ops-slack", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: AI copilot
        // -----------------------------------------------------------------
        Operation {
            path: "/ai/chat",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Hub AI Copilot chat (server-sent events; disabled unless configured).",
                "requestBody": json_request(sref("AiChatRequest"), json!({
                    "messages": [{"role": "user", "content": "Draft a Kafka source for the orders topic."}],
                    "context": {"page": "streams", "node_id": "node-a"}
                })),
                "responses": {
                    "200": {
                        "description": "SSE stream of tool_start/tool_result/delta/proposal/done/error events; the `data:` payload is the event body.",
                        "content": {"text/event-stream": {"schema": {"type": "string"}, "example": "event: delta\ndata: {\"text\": \"Here is a draft ...\"}\n\nevent: done\ndata: {\"model\": \"claude\", \"tool_calls\": 2, \"prompt_tokens\": 812, \"completion_tokens\": 340, \"duration_ms\": 4200}\n\n"}},
                    },
                    "404": json_response("AI Copilot is not enabled on this Hub.", api_error(), json!({"code": "ai_copilot_disabled", "message": "AI Copilot is not enabled on this Hub", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: agent transport
        // -----------------------------------------------------------------
        Operation {
            path: "/agent/register",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Agent registration: exchange the node token for a session.",
                "requestBody": json_request(sref("RegisterRequest"), json!({
                    "node_id": "node-a",
                    "node_token": "node-secret",
                    "protocol_version": "v1",
                    "capabilities": ["job_runtime", "state_backend"],
                    "boot_id": "boot-1734100000000",
                    "data_address": "10.0.0.11:9426",
                    "data_plane_max_connections": 256
                })),
                "responses": {
                    "200": json_response("Session grant.", sref("RegisterResponse"), json!({
                        "node_id": "node-a",
                        "session_token": "ses-9f2c...",
                        "session_ttl_ms": 3600000,
                        "lease_ttl_ms": 15000,
                        "poll_interval_ms": 1000,
                        "protocol_version": "v1"
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/agent/heartbeat",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Agent heartbeat: renew the lease and report coarse state.",
                "requestBody": json_request(sref("HeartbeatRequest"), json!({
                    "node_id": "node-a",
                    "session_token": "ses-9f2c...",
                    "state": "running",
                    "protocol_version": "v1",
                    "software_version": "0.6.0",
                    "capabilities": ["job_runtime", "state_backend"],
                    "rollout_id": null
                })),
                "responses": {
                    "204": {"description": "Heartbeat accepted."},
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/agent/report",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Agent report: streams, operations, events, metrics, configuration.",
                "requestBody": json_request(sref("NodeReport"), json!({
                    "node_id": "node-a",
                    "session_token": "ses-9f2c...",
                    "version": "0.6.0",
                    "state": "running",
                    "capabilities": ["job_runtime", "state_backend"],
                    "streams": [stream_status_example(None)],
                    "operations": [],
                    "events": [],
                    "metrics": {"input_messages": 20480.0},
                    "jobs": {},
                    "configuration": {"node": {"id": "node-a"}, "streams": [], "jobs": []},
                    "configuration_version": "cfg-1734100000000-42",
                    "config_versions": [config_version_example()],
                    "job_tasks": {},
                    "boot_id": "boot-1734100000000",
                    "report_seq": 91,
                    "connected_hub": "http://hub:9425"
                })),
                "responses": {
                    "204": {"description": "Report accepted."},
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/agent/job-observations",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Agent Job-state observation (generation-scoped).",
                "requestBody": json_request(sref("JobObservationRequest"), json!({
                    "node_id": "node-a",
                    "session_token": "ses-9f2c...",
                    "job_id": "sensor-window-job",
                    "generation": 4,
                    "state": "running",
                    "error": null
                })),
                "responses": {
                    "204": {"description": "Observation accepted."},
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/agent/commands",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Poll the commands dispatched to one node.",
                "parameters": [
                    json!({"name": "node_id", "in": "query", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                    json!({"name": "session_token", "in": "query", "required": false, "schema": {"type": "string"}, "description": "Deprecated fallback; send the session token as `Authorization: Bearer`.", "example": null}),
                ],
                "responses": {
                    "200": json_response("Due commands for the node.", json!({"type": "array", "items": sref("AgentCommand")}), json!([{
                        "id": "cmd-1734100000120",
                        "operation_id": "hop-42",
                        "node_id": "node-a",
                        "operation": "start",
                        "resource_id": "orders",
                        "expires_at_ms": 1734100060000i64,
                        "generation": 3,
                        "action_id": null,
                        "config_version_id": null,
                        "attempt_id": "attempt-1734100000456",
                        "rollout_id": null,
                        "correlation_id": "req-7",
                        "payload": null,
                        "required_capabilities": []
                    }])),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/agent/commands/{id}/result",
            method: "post",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Deliver one command's terminal result.",
                "parameters": [
                    json!({"name": "id", "in": "path", "required": true, "schema": {"type": "string"}, "example": "cmd-1734100000120"}),
                    json!({"name": "node_id", "in": "query", "required": true, "schema": {"type": "string"}, "example": "node-a"}),
                ],
                "requestBody": json_request(sref("CommandResult"), json!({
                    "command_id": "cmd-1734100000120",
                    "operation_id": "hop-42",
                    "state": "succeeded",
                    "progress": 100,
                    "error": null,
                    "correlation_id": "req-7",
                    "generation": 3,
                    "observed_generation": 3,
                    "action_id": null,
                    "failure_class": null,
                    "config_version_id": null,
                    "rollout_id": null,
                    "observed_checkpoint_id": null,
                    "checkpoint_manifest_uri": null
                })),
                "responses": {
                    "200": json_response("The settled operation.", sref("HubOperation"), hub_operation_example()),
                    "400": json_response("The path id and body command_id disagree.", api_error(), json!({"code": "command_rejected", "message": "path id does not match command_id", "correlation_id": "req-7"})),
                    "default": default_error(),
                },
            }),
        },
        // -----------------------------------------------------------------
        // Hub: OIDC status + conditional login flow
        // -----------------------------------------------------------------
        Operation {
            path: "/auth/oidc/status",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "OIDC login availability and current session identity.",
                "responses": {
                    "200": json_response("Login availability and the caller's principal, if any.", sref("OidcStatusResponse"), json!({
                        "login_enabled": true,
                        "authenticated": false,
                        "principal": null
                    })),
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/auth/oidc/login",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "Start the OIDC authorization-code login (redirect to the issuer).",
                "responses": {
                    "302": {
                        "description": "Redirect to the identity provider's authorization endpoint (also answers 200 with a redirect body for same-origin flows).",
                        "content": {"text/html": {"schema": {"type": "string"}, "example": "<!DOCTYPE html><html><body>Redirecting…</body></html>"}},
                    },
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/auth/oidc/callback",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "OIDC authorization-code callback; establishes the console session.",
                "parameters": [
                    json!({"name": "code", "in": "query", "required": true, "schema": {"type": "string"}, "example": "auth-code-from-idp"}),
                    json!({"name": "state", "in": "query", "required": true, "schema": {"type": "string"}, "example": "oidc-state-nonce"}),
                ],
                "responses": {
                    "200": {
                        "description": "Session established; sets the arkflow_session cookie.",
                        "content": {"text/html": {"schema": {"type": "string"}, "example": "<!DOCTYPE html><html><body>Signed in</body></html>"}},
                    },
                    "default": default_error(),
                },
            }),
        },
        Operation {
            path: "/auth/oidc/logout",
            method: "get",
            planes: &[Plane::Hub],
            op: json!({
                "summary": "End the OIDC console session.",
                "responses": {
                    "200": {
                        "description": "Session cleared; the cookie is invalidated.",
                        "content": {"text/html": {"schema": {"type": "string"}, "example": "<!DOCTYPE html><html><body>Signed out</body></html>"}},
                    },
                    "default": default_error(),
                },
            }),
        },
    ]
}

// ---------------------------------------------------------------------------
// rendering
// ---------------------------------------------------------------------------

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
        "openapi": "3.0.3",
        "info": {
            "title": "ArkFlow control-plane API",
            "version": "v1",
            "description": "Real request/response schemas and examples for the versioned control-plane API, derived from the Rust handler types and reconciled against the live axum routers by crates/arkflow-server (see openspec ci-hygiene-gates). Served under the configured api_prefix (default /api/v1).",
        },
        "servers": [{"url": "/api/v1"}],
        "paths": paths,
        "components": {"schemas": Value::Object(schemas)},
    })
}
