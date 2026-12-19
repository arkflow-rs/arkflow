//! Configuration report/draft/validate/diff/apply/rollback handlers for the
//! local control plane and the Hub's node-targeted configuration API.
use super::{problem, require_operator_action, DiffQuery};
use crate::api_contract::OperatorAction;
use crate::hub;
use crate::hub::AgentOperation;
use crate::storage;
use arkflow_core::configuration::{
    parse_and_validate, redacted_candidate, redacted_config, ConfigCandidate,
};
use arkflow_core::control_plane::ControlPlane;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};

pub(super) async fn hub_configuration(
    State(hub): State<hub::Hub>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::Read,
        "configuration",
        Some(node_id.clone()),
    )
    .await
    {
        return response;
    }
    match hub.configuration(&node_id).await {
        Some(configuration) => Json(configuration).into_response(),
        None => problem(
            StatusCode::NOT_FOUND,
            "node_configuration_unavailable",
            "Node has not reported configuration".into(),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ConfigVersionsQuery {
    source: Option<ConfigVersionSource>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConfigVersionSource {
    Hub,
}

pub(super) async fn hub_configuration_versions(
    State(hub): State<hub::Hub>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ConfigVersionsQuery>,
) -> Response {
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::Read,
        "configuration",
        Some(node_id.clone()),
    )
    .await
    {
        return response;
    }
    if hub.configuration(&node_id).await.is_none() {
        return problem(
            StatusCode::NOT_FOUND,
            "node_configuration_unavailable",
            "Node has not reported configuration".into(),
        );
    }
    if matches!(query.source, Some(ConfigVersionSource::Hub)) {
        // Agent-local IDs can never identify a durable Hub publication, and
        // old Hubs ignore the query. Distinct object responses let clients
        // fail closed instead of guessing which ID namespace accepts writes.
        return match hub.storage() {
            Some(storage) => match storage.applied_config_publications(node_id).await {
                Ok(items) => {
                    Json(serde_json::json!({"source": "hub", "items": items})).into_response()
                }
                Err(error) => super::hub_problem(error.into()),
            },
            None => Json(serde_json::json!({"source": "agent"})).into_response(),
        };
    }
    Json(hub.config_versions(&node_id).await).into_response()
}

/// Read-only configuration reports (validation, version diff) dispatched to
/// the selected node. Unlike apply/rollback these never create versions or
/// rollouts: the report rides the terminal command result.
pub(super) async fn hub_readonly_configuration_command(
    hub: &hub::Hub,
    node_id: String,
    operation: &str,
    payload: serde_json::Value,
    headers: &HeaderMap,
) -> Response {
    if let Err(response) = require_operator_action(
        hub,
        headers,
        OperatorAction::Configure,
        "configuration",
        Some(node_id.clone()),
    )
    .await
    {
        return response;
    }
    let correlation_id = headers
        .get("x-correlation-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    match hub
        .enqueue_with_payload(
            node_id,
            AgentOperation::parse(operation),
            "configuration".into(),
            correlation_id,
            Some(payload),
        )
        .await
    {
        Ok(operation) => (StatusCode::ACCEPTED, Json(operation)).into_response(),
        Err(hub::HubError::NodeUnavailable) => problem(
            StatusCode::CONFLICT,
            "node_unavailable",
            "Target node is stale or offline".into(),
        ),
        Err(_) => problem(
            StatusCode::BAD_REQUEST,
            "command_rejected",
            "Invalid configuration command".into(),
        ),
    }
}

pub(super) async fn hub_validate_configuration(
    State(hub): State<hub::Hub>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    Json(candidate): Json<ConfigCandidate>,
) -> Response {
    let payload = match serde_json::to_value(candidate) {
        Ok(payload) => payload,
        Err(_) => {
            return problem(
                StatusCode::BAD_REQUEST,
                "invalid_configuration",
                "Configuration payload is not serializable".into(),
            )
        }
    };
    hub_readonly_configuration_command(&hub, node_id, "validate_configuration", payload, &headers)
        .await
}

pub(super) async fn hub_configuration_diff(
    State(hub): State<hub::Hub>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<DiffQuery>,
) -> Response {
    hub_readonly_configuration_command(
        &hub,
        node_id,
        "diff_configuration",
        serde_json::json!({"from": query.from, "to": query.to}),
        &headers,
    )
    .await
}

pub(super) async fn hub_apply_configuration(
    State(hub): State<hub::Hub>,
    Path(node_id): Path<String>,
    headers: HeaderMap,
    Json(candidate): Json<ConfigCandidate>,
) -> Response {
    hub_configuration_command(&hub, node_id, "apply_configuration", candidate, &headers).await
}

pub(super) async fn hub_rollback_configuration(
    State(hub): State<hub::Hub>,
    Path((node_id, version)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    hub_configuration_command(
        &hub,
        node_id,
        "rollback_configuration",
        serde_json::json!({"id": version}),
        &headers,
    )
    .await
}

pub(super) async fn hub_configuration_command<T: Serialize>(
    hub: &hub::Hub,
    node_id: String,
    operation: &str,
    payload: T,
    headers: &HeaderMap,
) -> Response {
    let principal = match require_operator_action(
        hub,
        headers,
        OperatorAction::Configure,
        "configuration",
        Some(node_id.clone()),
    )
    .await
    {
        Ok(principal) => principal,
        Err(response) => return response,
    };
    let correlation_id = headers
        .get("x-correlation-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let payload = match serde_json::to_value(payload) {
        Ok(payload) => payload,
        Err(_) => {
            return problem(
                StatusCode::BAD_REQUEST,
                "invalid_configuration",
                "Configuration payload is not serializable".into(),
            )
        }
    };
    if hub.has_storage() {
        // The approval gate: forward application requires an approved
        // request; rollback may only target a version that was actually
        // applied to this node (never-applied content would ride the
        // rollback path around the gate).
        if hub.approval_required() {
            let blocked = if operation == "apply_configuration" {
                Some(
                    hub.ensure_rollout_creation_allowed()
                        .expect_err("policy enabled"),
                )
            } else {
                let version = payload
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                match hub
                    .version_was_applied_to(&version, std::slice::from_ref(&node_id))
                    .await
                {
                    Ok(true) => None,
                    Ok(false) => Some(format!(
                        "rollback target '{}' was never applied to node '{}'; under the \
                         approval policy only previously applied versions may roll back \
                         — submit new content through the approval flow",
                        version, node_id
                    )),
                    Err(_) => Some(format!(
                        "cannot verify that rollback target '{}' was applied to node \
                         '{}'; submit new content through the approval flow",
                        version, node_id
                    )),
                }
            };
            if let Some(message) = blocked {
                return problem(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "approval_required",
                    message,
                );
            }
        }
        let config_version_id = if operation == "apply_configuration" {
            headers
                .get("x-config-version")
                .and_then(|value| value.to_str().ok())
                .filter(|value| !value.trim().is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    let timestamp = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|duration| duration.as_millis())
                        .unwrap_or_default();
                    format!("cfg-{timestamp}-{}", std::process::id())
                })
        } else {
            payload
                .get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .unwrap_or_default()
        };
        let rollout = if operation == "apply_configuration" {
            hub.create_rollout_with_content(
                config_version_id,
                payload.to_string(),
                vec![node_id.clone()],
                1,
                Some(principal.id.clone()),
                correlation_id.clone(),
            )
            .await
        } else {
            hub.create_rollout(
                config_version_id,
                vec![node_id.clone()],
                1,
                Some(principal.id.clone()),
                correlation_id.clone(),
            )
            .await
        };
        match rollout {
            Ok(rollout) => {
                return (
                    StatusCode::ACCEPTED,
                    Json(single_node_rollout_response(&rollout, &node_id)),
                )
                    .into_response()
            }
            Err(hub::HubError::Invalid(message)) => {
                return problem(StatusCode::BAD_REQUEST, "invalid_configuration", message)
            }
            Err(hub::HubError::StorageUnavailable) => {
                return problem(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "repository_unavailable",
                    "Durable control-plane storage is unavailable".into(),
                )
            }
            Err(error) => {
                return problem(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "repository_unavailable",
                    error.to_string(),
                )
            }
        }
    }
    match hub
        .enqueue_with_payload(
            node_id,
            AgentOperation::parse(operation),
            "configuration".into(),
            correlation_id,
            Some(payload),
        )
        .await
    {
        Ok(operation) => (StatusCode::ACCEPTED, Json(operation)).into_response(),
        Err(hub::HubError::NodeUnavailable) => problem(
            StatusCode::CONFLICT,
            "node_unavailable",
            "Target node is stale or offline".into(),
        ),
        _ => problem(
            StatusCode::BAD_REQUEST,
            "command_rejected",
            "Invalid configuration command".into(),
        ),
    }
}

pub(super) fn single_node_rollout_response(
    rollout: &storage::RolloutRecord,
    node_id: &str,
) -> serde_json::Value {
    // Derived batch contract mirrors `rollout_view` (api/rollouts.rs).
    let total_batches = rollout.total_targets.div_ceil(rollout.batch_size.max(1));
    let completed_batches = rollout.current_batch.min(total_batches);
    serde_json::json!({
        "rollout_id": rollout.rollout_id,
        "config_version_id": rollout.config_version_id,
        "config_version": rollout.config_version_id,
        "state": rollout.state,
        "batch_size": rollout.batch_size,
        "current_batch": rollout.current_batch,
        "total_targets": rollout.total_targets,
        "total_batches": total_batches,
        "completed_batches": completed_batches,
        "actor": rollout.actor,
        "correlation_id": rollout.correlation_id,
        "created_at_ms": rollout.created_at_ms,
        "updated_at_ms": rollout.updated_at_ms,
        "resource_type": "configuration",
        "resource_id": "__configuration__",
        "node_id": node_id,
        "intent_id": rollout.rollout_id,
        "generation": 1,
        "desired_state": "configured",
        "convergence_state": "pending",
    })
}

pub(super) async fn configuration(State(cp): State<ControlPlane>) -> Response {
    match redacted_config(&cp.configuration().await) {
        Ok(value) => Json(value).into_response(),
        Err(error) => problem(
            StatusCode::INTERNAL_SERVER_ERROR,
            "configuration_failed",
            error.to_string(),
        ),
    }
}

pub(super) async fn configuration_draft(State(cp): State<ControlPlane>) -> Response {
    match cp.draft().await {
        Some(value) => Json(value).into_response(),
        None => (StatusCode::NO_CONTENT, ()).into_response(),
    }
}

pub(super) async fn save_configuration_draft(
    State(cp): State<ControlPlane>,
    Json(candidate): Json<ConfigCandidate>,
) -> Response {
    Json(cp.set_draft(candidate).await).into_response()
}

pub(super) async fn configuration_diff(
    State(cp): State<ControlPlane>,
    Query(query): Query<DiffQuery>,
) -> Response {
    // Purpose-built 404 messages: the raw store error text (`No such file
    // or directory (os error 2)`) is an internal detail — the consumer
    // learns that the version does not exist, nothing more.
    let from = match cp.version_store().load(&query.from) {
        Ok(value) => value,
        Err(_) => {
            return problem(
                StatusCode::NOT_FOUND,
                "configuration_version_not_found",
                format!("Configuration version '{}' does not exist", query.from),
            )
        }
    };
    let to = match cp.version_store().load(&query.to) {
        Ok(value) => value,
        Err(_) => {
            return problem(
                StatusCode::NOT_FOUND,
                "configuration_version_not_found",
                format!("Configuration version '{}' does not exist", query.to),
            )
        }
    };
    Json(serde_json::json!({"from": query.from, "to": query.to, "changed": from.content != to.content, "from_format": from.format, "to_format": to.format})).into_response()
}

pub(super) async fn validate_configuration(
    // The state extractor stays so the route keeps the shared handler shape;
    // validation itself is stateless (the auth decision lives in the route
    // middleware, not the handler).
    State(_cp): State<ControlPlane>,
    Json(candidate): Json<ConfigCandidate>,
) -> Response {
    // Validation parses and resolves secret references and constructs every
    // component in the candidate, so it rides behind the same route-level
    // authentication as every other API endpoint: an open endpoint would
    // hand unauthenticated callers a node-local env/file oracle and a
    // per-request construction load.
    match parse_and_validate(&candidate) {
        Ok(report) => Json(report).into_response(),
        Err(issue) => Json(arkflow_core::configuration::ConfigValidationReport {
            valid: false,
            errors: vec![issue],
        })
        .into_response(),
    }
}

pub(super) async fn configuration_versions(State(cp): State<ControlPlane>) -> Response {
    match cp.versions() {
        Ok(value) => Json(value).into_response(),
        Err(error) => problem(
            StatusCode::INTERNAL_SERVER_ERROR,
            "configuration_versions_failed",
            error.to_string(),
        ),
    }
}

/// `GET /configuration/versions/{id}/content` (polish-console-fixes D2):
/// the version's full configuration content, redacted through the same
/// safe-display rules as the active-config view. The console pulls this for
/// the publish detail and the pre-publish unified diff.
pub(super) async fn configuration_version_content(
    State(cp): State<ControlPlane>,
    Path(id): Path<String>,
) -> Response {
    let candidate = match cp.version_store().load(&id) {
        Ok(value) => value,
        Err(error) => {
            return problem(
                StatusCode::NOT_FOUND,
                "configuration_version_not_found",
                error.to_string(),
            )
        }
    };
    match redacted_candidate(&candidate) {
        Ok(value) => Json(serde_json::json!({
            "id": id,
            "format": "json",
            "content": serde_json::to_string_pretty(&value).unwrap_or_default(),
        }))
        .into_response(),
        Err(error) => problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "configuration_content_unavailable",
            error.to_string(),
        ),
    }
}

pub(super) async fn apply_configuration(
    State(cp): State<ControlPlane>,
    Json(candidate): Json<ConfigCandidate>,
) -> Response {
    match cp.apply_configuration(&candidate).await {
        Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(),
        Err(error) => problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "configuration_apply_failed",
            error.to_string(),
        ),
    }
}

pub(super) async fn rollback_configuration(
    State(cp): State<ControlPlane>,
    Path(id): Path<String>,
) -> Response {
    // Classify the TARGET version by loading exactly that record — not by
    // listing the whole history, which would let one corrupt unrelated
    // record block the rollback of an intact target. A missing target is a
    // 404 with a purpose-built message; the previous behavior mapped the
    // internal load error (`Configuration error: IO error: No such file or
    // directory`) straight into a 422 body. Only a genuinely failed
    // execution falls through to the 422 path below.
    match cp.version_store().load(&id) {
        Err(arkflow_core::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return problem(
                StatusCode::NOT_FOUND,
                "configuration_version_not_found",
                format!("Configuration version '{id}' does not exist"),
            );
        }
        // The store rejected the id itself (not a record read): same 404
        // semantics as a missing target.
        Err(arkflow_core::Error::Config(_)) => {
            return problem(
                StatusCode::NOT_FOUND,
                "configuration_version_not_found",
                format!("Configuration version '{id}' does not exist"),
            );
        }
        _ => {}
    }
    match cp.rollback_configuration(&id).await {
        Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(),
        Err(error) => problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "configuration_rollback_failed",
            error.to_string(),
        ),
    }
}
