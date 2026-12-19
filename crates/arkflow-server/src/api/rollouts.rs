//! Configuration rollout handlers on the Hub API.
use super::{hub_problem, problem, require_operator_action};
use crate::api_contract::{CreateRolloutRequest, OperatorAction, RolloutActionRequest};
use crate::hub;
use crate::storage::RolloutRecord;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;

/// Rollout wire view with the derived batch contract (see
/// `polish-console-fixes`): `total_batches` is the real denominator and
/// `completed_batches` counts fully-succeeded batches, so the console can
/// render「第 N/M 批」without reconstructing either from the 0-based
/// `current_batch` cursor (whose ceiling over the live target count produced
/// the「第 2/1 批」denominator bug).
pub(super) fn rollout_view(rollout: &RolloutRecord) -> serde_json::Value {
    let total_batches = rollout.total_targets.div_ceil(rollout.batch_size.max(1));
    let completed_batches = rollout.current_batch.min(total_batches);
    serde_json::json!({
        "rollout_id": rollout.rollout_id,
        "config_version_id": rollout.config_version_id,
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
    })
}

pub(super) async fn create_rollout(
    State(hub): State<hub::Hub>,
    headers: HeaderMap,
    Json(request): Json<CreateRolloutRequest>,
) -> Response {
    let principal = match require_operator_action(
        &hub,
        &headers,
        OperatorAction::ManageRollouts,
        "rollout",
        None,
    )
    .await
    {
        Ok(principal) => principal,
        Err(response) => return response,
    };
    if let Err(message) = hub.ensure_rollout_creation_allowed() {
        return problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "approval_required",
            message,
        );
    }
    let node_ids = match super::resolve_target_selection(
        &hub,
        request.node_ids,
        request.target_selector,
    )
    .await
    {
        Ok(node_ids) => node_ids,
        Err(response) => return response,
    };
    let actor = Some(principal.id);
    let correlation_id = headers
        .get("x-correlation-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    match hub
        .create_rollout(
            request.config_version,
            node_ids,
            request.batch_size,
            actor,
            correlation_id,
        )
        .await
    {
        Ok(rollout) => (StatusCode::ACCEPTED, Json(rollout_view(&rollout))).into_response(),
        Err(hub::HubError::Invalid(message)) => {
            problem(StatusCode::BAD_REQUEST, "invalid_rollout", message)
        }
        Err(error) => hub_problem(error),
    }
}

pub(super) async fn hub_rollouts(
    State(hub): State<hub::Hub>,
    Query(query): Query<super::ListPageQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) =
        require_operator_action(&hub, &headers, OperatorAction::Read, "rollout", None).await
    {
        return response;
    }
    match hub.rollouts().await {
        Ok(rollouts) => Json(super::page_items(
            rollouts.iter().map(rollout_view).collect(),
            &(&query).into(),
        ))
        .into_response(),
        Err(error) => hub_problem(error),
    }
}

pub(super) async fn hub_rollout(
    State(hub): State<hub::Hub>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::Read,
        "rollout",
        Some(id.clone()),
    )
    .await
    {
        return response;
    }
    match hub.rollout(&id).await {
        Ok(Some((rollout, targets))) => Json(serde_json::json!({
            "rollout": rollout_view(&rollout),
            "targets": targets,
        }))
        .into_response(),
        Ok(None) => problem(
            StatusCode::NOT_FOUND,
            "not_found",
            "Rollout not found".into(),
        ),
        Err(error) => hub_problem(error),
    }
}

pub(super) async fn rollout_action(
    State(hub): State<hub::Hub>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<RolloutActionRequest>,
) -> Response {
    let principal = match require_operator_action(
        &hub,
        &headers,
        OperatorAction::ManageRollouts,
        "rollout",
        Some(id.clone()),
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
    match hub
        .act_rollout(
            &id,
            &request.action,
            request.config_version,
            Some(principal.id),
            correlation_id,
        )
        .await
    {
        Ok(rollout) => (StatusCode::ACCEPTED, Json(rollout_view(&rollout))).into_response(),
        Err(hub::HubError::Invalid(message)) => problem(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_rollout_action",
            message,
        ),
        Err(error) => hub_problem(error),
    }
}
