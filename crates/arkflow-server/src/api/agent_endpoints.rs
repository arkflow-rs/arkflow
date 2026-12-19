//! Agent-facing Hub endpoints: register, heartbeat, report, job observations,
//! command poll, and command-result delivery.
use super::{hub_problem, problem};
use crate::hub;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;

async fn enforce_agent_mtls(
    hub: &hub::Hub,
    node_id: &str,
    connect_info: Option<&axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
) -> Result<Option<hub::PeerClientCert>, Box<Response>> {
    let peer_cert = connect_info.and_then(|info| info.0 .0.peer_cert.clone());
    let expected_cert_node_id = hub.expected_cert_node_id(node_id).await;
    if (hub.mtls_enforced() || expected_cert_node_id.is_some()) && peer_cert.is_none() {
        hub.audit_agent_auth_rejection(
            node_id,
            "missing_client_certificate",
            if expected_cert_node_id.is_some() {
                "client certificate required for certificate-bound node session"
            } else {
                "mTLS client certificate required for agent endpoint"
            },
        )
        .await;
        return Err(Box::new(hub_problem(hub::HubError::Unauthorized)));
    }
    if let Some(cert) = peer_cert.as_ref() {
        let bound_mismatch = expected_cert_node_id
            .as_deref()
            .is_some_and(|bound| !cert.node_ids.iter().any(|id| id == bound));
        let claim_mismatch =
            !cert.node_ids.is_empty() && !cert.node_ids.iter().any(|id| id == node_id);
        if bound_mismatch || claim_mismatch {
            hub.audit_agent_auth_rejection(
                node_id,
                "cert_node_identity_mismatch",
                "client certificate SAN does not match node_id",
            )
            .await;
            return Err(Box::new(hub_problem(hub::HubError::Unauthorized)));
        }
    }
    Ok(peer_cert)
}

pub(super) async fn agent_register(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    Json(request): Json<hub::RegisterRequest>,
) -> Response {
    let peer_cert = match enforce_agent_mtls(&hub, &request.node_id, connect_info.as_ref()).await {
        Ok(cert) => cert,
        Err(response) => return *response,
    };
    match hub
        .register_with_peer_cert(request, peer_cert.as_ref())
        .await
    {
        Ok(response) => (
            [(axum::http::header::CACHE_CONTROL, "no-store")],
            Json(response),
        )
            .into_response(),
        Err(error) => hub_problem(error),
    }
}
pub(super) async fn agent_heartbeat(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    Json(request): Json<hub::HeartbeatRequest>,
) -> Response {
    if let Err(response) =
        enforce_agent_mtls(&hub, &request.auth.node_id, connect_info.as_ref()).await
    {
        return *response;
    }
    match hub.heartbeat(request).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => hub_problem(error),
    }
}
pub(super) async fn agent_report(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    Json(request): Json<hub::VersionedNodeReport>,
) -> Response {
    if let Err(response) =
        enforce_agent_mtls(&hub, &request.report.auth.node_id, connect_info.as_ref()).await
    {
        return *response;
    }
    match hub.report_with_identities(request).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => hub_problem(error),
    }
}
pub(super) async fn agent_job_observation(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    Json(request): Json<hub::JobObservationRequest>,
) -> Response {
    if let Err(response) =
        enforce_agent_mtls(&hub, &request.auth.node_id, connect_info.as_ref()).await
    {
        return *response;
    }
    match hub.report_job_observation(request).await {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => hub_problem(error),
    }
}
/// Session tokens embedded in URL query strings leak into reverse-proxy and
/// access logs. Prefer the `Authorization: Bearer` header; the query param
/// remains accepted for older Agents.
/// Resolve the Agent session credential from its two accepted transports. The
/// header wins so a client that sends both is never authenticated by the stale
/// query value; the query parameter is the deprecated fallback that keeps older
/// Agents working through the transition window.
pub(super) fn agent_session_token(
    headers: &HeaderMap,
    query_token: Option<String>,
) -> Option<String> {
    bearer_session_token(headers).or(query_token)
}

pub(super) fn bearer_session_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
}

/// Query parameters for the agent command endpoints. The session token is
/// optional here: it travels in the `Authorization: Bearer` header; the query
/// field remains accepted for older Agents.
#[derive(serde::Deserialize)]
pub(super) struct AgentCommandsQuery {
    node_id: String,
    session_token: Option<String>,
}

pub(super) async fn agent_commands(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    headers: HeaderMap,
    Query(query): Query<AgentCommandsQuery>,
) -> Response {
    if let Err(response) = enforce_agent_mtls(&hub, &query.node_id, connect_info.as_ref()).await {
        return *response;
    }
    if query.session_token.is_some() {
        // The query parameter leaks the live session credential into
        // tracing/proxy logs (the trace layer records the full URI).
        tracing::warn!(
            node_id = %query.node_id,
            "agent session token supplied via query parameter; this is deprecated and will be removed - send it in the Authorization: Bearer header"
        );
    }
    let Some(session_token) = agent_session_token(&headers, query.session_token) else {
        return problem(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing session token".into(),
        );
    };
    match hub
        .commands(hub::AgentAuth {
            node_id: query.node_id,
            session_token,
        })
        .await
    {
        Ok(commands) => Json(commands).into_response(),
        Err(error) => hub_problem(error),
    }
}
pub(super) async fn agent_command_result(
    State(hub): State<hub::Hub>,
    connect_info: Option<axum::Extension<axum::extract::ConnectInfo<super::HubTlsConnectInfo>>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<AgentCommandsQuery>,
    Json(result): Json<hub::CommandResult>,
) -> Response {
    if let Err(response) = enforce_agent_mtls(&hub, &query.node_id, connect_info.as_ref()).await {
        return *response;
    }
    if query.session_token.is_some() {
        tracing::warn!(
            node_id = %query.node_id,
            "agent session token supplied via query parameter; this is deprecated and will be removed - send it in the Authorization: Bearer header"
        );
    }
    let Some(session_token) = agent_session_token(&headers, query.session_token) else {
        return problem(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing session token".into(),
        );
    };
    // The route id and the body id must agree: accepting only the body let a
    // result addressed to one command settle another. Checked after the
    // credential gate so an unauthenticated caller still gets 401.
    if id != result.command_id {
        return problem(
            StatusCode::BAD_REQUEST,
            "command_rejected",
            format!(
                "path command id `{id}` does not match body command id `{}`",
                result.command_id
            ),
        );
    }
    match hub
        .command_result(
            hub::AgentAuth {
                node_id: query.node_id,
                session_token,
            },
            result,
        )
        .await
    {
        Ok(operation) => Json(operation).into_response(),
        Err(error) => hub_problem(error),
    }
}
