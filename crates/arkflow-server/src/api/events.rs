//! Event list/stream (SSE) and audit handlers for the local plane and the Hub.
use super::{
    hub_problem, page_items, problem, require_operator_action, AuditQuery, AuditSummaryQuery,
    EventQuery, PageQuery,
};
use crate::api_contract::OperatorAction;
use crate::hub;
use arkflow_core::control::Page;
use arkflow_core::control_plane::ControlPlane;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use std::collections::VecDeque;
use std::convert::Infallible;

pub(super) async fn hub_events(
    State(hub): State<hub::Hub>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::ReadAudit,
        "event",
        query.node_id.clone(),
    )
    .await
    {
        return response;
    }
    let mut items = hub.events(query.node_id.as_deref()).await;
    if let Some(event_type) = query.event_type.as_deref() {
        items.retain(|item| item.event.event_type == event_type);
    }
    if let Some(stream_id) = query.stream_id.as_deref() {
        items.retain(|item| item.event.stream_id.as_deref() == Some(stream_id));
    }
    if let Some(correlation_id) = query.correlation_id.as_deref() {
        items.retain(|item| item.event.correlation_id.as_deref() == Some(correlation_id));
    }
    let total = items.len();
    let page = query.page.unwrap_or(1).max(1);
    let page_size = query.page_size.unwrap_or(50).clamp(1, 100);
    Json(Page {
        items: items
            .into_iter()
            .skip(page.saturating_sub(1).saturating_mul(page_size))
            .take(page_size)
            .collect::<Vec<_>>(),
        page,
        page_size,
        total,
    })
    .into_response()
}

fn sse_event(update: hub::HubEvent) -> SseEvent {
    let mut event = SseEvent::default();
    // Only persisted events carry a replayable cursor. A live-only Hub event
    // must not advance Last-Event-ID into a timestamp space that the replay
    // path (persisted integer ids) cannot interpret; the reconnect branch
    // sends `resync` when such events exist.
    if let Some(event_id) = update.event_id {
        event = event.id(event_id.to_string());
    }
    event
        .event(update.event.event_type.clone())
        .json_data(update)
        .unwrap_or_else(|_| SseEvent::default().event("resync").data("{}"))
}

pub(super) async fn hub_event_stream(
    State(hub): State<hub::Hub>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Response {
    // The SSE stream carries the same event/audit data as `hub_events`; the
    // router-level operator check authenticates any operator credential but
    // does not scope it, so a viewer must be denied here.
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::ReadAudit,
        "event",
        query.node_id.clone(),
    )
    .await
    {
        return response;
    }
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    // Subscribe BEFORE the snapshot so an event produced in between can
    // never fall into the gap between the replayed snapshot and the live
    // stream (it would reach neither and the client would only learn of it
    // via a manual resync). The [subscribe, snapshot] overlap window is
    // deduplicated by event id below — only for replaying clients, since a
    // live-only client never receives the snapshot.
    let receiver = hub.subscribe();
    let all_events = hub.events(query.node_id.as_deref()).await;
    // Retention boundary comes from the UNFILTERED window: a cursor older
    // than the oldest retained event is expired even when the subscription
    // filter happens to match nothing.
    let retention_oldest_id = all_events.iter().filter_map(|event| event.event_id).min();
    let mut existing = all_events;
    existing.retain(|event| event_matches(event, &query));
    let seen_through = existing.iter().filter_map(|event| event.event_id).max();
    // Hub events reported by Agents are in-memory only (no persisted id).
    // They cannot be replayed from a persisted cursor, so a reconnecting
    // client must be told to resynchronize instead of silently missing them.
    let has_live_only = existing.iter().any(|event| event.event_id.is_none());
    let dedup_through = if last_event_id.is_some() {
        seen_through
    } else {
        None
    };
    let mut replay = VecDeque::new();
    if let Some(last_event_id) = last_event_id {
        let last_event_id = last_event_id.min(i64::MAX as u64) as i64;
        if has_live_only
            || retention_oldest_id
                .is_some_and(|event_id| last_event_id < event_id.saturating_sub(1))
        {
            replay.push_back(None);
        }
        let mut pending = existing
            .into_iter()
            .filter(|event| {
                event
                    .event_id
                    .is_some_and(|event_id| event_id > last_event_id)
            })
            .collect::<Vec<_>>();
        pending.sort_by_key(|event| event.event_id);
        replay.extend(pending.into_iter().map(Some));
    }
    let stream = futures_util::stream::unfold(
        (replay, receiver, query, dedup_through),
        |(mut replay, mut receiver, query, dedup_through)| async move {
            if let Some(update) = replay.pop_front() {
                let event = update
                    .map(sse_event)
                    .unwrap_or_else(|| SseEvent::default().event("resync").data("{}"));
                return Some((
                    Ok::<_, Infallible>(event),
                    (replay, receiver, query, dedup_through),
                ));
            }
            loop {
                match receiver.recv().await {
                    Ok(update)
                        if event_matches(&update, &query)
                            && !update
                                .event_id
                                .is_some_and(|id| dedup_through.is_some_and(|seen| id <= seen)) =>
                    {
                        let event = sse_event(update);
                        break Some((
                            Ok::<_, Infallible>(event),
                            (replay, receiver, query, dedup_through),
                        ));
                    }
                    Ok(_) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let event = SseEvent::default().event("resync").data("{}");
                        break Some((
                            Ok::<_, Infallible>(event),
                            (replay, receiver, query, dedup_through),
                        ));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break None,
                }
            }
        },
    );
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

pub(super) fn event_matches(event: &hub::HubEvent, query: &EventQuery) -> bool {
    query
        .node_id
        .as_deref()
        .is_none_or(|node_id| event.node_id == node_id)
        && query
            .event_type
            .as_deref()
            .is_none_or(|event_type| event.event.event_type == event_type)
        && query
            .stream_id
            .as_deref()
            .is_none_or(|stream_id| event.event.stream_id.as_deref() == Some(stream_id))
        && query
            .correlation_id
            .as_deref()
            .is_none_or(|correlation_id| {
                event.event.correlation_id.as_deref() == Some(correlation_id)
            })
}

pub(super) async fn hub_audit(
    State(hub): State<hub::Hub>,
    Query(query): Query<AuditQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_operator_action(
        &hub,
        &headers,
        OperatorAction::ReadAudit,
        "audit",
        query.resource_id.clone(),
    )
    .await
    {
        return response;
    }
    if query
        .from_ms
        .zip(query.to_ms)
        .is_some_and(|(from, to)| from > to)
    {
        return problem(
            StatusCode::BAD_REQUEST,
            "invalid_audit_query",
            "from_ms must not be greater than to_ms".into(),
        );
    }
    let filter = crate::storage::AuditFilter {
        resource_id: query.resource_id,
        actor: query.actor,
        action: query.action,
        outcome: query.outcome,
        from_ms: query.from_ms,
        to_ms: query.to_ms,
    };
    match hub.audit_filtered(filter).await {
        Ok(records) => Json(page_items(
            records,
            &PageQuery {
                page: query.page,
                page_size: query.page_size,
                node_id: None,
            },
        ))
        .into_response(),
        Err(error) => hub_problem(error),
    }
}

/// `GET /audit/summary`: `GROUP BY action, outcome, failure_code` counts over
/// an optional time window — the query-side half of the audit-storm fix (see
/// `polish-console-fixes`).
pub(super) async fn hub_audit_summary(
    State(hub): State<hub::Hub>,
    Query(query): Query<AuditSummaryQuery>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) =
        require_operator_action(&hub, &headers, OperatorAction::ReadAudit, "audit", None).await
    {
        return response;
    }
    if query
        .from_ms
        .zip(query.to_ms)
        .is_some_and(|(from, to)| from > to)
    {
        return problem(
            StatusCode::BAD_REQUEST,
            "invalid_audit_query",
            "from_ms must not be greater than to_ms".into(),
        );
    }
    match hub.audit_summary(query.from_ms, query.to_ms).await {
        Ok(rows) => Json(rows).into_response(),
        Err(error) => hub_problem(error),
    }
}

pub(super) async fn events(
    State(cp): State<ControlPlane>,
    Query(query): Query<EventQuery>,
) -> Json<Page<arkflow_core::control::ControlEvent>> {
    let mut items = cp.events().await;
    if let Some(value) = query.event_type {
        items.retain(|item| item.event_type == value);
    }
    if let Some(value) = query.stream_id {
        items.retain(|item| item.stream_id.as_deref() == Some(value.as_str()));
    }
    if let Some(value) = query.correlation_id {
        items.retain(|item| item.correlation_id.as_deref() == Some(value.as_str()));
    }
    items.sort_by_key(|event| std::cmp::Reverse(event.occurred_at_ms));
    let total = items.len();
    let page = query.page.unwrap_or(1).max(1);
    let page_size = query.page_size.unwrap_or(50).clamp(1, 100);
    Json(Page {
        items: items
            .into_iter()
            .skip(page.saturating_sub(1).saturating_mul(page_size))
            .take(page_size)
            .collect(),
        page,
        page_size,
        total,
    })
}
