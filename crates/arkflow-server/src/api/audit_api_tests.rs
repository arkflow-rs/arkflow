//! Audit access and query regressions: authorization precedes reads, and
//! filters are applied before pagination over the retained history.
use super::tests::{get_json, request_without_body};
use super::{hub, hub_router, ServerConfig};
use crate::storage::{AuditRecord, ControlPlaneStore, StorageActor};
use axum::http::StatusCode;

async fn audit_router(credential: &str, label: &str) -> (hub::Hub, axum::Router) {
    let store = ControlPlaneStore::contract(label).await;
    let hub = hub::Hub::with_storage(
        hub::HubConfig {
            operator_token: Some(credential.into()),
            node_token: Some("node-secret".into()),
            insecure_local: false,
            lease_ttl_ms: 10_000,
            poll_interval_ms: 100,
            session_ttl_ms: hub::default_session_ttl_ms(),
            approval_required: false,
            approval_ttl_ms: hub::default_approval_ttl_ms(),
        },
        StorageActor::start(store, 8),
    );
    let app = hub_router(hub.clone(), &ServerConfig::default());
    (hub, app)
}

async fn seed_audit(hub: &hub::Hub, actor: Option<&str>, action: &str, resource: &str, time: u64) {
    hub.record_audit_event(AuditRecord {
        event_id: 0,
        actor: actor.map(str::to_owned),
        action: action.into(),
        resource_type: "job".into(),
        resource_id: Some(resource.into()),
        node_id: None,
        stream_id: None,
        correlation_id: None,
        outcome: "accepted".into(),
        failure_code: None,
        sample_count: 1,
        message: None,
        occurred_at_ms: time,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn audit_reads_enforce_role_and_authentication() {
    for (role, expected) in [
        ("admin", StatusCode::OK),
        ("viewer", StatusCode::OK),
        ("operator", StatusCode::FORBIDDEN),
    ] {
        let credential = format!("reader|{role}|reader-secret");
        let (hub, app) = audit_router(&credential, &format!("audit_role_{role}")).await;
        seed_audit(&hub, Some("alice"), "job.start", "orders", 100).await;
        let (status, page) = get_json(&app, "/api/v1/audit", "reader-secret").await;
        assert_eq!(status, expected, "{role}: {page}");
        if expected == StatusCode::OK {
            assert_eq!(page["items"][0]["resource_id"], "orders");
        } else {
            assert!(page.get("items").is_none(), "{page}");
            let records = hub.audit(None).await.unwrap();
            let denial = records
                .iter()
                .find(|record| record.action == "operator.readaudit")
                .unwrap();
            assert_eq!(denial.actor.as_deref(), Some("reader"));
            assert_eq!(denial.failure_code.as_deref(), Some("forbidden"));
        }
        let (status, body) = request_without_body(&app, "GET", "/api/v1/audit", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    }
}

#[tokio::test]
async fn audit_scopes_cannot_be_widened_by_filters() {
    let (hub, app) = audit_router("reader|viewer|reader-secret|audit=orders", "audit_scopes").await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 100).await;
    seed_audit(&hub, Some("alice"), "job.start", "payments", 100).await;
    let (status, page) = get_json(&app, "/api/v1/audit?resource_id=orders", "reader-secret").await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["resource_id"], "orders");
    for path in [
        "/api/v1/audit",
        "/api/v1/audit?actor=alice",
        "/api/v1/audit?resource_id=payments",
    ] {
        let (status, body) = get_json(&app, path, "reader-secret").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {body}");
        assert!(body.get("items").is_none());
    }
    let (_, app) = audit_router(
        "reader|viewer|reader-secret|job=orders",
        "audit_wrong_scope",
    )
    .await;
    let (status, body) = get_json(&app, "/api/v1/audit?resource_id=orders", "reader-secret").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test]
async fn audit_filters_precede_pagination_and_include_time_endpoints() {
    let (hub, app) = audit_router("root|admin|admin-secret", "audit_filters").await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 100).await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 200).await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 300).await;
    seed_audit(&hub, Some("bob"), "job.start", "orders", 150).await;
    seed_audit(&hub, Some("alice"), "job.stop", "orders", 150).await;
    seed_audit(&hub, Some("alice"), "job.start", "payments", 150).await;
    seed_audit(&hub, None, "job.start", "orders", 150).await;
    // Newer non-matches push the matches beyond both the first page and
    // the storage result bound, so SQL must filter before applying LIMIT.
    for time in 1_000..2_055 {
        seed_audit(&hub, Some("bob"), "job.start", "orders", time).await;
    }
    let query = "/api/v1/audit?resource_id=orders&actor=alice&action=job.start&from_ms=100&to_ms=200&page_size=1";
    let (status, first) = get_json(&app, query, "admin-secret").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["total"], 2);
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["items"][0]["occurred_at_ms"], 200);
    let (status, second) = get_json(&app, &format!("{query}&page=2"), "admin-secret").await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["total"], 2);
    assert_eq!(second["items"][0]["occurred_at_ms"], 100);
    let (_, third) = get_json(&app, &format!("{query}&page=3"), "admin-secret").await;
    assert!(third["items"].as_array().unwrap().is_empty());
    assert_eq!(third["total"], 2);

    for (filter, expected) in [
        ("actor=alice&action=job.start&from_ms=200", 2),
        ("actor=alice&action=job.start&to_ms=100", 1),
        ("actor=alice&action=job.start&from_ms=200&to_ms=200", 1),
        ("actor=unknown", 0),
        ("action=job.unknown", 0),
    ] {
        let path = format!("/api/v1/audit?resource_id=orders&{filter}");
        let (status, page) = get_json(&app, &path, "admin-secret").await;
        assert_eq!(status, StatusCode::OK, "{path}: {page}");
        assert_eq!(page["total"], expected, "{path}: {page}");
    }
}

#[tokio::test]
async fn audit_invalid_time_range_returns_stable_problem() {
    let (_, app) = audit_router("root|admin|admin-secret", "audit_invalid_range").await;
    let (status, body) =
        get_json(&app, "/api/v1/audit?from_ms=201&to_ms=200", "admin-secret").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_audit_query");
}

async fn seed_failed_audit(
    hub: &hub::Hub,
    action: &str,
    failure_code: &str,
    message: &str,
    time: u64,
) {
    hub.record_audit_event(AuditRecord {
        event_id: 0,
        actor: None,
        action: action.into(),
        resource_type: "stream".into(),
        resource_id: Some("orders".into()),
        node_id: None,
        stream_id: Some("orders".into()),
        correlation_id: None,
        outcome: "failed".into(),
        failure_code: Some(failure_code.into()),
        sample_count: 1,
        message: Some(message.into()),
        occurred_at_ms: time,
    })
    .await
    .unwrap();
}

/// Write-side sampling (polish-console-fixes): consecutive same-(action,
/// failure_code) failures collapse into ONE aggregate row whose message
/// carries the「同类 N 条」count; any different key or a non-failed outcome
/// starts a fresh row instead of extending the run.
#[tokio::test]
async fn consecutive_identical_failures_sample_into_one_counting_row() {
    let (hub, app) = audit_router("root|admin|admin-secret", "audit_sampling").await;
    for time in 1..=5 {
        seed_failed_audit(&hub, "stream.start", "build_failed", "boom", time).await;
    }
    // A different failure code must NOT extend the previous run.
    seed_failed_audit(&hub, "stream.start", "transport", "unreachable", 6).await;
    // A non-failed row ends the run entirely.
    seed_audit(&hub, Some("alice"), "stream.start", "orders", 7).await;
    // And the same key starts a brand-new aggregate row afterwards.
    seed_failed_audit(&hub, "stream.start", "build_failed", "boom", 8).await;

    let (status, page) = get_json(&app, "/api/v1/audit?action=stream.start", "admin-secret").await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let items = page["items"].as_array().unwrap();
    // 5 sampled into 1 + 1 + 1 accepted + 1 fresh aggregate = 4 rows.
    assert_eq!(page["total"], 4, "{page}");
    assert_eq!(items.len(), 4);
    let sampled = items
        .iter()
        .find(|row| row["message"].as_str().is_some_and(|m| m.contains("同类")))
        .expect("the aggregate row carries the sampled count");
    assert_eq!(
        sampled["message"], "boom · 同类 5 条",
        "count annotation names every collapsed failure"
    );
    assert_eq!(
        sampled["sample_count"], 5,
        "the structured count matches the collapsed failures"
    );
    // The aggregate row tracks the LATEST failure time.
    assert_eq!(sampled["occurred_at_ms"], 5);

    // The outcome filter narrows to the failed rows only.
    let (status, failed) = get_json(
        &app,
        "/api/v1/audit?action=stream.start&outcome=failed",
        "admin-secret",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert_eq!(failed["total"], 3, "{failed}");
    assert!(failed["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["outcome"] == "failed"));
}

/// `GET /audit/summary`: GROUP BY action, outcome, failure_code counts over
/// the requested window, respecting both window endpoints.
#[tokio::test]
async fn audit_summary_groups_by_action_outcome_and_failure_code() {
    let (hub, app) = audit_router("root|admin|admin-secret", "audit_summary").await;
    for time in 1..=3 {
        seed_failed_audit(&hub, "stream.start", "build_failed", "boom", time).await;
    }
    seed_failed_audit(&hub, "stream.stop", "timeout", "slow", 4).await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 5).await;
    seed_audit(&hub, Some("alice"), "job.start", "orders", 100).await;

    let (status, summary) = get_json(&app, "/api/v1/audit/summary", "admin-secret").await;
    assert_eq!(status, StatusCode::OK, "{summary}");
    let rows = summary.as_array().unwrap();
    let find = |action: &str, outcome: &str, code: Option<&str>| {
        rows.iter()
            .find(|row| {
                row["action"] == action
                    && row["outcome"] == outcome
                    && row["failure_code"].as_str() == code
            })
            .unwrap_or_else(|| panic!("missing {action}/{outcome}/{code:?} in {summary}"))["count"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(find("stream.start", "failed", Some("build_failed")), 3);
    assert_eq!(find("stream.stop", "failed", Some("timeout")), 1);
    assert_eq!(find("job.start", "accepted", None), 2);

    // The window excludes out-of-range rows.
    let (status, windowed) = get_json(
        &app,
        "/api/v1/audit/summary?from_ms=1&to_ms=4",
        "admin-secret",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{windowed}");
    let total: u64 = windowed
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["count"].as_u64().unwrap())
        .sum();
    assert_eq!(total, 4, "{windowed}");

    // Inverted window is a stable problem, mirroring the list endpoint.
    let (status, body) = get_json(
        &app,
        "/api/v1/audit/summary?from_ms=2&to_ms=1",
        "admin-secret",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_audit_query");
}
