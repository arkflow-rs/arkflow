//! OpenAPI reconciliation gate (`ci-hygiene-gates`): the real axum routers
//! and `docs/reference/openapi.json` are proven to describe the same route
//! set, bidirectionally.
//!
//! Three assertions, all fed by the same sources of truth:
//!
//! 1. **runtime ↔ registry**: the versioned routers are built (local and
//!    Hub) and probed with real requests; every registered path×method the
//!    router answers must appear in the OpenAPI registry and vice versa.
//!    A handler added without a registry entry — or a registry entry whose
//!    route was deleted — fails here with the exact missing list.
//! 2. **conditional routes ↔ registry**: the OIDC login trio is gated on
//!    IdP discovery at runtime, so it reconciles against its dedicated
//!    route table (`routes::hub_oidc_routes`) instead of the probe.
//! 3. **rendered artifact ↔ registry**: `docs/reference/openapi.json` is
//!    byte-identical to `openapi_registry::render_openapi()` (regenerate
//!    with `ARKFLOW_REGENERATE_DOCS=1`), and every operation documents real
//!    schemas + examples with zero `See the reference page` placeholders.

use std::collections::BTreeSet;

use arkflow_core::config::{EngineConfig, LoggingConfig, NodeConfig};
use arkflow_core::engine::Engine;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::Value;
use tower::ServiceExt;

use super::openapi_registry::{operations, render_openapi, Plane};
use super::routes;

const MISSING_MARKER: &str = "route-inventory-miss";
const METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];
const REGEN_ENV: &str = "ARKFLOW_REGENERATE_DOCS";

/// The versioned prefix both probe routers mount the tables under (the
/// `ServerConfig::default` api_prefix).
const API_PREFIX: &str = "/api/v1";

/// The three conditional OIDC login routes, as (method, path).
fn conditional_ops() -> BTreeSet<(String, String)> {
    [
        "/auth/oidc/login",
        "/auth/oidc/callback",
        "/auth/oidc/logout",
    ]
    .into_iter()
    .map(|path| ("GET".to_string(), path.to_string()))
    .collect()
}

/// The local-plane router used for probing (default `/api/v1` prefix, no
/// token: loopback-style development setup, so handlers actually answer).
fn probe_local_router() -> Router {
    let engine = Engine::new(EngineConfig {
        streams: vec![],
        jobs: Vec::new(),
        job_failure_policy: Default::default(),
        logging: LoggingConfig::default(),
        node: NodeConfig::default(),
    });
    super::router(engine.control_plane(), &Default::default())
}

/// The Hub router used for probing (operator token set, no OIDC: the
/// conditional login routes are reconciled via their table separately).
fn probe_hub_router() -> Router {
    let hub = crate::hub::Hub::new(crate::hub::HubConfig {
        operator_token: Some("operator-secret".into()),
        node_token: Some("node-secret".into()),
        insecure_local: false,
        lease_ttl_ms: 10_000,
        poll_interval_ms: 100,
        session_ttl_ms: crate::hub::default_session_ttl_ms(),
        approval_required: false,
        approval_ttl_ms: crate::hub::default_approval_ttl_ms(),
    });
    super::hub_router(hub, &Default::default())
}

fn concrete_probe_path(path: &str) -> String {
    // One placeholder value per segment; handlers answer 404/4xx for the
    // unknown id but the ROUTE still matches, which is what we probe.
    path.split('/')
        .map(|segment| {
            if segment.starts_with('{') && segment.ends_with('}') {
                "probe"
            } else {
                segment
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Probe a built router with every method for every candidate path and
/// return the set of (method, path template) the router actually serves.
///
/// Classification per probe:
/// - an `Allow` response header (set by axum's method-not-allowed fallback)
///   that does not list the probed method → the path exists but not for
///   this method. On the Hub the auth middleware answers 401 BEFORE the
///   method router rejects, so the status code alone is not enough — the
///   `Allow` header is the plane-independent discriminator;
/// - `404` with the fallback marker body → the path does not exist;
/// - anything else (including handler-level 401/404 JSON responses) →
///   the path×method is registered.
async fn probe_routes(app: &Router, paths: &[&str]) -> BTreeSet<(String, String)> {
    use axum::http::header;
    let app = app
        .clone()
        .fallback(|| async { (StatusCode::NOT_FOUND, MISSING_MARKER) });
    let mut found = BTreeSet::new();
    for path in paths {
        let concrete = format!("{API_PREFIX}{}", concrete_probe_path(path));
        for method in METHODS {
            let request = Request::builder()
                .method(method)
                .uri(&concrete)
                .header("content-type", "application/json")
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let status = response.status();
            let allow: Option<Vec<String>> = response
                .headers()
                .get(header::ALLOW)
                .and_then(|value| value.to_str().ok())
                .map(|value| {
                    value
                        .split(',')
                        .map(|entry| entry.trim().to_uppercase())
                        .collect()
                });
            let registered = if let Some(allow) = allow {
                let method_allowed = if method == "GET" {
                    allow
                        .iter()
                        .any(|listed| listed == "GET" || listed == "HEAD")
                } else {
                    allow.iter().any(|listed| listed == method)
                };
                method_allowed
            } else if status == StatusCode::NOT_FOUND {
                let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                    .await
                    .unwrap_or_default();
                String::from_utf8_lossy(&body).trim() != MISSING_MARKER
            } else {
                true
            };
            if registered {
                found.insert((method.to_string(), (*path).to_string()));
            }
        }
    }
    found
}

fn registry_ops_for(plane: Plane) -> BTreeSet<(String, String)> {
    operations()
        .iter()
        .filter(|op| op.planes.contains(&plane))
        .map(|op| (op.method.to_uppercase(), op.path.to_string()))
        .collect()
}

fn format_diff(label: &str, entries: &BTreeSet<(String, String)>) -> String {
    let listed = entries
        .iter()
        .map(|(method, path)| format!("  {method} {path}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{label} ({})\n{listed}", entries.len())
}

/// THE gate: real routers ↔ OpenAPI registry, bidirectional zero diff.
#[tokio::test]
async fn routers_and_openapi_registry_agree_bidirectionally() {
    // Uniqueness first: a duplicated (path, method) would silently collapse
    // in the rendered document.
    let all: Vec<(String, String)> = operations()
        .iter()
        .map(|op| (op.method.to_uppercase(), op.path.to_string()))
        .collect();
    let unique: BTreeSet<_> = all.iter().cloned().collect();
    assert_eq!(
        all.len(),
        unique.len(),
        "registry contains duplicate path×method entries: {:?}",
        all.iter()
            .filter(|entry| all.iter().filter(|other| other == entry).count() > 1)
            .collect::<BTreeSet<_>>()
    );

    let conditional = conditional_ops();

    let local_paths: Vec<&str> = routes::local_routes().iter().map(|(p, _)| *p).collect();
    let mut hub_paths: Vec<&str> = routes::hub_routes().iter().map(|(p, _)| *p).collect();
    hub_paths.extend(routes::hub_oidc_routes().iter().map(|(p, _)| *p));

    let local_runtime = probe_routes(&probe_local_router(), &local_paths).await;
    let hub_runtime = probe_routes(&probe_hub_router(), &hub_paths).await;

    let local_expected: BTreeSet<_> = registry_ops_for(Plane::Local);
    let hub_expected: BTreeSet<_> = registry_ops_for(Plane::Hub)
        .difference(&conditional)
        .cloned()
        .collect();

    // Registry → router: every documented op must exist at runtime.
    let local_missing_in_runtime: BTreeSet<_> =
        local_expected.difference(&local_runtime).cloned().collect();
    let hub_missing_in_runtime: BTreeSet<_> =
        hub_expected.difference(&hub_runtime).cloned().collect();
    assert!(
        local_missing_in_runtime.is_empty() && hub_missing_in_runtime.is_empty(),
        "operations documented in openapi but NOT served by the routers:\n{}\n{}",
        format_diff("local", &local_missing_in_runtime),
        format_diff("hub", &hub_missing_in_runtime),
    );

    // Router → registry: every runtime route must be documented.
    let local_missing_in_registry: BTreeSet<_> =
        local_runtime.difference(&local_expected).cloned().collect();
    let hub_missing_in_registry: BTreeSet<_> =
        hub_runtime.difference(&hub_expected).cloned().collect();
    assert!(
        local_missing_in_registry.is_empty() && hub_missing_in_registry.is_empty(),
        "routes served by the routers but NOT documented in openapi:\n{}\n{}\n(add an entry to crates/arkflow-server/src/api/openapi_registry.rs)",
        format_diff("local", &local_missing_in_registry),
        format_diff("hub", &hub_missing_in_registry),
    );
}

/// The conditional OIDC login trio: reconciled against its dedicated route
/// table (IdP discovery gates the runtime mounting, not the code shape), and
/// confirmed absent from a Hub probed without OIDC configured.
#[tokio::test]
async fn conditional_oidc_routes_match_the_registry() {
    let from_table: BTreeSet<(String, String)> = routes::hub_oidc_routes()
        .iter()
        .map(|(path, _)| ("GET".to_string(), (*path).to_string()))
        .collect();
    let from_registry: BTreeSet<_> = operations()
        .iter()
        .filter(|op| {
            op.planes.contains(&Plane::Hub)
                && conditional_ops().contains(&(op.method.to_uppercase(), op.path.to_string()))
        })
        .map(|op| (op.method.to_uppercase(), op.path.to_string()))
        .collect();
    assert_eq!(
        from_table, from_registry,
        "conditional OIDC route table and registry disagree"
    );

    // And a non-OIDC Hub must not serve them at runtime.
    let hub_paths: Vec<&str> = routes::hub_oidc_routes().iter().map(|(p, _)| *p).collect();
    let runtime = probe_routes(&probe_hub_router(), &hub_paths).await;
    assert!(
        runtime.is_empty(),
        "conditional OIDC routes answered without an OIDC federation: {runtime:?}"
    );
}

#[test]
fn openapi_report_identity_is_optional_and_unsigned() {
    let schema = render_openapi();
    let report = &schema["components"]["schemas"]["NodeReport"];
    assert!(!report["required"]
        .as_array()
        .unwrap()
        .iter()
        .any(|key| key == "job_task_identities"));
    let identity = &report["properties"]["job_task_identities"]["additionalProperties"];
    for name in ["version", "generation"] {
        assert_eq!(identity["properties"][name]["minimum"], 0);
    }
}

/// The committed artifact matches the rendered registry. Regenerate with:
/// `ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-server --lib openapi`
#[test]
fn openapi_json_snapshot_is_current() {
    let rendered = format!(
        "{}\n",
        serde_json::to_string_pretty(&render_openapi()).unwrap()
    );
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/reference/openapi.json");
    if std::env::var(REGEN_ENV).is_ok() {
        std::fs::write(&path, &rendered).unwrap();
        return;
    }
    let committed = std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!("docs/reference/openapi.json is missing ({error}); run ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-server --lib openapi");
    });
    assert_eq!(
        committed, rendered,
        "docs/reference/openapi.json is stale; run ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-server --lib openapi and commit"
    );
}

/// Every operation documents a summary, real schemas, and real examples;
/// the rendered document carries zero `See the reference page` placeholders
/// and non-empty `components.schemas`.
#[test]
fn every_operation_documents_schemas_and_examples() {
    for op in operations() {
        let method = op.method.to_uppercase();
        assert!(
            op.op.get("summary").is_some(),
            "{method} {} is missing a summary",
            op.path
        );

        // Body-bearing methods must document a request body with schema and
        // example; body-less methods must document at least one parameter
        // example (the runnable request shape lives there).
        let has_body = matches!(op.method, "post" | "put" | "patch");
        if has_body {
            let body = op
                .op
                .get("requestBody")
                .unwrap_or_else(|| panic!("{method} {} is missing requestBody", op.path));
            let content = body
                .get("content")
                .and_then(|content| content.get("application/json"))
                .unwrap_or_else(|| {
                    panic!(
                        "{method} {} requestBody lacks application/json content",
                        op.path
                    )
                });
            assert!(
                content.get("schema").is_some(),
                "{method} {} requestBody lacks schema",
                op.path
            );
            assert!(
                content.get("example").is_some(),
                "{method} {} requestBody lacks example",
                op.path
            );
        } else {
            let parameters = op
                .op
                .get("parameters")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            assert!(
                parameters.is_empty()
                    || parameters
                        .iter()
                        .any(|parameter| parameter.get("example").is_some()),
                "{method} {} (no request body) documents parameters but no example to show the request shape",
                op.path
            );
        }

        // Every documented response carries content with schema + example
        // (204 No Content has no body by definition).
        let responses = op
            .op
            .get("responses")
            .and_then(Value::as_object)
            .expect("responses object")
            .clone();
        assert!(
            responses.contains_key("default"),
            "{method} {} lacks the default error response",
            op.path
        );
        for (status, response) in &responses {
            if status == "204" {
                continue;
            }
            let content = response
                .get("content")
                .unwrap_or_else(|| panic!("{method} {} response {status} lacks content", op.path));
            for (media, entry) in content.as_object().unwrap() {
                assert!(
                    entry.get("schema").is_some(),
                    "{method} {} response {status} ({media}) lacks schema",
                    op.path
                );
                assert!(
                    entry.get("example").is_some(),
                    "{method} {} response {status} ({media}) lacks example",
                    op.path
                );
            }
        }
    }

    let rendered = render_openapi().to_string();
    assert!(
        !rendered.contains("See the reference page"),
        "rendered openapi.json still carries the retired placeholder text"
    );
    let document = render_openapi();
    let schemas = document["components"]["schemas"]
        .as_object()
        .expect("components.schemas");
    assert!(
        schemas.len() >= 40,
        "components.schemas unexpectedly small: {}",
        schemas.len()
    );
    for (name, schema) in schemas {
        assert!(
            schema.get("properties").is_some(),
            "schema {name} has no properties (fabricated or empty?)"
        );
    }
}

/// Rendering is deterministic: two renders are byte-identical (guards the
/// reproducibility requirement).
#[test]
fn openapi_render_is_reproducible() {
    let first = serde_json::to_string_pretty(&render_openapi()).unwrap();
    let second = serde_json::to_string_pretty(&render_openapi()).unwrap();
    assert_eq!(first, second);
}

/// Sanity: the registry covers the audited regression floor — the original
/// 68 documented operations all survive, and the reconciliation-expanded
/// set is complete (every route table path appears in the registry).
#[test]
fn registry_covers_the_regression_floor_and_every_table_path() {
    let documented: BTreeSet<String> = operations().iter().map(|op| op.path.to_string()).collect();
    for plane_paths in [
        routes::local_routes()
            .iter()
            .map(|(p, _)| *p)
            .collect::<Vec<_>>(),
        {
            let mut hub: Vec<&str> = routes::hub_routes().iter().map(|(p, _)| *p).collect();
            hub.extend(routes::hub_oidc_routes().iter().map(|(p, _)| *p));
            hub
        },
    ] {
        for path in plane_paths {
            assert!(
                documented.contains(path),
                "route table path {path} has no openapi registry entry"
            );
        }
    }
}

/// The legacy operation floor: the 68 operations the retired generator
/// documented must all still be present (regression gate from the audit).
#[test]
fn legacy_68_operations_survive() {
    // The retired artifact's exact operation set, transcribed from
    // `git show 20b64a09:docs/reference/openapi.json`.
    const LEGACY: &[(&str, &str)] = &[
        ("GET", "/agent/commands"),
        ("POST", "/agent/commands/{id}/result"),
        ("POST", "/agent/heartbeat"),
        ("POST", "/agent/job-observations"),
        ("POST", "/agent/register"),
        ("POST", "/agent/report"),
        ("POST", "/ai/chat"),
        ("GET", "/audit"),
        ("GET", "/auth/oidc/callback"),
        ("GET", "/auth/oidc/login"),
        ("GET", "/auth/oidc/logout"),
        ("GET", "/auth/oidc/status"),
        ("GET", "/components"),
        ("GET", "/components/{kind}/{name}"),
        ("GET", "/config"),
        ("GET", "/config-approvals/{id}"),
        ("POST", "/config-approvals/{id}/decide"),
        ("POST", "/config/apply"),
        ("POST", "/config/rollback/{id}"),
        ("POST", "/config/validate"),
        ("GET", "/config/versions"),
        ("GET", "/configuration"),
        ("POST", "/configuration/apply"),
        ("GET", "/configuration/diff"),
        ("POST", "/configuration/rollback/{id}"),
        ("POST", "/configuration/validate"),
        ("GET", "/configuration/versions"),
        ("GET", "/events"),
        ("GET", "/events/stream"),
        ("GET", "/jobs"),
        ("POST", "/jobs"),
        ("GET", "/jobs/{id}"),
        ("POST", "/jobs/{id}/actions/{action}"),
        ("PUT", "/jobs/{id}/desired-state"),
        ("GET", "/jobs/{id}/detail"),
        ("GET", "/jobs/{id}/plan"),
        ("GET", "/jobs/{id}/status"),
        ("POST", "/jobs/{id}/upgrades"),
        ("GET", "/jobs/{id}/versions"),
        ("POST", "/jobs/validate"),
        ("GET", "/metrics"),
        ("GET", "/node"),
        ("GET", "/nodes"),
        ("GET", "/nodes/{node_id}/configuration"),
        ("POST", "/nodes/{node_id}/drain"),
        ("PUT", "/nodes/{node_id}/labels"),
        ("GET", "/nodes/{node_id}/streams/{id}"),
        ("GET", "/operations"),
        ("GET", "/operations/{id}"),
        ("DELETE", "/operations/{id}"),
        ("GET", "/operations/status"),
        ("GET", "/rollouts"),
        ("POST", "/rollouts"),
        ("GET", "/rollouts/{id}"),
        ("POST", "/rollouts/{id}/actions"),
        ("GET", "/schema"),
        ("GET", "/status"),
        ("GET", "/streams"),
        ("GET", "/streams/{id}"),
        ("POST", "/streams/{id}/restart"),
        ("POST", "/streams/{id}/start"),
        ("POST", "/streams/{id}/stop"),
        ("GET", "/system"),
        ("GET", "/users"),
        ("POST", "/users"),
        ("GET", "/webhooks"),
        ("PUT", "/webhooks"),
        ("POST", "/webhooks/{webhook_id}/test"),
    ];
    let documented: BTreeSet<(String, String)> = operations()
        .iter()
        .map(|op| (op.method.to_uppercase(), op.path.to_string()))
        .collect();
    let missing: Vec<_> = LEGACY
        .iter()
        .map(|(method, path)| (method.to_string(), path.to_string()))
        .filter(|op| !documented.contains(op))
        .collect();
    assert!(
        missing.is_empty(),
        "legacy documented operations disappeared from the registry: {missing:?}"
    );
    assert_eq!(LEGACY.len(), 68);
}

/// Every local `$ref: #/components/schemas/...` in the rendered document
/// resolves to a registered component schema — a byte-equality snapshot
/// alone would happily pin an unresolvable pointer on both sides.
#[test]
fn every_local_ref_resolves_to_a_component_schema() {
    let document = render_openapi();
    let schemas = document["components"]["schemas"]
        .as_object()
        .expect("components.schemas");
    let mut unresolved = BTreeSet::new();
    let rendered = serde_json::to_string(&document).unwrap();
    for capture in rendered.match_indices("#/components/schemas/") {
        let rest = &rendered[capture.0 + "#/components/schemas/".len()..];
        let name: String = rest
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        if !schemas.contains_key(&name) {
            unresolved.insert(name);
        }
    }
    assert!(
        unresolved.is_empty(),
        "unresolved $ref targets in openapi.json: {unresolved:?}"
    );
}
