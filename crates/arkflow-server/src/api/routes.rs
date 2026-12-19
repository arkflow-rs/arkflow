//! Versioned route tables for the local plane and the Hub.
//!
//! These tables are the single source of truth consumed by both the router
//! builders (`router` / `hub_router`) and the OpenAPI reconciliation test
//! (`crates/arkflow-server/tests/openapi_reconciliation.rs`): the routers
//! are built by folding these entries, so the inventory can never drift
//! from the running router the way the retired source-scraping generator
//! silently did (rustfmt trailing commas dropped 16 registrations from the
//! scraped route set).

use arkflow_core::control_plane::ControlPlane;
use axum::routing::MethodRouter;
use axum::routing::{delete, get, post, put};

use super::agent_endpoints::{
    agent_command_result, agent_commands, agent_heartbeat, agent_job_observation, agent_register,
    agent_report,
};
use super::ai::hub_ai_chat;
use super::config_approvals::{decide_approval, get_approval, list_approvals, submit_approval};
use super::configuration::{
    apply_configuration, configuration, configuration_diff, configuration_draft,
    configuration_version_content, configuration_versions, hub_apply_configuration,
    hub_configuration, hub_configuration_diff, hub_configuration_versions,
    hub_rollback_configuration, hub_validate_configuration, rollback_configuration,
    save_configuration_draft, validate_configuration,
};
use super::diagnostics::{
    component, components, hub_metrics, hub_oidc_logout, hub_operational_status, metrics, node,
    nodes, schema, status, system,
};
use super::events::{events, hub_audit, hub_audit_summary, hub_event_stream, hub_events};
use super::jobs::{
    hub_create_job, hub_job, hub_job_action, hub_job_checkpoint, hub_job_checkpoints,
    hub_job_desired_state, hub_job_detail, hub_job_overview, hub_job_plan, hub_job_savepoint,
    hub_job_upgrade, hub_job_upgrade_action, hub_job_upgrade_rollback, hub_job_upgrade_status,
    hub_job_versions, hub_jobs, hub_validate_job,
};
use super::nodes::{
    hub_create_node_credential, hub_drain_node, hub_maintain_node, hub_node_credentials, hub_nodes,
    hub_replace_node_labels, hub_resume_node, hub_revoke_node_credential,
    hub_rotate_node_credential, hub_status, hub_system,
};
use super::operations::{
    cancel_operation, hub_cancel_operation, hub_operation, hub_operations, operation, operations,
};
use super::rollouts::{create_rollout, hub_rollout, hub_rollouts, rollout_action};
use super::streams::{
    hub_desired_state, hub_restart_action, hub_stream, hub_streams, hub_targeted_command,
    restart_stream, start_stream, stop_stream, stream, streams,
};
use super::users::{
    hub_create_credential, hub_create_user, hub_delete_user, hub_revoke_credential,
    hub_revoke_user_tokens, hub_rotate_credential, hub_update_user, hub_user, hub_user_credentials,
    hub_users,
};
use super::webhooks::{hub_replace_webhooks, hub_test_webhook, hub_webhooks};
// The conditional OIDC login routes ride the api-level re-export bindings
// (`lib.rs` forwards the same three names to the crate root for the oidc
// tests); the logout handler is only ever mounted here.
use super::{hub_oidc_callback, hub_oidc_login, hub_oidc_status};

/// One versioned route registration: the path template and the method
/// router mounted under the configured API prefix.
pub(crate) type LocalRoute = (&'static str, MethodRouter<ControlPlane>);
pub(crate) type HubRoute = (&'static str, MethodRouter<super::super::hub::Hub>);

/// Local (standalone engine) plane routes under the versioned prefix.
pub(crate) fn local_routes() -> Vec<LocalRoute> {
    vec![
        ("/system", get(system)),
        ("/status", get(status)),
        ("/nodes", get(nodes)),
        ("/node", get(node)),
        ("/streams", get(streams)),
        ("/streams/{id}", get(stream)),
        ("/streams/{id}/start", post(start_stream)),
        ("/streams/{id}/stop", post(stop_stream)),
        ("/streams/{id}/restart", post(restart_stream)),
        ("/operations", get(operations)),
        ("/operations/{id}", get(operation).delete(cancel_operation)),
        ("/events", get(events)),
        ("/configuration", get(configuration)),
        ("/configuration/validate", post(validate_configuration)),
        (
            "/configuration/draft",
            get(configuration_draft).put(save_configuration_draft),
        ),
        ("/configuration/diff", get(configuration_diff)),
        ("/configuration/versions", get(configuration_versions)),
        (
            "/configuration/versions/{id}/content",
            get(configuration_version_content),
        ),
        ("/configuration/apply", post(apply_configuration)),
        ("/configuration/rollback/{id}", post(rollback_configuration)),
        ("/config", get(configuration)),
        ("/config/validate", post(validate_configuration)),
        ("/config/versions", get(configuration_versions)),
        ("/config/diff", get(configuration_diff)),
        ("/config/apply", post(apply_configuration)),
        ("/config/rollback/{id}", post(rollback_configuration)),
        ("/components", get(components)),
        ("/components/{kind}/{name}", get(component)),
        ("/schema", get(schema)),
        ("/metrics", get(metrics)),
    ]
}

/// Hub plane operator routes under the versioned prefix. The conditional
/// OIDC login routes live in [`hub_oidc_routes`] and are appended only when
/// the Hub is configured with an OIDC federation.
pub(crate) fn hub_routes() -> Vec<HubRoute> {
    vec![
        ("/system", get(hub_system)),
        ("/status", get(hub_status)),
        ("/nodes", get(hub_nodes)),
        ("/streams", get(hub_streams)),
        ("/jobs", get(hub_jobs).post(hub_create_job)),
        ("/jobs/validate", post(hub_validate_job)),
        ("/jobs/{id}", get(hub_job)),
        ("/jobs/{id}/detail", get(hub_job_detail)),
        ("/jobs/{id}/overview", get(hub_job_overview)),
        ("/jobs/{id}/versions", get(hub_job_versions)),
        ("/jobs/{id}/upgrades", post(hub_job_upgrade)),
        (
            "/jobs/{id}/upgrades/{upgrade_id}",
            get(hub_job_upgrade_status),
        ),
        (
            "/jobs/{id}/upgrades/{upgrade_id}/actions",
            post(hub_job_upgrade_action),
        ),
        (
            "/jobs/{id}/upgrades/{upgrade_id}/rollback",
            post(hub_job_upgrade_rollback),
        ),
        ("/jobs/{id}/plan", get(hub_job_plan)),
        ("/jobs/{id}/status", get(hub_job)),
        (
            "/jobs/{id}/checkpoints",
            get(hub_job_checkpoints).post(hub_job_checkpoint),
        ),
        (
            "/jobs/{id}/savepoints",
            get(hub_job_checkpoints).post(hub_job_savepoint),
        ),
        ("/jobs/{id}/desired-state", put(hub_job_desired_state)),
        ("/jobs/{id}/actions/{action}", post(hub_job_action)),
        ("/users", get(hub_users).post(hub_create_user)),
        (
            "/users/{user_id}",
            get(hub_user).patch(hub_update_user).delete(hub_delete_user),
        ),
        (
            "/users/{user_id}/credentials",
            get(hub_user_credentials).post(hub_create_credential),
        ),
        (
            "/users/{user_id}/revoke-tokens",
            post(hub_revoke_user_tokens),
        ),
        (
            "/credentials/{credential_id}",
            delete(hub_revoke_credential),
        ),
        (
            "/credentials/{credential_id}/rotate",
            post(hub_rotate_credential),
        ),
        ("/nodes/{node_id}/streams/{id}", get(hub_stream)),
        ("/nodes/{node_id}/configuration", get(hub_configuration)),
        (
            "/nodes/{node_id}/configuration/versions",
            get(hub_configuration_versions),
        ),
        (
            "/nodes/{node_id}/configuration/validate",
            post(hub_validate_configuration),
        ),
        (
            "/nodes/{node_id}/configuration/diff",
            get(hub_configuration_diff),
        ),
        (
            "/nodes/{node_id}/configuration/apply",
            post(hub_apply_configuration),
        ),
        (
            "/nodes/{node_id}/configuration/rollback/{version}",
            post(hub_rollback_configuration),
        ),
        (
            "/nodes/{node_id}/streams/{id}/{action}",
            post(hub_targeted_command),
        ),
        (
            "/nodes/{node_id}/streams/{id}/desired-state",
            put(hub_desired_state),
        ),
        (
            "/nodes/{node_id}/streams/{id}/actions/restart",
            post(hub_restart_action),
        ),
        ("/operations", get(hub_operations)),
        (
            "/operations/{id}",
            get(hub_operation).delete(hub_cancel_operation),
        ),
        ("/events", get(hub_events)),
        ("/events/stream", get(hub_event_stream)),
        ("/webhooks", get(hub_webhooks).put(hub_replace_webhooks)),
        ("/webhooks/{webhook_id}/test", post(hub_test_webhook)),
        ("/components", get(components)),
        ("/components/{kind}/{name}", get(component)),
        ("/schema", get(schema)),
        ("/audit", get(hub_audit)),
        ("/audit/summary", get(hub_audit_summary)),
        ("/rollouts", get(hub_rollouts).post(create_rollout)),
        ("/rollouts/{id}", get(hub_rollout)),
        ("/rollouts/{id}/actions", post(rollout_action)),
        (
            "/config-approvals",
            get(list_approvals).post(submit_approval),
        ),
        ("/config-approvals/{id}", get(get_approval)),
        ("/config-approvals/{id}/decide", post(decide_approval)),
        ("/operations/status", get(hub_operational_status)),
        ("/nodes/{node_id}/drain", post(hub_drain_node)),
        (
            "/nodes/{node_id}/maintenance",
            post(hub_maintain_node).delete(hub_resume_node),
        ),
        ("/nodes/{node_id}/labels", put(hub_replace_node_labels)),
        (
            "/nodes/{node_id}/credentials",
            get(hub_node_credentials).post(hub_create_node_credential),
        ),
        (
            "/node-credentials/{credential_id}/rotate",
            post(hub_rotate_node_credential),
        ),
        (
            "/node-credentials/{credential_id}",
            delete(hub_revoke_node_credential),
        ),
        ("/metrics", get(hub_metrics)),
        ("/ai/chat", post(hub_ai_chat)),
        ("/agent/register", post(agent_register)),
        ("/agent/heartbeat", post(agent_heartbeat)),
        ("/agent/report", post(agent_report)),
        ("/agent/job-observations", post(agent_job_observation)),
        ("/agent/commands", get(agent_commands)),
        ("/agent/commands/{id}/result", post(agent_command_result)),
        ("/auth/oidc/status", get(hub_oidc_status)),
    ]
}

/// Conditional OIDC login-flow routes: mounted only when the Hub has an
/// OIDC federation configured (`hub.oidc_login().is_some()`).
pub(crate) fn hub_oidc_routes() -> Vec<HubRoute> {
    vec![
        ("/auth/oidc/login", get(hub_oidc_login)),
        ("/auth/oidc/callback", get(hub_oidc_callback)),
        ("/auth/oidc/logout", get(hub_oidc_logout)),
    ]
}
