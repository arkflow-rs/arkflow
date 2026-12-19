//! Hub-side node registry and command broker.
//!
//! The Hub owns fleet state; compute nodes own execution. This module contains
//! the transport-neutral state machine used by the HTTP handlers and Agent
//! client protocol.

use crate::storage::{
    JobCheckpointRecord, JobRecord, JobUpgradeRecord, JobVersionRecord, PersistedOperation,
    RolloutRecord, StorageActor, StorageError,
};
use arkflow_core::control::{ControlEvent, OperationRecord, StreamStatus};
use observability::AuditSampleState;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, RwLock};

/// Cold Agents request a durable startup baseline; existing Agents do not
/// need an extra payload on a session refresh.
pub(crate) const MANAGED_STREAM_STARTUP_CAPABILITY: &str = "managed_stream_startup";

pub(crate) mod ai;
pub(crate) mod ai_tools;
mod approval;
mod checkpoint;
mod command_metrics;
mod error;
mod identity;
mod job_orchestration;
mod job_overview;
mod job_pause;
mod job_stop;
mod jobs;
mod leadership;
mod lifecycle;
mod nodes;
mod observability;
mod operations;
mod operator;
mod placement;
mod rollout;
mod secret_dispatch;
mod split_recovery;
mod stream_startup;
mod webhooks;
mod wire;

#[cfg(test)]
mod approval_tests;
#[cfg(test)]
mod identity_tests;
#[cfg(test)]
mod job_orchestration_tests;
#[cfg(test)]
mod job_pause_tests;
#[cfg(test)]
mod node_identity_tests;
#[cfg(test)]
mod rollout_safety_tests;
#[cfg(test)]
mod session_report_tests;
#[cfg(test)]
mod tests;

pub use ai::AiCopilotConfig;
pub use command_metrics::CommandMetrics;
pub use error::HubError;
pub(crate) use identity::FederatedSessionAdmission;
pub use leadership::{HubHaConfig, Leadership};
pub use nodes::{parse_label_term, validate_labels};
pub use webhooks::{run_webhook_forwarder, WebhookTestOutcome, WEBHOOK_LIMIT};
pub use wire::{
    AgentAuth, AgentCommand, AgentOperation, CommandResult, HeartbeatRequest, HubEvent, HubNode,
    HubNodeMetrics, HubOperation, HubOperationState, JobObservationRequest, NodeConnectionState,
    NodeReport, RegisterRequest, RegisterResponse,
};
pub(crate) use wire::{JobTaskIdentity, VersionedNodeReport};

use nodes::parse_operator_credential;

const MAX_NODES: usize = 256;
const MAX_COMMANDS_PER_NODE: usize = 128;
const MAX_OPERATIONS: usize = 1024;
const MAX_EVENTS: usize = 2048;
const SUPPORTED_PROTOCOL_VERSION: &str = "v1";

/// Rollout/approval target-list ceiling, aligned with the fleet limit: a
/// target list larger than the fleet can never converge, and an unbounded
/// list would let one request write unbounded `cp_rollout_targets` rows.
pub const MAX_ROLLOUT_TARGETS: usize = MAX_NODES;
/// Upper bound on the number of distinct Jobs stored in the Hub. Only new
/// Job creation is rejected at the bound; existing Jobs may always be
/// updated, upgraded, paused, or stopped.
pub const MAX_HUB_JOBS: usize = 1024;

/// Dispatched-assignment fingerprints by (job id, node id, generation).
type StartDispatchFingerprints = BTreeMap<(String, String, u64), u64>;
/// At most one (generation, ordered targets) per Job. Unlike the scheduler's
/// automatic placement memory this includes explicit pins after filtering.
type OverviewDispatches = BTreeMap<String, (u64, Vec<String>)>;

#[derive(Debug, Clone)]
pub struct HubConfig {
    pub operator_token: Option<String>,
    pub node_token: Option<String>,
    /// Explicitly permit the legacy unauthenticated behavior for an
    /// in-process/local-development Hub. Production startup validates this
    /// flag against the loopback bind address before serving.
    pub insecure_local: bool,
    pub lease_ttl_ms: u64,
    pub poll_interval_ms: u64,
    /// Hard lifetime of an issued agent session credential. Credentials are
    /// never renewed: after expiry every agent request is rejected and the
    /// Agent transparently re-registers through its normal reconnect loop.
    pub session_ttl_ms: u64,
    /// Require a second principal's approval before any configuration
    /// rollout is created (the `configuration-approval` capability). While
    /// enabled, rollout creation routes reject direct creation and approvals
    /// are the only path to a new rollout.
    pub approval_required: bool,
    /// How long a pending configuration approval request stays decidable
    /// before it expires (milliseconds).
    pub approval_ttl_ms: u64,
}

pub fn default_session_ttl_ms() -> u64 {
    3_600_000
}

pub fn default_approval_ttl_ms() -> u64 {
    arkflow_core::config::default_approval_ttl_ms()
}

#[derive(Debug, Clone)]
pub(crate) struct NodeRecord {
    resource: HubNode,
    session_token: String,
    /// Wall-clock instant after which the session token stops authenticating.
    /// Credentials are never renewed; only re-registration mints a new one.
    session_expires_at_ms: u64,
    /// Durable per-node credential id (`arkn_<credential_id>_...`) that
    /// authenticated the current session, if any. Used to invalidate the
    /// live session immediately upon credential revocation/rotation.
    credential_id: Option<String>,
    /// Verified client certificate node identity (`urn:arkflow:node:<id>`),
    /// if presented at registration.
    cert_node_id: Option<String>,
    /// True after a `"bootstrap_enroll"` registration until the agent proves
    /// receipt of its minted credential via `heartbeat`/`report`/`commands`/
    /// `command_result`/`report_job_observation` or a subsequent `arkn_` register.
    bootstrap_unconfirmed: bool,
    bootstrap_rotation_pending: bool,
    boot_id: Option<String>,
    report_seq: u64,
    commands: VecDeque<AgentCommand>,
    /// Commands returned by the poll endpoint remain leased until a terminal
    /// result arrives. Keeping the lease separately from the queue lets the
    /// Hub recover a command whose HTTP response was lost after it was popped
    /// but before the Agent executed it.
    leased_commands: BTreeMap<String, AgentCommand>,
    streams: Vec<StreamStatus>,
    operations: Vec<OperationRecord>,
    events: Vec<ControlEvent>,
    metrics: BTreeMap<String, f64>,
    /// Last report that carried the metrics above (0 = never reported).
    /// Heartbeats refresh `last_seen_at_ms` but not this, so gauge freshness
    /// stays honest for placement ranking and pressure detection.
    last_report_at_ms: u64,
    /// Consecutive reports over the fleet pressure predicate; reset by any
    /// under-threshold (or gauge-less) report. Drives opt-in rebalancing.
    pressure_streak: u32,
    /// At most one command receipt per admitted Job on this boot. The
    /// global operation history is neither a runtime registry nor a fence.
    checkpoint_starts: BTreeMap<String, checkpoint::CheckpointStart>,
    /// Most recent per-Job kernel snapshots reported by the Agent.
    jobs: BTreeMap<String, arkflow_core::executor::metrics::KernelMetricsSnapshot>,
    configuration: Option<serde_json::Value>,
    /// Current session's last sequenced configuration report, including
    /// an explicit absence of an applied version. Never carried across
    /// registration, even if the same process reconnects.
    configuration_observation: Option<(u64, Option<String>)>,
    /// Configuration version metadata (never content) reported by the Agent.
    config_versions: Vec<arkflow_core::configuration::ConfigVersion>,
    /// Task ids each Job kernel is currently executing on the node.
    job_tasks: BTreeMap<String, Vec<String>>,
    /// Only identities from this session's latest sequenced task report.
    job_task_identities: BTreeMap<String, JobTaskIdentity>,
    /// Bumped by every in-memory label replacement (including same-value
    /// ones). Registration's label re-sync snapshots this revision before
    /// its storage read and only applies the pre-read when the revision is
    /// unchanged, so a replacement landing during the read window can never
    /// be regressed by the registration's (possibly stale) snapshot —
    /// value equality alone would miss a replacement back to the same map.
    labels_rev: u64,
}

#[derive(Clone)]
pub struct Hub {
    config: Arc<HubConfig>,
    nodes: Arc<RwLock<BTreeMap<String, NodeRecord>>>,
    operations: Arc<RwLock<BTreeMap<String, HubOperation>>>,
    rollouts: Arc<RwLock<BTreeMap<String, RolloutRecord>>>,
    // One Hub must not dispatch using a rollout snapshot that an operator
    // just paused or cancelled. Storage fences writes across Hub epochs.
    rollout_gate: Arc<RwLock<()>>,
    /// Keep the split generation CAS and its cache publication indivisible
    /// with respect to command leases and checkpoint pointer updates.
    split_recovery_gate: Arc<RwLock<()>>,
    /// One active generation fence per Job whose runtime failure outlived
    /// the in-memory successful start. Independent of the history ring.
    split_runtime_fences: Arc<RwLock<BTreeMap<String, split_recovery::SplitRuntimeFence>>>,
    /// Per-Job barrier between pinning a restore cut and collecting it.
    checkpoint_lifecycles: Arc<checkpoint::JobLifecycles>,
    /// Serialize starts per Job, from placement through command dispatch
    /// and ownership publication. Registration and periodic ticks overlap.
    start_reconciliations: Arc<checkpoint::JobLifecycles>,
    /// In-flight and recently-active atomic job upgrades, keyed upgrade id.
    /// Kept in sync with `cp_job_upgrades` on create, every phase transition,
    /// and boot recovery; drives the reconciler fence and the retention pin
    /// without a storage round trip per tick.
    job_upgrades: Arc<RwLock<BTreeMap<String, JobUpgradeRecord>>>,
    events: Arc<RwLock<VecDeque<HubEvent>>>,
    updates: broadcast::Sender<HubEvent>,
    storage: Option<StorageActor>,
    lifecycle: Arc<RwLock<HubLifecycle>>,
    jobs: Arc<RwLock<BTreeMap<String, JobRecord>>>,
    job_versions: Arc<RwLock<BTreeMap<String, Vec<JobVersionRecord>>>>,
    job_checkpoints: Arc<RwLock<BTreeMap<String, Vec<JobCheckpointRecord>>>>,
    overview_windows: Arc<std::sync::Mutex<BTreeMap<String, job_overview::CachedWindow>>>,
    /// Cached, generation-scoped stop evidence. Rebuilt by reconciliation
    /// from durable execution owners/receipts and current Agent availability;
    /// the Overview hot path must not scan all historical Job starts.
    job_stop_confirmations: Arc<RwLock<BTreeMap<String, job_stop::StopConfirmation>>>,
    /// `requested_by` for a storage-less Hub, mirroring the durable
    /// `cp_jobs.requested_by` column that storage-backed Hubs read.
    job_actors: Arc<RwLock<BTreeMap<String, String>>>,
    /// Test-only rendezvous points for deterministically exercising the
    /// Job/requester consistency boundaries.
    #[cfg(test)]
    pub(crate) test_write_gate: Arc<RwLock<Option<Arc<TestGate>>>>,
    #[cfg(test)]
    pub(crate) test_list_gate: Arc<RwLock<Option<Arc<TestGate>>>>,
    #[cfg(test)]
    pub(crate) test_after_write_gate: Arc<RwLock<Option<Arc<TestGate>>>>,
    #[cfg(test)]
    test_owner_publish_gate: Arc<RwLock<Option<Arc<TestGate>>>>,
    /// Serializes approval decisions: a retry that resumes an `approving`
    /// request skips the status CAS, so two callers could otherwise both
    /// adopt-or-create a rollout for the same correlation.
    approval_lock: Arc<tokio::sync::Mutex<()>>,
    /// Artifact id whose capture command this process just dispatched, keyed
    /// by Job. The durable pause pointer is written before the command
    /// exists, so a reconcile tick can observe "pending artifact, nothing in
    /// flight" and retry a round that is about to start. One tick per local
    /// dispatch is skipped; after a restart the map is empty and recovery
    /// re-dispatches immediately.
    pause_dispatch_pending: Arc<RwLock<BTreeMap<String, String>>>,
    /// Command ids whose terminal result has completed its storage and
    /// aggregation side effects. A duplicate terminal result only short-
    /// circuits when this marker is present; otherwise it retries them.
    settled_commands: Arc<RwLock<BTreeSet<String>>>,
    /// Command ids whose terminal audit event was written (or skipped on a
    /// volatile Hub). Tracked independently of `settled_commands` and the
    /// in-memory terminal transition so a retry after `persist_operation`
    /// fails still records the audit once without duplicating on replay.
    audited_commands: Arc<RwLock<BTreeSet<String>>>,
    /// Original `(node_id, credential_id)` session attribution captured when a
    /// command first transitions to terminal state, preserved across retries
    /// until the audit event is written.
    terminal_audit_credentials: Arc<RwLock<TerminalAuditCredentialMap>>,
    /// Write-side audit sampler (see `polish-console-fixes`): collapses
    /// consecutive same-(action, failure_code) failed writes into one
    /// counting row instead of one row per failure.
    audit_sampler: Arc<tokio::sync::Mutex<AuditSampleState>>,
    /// The node order each Job's placement was actually dispatched in, so a
    /// retained placement re-dispatches with the identical task→node mapping
    /// (split round-robin and multi-component co-location are order
    /// sensitive). In-memory by design: after a Hub restart the order falls
    /// back to node-id order until the next ranked placement, which is a
    /// legal re-placement (state restores per task attempt).
    placement_order: Arc<RwLock<BTreeMap<String, Vec<String>>>>,
    overview_dispatches: Arc<RwLock<OverviewDispatches>>,
    /// Compiled `JobPlan` cache keyed by the job spec's content hash.
    /// Reconcile ticks recompute declared allocations fleet-wide; without
    /// the cache every tick re-parses and re-compiles every job's spec.
    /// Spec change ⇒ hash change ⇒ guaranteed miss; bounded by a full
    /// clear (placement needs no LRU precision).
    plan_cache: Arc<
        std::sync::Mutex<std::collections::HashMap<u64, Option<Arc<arkflow_core::job::JobPlan>>>>,
    >,
    /// Per-node assignment fingerprint (sorted task-id set hash) of every
    /// dispatched job_start, keyed (job, node, generation). The dispatch-skip
    /// requires a matching fingerprint so a Succeeded start can never keep
    /// suppressing starts for a drifted mapping (e.g. after a Hub restart
    /// lost the placement order). In-memory: a restart re-dispatches once
    /// and Agents no-op matching assignments. Also the assignment authority
    /// for agent job observations (an authenticated session is not an
    /// assignment).
    pub(crate) start_dispatch_fingerprints: Arc<RwLock<StartDispatchFingerprints>>,
    command_metrics: Arc<CommandMetrics>,
    /// Lease-election configuration (hub-ha stage 2). Default is disabled,
    /// which keeps single-instance behavior byte-identical.
    ha: HubHaConfig,
    /// Current leadership view. `Disabled` bypasses every gate.
    leadership: Arc<RwLock<Leadership>>,
    /// Leadership transitions observed by this process (observability).
    leadership_transitions: Arc<AtomicU64>,
    /// Optional OIDC JWT bearer federation (see `crate::oidc`). Static
    /// operator credentials keep priority when both are configured.
    oidc: Option<Arc<crate::oidc::OidcFederation>>,
    /// Serializes identity administration (user save/delete and the
    /// last-admin reachability check). The check reads `list_users` and the
    /// write lands in a separate storage request: without the lock, two
    /// concurrent demotions of the last two admins each observe "the other
    /// admin still exists" and both succeed, leaving zero admins. Hub clones
    /// share the lock; HA deployments elect a single leader, which keeps
    /// identity writes single-writer in practice.
    identity_write_lock: Arc<tokio::sync::Mutex<()>>,
    /// Serializes per-node credential enrollment/issuance/rotation so
    /// concurrent bootstrap attempts for the same node_id mint at most one
    /// initial credential.
    node_identity_write_lock: Arc<tokio::sync::Mutex<()>>,
    /// When true, shared `node_token` bootstrap enrollment is disabled; only
    /// pre-provisioned per-node `arkn_` credentials may register.
    node_bootstrap_disabled: Arc<std::sync::atomic::AtomicBool>,
    /// Explicit break-glass opt-in allowing shared `node_token` registration
    /// even when `node_id` already has active per-node credentials.
    allow_shared_node_token_break_glass: Arc<std::sync::atomic::AtomicBool>,
    /// True when the Hub listener enforces mTLS (`ARKFLOW_HUB_TLS_CA` set),
    /// requiring a verified client certificate on `/api/v1/agent/*`.
    mtls_enforced: Arc<std::sync::atomic::AtomicBool>,
    /// Cached per-edge data-plane secrets keyed by `(job_id, generation)` ->
    /// `(source_node, destination_node)` -> hex-encoded 32-byte secret.
    job_edge_secrets: Arc<RwLock<JobEdgeSecretCache>>,
    /// Process start of this Hub instance, for `/status` uptime reporting.
    started_at: std::time::Instant,
}

type EdgeSecretMap = BTreeMap<(String, String), String>;
type JobEdgeSecretCache = BTreeMap<(String, u64), EdgeSecretMap>;
type TerminalAuditCredentialMap = BTreeMap<String, (String, Option<String>)>;

/// Verified client certificate metadata attached by `HubTlsListener` when a
/// peer completes a TLS handshake with a CA-trusted client certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerClientCert {
    pub subject: String,
    /// Node identities declared as `URI:urn:arkflow:node:<id>` SAN entries.
    pub node_ids: Vec<String>,
}

#[derive(Debug, Clone, Default)]
struct HubLifecycle {
    recovered: bool,
    recovered_at_ms: Option<u64>,
    runs_total: u64,
    failures_total: u64,
    last_success_at_ms: Option<u64>,
    last_error_at_ms: Option<u64>,
    last_duration_ms: Option<u64>,
    last_failure_class: Option<String>,
}

/// Test-only rendezvous: the production path announces `arrived` and waits
/// for `release`, letting a test force one interleaving deterministically.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestGate {
    pub(crate) arrived: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

async fn persist_operation(
    storage: &StorageActor,
    operation: &HubOperation,
) -> Result<(), StorageError> {
    storage
        .upsert_operation(PersistedOperation {
            operation_id: operation.id.clone(),
            node_id: operation.node_id.clone(),
            resource_id: operation.resource_id.clone(),
            operation: operation.operation.to_string(),
            state: serde_json::to_value(operation.state)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_else(|| "unknown".into()),
            created_at_ms: operation.created_at_ms,
            updated_at_ms: now_ms(),
            operation_json: serde_json::to_string(operation)
                .map_err(|_| StorageError::ActorClosed)?,
        })
        .await
}

/// The process-wide control-plane id sequence: `hop-N` operations, `cmd-N`
/// commands, and `attempt-N` attempts all draw from ONE counter, so two
/// independent counters can never mint the SAME `cmd-N` for different
/// commands — the Agent's completed-command cache is keyed by id alone and
/// a collision would replay the wrong result.
static HUB_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Mint the next shared control-plane id (`{prefix}-{n}`).
pub(crate) fn next_control_plane_id(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        HUB_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )
}

/// Seed the id sequence above everything a previous process persisted:
/// reusing a durable primary key either fails the insert (plain INSERT) or
/// silently overwrites an older record (ON CONFLICT UPDATE). Idempotent for
/// repeated attaches (HA promotion, restart).
pub(crate) fn seed_control_plane_floor(floor: u64) {
    HUB_SEQUENCE.fetch_max(
        floor.saturating_add(1),
        std::sync::atomic::Ordering::Relaxed,
    );
}

static MONOTONIC_WALL_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn now_ms() -> u64 {
    let raw = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default();
    let prev = MONOTONIC_WALL_MS.fetch_max(raw, std::sync::atomic::Ordering::AcqRel);
    raw.max(prev)
}

pub fn now_ms_for_metrics() -> u64 {
    now_ms()
}

impl Hub {
    pub fn new(config: HubConfig) -> Self {
        let (updates, _) = broadcast::channel(256);
        Self {
            config: Arc::new(config),
            nodes: Arc::new(RwLock::new(BTreeMap::new())),
            operations: Arc::new(RwLock::new(BTreeMap::new())),
            rollouts: Arc::new(RwLock::new(BTreeMap::new())),
            rollout_gate: Arc::new(RwLock::new(())),
            split_recovery_gate: Arc::new(RwLock::new(())),
            split_runtime_fences: Arc::default(),
            checkpoint_lifecycles: Arc::default(),
            start_reconciliations: Arc::default(),
            job_upgrades: Arc::new(RwLock::new(BTreeMap::new())),
            events: Arc::new(RwLock::new(VecDeque::new())),
            updates,
            storage: None,
            lifecycle: Arc::new(RwLock::new(HubLifecycle::default())),
            jobs: Arc::new(RwLock::new(BTreeMap::new())),
            job_versions: Arc::new(RwLock::new(BTreeMap::new())),
            job_checkpoints: Arc::new(RwLock::new(BTreeMap::new())),
            overview_windows: Arc::default(),
            job_stop_confirmations: Arc::default(),
            job_actors: Arc::new(RwLock::new(BTreeMap::new())),
            #[cfg(test)]
            test_write_gate: Arc::new(RwLock::new(None)),
            #[cfg(test)]
            test_list_gate: Arc::new(RwLock::new(None)),
            #[cfg(test)]
            test_after_write_gate: Arc::new(RwLock::new(None)),
            #[cfg(test)]
            test_owner_publish_gate: Arc::new(RwLock::new(None)),
            approval_lock: Arc::new(tokio::sync::Mutex::new(())),
            pause_dispatch_pending: Arc::new(RwLock::new(BTreeMap::new())),
            settled_commands: Arc::new(RwLock::new(BTreeSet::new())),
            audited_commands: Arc::new(RwLock::new(BTreeSet::new())),
            terminal_audit_credentials: Arc::new(RwLock::new(BTreeMap::new())),
            audit_sampler: Arc::new(tokio::sync::Mutex::new(AuditSampleState::default())),
            placement_order: Arc::new(RwLock::new(BTreeMap::new())),
            overview_dispatches: Arc::new(RwLock::new(BTreeMap::new())),
            plan_cache: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            start_dispatch_fingerprints: Arc::new(RwLock::new(BTreeMap::new())),
            command_metrics: Arc::new(CommandMetrics::default()),
            ha: HubHaConfig::default(),
            leadership: Arc::new(RwLock::new(Leadership::Disabled)),
            leadership_transitions: Arc::new(AtomicU64::new(0)),
            oidc: None,
            identity_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            node_identity_write_lock: Arc::new(tokio::sync::Mutex::new(())),
            node_bootstrap_disabled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            allow_shared_node_token_break_glass: Arc::new(std::sync::atomic::AtomicBool::new(
                false,
            )),
            mtls_enforced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            job_edge_secrets: Arc::new(RwLock::new(BTreeMap::new())),
            started_at: std::time::Instant::now(),
        }
    }

    pub fn with_storage(config: HubConfig, storage: StorageActor) -> Self {
        let mut hub = Self::new(config);
        hub.storage = Some(storage);
        hub
    }

    pub fn with_node_bootstrap_disabled(self, disabled: bool) -> Self {
        self.node_bootstrap_disabled
            .store(disabled, std::sync::atomic::Ordering::Release);
        self
    }

    pub fn with_allow_shared_node_token_break_glass(self, allow: bool) -> Self {
        self.allow_shared_node_token_break_glass
            .store(allow, std::sync::atomic::Ordering::Release);
        self
    }

    pub fn with_mtls_enforced(self, enforced: bool) -> Self {
        self.mtls_enforced
            .store(enforced, std::sync::atomic::Ordering::Release);
        self
    }

    pub fn set_mtls_enforced(&self, enforced: bool) {
        self.mtls_enforced
            .store(enforced, std::sync::atomic::Ordering::Release);
    }

    pub fn mtls_enforced(&self) -> bool {
        self.mtls_enforced
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Park at a test gate when one is installed. Production builds omit the
    /// gate fields entirely, so this has no runtime cost outside tests.
    #[cfg(test)]
    pub(crate) async fn pass_test_gate(gate: &Arc<RwLock<Option<Arc<TestGate>>>>) {
        let gate = gate.read().await.clone();
        if let Some(gate) = gate {
            gate.arrived.notify_one();
            gate.release.notified().await;
        }
    }

    /// Enables OIDC JWT bearer principals and (when client credentials are
    /// configured) the browser login flow. See `crate::oidc`.
    pub fn with_oidc(mut self, oidc: Arc<crate::oidc::OidcFederation>) -> Self {
        self.oidc = Some(oidc);
        self
    }

    /// The federation when the browser login flow is enabled.
    pub fn oidc_login(&self) -> Option<Arc<crate::oidc::OidcFederation>> {
        let federation = self.oidc.as_ref()?;
        federation.login_enabled().then(|| federation.clone())
    }

    pub fn has_storage(&self) -> bool {
        self.storage.is_some()
    }

    /// The durable-storage actor handle; `None` on the volatile Hub.
    pub fn storage(&self) -> Option<&StorageActor> {
        self.storage.as_ref()
    }

    /// Startup diagnostics for the fail-open token defaults: an unset token
    /// means the corresponding route class accepts unauthenticated callers.
    pub fn operator_token_is_set(&self) -> bool {
        self.config
            .operator_token
            .as_deref()
            .is_some_and(|token| !token.trim().is_empty())
    }

    pub fn node_token_is_set(&self) -> bool {
        self.config
            .node_token
            .as_deref()
            .is_some_and(|token| !token.trim().is_empty())
    }

    /// A structured operator credential that fails to parse must stop
    /// startup: at request time it is unmatchable by design (never Admin),
    /// so the operator needs the configuration error surfaced here instead
    /// of debugging a credential that never authenticates. The message is
    /// redacted to a prefix — the full value is a secret.
    pub fn validate_operator_credentials(&self) -> Result<(), String> {
        if let Some(expected) = self.config.operator_token.as_deref() {
            if !expected.trim().is_empty()
                && expected.contains('|')
                && parse_operator_credential(expected).is_none()
            {
                // No credential characters are echoed: the value is a
                // secret, and even a short one (fully covered by any
                // prefix) must not leak into logs.
                return Err(format!(
                    "operator credential ({} chars) looks structured \
                     (id|role|secret[|scopes]) but fails to parse; fix the role name \
                     (admin|operator|viewer) or the field count, or remove all '|' for \
                     a plain static token",
                    expected.chars().count()
                ));
            }
        }
        Ok(())
    }

    /// Seconds this Hub process has been serving.
    pub fn uptime_seconds(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    /// Distinct static operator identities this Hub can authenticate
    /// (structured credentials only; a plain static token is the single
    /// legacy `operator` identity, and OIDC users are runtime-resolved so
    /// they cannot be counted at startup).
    pub fn static_operator_identity_count(&self) -> usize {
        match self.config.operator_token.as_deref() {
            Some(token) if !token.trim().is_empty() => {
                if token.contains('|') {
                    match parse_operator_credential(token) {
                        Some(_) => 1,
                        // Malformed structured credential: zero usable
                        // identities (startup validation reports it).
                        None => 0,
                    }
                } else {
                    1
                }
            }
            _ => 0,
        }
    }

    /// Whether rollout creation is gated on approval requests (see
    /// `configuration-approval`).
    pub fn approval_required(&self) -> bool {
        self.config.approval_required
    }

    /// Whether an OIDC federation is configured (runtime-resolved operator
    /// identities exist beyond the static credentials).
    pub fn oidc_is_configured(&self) -> bool {
        self.oidc.is_some()
    }

    /// TTL applied to new approval requests (milliseconds).
    pub fn approval_ttl_ms(&self) -> u64 {
        self.config.approval_ttl_ms
    }
}
