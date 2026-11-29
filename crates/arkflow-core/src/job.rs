//! Versioned contracts for the distributed, stateful Job runtime.
//!
//! This module is deliberately independent from the legacy YAML [`Stream`]
//! runtime. A Job is a deployable, partitioned dataflow; a Stream remains the
//! compatibility runtime for existing configurations.

use crate::{input::Input, output::Output, processor::Processor, Error, Resource};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(test)]
use tokio_util::sync::CancellationToken;

pub(crate) const DEFAULT_MAX_PARALLELISM: u32 = 128;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(String);

impl JobId {
    pub fn new(value: impl Into<String>) -> Result<Self, Error> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 128
            || !value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(Error::Config(format!(
                "invalid Job id '{value}'; use 1-128 letters, numbers, '-' or '_'"
            )));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct JobVersion(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorKind {
    Source,
    Map,
    Filter,
    Aggregate,
    Window,
    Join,
    Sink,
    Udf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorSpec {
    pub id: String,
    pub kind: OperatorKind,
    #[serde(default)]
    pub stateful: bool,
    #[serde(default)]
    pub key_field: Option<String>,
    #[serde(default)]
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeSpec {
    pub id: String,
    pub from: String,
    pub to: String,
    #[serde(default)]
    pub partitioned: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceSpec {
    pub operator_id: String,
    pub input_type: String,
    #[serde(default)]
    pub config: serde_json::Value,
    /// Decode codec applied to raw source payloads before the batch reaches
    /// the graph (same contract as stream input codecs).
    #[serde(default)]
    pub codec: Option<crate::codec::CodecConfig>,
    pub time: TimeSpec,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SinkSpec {
    pub operator_id: String,
    pub output_type: String,
    /// Encode codec applied to outgoing batches (same contract as stream
    /// output codecs).
    #[serde(default)]
    pub codec: Option<crate::codec::CodecConfig>,
    #[serde(default)]
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeSpec {
    pub mode: TimeMode,
    #[serde(default)]
    pub timestamp_field: Option<String>,
    #[serde(default)]
    pub watermark: Option<WatermarkSpec>,
    #[serde(default)]
    pub allowed_lateness_ms: u64,
    #[serde(default)]
    pub late_event_policy: LateEventPolicy,
    #[serde(default)]
    pub late_event_route: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeMode {
    ProcessingTime,
    EventTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkSpec {
    pub strategy: WatermarkStrategy,
    #[serde(default)]
    pub out_of_orderness_ms: u64,
    #[serde(default)]
    pub idle_timeout_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatermarkStrategy {
    #[default]
    BoundedOutOfOrderness,
    Monotonous,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LateEventPolicy {
    #[default]
    Drop,
    Route,
    Update,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateSpec {
    pub backend: String,
    /// Whether state may be discarded when the process or node is replaced.
    /// Durable is the safe default for stateful Jobs.
    #[serde(default)]
    pub durability: StateDurability,
    /// Stable working-state root. When absent, the runtime uses
    /// `ARKFLOW_STATE_ROOT` or `data/arkflow-state` for durable state.
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default)]
    pub ttl_ms: Option<u64>,
    #[serde(default = "default_state_format_version")]
    pub format_version: u32,
    /// Maximum simultaneously staged state journal transactions for this Job
    /// (one per open window group or unacknowledged output). Raise it when a
    /// window operator sees very high per-window key cardinality; the
    /// default bounds staged memory, so pair a raise with realistic
    /// capacity planning.
    #[serde(default)]
    pub max_pending_transactions: Option<usize>,
    /// Maximum bytes of uncommitted state mutations the journal may hold at
    /// once across this Job. Staged bytes accumulate with the live window
    /// state (each open window group's latest snapshot) until the fired
    /// output acknowledges and commits them, so a high-cardinality window
    /// that fires rarely needs a raise; the default bounds staged memory,
    /// so pair a raise with realistic capacity planning.
    #[serde(default)]
    pub max_staged_bytes: Option<usize>,
    /// Optional live state-byte budget enforced by disk-backed state.
    #[serde(default)]
    pub max_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StateDurability {
    #[default]
    Durable,
    Ephemeral,
}

fn default_state_format_version() -> u32 {
    1
}

/// Encode a namespace component without allowing its separators to become
/// ambiguous with the surrounding state path.  Keep the common identifier
/// characters readable while escaping every other byte, including `%`.
fn encode_state_component(value: &str) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.') {
            encoded.push(byte as char);
        } else {
            write!(&mut encoded, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    encoded
}

/// Build the stable namespace used by every keyed/window operator in a Job.
/// The configured namespace is a logical prefix; Job/operator/task identity is
/// always retained so equal user prefixes cannot collide across the plan.
pub fn effective_state_namespace(
    job_id: &JobId,
    state: Option<&StateSpec>,
    operator_id: &str,
    task_id: &str,
) -> String {
    let prefix = state
        .and_then(|state| state.namespace.as_deref())
        .filter(|prefix| !prefix.trim().is_empty())
        .unwrap_or("default");
    format!(
        "job:{}:state:{}:operator:{}:task:{}",
        encode_state_component(job_id.as_str()),
        encode_state_component(prefix),
        encode_state_component(operator_id),
        encode_state_component(task_id),
    )
}

/// The stable logical prefix shared by every operator/task namespace in one
/// Job. Checkpoint compatibility uses this prefix to reject artifacts written
/// for a different user namespace before restoring any bytes.
pub fn state_namespace_prefix(job_id: &JobId, state: Option<&StateSpec>) -> String {
    let prefix = state
        .and_then(|state| state.namespace.as_deref())
        .filter(|prefix| !prefix.trim().is_empty())
        .unwrap_or("default");
    format!(
        "job:{}:state:{}:",
        encode_state_component(job_id.as_str()),
        encode_state_component(prefix),
    )
}

/// Resolve a durable working-state root without falling back to the process
/// temporary directory. The caller appends Job/version/node/generation
/// components appropriate for its execution mode.
pub fn configured_state_root(state: &StateSpec) -> PathBuf {
    state
        .root
        .as_deref()
        .filter(|root| !root.trim().is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("ARKFLOW_STATE_ROOT").map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("data/arkflow-state"))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointSpec {
    #[serde(default = "default_checkpoint_interval")]
    pub interval_ms: u64,
    #[serde(default = "default_checkpoint_retention")]
    pub retention: u32,
    pub object_store_uri: String,
}

fn default_checkpoint_interval() -> u64 {
    30_000
}

fn default_checkpoint_retention() -> u32 {
    3
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryPolicy {
    #[default]
    LatestCheckpoint,
    LatestSavepoint,
    Fail,
}

/// Placement strategy for a Job's tasks across compute nodes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementStrategy {
    /// Keep every connected component of the Job graph on one node — the
    /// historical contract. An edge split across nodes fails placement.
    #[default]
    Colocated,
    /// Spread tasks across nodes in physical plan order (round-robin); data
    /// edges cross nodes via the network shuffle data plane. Side edges
    /// (error, late-event route) must stay co-located.
    Split,
}

/// Whether the Hub may relocate a Job after sustained resource pressure on
/// its placed node. `Off` (the default) keeps a stable placement forever.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RebalanceMode {
    /// Never relocate: reconciliation alone may not disturb the placement.
    #[default]
    Off,
    /// Relocate through the re-placement fencing path once the placed node
    /// sustains pressure for `pressure_streak` consecutive reports and the
    /// cooldown has elapsed.
    Auto,
}

/// Opt-in pressure-rebalance policy. "Node pressuring" is a fleet-level
/// judgment (Hub constants over the node resource gauges); the policy only
/// tunes how much sustained pressure a Job tolerates and how often it may
/// be moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "snake_case")]
pub struct RebalancePolicy {
    pub mode: RebalanceMode,
    /// Consecutive pressuring reports required before a relocation.
    pub pressure_streak: u32,
    /// Minimum delay between relocations of one Job, in milliseconds.
    pub cooldown_ms: u64,
}

impl Default for RebalancePolicy {
    fn default() -> Self {
        Self {
            mode: RebalanceMode::Off,
            pressure_streak: 3,
            cooldown_ms: 300_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    pub id: JobId,
    pub version: JobVersion,
    #[serde(default = "default_max_parallelism")]
    pub max_parallelism: u32,
    #[serde(default = "default_parallelism")]
    pub parallelism: u32,
    pub operators: Vec<OperatorSpec>,
    #[serde(default)]
    pub edges: Vec<EdgeSpec>,
    #[serde(default)]
    pub sources: Vec<SourceSpec>,
    #[serde(default)]
    pub sinks: Vec<SinkSpec>,
    #[serde(default)]
    pub state: Option<StateSpec>,
    #[serde(default)]
    pub checkpoint: Option<CheckpointSpec>,
    #[serde(default)]
    pub recovery: RecoveryPolicy,
    /// Explicit opt-in for rescaling recovery: when the recovery artifact was
    /// written under a different parallelism (or task set), keyed state is
    /// redistributed across the new tasks by key-group ownership instead of
    /// failing closed. Defaults to false — an undeclared topology change
    /// still fails with the rescale guard's actionable error.
    #[serde(default)]
    pub rescale: bool,
    /// Task placement across compute nodes. Defaults to the historical
    /// co-location contract.
    #[serde(default)]
    pub placement: PlacementStrategy,
    /// Opt-in pressure rebalance. `None` (and a missing field) behaves
    /// exactly like `off`.
    pub rebalance: Option<RebalancePolicy>,
    /// Optional per-task resource requests. Participates in placement
    /// accounting/feasibility and (for `cpu_millicores`) dedicated-runtime
    /// sizing on the Agent. Absent = undeclared: no accounting, no gating,
    /// shared-runtime execution (byte-identical to before).
    #[serde(default)]
    pub resources: JobResourceSpec,
}

/// Per-task resource requests declared on a JobSpec. The Job's total
/// request is the per-task value times the planned task count; a node's
/// share is the per-task value times that node's assignment count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct JobResourceSpec {
    /// Requested CPU per task in millicores (1000 = one full core).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millicores: Option<u32>,
    /// Requested memory per task in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
}

impl JobResourceSpec {
    /// Whether the Job opted into resource accounting at all.
    pub fn is_declared(&self) -> bool {
        self.cpu_millicores.is_some() || self.memory_bytes.is_some()
    }
}

fn default_max_parallelism() -> u32 {
    DEFAULT_MAX_PARALLELISM
}

fn default_parallelism() -> u32 {
    1
}

impl JobSpec {
    /// Whether the operator is the error sink the stream compiler creates
    /// (internal `__arkflow_error_sink: true` config marker).
    pub fn is_error_sink_operator(&self, operator_id: &str) -> bool {
        self.operators
            .iter()
            .find(|operator| operator.id == operator_id)
            .and_then(|operator| operator.config.get("__arkflow_error_sink"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    }

    /// Enumerate all runtime side edges which must remain local to a task
    /// subtask.  These edges are not ordinary dataflow edges: error routes
    /// and late-event routes are created by the executor while it builds a
    /// graph, so placement must account for them before any Agent is
    /// dispatched.
    pub fn side_edges(&self) -> Vec<SideEdgeSpec> {
        let mut side_edges = BTreeSet::new();

        for edge in &self.edges {
            if self.is_error_sink_operator(&edge.to) {
                side_edges.insert(SideEdgeSpec {
                    from: edge.from.clone(),
                    to: edge.to.clone(),
                    kind: SideEdgeKind::Error,
                });
            }
        }

        for source in &self.sources {
            let Some(route) = source.time.late_event_route.as_ref() else {
                continue;
            };
            side_edges.insert(SideEdgeSpec {
                from: source.operator_id.clone(),
                to: route.clone(),
                kind: SideEdgeKind::LateEvent,
            });

            // Unified event-time Session windows own their dynamic deadline.
            // A late row can therefore be emitted directly by the window
            // task, rather than by the source gate.  Account for that extra
            // runtime edge during placement as well.
            if source.time.mode != TimeMode::EventTime {
                continue;
            }
            for operator in &self.operators {
                if operator.kind != OperatorKind::Window
                    || !self.operator_reachable(&source.operator_id, &operator.id)
                {
                    continue;
                }
                let Ok(config) = serde_json::from_value::<
                    crate::executor::window::WindowOperatorConfig,
                >(operator.config.clone()) else {
                    continue;
                };
                if config.trigger == crate::executor::window::WindowTrigger::Watermark
                    && !config.legacy_payload
                    && matches!(
                        config.kind,
                        crate::executor::window::WindowKind::Session { .. }
                    )
                {
                    side_edges.insert(SideEdgeSpec {
                        from: operator.id.clone(),
                        to: route.clone(),
                        kind: SideEdgeKind::LateEvent,
                    });
                }
            }
        }

        side_edges.into_iter().collect()
    }

    /// Enumerate placement affinity groups: components whose builders declare
    /// the same affinity key (e.g. the Kafka L3 transactional input/output
    /// pairing) must sit on one node so their process-internal bridge works.
    /// Derived from configuration only, through the builder registry — the
    /// plan itself does not know any plugin's field names. Operators between
    /// the paired endpoints do not join the group: they may span nodes behind
    /// remote data edges. A key claimed by a single component constrains
    /// nothing and is dropped.
    pub fn affinity_groups(&self) -> Result<Vec<AffinityGroupSpec>, Error> {
        let mut groups: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for source in &self.sources {
            let affinity =
                crate::input::placement_affinity(&source.input_type, &Some(source.config.clone()))?;
            if let Some(key) = affinity {
                groups
                    .entry(key)
                    .or_default()
                    .insert(source.operator_id.clone());
            }
        }
        for sink in &self.sinks {
            let affinity =
                crate::output::placement_affinity(&sink.output_type, &Some(sink.config.clone()))?;
            if let Some(key) = affinity {
                groups
                    .entry(key)
                    .or_default()
                    .insert(sink.operator_id.clone());
            }
        }
        Ok(groups
            .into_iter()
            .filter(|(_, operator_ids)| operator_ids.len() > 1)
            .map(|(key, operator_ids)| AffinityGroupSpec {
                key,
                operator_ids: operator_ids.into_iter().collect(),
            })
            .collect())
    }

    fn operator_reachable(&self, from: &str, target: &str) -> bool {
        let mut queue = vec![from.to_owned()];
        let mut visited = BTreeSet::new();
        while let Some(operator_id) = queue.pop() {
            if !visited.insert(operator_id.clone()) {
                continue;
            }
            if operator_id == target {
                return true;
            }
            queue.extend(
                self.edges
                    .iter()
                    .filter(|edge| edge.from == operator_id)
                    .map(|edge| edge.to.clone()),
            );
        }
        false
    }

    /// Whether the Job contains an operator whose runtime state must survive
    /// a restart. A Job may still declare a backend/checkpoint for metrics or
    /// future use, but stateless source/sink plans have no keyed state that
    /// requires a recovery artifact before they can be started again.
    pub fn requires_state(&self) -> bool {
        self.operators
            .iter()
            .any(|operator| operator.stateful || operator.kind == OperatorKind::Window)
    }

    pub fn validate(&self) -> Result<(), Error> {
        JobId::new(self.id.as_str())?;
        if self.resources.cpu_millicores.is_some_and(|cpu| cpu == 0) {
            return Err(Error::Config(
                "resources.cpu_millicores must be positive".into(),
            ));
        }
        if self
            .resources
            .memory_bytes
            .is_some_and(|memory| memory == 0)
        {
            return Err(Error::Config(
                "resources.memory_bytes must be positive".into(),
            ));
        }
        if let Some(state) = self.state.as_ref() {
            if state.max_pending_transactions == Some(0) {
                // A zero bound fails every journal begin at runtime; reject it
                // where the operator can still fix the spec.
                return Err(Error::Config(
                    "state.max_pending_transactions must be positive".into(),
                ));
            }
            if state.max_staged_bytes == Some(0) {
                // A zero byte bound fails the first staged mutation at
                // runtime; reject it where the operator can still fix the
                // spec.
                return Err(Error::Config(
                    "state.max_staged_bytes must be positive".into(),
                ));
            }
        }
        if self.sources.is_empty() {
            return Err(Error::Config(
                "Job requires at least one executable source".into(),
            ));
        }
        if self.sinks.is_empty() {
            return Err(Error::Config(
                "Job requires at least one executable sink".into(),
            ));
        }
        if self.parallelism == 0 || self.parallelism > self.max_parallelism {
            return Err(Error::Config(format!(
                "Job '{}' parallelism must be between 1 and max_parallelism",
                self.id
            )));
        }
        // Each parallel sink instance constructs its own producer. Two
        // transactional producers that share one transactional.id fence each
        // other, so an exactly-once Kafka sink cannot run with parallelism
        // above 1 until per-subtask transactional ids are supported.
        if self.parallelism > 1 {
            for sink in &self.sinks {
                if sink.output_type == "kafka"
                    && sink
                        .config
                        .get("exactly_once")
                        .and_then(serde_json::Value::as_bool)
                        == Some(true)
                {
                    return Err(Error::Config(format!(
                        "kafka sink '{}' enables exactly_once with Job parallelism {}; every \
                         instance would share transactional_id '{}' and fence the others. Use \
                         parallelism 1 for transactional sinks",
                        sink.operator_id,
                        self.parallelism,
                        sink.config
                            .get("transactional_id")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("<unset>")
                    )));
                }
            }
        }
        if self.max_parallelism == 0 {
            return Err(Error::Config("Job max_parallelism must be positive".into()));
        }

        let requires_state = self.requires_state();
        if self.state.is_none() {
            if requires_state {
                return Err(Error::Config(
                    "stateful or Window Jobs require an explicit state specification; configure state.durability: ephemeral for non-recoverable development runs or provide durable state and checkpoints".into(),
                ));
            }
            if self.checkpoint.is_some() {
                return Err(Error::Config(
                    "checkpointing a Job requires a state specification".into(),
                ));
            }
        }

        let mut operator_ids = BTreeSet::new();
        for operator in &self.operators {
            if operator.id.is_empty() || !operator_ids.insert(operator.id.clone()) {
                return Err(Error::Config(format!(
                    "Job '{}' contains a duplicate or empty operator id",
                    self.id
                )));
            }
            if operator.kind == OperatorKind::Join {
                let join: crate::executor::join::JoinOperatorConfig =
                    serde_json::from_value(operator.config.clone()).map_err(|error| {
                        Error::Config(format!(
                            "join operator '{}' has invalid config: {error}",
                            operator.id
                        ))
                    })?;
                join.validate()?;
            }
            if operator.stateful && operator.key_field.is_none() {
                return Err(Error::Config(format!(
                    "stateful operator '{}' requires key_field",
                    operator.id
                )));
            }
            if operator.stateful
                && matches!(operator.kind, OperatorKind::Source | OperatorKind::Sink)
            {
                return Err(Error::Config(format!(
                    "stateful {} operator '{}' is not supported",
                    match operator.kind {
                        OperatorKind::Source => "Source",
                        OperatorKind::Sink => "Sink",
                        _ => unreachable!("matched Source or Sink above"),
                    },
                    operator.id
                )));
            }
            if operator.kind == OperatorKind::Window {
                let window: crate::executor::window::WindowOperatorConfig =
                    serde_json::from_value(operator.config.clone()).map_err(|error| {
                        Error::Config(format!(
                            "window operator '{}' has invalid config: {error}",
                            operator.id
                        ))
                    })?;
                window.validate()?;
            }
        }

        let mut edge_ids = BTreeSet::new();
        let mut edge_pairs = BTreeSet::new();
        for edge in &self.edges {
            if edge.id.is_empty() || !edge_ids.insert(edge.id.clone()) {
                return Err(Error::Config(format!(
                    "Job '{}' contains a duplicate or empty edge id",
                    self.id
                )));
            }
            if edge.from == edge.to {
                return Err(Error::Config(format!(
                    "Job '{}' contains a self-loop on operator '{}'",
                    self.id, edge.from
                )));
            }
            if !operator_ids.contains(&edge.from) || !operator_ids.contains(&edge.to) {
                return Err(Error::Config(format!(
                    "edge '{}' references an unknown operator",
                    edge.id
                )));
            }
            // Sources have no input port and sinks have no output port; a
            // misdirected edge otherwise surfaces only as a runtime failure
            // (or a silently dead channel for sink out-edges). The one
            // exemption is the error sink: routing a failed sink delivery to
            // the DLQ under an output `on_error` needs an edge that leaves
            // the sink operator (see the `structured-dlq` spec).
            let kind_of = |id: &str| {
                self.operators
                    .iter()
                    .find(|operator| operator.id == id)
                    .map(|operator| operator.kind)
            };
            if kind_of(&edge.from) == Some(OperatorKind::Sink)
                && !self.is_error_sink_operator(&edge.to)
            {
                return Err(Error::Config(format!(
                    "edge '{}' takes input from sink operator '{}', which has no output port",
                    edge.id, edge.from
                )));
            }
            if kind_of(&edge.to) == Some(OperatorKind::Source) {
                return Err(Error::Config(format!(
                    "edge '{}' feeds source operator '{}', which has no input port",
                    edge.id, edge.to
                )));
            }
            if !edge_pairs.insert((edge.from.clone(), edge.to.clone())) {
                return Err(Error::Config(format!(
                    "Job '{}' contains duplicate edges from '{}' to '{}'",
                    self.id, edge.from, edge.to
                )));
            }
        }

        // Error-policy rules (structured-dlq): `dlq` needs an error sink,
        // `error_column` is a processor-only policy, and every value must be
        // one of the accepted keywords.
        let has_error_sink = self
            .operators
            .iter()
            .any(|operator| self.is_error_sink_operator(&operator.id));
        for operator in &self.operators {
            let Some(policy) = operator
                .config
                .get("__arkflow_on_error")
                .and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            match policy {
                "fail" | "dlq" | "drop" | "error_column" => {}
                other => {
                    return Err(Error::Config(format!(
                        "operator '{}' sets on_error: '{other}'; accepted values are fail, dlq, \
                         drop, error_column",
                        operator.id
                    )));
                }
            }
            if policy == "error_column" && operator.kind != OperatorKind::Map {
                return Err(Error::Config(format!(
                    "operator '{}' sets on_error: error_column; error_column is only valid on \
                     processors",
                    operator.id
                )));
            }
            if policy == "dlq" {
                if !has_error_sink {
                    return Err(Error::Config(format!(
                        "operator '{}' sets on_error: dlq but the Job has no error sink; configure \
                         error_output (streams) or declare an error-sink operator (jobs)",
                        operator.id
                    )));
                }
                // The dead-letter route leaves the DECLARING operator: an
                // error edge from a different task would strand this one's
                // failures at dispatch.
                let has_own_edge = self
                    .edges
                    .iter()
                    .any(|edge| edge.from == operator.id && self.is_error_sink_operator(&edge.to));
                if !has_own_edge {
                    return Err(Error::Config(format!(
                        "operator '{}' sets on_error: dlq but has no edge to the error-sink \
                         operator; connect '{}' to the error sink",
                        operator.id, operator.id
                    )));
                }
            }
        }
        for source in &self.sources {
            let codec_dlq = source.codec.as_ref().and_then(|codec| codec.on_error)
                == Some(crate::codec::CodecOnError::Dlq);
            if codec_dlq && !has_error_sink {
                return Err(Error::Config(format!(
                    "source '{}' sets on_error: dlq on its codec but the Job has no error sink; \
                     configure error_output (streams) or declare an error-sink operator (jobs)",
                    source.operator_id
                )));
            }
            if codec_dlq
                && !self.edges.iter().any(|edge| {
                    edge.from == source.operator_id && self.is_error_sink_operator(&edge.to)
                })
            {
                return Err(Error::Config(format!(
                    "source '{}' sets on_error: dlq on its codec but has no edge to the error-sink \
                     operator; connect '{}' to the error sink",
                    source.operator_id, source.operator_id
                )));
            }
        }

        // A join operator consumes exactly two sides: input 0 is the left,
        // input 1 the right (ordered by the edge declaration order). Fewer
        // edges leave a side starved; more cannot be routed by the kernel.
        for operator in &self.operators {
            if operator.kind == OperatorKind::Join {
                let in_edges = self
                    .edges
                    .iter()
                    .filter(|edge| edge.to == operator.id)
                    .count();
                if in_edges != 2 {
                    return Err(Error::Config(format!(
                        "join operator '{}' requires exactly two inbound edges, found {in_edges}",
                        operator.id
                    )));
                }
            }
        }

        // A late-event Route is a runtime side edge. It is intentionally not
        // required to be repeated in `edges`, but it must still be validated
        // as part of the operator DAG so placement and reachability cannot
        // split the route target away from its source.
        let mut late_route_links = BTreeSet::new();
        for source in &self.sources {
            let Some(route_operator) = source.time.late_event_route.as_deref() else {
                continue;
            };
            let Some(route) = self
                .operators
                .iter()
                .find(|operator| operator.id == route_operator)
            else {
                return Err(Error::Config(format!(
                    "late-event route target '{}' for source '{}' is unknown",
                    route_operator, source.operator_id
                )));
            };
            if route.kind == OperatorKind::Source || route.id == source.operator_id {
                return Err(Error::Config(format!(
                    "late-event route target '{}' for source '{}' must not be a Source or itself",
                    route_operator, source.operator_id
                )));
            }
            if edge_pairs.contains(&(source.operator_id.clone(), route_operator.to_owned())) {
                return Err(Error::Config(format!(
                    "late-event route target '{}' for source '{}' must be a side target, not a normal edge",
                    route_operator, source.operator_id
                )));
            }
            late_route_links.insert((source.operator_id.clone(), route_operator.to_owned()));
        }

        let mut outgoing = BTreeMap::<String, Vec<String>>::new();
        // Ordinary-data adjacency EXCLUDES the late-event side links: only
        // late events follow a Route, so a source whose sole path to a sink
        // runs through one cannot acknowledge ordinary records against that
        // sink (the reachability check below must use `data_outgoing`).
        let mut data_outgoing = BTreeMap::<String, Vec<String>>::new();
        let mut indegree = operator_ids
            .iter()
            .map(|operator_id| (operator_id.clone(), 0usize))
            .collect::<BTreeMap<_, _>>();
        for edge in &self.edges {
            outgoing
                .entry(edge.from.clone())
                .or_default()
                .push(edge.to.clone());
            data_outgoing
                .entry(edge.from.clone())
                .or_default()
                .push(edge.to.clone());
            if let Some(degree) = indegree.get_mut(&edge.to) {
                *degree += 1;
            }
        }
        for (from, to) in &late_route_links {
            outgoing.entry(from.clone()).or_default().push(to.clone());
            if let Some(degree) = indegree.get_mut(to) {
                *degree += 1;
            }
        }
        let mut ready = indegree
            .iter()
            .filter_map(|(operator_id, degree)| (*degree == 0).then_some(operator_id.clone()))
            .collect::<std::collections::VecDeque<_>>();
        let mut visited = 0usize;
        while let Some(operator_id) = ready.pop_front() {
            visited += 1;
            for downstream in outgoing.get(&operator_id).into_iter().flatten() {
                let degree = indegree
                    .get_mut(downstream)
                    .expect("edge endpoints were validated above");
                *degree -= 1;
                if *degree == 0 {
                    ready.push_back(downstream.clone());
                }
            }
        }
        if visited != operator_ids.len() {
            return Err(Error::Config(format!(
                "Job '{}' operator graph must be acyclic",
                self.id
            )));
        }

        for source in &self.sources {
            let Some(operator) = self
                .operators
                .iter()
                .find(|operator| operator.id == source.operator_id)
            else {
                return Err(Error::Config(format!(
                    "source references unknown operator '{}'",
                    source.operator_id
                )));
            };
            if operator.kind != OperatorKind::Source {
                return Err(Error::Config(format!(
                    "source '{}' must reference a Source operator",
                    source.operator_id
                )));
            }
            source.time.validate(&source.operator_id)?;
        }

        // One operator binds at most ONE component role: duplicate source or
        // sink records for the same operator validate here but the runtime
        // only ever uses the first match, silently ignoring the rest.
        let mut bound_operators = BTreeSet::new();

        for sink in &self.sinks {
            let Some(operator) = self
                .operators
                .iter()
                .find(|operator| operator.id == sink.operator_id)
            else {
                return Err(Error::Config(format!(
                    "sink references unknown operator '{}'",
                    sink.operator_id
                )));
            };
            if operator.kind != OperatorKind::Sink {
                return Err(Error::Config(format!(
                    "sink '{}' must reference a Sink operator",
                    sink.operator_id
                )));
            }
            if !bound_operators.insert(sink.operator_id.as_str()) {
                return Err(Error::Config(format!(
                    "Job '{}' binds operator '{}' more than once (duplicate source/sink binding)",
                    self.id, sink.operator_id
                )));
            }
        }

        for source in &self.sources {
            if !bound_operators.insert(source.operator_id.as_str()) {
                return Err(Error::Config(format!(
                    "Job '{}' binds operator '{}' more than once (duplicate source/sink binding)",
                    self.id, source.operator_id
                )));
            }
        }

        // Every declared source must have a path to a sink. Otherwise the
        // runner can acknowledge input from an executable source without ever
        // dispatching the batch to an output. Ordinary-data reachability only:
        // late-event side links are not ordinary paths.
        for source in &self.sources {
            let mut reachable = BTreeSet::from([source.operator_id.as_str()]);
            let mut pending = std::collections::VecDeque::from([source.operator_id.as_str()]);
            while let Some(operator_id) = pending.pop_front() {
                for downstream in data_outgoing.get(operator_id).into_iter().flatten() {
                    if reachable.insert(downstream.as_str()) {
                        pending.push_back(downstream.as_str());
                    }
                }
            }
            if !self
                .sinks
                .iter()
                .any(|sink| reachable.contains(sink.operator_id.as_str()))
            {
                return Err(Error::Config(format!(
                    "source '{}' cannot reach any executable sink",
                    source.operator_id
                )));
            }
        }

        // Backward reachability KEEPS the late-event side links: a sink fed
        // only by a late-event Route is a legal deployment (late events are
        // real records), unlike the forward check where ordinary records
        // never follow the route.
        let mut incoming = BTreeMap::<&str, Vec<&str>>::new();
        for edge in &self.edges {
            incoming
                .entry(edge.to.as_str())
                .or_default()
                .push(edge.from.as_str());
        }
        for (from, to) in &late_route_links {
            incoming.entry(to.as_str()).or_default().push(from.as_str());
        }
        for sink in &self.sinks {
            let mut reachable = BTreeSet::from([sink.operator_id.as_str()]);
            let mut pending = std::collections::VecDeque::from([sink.operator_id.as_str()]);
            while let Some(operator_id) = pending.pop_front() {
                for upstream in incoming.get(operator_id).into_iter().flatten() {
                    if reachable.insert(upstream) {
                        pending.push_back(upstream);
                    }
                }
            }
            if !self
                .sources
                .iter()
                .any(|source| reachable.contains(source.operator_id.as_str()))
            {
                return Err(Error::Config(format!(
                    "sink '{}' cannot be reached from any executable source",
                    sink.operator_id
                )));
            }
        }

        if self.checkpoint.is_some() && self.state.is_none() {
            return Err(Error::Config(
                "checkpointing a Job requires a state specification".into(),
            ));
        }
        if let Some(checkpoint) = &self.checkpoint {
            if checkpoint.interval_ms == 0 || checkpoint.retention == 0 {
                return Err(Error::Config(
                    "checkpoint interval and retention must be positive".into(),
                ));
            }
            if checkpoint.object_store_uri.trim().is_empty() {
                return Err(Error::Config(
                    "checkpoint object_store_uri is required".into(),
                ));
            }
        }
        if let Some(state) = &self.state {
            if state
                .root
                .as_deref()
                .is_some_and(|root| root.trim().is_empty())
            {
                return Err(Error::Config(
                    "Job state root must not be empty when configured".into(),
                ));
            }
            if state.format_version == 0 {
                return Err(Error::Config(
                    "Job state format_version must be positive".into(),
                ));
            }
            if state.max_bytes == Some(0) {
                return Err(Error::Config("Job state max_bytes must be positive".into()));
            }
            if requires_state
                && state.durability == StateDurability::Durable
                && self.checkpoint.is_none()
            {
                return Err(Error::Config(
                    "durable stateful or Window Jobs require a checkpoint specification".into(),
                ));
            }
        }
        Ok(())
    }
}

impl TimeSpec {
    fn validate(&self, operator_id: &str) -> Result<(), Error> {
        match self.mode {
            TimeMode::ProcessingTime => {
                if self.watermark.is_some() {
                    return Err(Error::Config(format!(
                        "processing-time source '{operator_id}' cannot define a watermark"
                    )));
                }
            }
            TimeMode::EventTime => {
                if self.timestamp_field.as_deref().is_none_or(str::is_empty) {
                    return Err(Error::Config(format!(
                        "event-time source '{operator_id}' requires timestamp_field"
                    )));
                }
                if self.watermark.is_none() {
                    return Err(Error::Config(format!(
                        "event-time source '{operator_id}' requires watermark"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyGroupRange {
    pub start: u32,
    pub end: u32,
}

impl KeyGroupRange {
    pub fn contains(&self, key_group: u32) -> bool {
        self.start <= key_group && key_group <= self.end
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub id: u32,
    pub key_group: KeyGroupRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub id: String,
    pub operator_id: String,
    pub subtask: u32,
    pub partitions: Vec<PartitionSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAttempt {
    pub id: String,
    pub job_id: JobId,
    pub job_version: JobVersion,
    pub task_id: String,
    pub generation: u64,
    pub node_id: String,
    pub state: TaskAttemptState,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobPlan {
    pub spec: JobSpec,
    pub tasks: Vec<TaskSpec>,
}

/// Runtime edge which is not represented by a normal dataflow channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SideEdgeKind {
    Error,
    LateEvent,
}

impl SideEdgeKind {
    fn label(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::LateEvent => "late-event",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SideEdgeSpec {
    pub from: String,
    pub to: String,
    pub kind: SideEdgeKind,
}

/// A set of operators whose components declare the same placement affinity
/// key (see [`JobSpec::affinity_groups`]); every member task must sit on one
/// node under either placement strategy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AffinityGroupSpec {
    pub key: String,
    pub operator_ids: Vec<String>,
}

impl JobPlan {
    pub fn compile(spec: JobSpec) -> Result<Self, Error> {
        spec.validate()?;
        let mut tasks = Vec::new();
        let max_parallelism = spec.max_parallelism;
        for operator in &spec.operators {
            for subtask in 0..spec.parallelism {
                let range = key_group_range(max_parallelism, spec.parallelism, subtask);
                tasks.push(TaskSpec {
                    id: format!("{}-{subtask}", operator.id),
                    operator_id: operator.id.clone(),
                    subtask,
                    partitions: vec![PartitionSpec {
                        id: subtask,
                        key_group: range,
                    }],
                });
            }
        }
        Ok(Self { spec, tasks })
    }

    pub fn task(&self, task_id: &str) -> Option<&TaskSpec> {
        self.tasks.iter().find(|task| task.id == task_id)
    }

    pub fn assignments_for_node(&self, node_id: &str) -> Vec<TaskAttempt> {
        self.tasks
            .iter()
            .map(|task| TaskAttempt {
                id: format!("{}:{node_id}:0", task.id),
                job_id: self.spec.id.clone(),
                job_version: self.spec.version,
                task_id: task.id.clone(),
                generation: 0,
                node_id: node_id.to_owned(),
                state: TaskAttemptState::Queued,
            })
            .collect()
    }

    /// Assign every plan task to a compute node under the Job's placement
    /// strategy. Colocated keeps each connected component on one node; split
    /// round-robins tasks in physical plan order, pins affinity groups onto
    /// one node, and rejects the assignment when a side edge (error,
    /// late-event route) would cross nodes. Affinity groups are validated
    /// under both strategies.
    pub fn assignments_for_nodes(
        &self,
        node_ids: &[String],
        generation: u64,
    ) -> Result<Vec<TaskAttempt>, Error> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        match self.spec.placement {
            // Split placement REJECTS the whole assignment when a side edge
            // would cross nodes — callers surface the error as a failed
            // placement, never a panic inside placement bookkeeping.
            PlacementStrategy::Split => self.assignments_split(node_ids, generation),
            PlacementStrategy::Colocated => {
                // Accepted colocated assignments are bitwise unchanged; the
                // affinity check only rejects a pairing whose endpoints sit
                // in different disconnected components — a combination that
                // previously failed later, at Agent startup.
                let assignments = self.assignments_colocated(node_ids, generation);
                self.validate_affinity_assignments(&assignments)?;
                Ok(assignments)
            }
        }
    }

    /// Split placement: physical plan order round-robin across the node set.
    /// Affinity groups are pinned onto the node of their first member in
    /// plan order (a pure function of task order + node list, so incremental
    /// re-placement keeps the group whole). Side edges (error, late-event
    /// route) must stay co-located — a pin that would separate one fails
    /// placement before any dispatch.
    fn assignments_split(
        &self,
        node_ids: &[String],
        generation: u64,
    ) -> Result<Vec<TaskAttempt>, Error> {
        let mut assignments = self
            .tasks
            .iter()
            .enumerate()
            .map(|(index, task)| {
                let node_id = &node_ids[index % node_ids.len()];
                TaskAttempt {
                    id: format!("{}:{node_id}:{generation}", task.id),
                    job_id: self.spec.id.clone(),
                    job_version: self.spec.version,
                    task_id: task.id.clone(),
                    generation,
                    node_id: node_id.clone(),
                    state: TaskAttemptState::Queued,
                }
            })
            .collect::<Vec<_>>();
        self.pin_affinity_groups(&mut assignments, generation)?;
        self.validate_affinity_assignments(&assignments)?;
        self.validate_side_edge_assignments(&assignments)?;
        Ok(assignments)
    }

    /// Reassign every task of each affinity group onto the node of the
    /// group's first member in plan order. `self.tasks` and `assignments`
    /// are index-aligned (both enumerate the plan in the same order).
    fn pin_affinity_groups(
        &self,
        assignments: &mut [TaskAttempt],
        generation: u64,
    ) -> Result<(), Error> {
        for group in self.spec.affinity_groups()? {
            let members = |task: &TaskSpec| group.operator_ids.contains(&task.operator_id);
            let Some(anchor_node) = self
                .tasks
                .iter()
                .zip(assignments.iter())
                .find(|(task, _)| members(task))
                .map(|(_, attempt)| attempt.node_id.clone())
            else {
                continue;
            };
            for (task, attempt) in self.tasks.iter().zip(assignments.iter_mut()) {
                if members(task) && attempt.node_id != anchor_node {
                    attempt.node_id = anchor_node.clone();
                    attempt.id = format!("{}:{anchor_node}:{generation}", task.id);
                }
            }
        }
        Ok(())
    }

    /// Validate every task assignment participating in a runtime side edge.
    /// This is intentionally public so the Hub and Agent can both enforce the
    /// same invariant at their trust boundaries.
    pub fn validate_side_edge_assignments(&self, assignments: &[TaskAttempt]) -> Result<(), Error> {
        let mut node_by_task = BTreeMap::new();
        for assignment in assignments {
            if node_by_task
                .insert(assignment.task_id.clone(), assignment.node_id.clone())
                .is_some()
            {
                return Err(Error::Config(format!(
                    "duplicate task assignment for '{}'",
                    assignment.task_id
                )));
            }
        }
        self.validate_side_edge_nodes(&node_by_task)
    }

    /// Validate a task→node view before graph construction.  Missing tasks
    /// fail closed instead of allowing a partial assignment to hide a side
    /// route until an event reaches it at runtime.
    pub fn validate_side_edge_nodes(
        &self,
        node_by_task: &BTreeMap<String, String>,
    ) -> Result<(), Error> {
        for side_edge in self.spec.side_edges() {
            for from_subtask in 0..self.spec.parallelism {
                let from_task = format!("{}-{from_subtask}", side_edge.from);
                let from_node = node_by_task.get(&from_task).ok_or_else(|| {
                    Error::Config(format!(
                        "{} side edge '{} -> {}' is missing assignment for task '{}'",
                        side_edge.kind.label(),
                        side_edge.from,
                        side_edge.to,
                        from_task
                    ))
                })?;
                // Runtime late/error routes broadcast from one source task to
                // every target task on the local graph. Matching only equal
                // subtasks would accept a placement where a cross-subtask
                // target is remote and its route is silently omitted.
                for to_subtask in 0..self.spec.parallelism {
                    let to_task = format!("{}-{to_subtask}", side_edge.to);
                    let to_node = node_by_task.get(&to_task).ok_or_else(|| {
                        Error::Config(format!(
                            "{} side edge '{} -> {}' is missing assignment for task '{}'",
                            side_edge.kind.label(),
                            side_edge.from,
                            side_edge.to,
                            to_task
                        ))
                    })?;
                    if from_node != to_node {
                        return Err(Error::Config(format!(
                            "split placement requires co-located side edges: {} edge '{} -> {}' splits across '{}' and '{}' (tasks '{}' and '{}')",
                            side_edge.kind.label(),
                            side_edge.from,
                            side_edge.to,
                            from_node,
                            to_node,
                            from_task,
                            to_task
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// Validate every task assignment participating in a placement affinity
    /// group. Public for the same trust-boundary reason as the side-edge
    /// validation: the Hub and the Agent both enforce the invariant.
    pub fn validate_affinity_assignments(&self, assignments: &[TaskAttempt]) -> Result<(), Error> {
        let mut node_by_task = BTreeMap::new();
        for assignment in assignments {
            if node_by_task
                .insert(assignment.task_id.clone(), assignment.node_id.clone())
                .is_some()
            {
                return Err(Error::Config(format!(
                    "duplicate task assignment for '{}'",
                    assignment.task_id
                )));
            }
        }
        self.validate_affinity_nodes(&node_by_task)
    }

    /// Validate that every affinity group sits on one node. Missing member
    /// tasks fail closed — a partial assignment must not hide a split
    /// pairing until write time.
    pub fn validate_affinity_nodes(
        &self,
        node_by_task: &BTreeMap<String, String>,
    ) -> Result<(), Error> {
        for group in self.spec.affinity_groups()? {
            let mut anchor: Option<(String, String)> = None;
            for task in &self.tasks {
                if !group.operator_ids.contains(&task.operator_id) {
                    continue;
                }
                let node = node_by_task.get(&task.id).ok_or_else(|| {
                    Error::Config(format!(
                        "placement affinity group '{}' is missing assignment for task '{}'",
                        group.key, task.id
                    ))
                })?;
                if let Some((anchor_task, anchor_node)) = &anchor {
                    if node != anchor_node {
                        return Err(Error::Config(format!(
                            "placement requires co-located affinity group '{}': tasks '{}' and '{}' split across nodes '{}' and '{}'",
                            group.key,
                            anchor_task,
                            task.id,
                            anchor_node,
                            node
                        )));
                    }
                } else {
                    anchor = Some((task.id.clone(), node.clone()));
                }
            }
        }
        Ok(())
    }

    fn assignments_colocated(&self, node_ids: &[String], generation: u64) -> Vec<TaskAttempt> {
        // The colocated runner has no cross-node data edges. Co-locate
        // every connected operator component so an edge can never disappear
        // merely because its endpoints were assigned to different Agents.
        let mut adjacency = BTreeMap::<String, BTreeSet<String>>::new();
        for operator in &self.spec.operators {
            adjacency.entry(operator.id.clone()).or_default();
        }
        for edge in &self.spec.edges {
            adjacency
                .entry(edge.from.clone())
                .or_default()
                .insert(edge.to.clone());
            adjacency
                .entry(edge.to.clone())
                .or_default()
                .insert(edge.from.clone());
        }
        for side_edge in self.spec.side_edges() {
            adjacency
                .entry(side_edge.from.clone())
                .or_default()
                .insert(side_edge.to.clone());
            adjacency
                .entry(side_edge.to)
                .or_default()
                .insert(side_edge.from);
        }
        let mut component_by_operator = BTreeMap::new();
        let mut visited = BTreeSet::new();
        let mut component_index = 0;
        for operator in &self.spec.operators {
            if !visited.insert(operator.id.clone()) {
                continue;
            }
            let mut pending = vec![operator.id.clone()];
            while let Some(current) = pending.pop() {
                component_by_operator.insert(current.clone(), component_index);
                for neighbor in adjacency.get(&current).into_iter().flatten() {
                    if visited.insert(neighbor.clone()) {
                        pending.push(neighbor.clone());
                    }
                }
            }
            component_index += 1;
        }
        self.tasks
            .iter()
            .map(|task| {
                let component = component_by_operator
                    .get(&task.operator_id)
                    .copied()
                    .unwrap_or_default();
                let node_id = &node_ids[component % node_ids.len()];
                TaskAttempt {
                    id: format!("{}:{node_id}:{generation}", task.id),
                    job_id: self.spec.id.clone(),
                    job_version: self.spec.version,
                    task_id: task.id.clone(),
                    generation,
                    node_id: node_id.clone(),
                    state: TaskAttemptState::Queued,
                }
            })
            .collect()
    }
}

fn key_group_range(max_parallelism: u32, parallelism: u32, subtask: u32) -> KeyGroupRange {
    let start = (u64::from(subtask) * u64::from(max_parallelism) / u64::from(parallelism)) as u32;
    let end = ((u64::from(subtask + 1) * u64::from(max_parallelism) / u64::from(parallelism))
        .saturating_sub(1)) as u32;
    KeyGroupRange { start, end }
}

/// Stable FNV-1a based key-group assignment. It intentionally does not use
/// Rust's randomized `Hash` implementation so ownership is reproducible
/// across process restarts and Compute nodes.
pub fn key_group_for_key(key: &[u8], max_parallelism: u32) -> Result<u32, Error> {
    if max_parallelism == 0 {
        return Err(Error::Config("max_parallelism must be positive".into()));
    }
    let mut hash = 0xcbf29ce484222325u64;
    for byte in key {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    Ok((hash % u64::from(max_parallelism)) as u32)
}

#[cfg(test)]
pub(crate) fn task_for_key<'a>(
    plan: &'a JobPlan,
    operator_id: &str,
    key: &[u8],
) -> Result<&'a TaskSpec, Error> {
    let group = key_group_for_key(key, plan.spec.max_parallelism)?;
    plan.tasks
        .iter()
        .find(|task| {
            task.operator_id == operator_id
                && task
                    .partitions
                    .iter()
                    .any(|partition| partition.key_group.contains(group))
        })
        .ok_or_else(|| {
            Error::Config(format!(
                "no task owns key group {group} for '{operator_id}'"
            ))
        })
}

#[derive(Debug)]
#[cfg(test)]
pub(crate) struct TaskAttemptController {
    attempt: TaskAttempt,
    cancellation: CancellationToken,
}

#[cfg(test)]
impl TaskAttemptController {
    pub fn new(attempt: TaskAttempt) -> Self {
        Self {
            attempt,
            cancellation: CancellationToken::new(),
        }
    }

    pub fn attempt(&self) -> &TaskAttempt {
        &self.attempt
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    pub fn is_stale(&self, generation: u64) -> bool {
        generation < self.attempt.generation || self.attempt.state == TaskAttemptState::Superseded
    }

    pub fn start(&mut self, generation: u64) -> Result<(), Error> {
        if self.is_stale(generation) {
            return Err(Error::Config("stale task attempt generation".into()));
        }
        self.attempt.generation = generation;
        self.attempt.state = TaskAttemptState::Running;
        Ok(())
    }

    pub fn stop(&mut self, generation: u64) -> Result<(), Error> {
        if self.is_stale(generation) {
            return Err(Error::Config("stale task attempt generation".into()));
        }
        self.attempt.state = TaskAttemptState::Stopping;
        self.cancellation.cancel();
        Ok(())
    }

    pub fn supersede(&mut self) {
        self.attempt.state = TaskAttemptState::Superseded;
        self.cancellation.cancel();
    }
}

#[cfg(test)]
pub(crate) fn bounded_job_channel<T>(
    capacity: usize,
) -> Result<(flume::Sender<T>, flume::Receiver<T>), Error> {
    if capacity == 0 {
        return Err(Error::Config(
            "Job channel capacity must be positive".into(),
        ));
    }
    Ok(flume::bounded(capacity))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttemptState {
    Queued,
    Starting,
    Running,
    Stopping,
    Succeeded,
    Failed,
    Cancelled,
    Superseded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg(test)]
pub(crate) enum JobCommand {
    Start {
        generation: u64,
    },
    Stop {
        generation: u64,
    },
    Restart {
        generation: u64,
        action_id: String,
    },
    Cancel {
        generation: u64,
    },
    Restore {
        generation: u64,
        checkpoint_id: String,
    },
}

#[cfg(test)]
impl JobCommand {
    #[cfg(test)]
    pub fn generation(&self) -> u64 {
        match self {
            Self::Start { generation }
            | Self::Stop { generation }
            | Self::Restart { generation, .. }
            | Self::Cancel { generation }
            | Self::Restore { generation, .. } => *generation,
        }
    }
}

/// Adapter boundary for reusing existing component builders from a Job plan.
/// Implementations may build the same Input/Output/Processor types used by the
/// legacy Stream runtime, but the Job runtime owns task and state lifecycle.
pub trait JobComponentAdapter: Send + Sync {
    fn build_input(
        &self,
        source: &SourceSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error>;

    fn build_output(&self, sink: &SinkSpec, resource: &Resource) -> Result<Arc<dyn Output>, Error>;

    fn build_processor(
        &self,
        operator: &OperatorSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error>;

    /// Input WAL owned by this adapter, when the runtime has one. Used to
    /// surface background-flush failures in the kernel metrics snapshot.
    /// Defaults to `None`: adapters without WAL durability report zero.
    fn wal(&self) -> Option<Arc<crate::wal::Wal>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn base_job() -> JobSpec {
        JobSpec {
            resources: Default::default(),
            rescale: false,
            rebalance: None,
            placement: PlacementStrategy::Colocated,
            id: JobId::new("orders").unwrap(),
            version: JobVersion(1),
            max_parallelism: 16,
            parallelism: 2,
            operators: vec![
                OperatorSpec {
                    id: "source".into(),
                    kind: OperatorKind::Source,
                    stateful: false,
                    key_field: None,
                    config: serde_json::json!({}),
                },
                OperatorSpec {
                    id: "aggregate".into(),
                    kind: OperatorKind::Aggregate,
                    stateful: true,
                    key_field: Some("customer_id".into()),
                    config: serde_json::json!({}),
                },
                OperatorSpec {
                    id: "sink".into(),
                    kind: OperatorKind::Sink,
                    stateful: false,
                    key_field: None,
                    config: serde_json::json!({}),
                },
            ],
            edges: vec![
                EdgeSpec {
                    id: "source-aggregate".into(),
                    from: "source".into(),
                    to: "aggregate".into(),
                    partitioned: true,
                },
                EdgeSpec {
                    id: "aggregate-sink".into(),
                    from: "aggregate".into(),
                    to: "sink".into(),
                    partitioned: false,
                },
            ],
            sources: vec![SourceSpec {
                codec: None,
                operator_id: "source".into(),
                input_type: "memory".into(),
                config: serde_json::json!({}),
                time: TimeSpec {
                    mode: TimeMode::EventTime,
                    timestamp_field: Some("timestamp".into()),
                    watermark: Some(WatermarkSpec {
                        strategy: WatermarkStrategy::BoundedOutOfOrderness,
                        out_of_orderness_ms: 1_000,
                        idle_timeout_ms: Some(10_000),
                    }),
                    allowed_lateness_ms: 500,
                    late_event_policy: LateEventPolicy::Route,
                    late_event_route: None,
                },
            }],
            sinks: vec![SinkSpec {
                codec: None,
                operator_id: "sink".into(),
                output_type: "drop".into(),
                config: serde_json::json!({}),
            }],
            state: Some(StateSpec {
                backend: "embedded_kv".into(),
                durability: StateDurability::Durable,
                root: None,
                namespace: Some("orders".into()),
                ttl_ms: None,
                format_version: 1,
                max_pending_transactions: None,
                max_staged_bytes: None,
                max_bytes: None,
            }),
            checkpoint: Some(CheckpointSpec {
                interval_ms: 1_000,
                retention: 2,
                object_store_uri: "s3://arkflow/checkpoints/orders".into(),
            }),
            recovery: RecoveryPolicy::LatestCheckpoint,
        }
    }

    #[test]
    fn join_operator_requires_two_inbound_edges() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "join".into(),
            kind: OperatorKind::Join,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "left_key": "customer_id",
                "right_key": "customer_id",
                "window_ms": 5_000
            }),
        });
        // No inbound edges: rejected with the arity error.
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("exactly two inbound edges"), "{error}");
    }

    #[test]
    fn join_operator_with_two_edges_validates() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "join".into(),
            kind: OperatorKind::Join,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "left_key": "customer_id",
                "right_key": "customer_id",
                "window_ms": 5_000
            }),
        });
        job.edges.push(EdgeSpec {
            id: "edge-join-left".into(),
            from: "aggregate".into(),
            to: "join".into(),
            partitioned: false,
        });
        // One edge short of two sides.
        assert!(job.validate().is_err());
        job.operators.push(OperatorSpec {
            id: "aux".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        // Reroute aggregate -> aux -> join and source -> join so the join has
        // exactly two distinct inbound edges on a valid DAG.
        job.edges.retain(|edge| edge.id != "edge-join-left");
        job.edges.push(EdgeSpec {
            id: "edge-aux-in".into(),
            from: "aggregate".into(),
            to: "aux".into(),
            partitioned: false,
        });
        job.edges.push(EdgeSpec {
            id: "edge-join-a".into(),
            from: "aux".into(),
            to: "join".into(),
            partitioned: false,
        });
        job.edges.push(EdgeSpec {
            id: "edge-join-b".into(),
            from: "source".into(),
            to: "join".into(),
            partitioned: false,
        });
        job.validate().unwrap();
    }

    #[test]
    fn validates_a_stateful_event_time_job() {
        assert!(base_job().validate().is_ok());
    }

    #[test]
    fn sink_error_edge_is_accepted() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "error-sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({"__arkflow_error_sink": true}),
        });
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "error-sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "edge-sink-error-sink".into(),
            from: "sink".into(),
            to: "error-sink".into(),
            partitioned: false,
        });
        job.validate().unwrap();
        // The sink out-edge is reported as an error side edge for placement.
        let side = job
            .side_edges()
            .into_iter()
            .find(|edge| edge.from == "sink" && edge.to == "error-sink")
            .expect("sink out-edge must be a side edge");
        assert_eq!(side.kind, SideEdgeKind::Error);
    }

    #[test]
    fn ordinary_sink_out_edge_is_still_rejected() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "aux".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "edge-sink-aux".into(),
            from: "sink".into(),
            to: "aux".into(),
            partitioned: false,
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("no output port"), "{error}");
    }

    #[test]
    fn dlq_policy_without_an_error_sink_is_rejected() {
        // Map operator with an internal dlq policy but no error sink at all.
        let mut job = base_job();
        job.operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .unwrap()
            .config = serde_json::json!({"__arkflow_on_error": "dlq"});
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("on_error: dlq"), "{error}");
        assert!(error.contains("error sink"), "{error}");
    }

    #[test]
    fn dlq_policy_with_an_error_sink_is_accepted() {
        let mut job = base_job();
        job.operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .unwrap()
            .config = serde_json::json!({"__arkflow_on_error": "dlq"});
        job.operators.push(OperatorSpec {
            id: "error-sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({"__arkflow_error_sink": true}),
        });
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "error-sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "edge-aggregate-error".into(),
            from: "aggregate".into(),
            to: "error-sink".into(),
            partitioned: false,
        });
        job.validate().unwrap();
    }

    #[test]
    fn source_codec_dlq_policy_requires_an_error_sink() {
        let mut job = base_job();
        job.sources[0].codec = Some(crate::codec::CodecConfig {
            codec_type: "json".into(),
            name: None,
            config: None,
            on_error: Some(crate::codec::CodecOnError::Dlq),
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("on_error: dlq"), "{error}");
    }

    #[test]
    fn error_column_policy_is_invalid_on_a_sink() {
        let mut job = base_job();
        job.operators
            .iter_mut()
            .find(|operator| operator.id == "sink")
            .unwrap()
            .config = serde_json::json!({"__arkflow_on_error": "error_column"});
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("error_column"), "{error}");
    }

    #[test]
    fn unknown_policy_value_is_rejected() {
        let mut job = base_job();
        job.operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .unwrap()
            .config = serde_json::json!({"__arkflow_on_error": "explode"});
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("explode"), "{error}");
    }

    #[test]
    fn rejects_stateful_job_without_state_or_checkpoint_contract() {
        let mut missing_state = base_job();
        missing_state.state = None;
        let error = missing_state.validate().unwrap_err().to_string();
        assert!(
            error.contains("require an explicit state specification"),
            "{error}"
        );

        let mut missing_checkpoint = base_job();
        missing_checkpoint.checkpoint = None;
        let error = missing_checkpoint.validate().unwrap_err().to_string();
        assert!(
            error.contains("durable stateful or Window Jobs require a checkpoint"),
            "{error}"
        );
    }

    #[test]
    fn ephemeral_stateful_job_may_omit_checkpoint() {
        let mut job = base_job();
        job.checkpoint = None;
        job.state.as_mut().unwrap().durability = StateDurability::Ephemeral;
        assert!(job.validate().is_ok());
    }

    #[test]
    fn rejects_cyclic_operator_graphs() {
        let mut job = base_job();
        // A cycle between two interior operators: edges into/out of sources
        // are rejected by the port-direction check before reachability runs.
        job.operators.push(OperatorSpec {
            id: "enrich".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "aggregate-enrich".into(),
            from: "aggregate".into(),
            to: "enrich".into(),
            partitioned: true,
        });
        job.edges.push(EdgeSpec {
            id: "enrich-aggregate".into(),
            from: "enrich".into(),
            to: "aggregate".into(),
            partitioned: true,
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("operator graph must be acyclic"));
    }

    /// A zero pending bound validates at config time and then fails every
    /// journal begin at runtime, so the spec is rejected where the operator can
    /// still fix it.
    #[test]
    fn rejects_a_zero_pending_transaction_bound() {
        let mut job = base_job();
        job.state = Some(StateSpec {
            backend: "embedded_kv".into(),
            durability: StateDurability::Durable,
            root: None,
            namespace: Some("orders".into()),
            ttl_ms: None,
            format_version: 1,
            max_pending_transactions: Some(0),
            max_staged_bytes: None,
            max_bytes: None,
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("max_pending_transactions"), "{error}");

        // A positive bound and the default are accepted.
        if let Some(state) = job.state.as_mut() {
            state.max_pending_transactions = Some(64);
        }
        job.validate().unwrap();
        if let Some(state) = job.state.as_mut() {
            state.max_pending_transactions = None;
        }
        job.validate().unwrap();
    }

    #[test]
    fn rejects_a_zero_state_byte_budget() {
        let mut job = base_job();
        job.state.as_mut().expect("base job state").max_bytes = Some(0);
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("max_bytes"), "{error}");

        job.state.as_mut().expect("base job state").max_bytes = Some(1);
        job.validate().unwrap();
    }

    #[test]
    fn rejects_a_zero_staged_byte_bound() {
        let mut job = base_job();
        job.state.as_mut().expect("base job state").max_staged_bytes = Some(0);
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("max_staged_bytes"), "{error}");

        // A positive bound and the default are accepted.
        job.state.as_mut().expect("base job state").max_staged_bytes = Some(1024);
        job.validate().unwrap();
        job.state.as_mut().expect("base job state").max_staged_bytes = None;
        job.validate().unwrap();
    }

    #[test]
    fn effective_state_namespace_preserves_job_operator_and_task_identity() {
        let job = base_job();
        assert_eq!(
            effective_state_namespace(&job.id, job.state.as_ref(), "aggregate", "aggregate-1"),
            "job:orders:state:orders:operator:aggregate:task:aggregate-1"
        );
        assert_eq!(
            effective_state_namespace(&job.id, None, "aggregate", "aggregate-1"),
            "job:orders:state:default:operator:aggregate:task:aggregate-1"
        );
    }

    #[test]
    fn effective_state_namespace_escapes_component_separators() {
        let mut job = base_job();
        job.state.as_mut().unwrap().namespace = Some("stable:evil".into());
        let namespace = effective_state_namespace(
            &job.id,
            job.state.as_ref(),
            "aggregate:one",
            "aggregate:one-0",
        );
        assert_eq!(
            namespace,
            "job:orders:state:stable%3Aevil:operator:aggregate%3Aone:task:aggregate%3Aone-0"
        );
        assert_eq!(
            state_namespace_prefix(&job.id, job.state.as_ref()),
            "job:orders:state:stable%3Aevil:"
        );
    }

    #[test]
    fn rejects_edges_into_a_source_or_out_of_a_sink() {
        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: "sink-aggregate".into(),
            from: "sink".into(),
            to: "aggregate".into(),
            partitioned: false,
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("no output port"),
            "edges out of a sink are rejected at validate time: {error}"
        );

        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: "aggregate-source".into(),
            from: "aggregate".into(),
            to: "source".into(),
            partitioned: true,
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("no input port"),
            "edges into a source are rejected at validate time: {error}"
        );
    }

    #[test]
    fn rejects_invalid_job_id() {
        assert!(JobId::new("bad id").is_err());
        let mut job = base_job();
        job.id = serde_json::from_value(serde_json::json!("../outside")).unwrap();
        assert!(job.validate().is_err());
    }

    #[test]
    fn defaults_state_format_version_to_one() {
        let mut value = serde_json::to_value(base_job()).unwrap();
        value["state"] = serde_json::json!({"backend": "embedded_kv"});
        let job: JobSpec = serde_json::from_value(value).unwrap();
        assert_eq!(job.state.unwrap().format_version, 1);
    }

    #[test]
    fn rejects_zero_state_format_version() {
        let mut job = base_job();
        job.state.as_mut().unwrap().format_version = 0;
        assert!(job.validate().is_err());
    }

    #[test]
    fn rejects_state_without_key() {
        let mut job = base_job();
        job.operators[1].key_field = None;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("key_field"));
    }

    #[test]
    fn rejects_stateful_sources_and_sinks() {
        let mut source = base_job();
        source.operators[0].stateful = true;
        source.operators[0].key_field = Some("customer_id".into());
        assert!(source
            .validate()
            .unwrap_err()
            .to_string()
            .contains("stateful Source"));

        let mut sink = base_job();
        sink.operators[2].stateful = true;
        sink.operators[2].key_field = Some("customer_id".into());
        assert!(sink
            .validate()
            .unwrap_err()
            .to_string()
            .contains("stateful Sink"));
    }

    #[test]
    fn rejects_sources_that_cannot_reach_a_sink() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "orphan-source".into(),
            kind: OperatorKind::Source,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sources.push(SourceSpec {
            codec: None,
            operator_id: "orphan-source".into(),
            input_type: "memory".into(),
            config: serde_json::json!({}),
            time: job.sources[0].time.clone(),
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("orphan-source"));
    }

    #[test]
    fn rejects_sinks_that_cannot_be_reached_from_a_source() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "orphan-sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "orphan-sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("orphan-sink"));
    }

    #[test]
    fn rejects_event_time_without_watermark() {
        let mut job = base_job();
        job.sources[0].time.watermark = None;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("watermark"));
    }

    #[test]
    fn rejects_duplicate_operator_ids() {
        let mut job = base_job();
        job.operators.push(job.operators[0].clone());
        assert!(job.validate().is_err());
    }

    #[test]
    fn command_exposes_generation_for_fencing() {
        let command = JobCommand::Restore {
            generation: 42,
            checkpoint_id: "cp-1".into(),
        };
        assert_eq!(command.generation(), 42);
    }

    #[test]
    fn compiles_stable_tasks_and_routes_keys() {
        let job = base_job();
        let plan = JobPlan::compile(job).unwrap();
        assert_eq!(plan.tasks.len(), 6);
        let task = task_for_key(&plan, "aggregate", b"customer-1").unwrap();
        assert_eq!(task.operator_id, "aggregate");
    }

    #[test]
    fn assignments_keep_connected_edges_on_one_node() {
        let plan = JobPlan::compile(base_job()).unwrap();
        let nodes = vec!["node-a".into(), "node-b".into()];
        let assignments = plan.assignments_for_nodes(&nodes, 4).unwrap();
        for edge in &plan.spec.edges {
            let from = assignments
                .iter()
                .find(|assignment| plan.task(&assignment.task_id).unwrap().operator_id == edge.from)
                .unwrap();
            let to = assignments
                .iter()
                .find(|assignment| plan.task(&assignment.task_id).unwrap().operator_id == edge.to)
                .unwrap();
            assert_eq!(from.node_id, to.node_id, "edge {} crosses nodes", edge.id);
        }
    }

    #[test]
    fn fences_stale_task_attempts() {
        let attempt = TaskAttempt {
            id: "aggregate-0:node-a:0".into(),
            job_id: JobId::new("orders").unwrap(),
            job_version: JobVersion(1),
            task_id: "aggregate-0".into(),
            generation: 3,
            node_id: "node-a".into(),
            state: TaskAttemptState::Queued,
        };
        let mut controller = TaskAttemptController::new(attempt);
        assert!(controller.start(2).is_err());
        controller.start(3).unwrap();
        controller.supersede();
        assert!(controller.start(4).is_err());
    }

    #[test]
    fn rejects_unbounded_job_channel() {
        assert!(bounded_job_channel::<u8>(0).is_err());
    }
}

#[cfg(test)]
mod placement_tests {
    use super::tests::base_job;
    use super::*;

    fn split_job() -> JobSpec {
        let mut job = base_job();
        job.placement = PlacementStrategy::Split;
        job
    }

    #[test]
    fn split_placement_round_robins_tasks_deterministically() {
        let plan = JobPlan::compile(split_job()).unwrap();
        let nodes = vec!["a".to_string(), "b".to_string()];
        let assignments = plan.assignments_for_nodes(&nodes, 7).unwrap();
        assert_eq!(assignments.len(), 6); // 3 operators × 2 subtasks

        // Physical order alternates across the node set.
        assert_eq!(assignments[0].node_id, "a");
        assert_eq!(assignments[1].node_id, "b");
        assert_eq!(assignments[2].node_id, "a");
        assert_eq!(assignments[3].node_id, "b");

        // Deterministic: the same placement input derives the same mapping.
        assert_eq!(plan.assignments_for_nodes(&nodes, 7).unwrap(), assignments);
        // Generation rides the attempt identity.
        assert!(assignments.iter().all(|attempt| attempt.generation == 7));

        // Same-operator subtasks spread across nodes: the aggregate operator's
        // two subtasks land on different nodes.
        let aggregate_nodes: BTreeSet<String> = assignments
            .iter()
            .filter(|attempt| attempt.task_id.starts_with("aggregate"))
            .map(|attempt| attempt.node_id.clone())
            .collect();
        assert_eq!(aggregate_nodes.len(), 2);
    }

    #[test]
    fn split_placement_rejects_cross_node_late_event_route() {
        let mut job = split_job();
        // parallelism 1: source is task 0 (node a); a dedicated late-event
        // sink operator is task 3 (node b) — the route crosses nodes under
        // any alternating assignment.
        job.parallelism = 1;
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        for source in &mut job.sources {
            source.time.late_event_route = Some("late_sink".into());
        }
        let plan = JobPlan::compile(job).unwrap();
        let nodes = vec!["a".to_string(), "b".to_string()];
        let error = plan
            .assignments_for_nodes(&nodes, 1)
            .expect_err("side-edge split must reject the placement");
        assert!(
            error.to_string().contains("co-located side edges"),
            "expected a side-edge placement rejection, got {error}"
        );
    }

    #[test]
    fn side_edge_validation_checks_all_source_target_subtasks() {
        let mut job = split_job();
        job.parallelism = 2;
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());
        let plan = JobPlan::compile(job).unwrap();

        // Equal-subtask placement is co-located, but the runtime route also
        // broadcasts source-0 to late_sink-1 (and vice versa).
        let assignments = BTreeMap::from([
            ("source-0".to_string(), "a".to_string()),
            ("source-1".to_string(), "b".to_string()),
            ("late_sink-0".to_string(), "a".to_string()),
            ("late_sink-1".to_string(), "b".to_string()),
        ]);
        let error = plan
            .validate_side_edge_nodes(&assignments)
            .expect_err("cross-subtask side route must be rejected");
        assert!(error.to_string().contains("source-0"));
        assert!(error.to_string().contains("late_sink-1"));
    }

    #[test]
    fn split_placement_rejects_dynamic_session_late_route() {
        let mut job = split_job();
        job.parallelism = 1;
        // Keep the source-side route on node a while the session window lands
        // on node b.  The source route alone would pass the old check; the
        // dynamic window route is the regression this test protects.
        let window = job
            .operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .expect("base job window placeholder");
        window.kind = OperatorKind::Window;
        window.config = serde_json::json!({
            "kind": "session",
            "gap_ms": 1_000,
            "timestamp_field": "timestamp",
            "key_field": "customer_id",
            "value_fields": ["amount"],
            "trigger": "watermark",
            "watermark_field": "timestamp"
        });
        let late_sink = OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        };
        let sink_index = job
            .operators
            .iter()
            .position(|operator| operator.id == "sink")
            .expect("base sink");
        job.operators.insert(sink_index, late_sink);
        job.sources[0].time.late_event_route = Some("late_sink".into());

        let plan = JobPlan::compile(job).unwrap();
        let error = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect_err("dynamic session side edge must reject the placement");
        assert!(
            error.to_string().contains("aggregate -> late_sink")
                || error.to_string().contains("window -> late_sink"),
            "expected the dynamic window side edge in the rejection, got {error}"
        );
    }

    #[test]
    fn split_placement_rejects_cross_node_error_route() {
        let mut job = split_job();
        job.parallelism = 1;
        job.operators.push(OperatorSpec {
            id: "error_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({"__arkflow_error_sink": true}),
        });
        job.edges.push(EdgeSpec {
            id: "source-error".into(),
            from: "source".into(),
            to: "error_sink".into(),
            partitioned: false,
        });
        let plan = JobPlan::compile(job).unwrap();
        let error = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect_err("error side edge must reject the placement");
        assert!(
            error
                .to_string()
                .contains("error edge 'source -> error_sink'"),
            "expected the error side edge in the rejection, got {error}"
        );
    }

    #[test]
    fn split_placement_accepts_colocated_side_edge_with_split_data_edges() {
        let mut job = split_job();
        job.parallelism = 1;
        let late_sink = OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        };
        let sink_index = job
            .operators
            .iter()
            .position(|operator| operator.id == "sink")
            .expect("base sink");
        job.operators.insert(sink_index, late_sink);
        job.sources[0].time.late_event_route = Some("late_sink".into());

        let plan = JobPlan::compile(job).unwrap();
        let assignments = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect("co-located side edge should be accepted");
        assert_eq!(
            assignments
                .iter()
                .find(|assignment| assignment.task_id == "source-0")
                .unwrap()
                .node_id,
            "a"
        );
        assert_eq!(
            assignments
                .iter()
                .find(|assignment| assignment.task_id == "late_sink-0")
                .unwrap()
                .node_id,
            "a"
        );
        assert_ne!(
            assignments
                .iter()
                .find(|assignment| assignment.task_id == "aggregate-0")
                .unwrap()
                .node_id,
            assignments
                .iter()
                .find(|assignment| assignment.task_id == "source-0")
                .unwrap()
                .node_id
        );
    }

    #[test]
    fn colocated_placement_ignores_split_rules() {
        let plan = JobPlan::compile(base_job()).unwrap();
        let nodes = vec!["a".to_string(), "b".to_string()];
        // Colocated keeps whole components: every task of one job lands on ONE
        // node (round-robin over components, single component here).
        let assignments = plan.assignments_for_nodes(&nodes, 1).unwrap();
        assert!(assignments.iter().all(|attempt| attempt.node_id == "a"));
    }

    #[test]
    fn missing_rebalance_field_deserializes_to_none() {
        // An old spec JSON without `rebalance` must deserialize unchanged and
        // keep the stable-placement default.
        let old = serde_json::json!({
            "id": "orders",
            "version": 1,
            "operators": [],
            "sources": [],
            "sinks": [],
            "placement": "colocated"
        });
        let spec: JobSpec = serde_json::from_value(old).unwrap();
        assert_eq!(spec.rebalance, None);
        assert_eq!(spec.placement, PlacementStrategy::Colocated);
    }

    #[test]
    fn rebalance_policy_deserializes_with_defaults() {
        let spec: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders",
            "version": 1,
            "operators": [],
            "sources": [],
            "sinks": [],
            "rebalance": {"mode": "auto"}
        }))
        .unwrap();
        let policy = spec.rebalance.expect("auto policy present");
        assert_eq!(policy.mode, RebalanceMode::Auto);
        assert_eq!(policy.pressure_streak, 3, "default streak");
        assert_eq!(policy.cooldown_ms, 300_000, "default cooldown");
        // A full policy round-trips.
        let explicit: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders",
            "version": 1,
            "operators": [],
            "sources": [],
            "sinks": [],
            "rebalance": {"mode": "auto", "pressure_streak": 5, "cooldown_ms": 60_000}
        }))
        .unwrap();
        assert_eq!(
            explicit.rebalance,
            Some(RebalancePolicy {
                mode: RebalanceMode::Auto,
                pressure_streak: 5,
                cooldown_ms: 60_000
            })
        );
    }

    #[test]
    fn resource_declarations_parse_per_task_and_validate() {
        let spec: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "quota-job",
            "version": 1,
            "resources": {"cpu_millicores": 500, "memory_bytes": 268435456},
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [{"id": "e", "from": "source", "to": "sink"}],
            "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}]
        }))
        .unwrap();
        assert!(spec.resources.is_declared());
        assert_eq!(spec.resources.cpu_millicores, Some(500));
        assert_eq!(spec.resources.memory_bytes, Some(268_435_456));
        spec.validate().unwrap();

        let undeclared: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "plain-job",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [{"id": "e", "from": "source", "to": "sink"}],
            "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}]
        }))
        .unwrap();
        assert!(!undeclared.resources.is_declared());
        undeclared.validate().unwrap();

        let zero: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "zero-job",
            "version": 1,
            "resources": {"cpu_millicores": 0},
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [{"id": "e", "from": "source", "to": "sink"}],
            "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}]
        }))
        .unwrap();
        assert!(zero.validate().is_err());
    }

    // --- placement affinity (Kafka L3 pairing shape) ---

    use crate::codec::Codec;
    use crate::input::InputBuilder;
    use crate::output::OutputBuilder;
    use std::sync::Once;

    /// Mirrors the Kafka builders' affinity derivation: the input declares
    /// `transactional_offsets` + `consumer_group`, the output declares
    /// `offset_commit_group`, and both derive the same key from config only.
    struct AffinitySourceBuilder;
    struct AffinitySinkBuilder;

    impl InputBuilder for AffinitySourceBuilder {
        fn build(
            &self,
            _name: Option<&str>,
            _config: &Option<serde_json::Value>,
            _codec: Option<Arc<dyn Codec>>,
            _resource: &Resource,
        ) -> Result<Arc<dyn Input>, Error> {
            Err(Error::Config("stub input never builds".into()))
        }

        fn placement_affinity(
            &self,
            config: &Option<serde_json::Value>,
        ) -> Result<Option<String>, Error> {
            let Some(config) = config.as_ref() else {
                return Ok(None);
            };
            if config
                .get("transactional_offsets")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                let group = config
                    .get("consumer_group")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| Error::Config("consumer_group is required".into()))?;
                return Ok(Some(format!("kafka-txn:{group}")));
            }
            Ok(None)
        }
    }

    impl OutputBuilder for AffinitySinkBuilder {
        fn build(
            &self,
            _name: Option<&str>,
            _config: &Option<serde_json::Value>,
            _codec: Option<Arc<dyn Codec>>,
            _resource: &Resource,
        ) -> Result<Arc<dyn Output>, Error> {
            Err(Error::Config("stub output never builds".into()))
        }

        fn placement_affinity(
            &self,
            config: &Option<serde_json::Value>,
        ) -> Result<Option<String>, Error> {
            let Some(group) = config
                .as_ref()
                .and_then(|config| config.get("offset_commit_group"))
                .and_then(serde_json::Value::as_str)
            else {
                return Ok(None);
            };
            Ok(Some(format!("kafka-txn:{group}")))
        }
    }

    static AFFINITY_STUBS: Once = Once::new();

    fn affinity_job() -> JobSpec {
        AFFINITY_STUBS.call_once(|| {
            crate::input::register_input_builder(
                "affinity-source",
                Arc::new(AffinitySourceBuilder),
            )
            .unwrap();
            crate::output::register_output_builder("affinity-sink", Arc::new(AffinitySinkBuilder))
                .unwrap();
        });
        let mut job = split_job();
        job.sources[0].input_type = "affinity-source".into();
        job.sources[0].config = serde_json::json!({
            "transactional_offsets": true,
            "consumer_group": "g1"
        });
        job.sinks[0].output_type = "affinity-sink".into();
        job.sinks[0].config = serde_json::json!({"offset_commit_group": "g1"});
        job
    }

    fn node_of<'a>(assignments: &'a [TaskAttempt], task_id: &str) -> &'a str {
        &assignments
            .iter()
            .find(|assignment| assignment.task_id == task_id)
            .unwrap_or_else(|| panic!("no assignment for {task_id}"))
            .node_id
    }

    #[test]
    fn affinity_group_derives_from_configs_and_drops_single_members() {
        let mut job = affinity_job();
        // Both sides declare the same key: one group with two members.
        let groups = job.affinity_groups().unwrap();
        assert_eq!(groups.len(), 1, "groups: {groups:?}");
        assert_eq!(groups[0].key, "kafka-txn:g1");
        assert_eq!(
            groups[0].operator_ids,
            vec!["sink".to_string(), "source".to_string()]
        );

        // Only one side declares: a single-member group constrains nothing.
        job.sinks[0].config = serde_json::json!({});
        assert!(job.affinity_groups().unwrap().is_empty());

        // Unregistered types (no builder in this registry) contribute nothing.
        job.sources[0].input_type = "memory".into();
        job.sources[0].config = serde_json::json!({"transactional_offsets": true});
        assert!(job.affinity_groups().unwrap().is_empty());
    }

    #[test]
    fn affinity_pair_pins_onto_the_source_node_deterministically() {
        // parallelism 2 → tasks 0..5 alternate a/b/a/b/a/b; the pair
        // (source, sink) pins onto the source's node, the middle aggregate
        // keeps its spread.
        let plan = JobPlan::compile(affinity_job()).unwrap();
        let nodes = vec!["a".to_string(), "b".to_string()];
        let assignments = plan.assignments_for_nodes(&nodes, 7).unwrap();

        for task_id in ["source-0", "source-1", "sink-0", "sink-1"] {
            assert_eq!(node_of(&assignments, task_id), "a", "task {task_id}");
        }
        let aggregate_nodes: BTreeSet<String> = assignments
            .iter()
            .filter(|attempt| attempt.task_id.starts_with("aggregate"))
            .map(|attempt| attempt.node_id.clone())
            .collect();
        assert_eq!(aggregate_nodes.len(), 2, "middle operator stays spread");

        // Deterministic: same plan + node list derives the same mapping, and
        // the moved task's attempt id carries the pinned node.
        assert_eq!(plan.assignments_for_nodes(&nodes, 7).unwrap(), assignments);
        let moved = assignments
            .iter()
            .find(|assignment| assignment.task_id == "sink-1")
            .unwrap();
        assert_eq!(moved.id, "sink-1:a:7");
    }

    #[test]
    fn validate_affinity_nodes_rejects_a_split_pair_and_missing_assignments() {
        let mut job = affinity_job();
        job.parallelism = 1;
        let plan = JobPlan::compile(job).unwrap();

        let split = BTreeMap::from([
            ("source-0".to_string(), "a".to_string()),
            ("aggregate-0".to_string(), "a".to_string()),
            ("sink-0".to_string(), "b".to_string()),
        ]);
        let error = plan
            .validate_affinity_nodes(&split)
            .expect_err("a split affinity pair must be rejected");
        let message = error.to_string();
        assert!(message.contains("kafka-txn:g1"), "names the key: {message}");
        assert!(message.contains("source-0"), "names both tasks: {message}");
        assert!(message.contains("sink-0"), "names both tasks: {message}");
        assert!(
            message.contains("'a'") && message.contains("'b'"),
            "names both nodes: {message}"
        );

        let mut missing = split.clone();
        missing.remove("sink-0");
        let error = plan
            .validate_affinity_nodes(&missing)
            .expect_err("a missing member task must fail closed");
        assert!(
            error
                .to_string()
                .contains("missing assignment for task 'sink-0'"),
            "got {error}"
        );
    }

    #[test]
    fn affinity_pinning_that_breaks_a_side_edge_rejects_the_assignment() {
        let mut job = affinity_job();
        job.parallelism = 1;
        // Operator order fixes the task indices: source(0→a), aggregate(1→b),
        // x(2→a), sink(3→b). The data path runs source→x→aggregate→sink, and
        // aggregate→sink is the error side edge — co-located on b before
        // pinning. The affinity pin then moves the sink to the source's node
        // (a) and the side edge splits.
        let x = OperatorSpec {
            id: "x".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        };
        let aggregate_index = job
            .operators
            .iter()
            .position(|operator| operator.id == "aggregate")
            .unwrap();
        job.operators.insert(aggregate_index + 1, x);
        let sink_operator = job
            .operators
            .iter_mut()
            .find(|operator| operator.id == "sink")
            .unwrap();
        sink_operator.config = serde_json::json!({"__arkflow_error_sink": true});
        // Re-wire: source→x, x→aggregate; aggregate→sink stays as the error edge.
        job.edges.retain(|edge| edge.id != "source-aggregate");
        job.edges.push(EdgeSpec {
            id: "source-x".into(),
            from: "source".into(),
            to: "x".into(),
            partitioned: true,
        });
        job.edges.push(EdgeSpec {
            id: "x-aggregate".into(),
            from: "x".into(),
            to: "aggregate".into(),
            partitioned: true,
        });

        let plan = JobPlan::compile(job.clone()).unwrap();
        let error = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect_err("a pin that splits an error side edge must reject the placement");
        assert!(
            error.to_string().contains("co-located side edges"),
            "expected the side-edge rejection, got {error}"
        );

        // Without the affinity declaration the same plan stays co-located and
        // is accepted — the rejection comes from the pin, not the shape.
        job.sinks[0].config = serde_json::json!({});
        let plan = JobPlan::compile(job).unwrap();
        let assignments = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect("without affinity the error edge stays co-located");
        assert_eq!(node_of(&assignments, "sink-0"), "b");
    }

    #[test]
    fn colocated_rejects_an_affinity_pair_split_across_components() {
        // A second disconnected component (source2 -> sink2) whose sink
        // claims the first component's source group: colocated placement
        // puts the components on different nodes, and the affinity check
        // rejects the pairing that could never run.
        let mut job = affinity_job();
        job.placement = PlacementStrategy::Colocated;
        job.operators.push(OperatorSpec {
            id: "source2".into(),
            kind: OperatorKind::Source,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "sink2".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "source2-sink2".into(),
            from: "source2".into(),
            to: "sink2".into(),
            partitioned: false,
        });
        job.sources.push(SourceSpec {
            codec: None,
            operator_id: "source2".into(),
            input_type: "memory".into(),
            config: serde_json::json!({}),
            time: TimeSpec {
                mode: TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: LateEventPolicy::Drop,
                late_event_route: None,
            },
        });
        // sink2 claims g1; the original sink stops claiming it so the group
        // members are exactly the disconnected pair.
        job.sinks[0].config = serde_json::json!({});
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "sink2".into(),
            output_type: "affinity-sink".into(),
            config: serde_json::json!({"offset_commit_group": "g1"}),
        });

        let plan = JobPlan::compile(job).unwrap();
        let error = plan
            .assignments_for_nodes(&["a".into(), "b".into()], 1)
            .expect_err("a disconnected affinity pair must be rejected under colocated");
        let message = error.to_string();
        assert!(
            message.contains("kafka-txn:g1") && message.contains("affinity"),
            "expected the affinity rejection, got {message}"
        );
    }
}

#[cfg(test)]
mod coverage_tests {
    use super::tests::base_job;
    use super::*;

    /// A minimal stateless job (source -> sink) with no state and no
    /// checkpoint, so state/checkpoint validation branches can be exercised
    /// without the base job's stateful aggregate.
    fn stateless_job() -> JobSpec {
        let mut job = base_job();
        job.operators.retain(|operator| operator.id != "aggregate");
        job.edges.clear();
        job.edges.push(EdgeSpec {
            id: "source-sink".into(),
            from: "source".into(),
            to: "sink".into(),
            partitioned: false,
        });
        job.state = None;
        job.checkpoint = None;
        job
    }

    #[test]
    fn rejects_exactly_once_kafka_sink_with_parallelism_above_one() {
        let mut job = stateless_job();
        job.parallelism = 2;
        job.max_parallelism = 2;
        job.sinks[0].output_type = "kafka".into();
        job.sinks[0].config = serde_json::json!({
            "exactly_once": true,
            "transactional_id": "t1"
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("exactly_once") && error.contains("transactional_id"),
            "{error}"
        );

        // A single instance is the supported shape.
        job.parallelism = 1;
        job.validate().unwrap();
    }

    #[test]
    fn checkpoint_spec_defaults_apply_when_fields_are_omitted() {
        let spec: JobSpec = serde_json::from_value(serde_json::json!({
            "id": "orders",
            "version": 1,
            "operators": [
                {"id": "source", "kind": "source"},
                {"id": "sink", "kind": "sink"}
            ],
            "edges": [{"id": "e", "from": "source", "to": "sink"}],
            "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
            "sinks": [{"operator_id": "sink", "output_type": "drop"}],
            "checkpoint": {"object_store_uri": "s3://bucket"}
        }))
        .unwrap();
        let checkpoint = spec.checkpoint.expect("checkpoint present");
        assert_eq!(checkpoint.interval_ms, 30_000);
        assert_eq!(checkpoint.retention, 3);
    }

    #[test]
    fn side_edges_report_dynamic_session_window_routes() {
        let mut job = base_job();
        // A reachable Window operator with an event-time Session trigger
        // owns a dynamic late-event deadline: its route must be accounted.
        let window = job
            .operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .expect("aggregate operator");
        window.kind = OperatorKind::Window;
        window.stateful = true;
        window.key_field = Some("customer_id".into());
        window.config = serde_json::json!({
            "kind": "session",
            "gap_ms": 1_000,
            "timestamp_field": "timestamp",
            "key_field": "customer_id",
            "value_fields": ["amount"],
            "trigger": "watermark",
            "watermark_field": "timestamp"
        });
        // A reachable tumbling window with a watermark trigger parses but is
        // not Session: no dynamic route is added.
        job.operators.push(OperatorSpec {
            id: "tumbling".into(),
            kind: OperatorKind::Window,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "kind": "tumbling",
                "size_ms": 1_000,
                "timestamp_field": "timestamp",
                "key_field": "customer_id",
                "value_fields": ["amount"],
                "trigger": "watermark",
                "watermark_field": "timestamp"
            }),
        });
        job.edges.push(EdgeSpec {
            id: "aggregate-tumbling".into(),
            from: "aggregate".into(),
            to: "tumbling".into(),
            partitioned: false,
        });
        // A Window operator whose config cannot parse (gap_ms has the wrong
        // type) is skipped by the guard instead of failing placement.
        job.operators.push(OperatorSpec {
            id: "broken-window".into(),
            kind: OperatorKind::Window,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "kind": "session",
                "gap_ms": "soon",
                "timestamp_field": "timestamp",
                "key_field": "customer_id",
                "value_fields": ["amount"],
                "trigger": "watermark",
                "watermark_field": "timestamp"
            }),
        });
        job.edges.push(EdgeSpec {
            id: "tumbling-broken".into(),
            from: "tumbling".into(),
            to: "broken-window".into(),
            partitioned: false,
        });
        // A cycle downstream exercises the reachability visited guard, and
        // an unreachable Session window is never considered.
        job.operators.push(OperatorSpec {
            id: "hop-a".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "hop-b".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "far-window".into(),
            kind: OperatorKind::Window,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "kind": "session",
                "gap_ms": 1_000,
                "timestamp_field": "timestamp",
                "key_field": "customer_id",
                "value_fields": ["amount"],
                "trigger": "watermark",
                "watermark_field": "timestamp"
            }),
        });
        job.edges.push(EdgeSpec {
            id: "broken-hop-a".into(),
            from: "broken-window".into(),
            to: "hop-a".into(),
            partitioned: false,
        });
        job.edges.push(EdgeSpec {
            id: "hop-a-b".into(),
            from: "hop-a".into(),
            to: "hop-b".into(),
            partitioned: false,
        });
        job.edges.push(EdgeSpec {
            id: "hop-b-a".into(),
            from: "hop-b".into(),
            to: "hop-a".into(),
            partitioned: false,
        });
        job.operators.push(OperatorSpec {
            id: "mapper".into(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());

        let side_edges = job.side_edges();
        assert!(
            side_edges.contains(&SideEdgeSpec {
                from: "source".into(),
                to: "late_sink".into(),
                kind: SideEdgeKind::LateEvent,
            }),
            "the source route is always a side edge: {side_edges:?}"
        );
        assert!(
            side_edges.contains(&SideEdgeSpec {
                from: "aggregate".into(),
                to: "late_sink".into(),
                kind: SideEdgeKind::LateEvent,
            }),
            "a watermark Session window adds its own dynamic route: {side_edges:?}"
        );
        assert_eq!(
            side_edges.len(),
            2,
            "tumbling, unparsable and unreachable windows add no edges: {side_edges:?}"
        );
    }

    #[test]
    fn every_job_command_exposes_its_generation() {
        let commands = [
            (JobCommand::Start { generation: 1 }, 1),
            (JobCommand::Stop { generation: 2 }, 2),
            (
                JobCommand::Restart {
                    generation: 3,
                    action_id: "act".into(),
                },
                3,
            ),
            (JobCommand::Cancel { generation: 4 }, 4),
            (
                JobCommand::Restore {
                    generation: 5,
                    checkpoint_id: "cp".into(),
                },
                5,
            ),
        ];
        for (command, expected) in commands {
            assert_eq!(command.generation(), expected);
        }
    }

    #[test]
    fn rejects_zero_memory_request() {
        let mut job = base_job();
        job.resources.memory_bytes = Some(0);
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("memory_bytes"), "{error}");
        job.resources.memory_bytes = Some(1);
        job.validate().unwrap();
    }

    #[test]
    fn rejects_jobs_without_executable_sources_or_sinks() {
        let mut job = base_job();
        job.sources.clear();
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("at least one executable source"), "{error}");

        let mut job = base_job();
        job.sinks.clear();
        let error = job.validate().unwrap_err().to_string();
        assert!(error.contains("at least one executable sink"), "{error}");
    }

    #[test]
    fn rejects_out_of_range_parallelism() {
        let mut job = base_job();
        job.parallelism = 0;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("parallelism must be between"));

        let mut job = base_job();
        job.max_parallelism = 1;
        job.parallelism = 2;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("parallelism must be between"));
    }

    #[test]
    fn rejects_checkpoint_without_a_state_specification() {
        let mut job = stateless_job();
        job.checkpoint = Some(CheckpointSpec {
            interval_ms: 1_000,
            retention: 1,
            object_store_uri: "s3://bucket".into(),
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("checkpointing a Job requires a state specification"),
            "{error}"
        );
    }

    #[test]
    fn rejects_unparsable_operator_configs() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "join".into(),
            kind: OperatorKind::Join,
            stateful: false,
            key_field: None,
            config: serde_json::json!({"left_key": "customer_id"}),
        });
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("join operator 'join' has invalid config"),
            "{error}"
        );

        let mut job = base_job();
        let window = job
            .operators
            .iter_mut()
            .find(|operator| operator.id == "aggregate")
            .unwrap();
        window.kind = OperatorKind::Window;
        window.stateful = false;
        window.key_field = None;
        window.config = serde_json::json!({"definitely-not-a-window": true});
        let error = job.validate().unwrap_err().to_string();
        assert!(
            error.contains("window operator 'aggregate' has invalid config"),
            "{error}"
        );
    }

    #[test]
    fn rejects_edge_id_endpoint_and_duplicate_pathologies() {
        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: String::new(),
            from: "source".into(),
            to: "aggregate".into(),
            partitioned: false,
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("duplicate or empty edge id"));

        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: "self-loop".into(),
            from: "aggregate".into(),
            to: "aggregate".into(),
            partitioned: false,
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("self-loop"));

        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: "ghost-edge".into(),
            from: "source".into(),
            to: "ghost".into(),
            partitioned: false,
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("references an unknown operator"));

        let mut job = base_job();
        job.edges.push(EdgeSpec {
            id: "source-aggregate-again".into(),
            from: "source".into(),
            to: "aggregate".into(),
            partitioned: true,
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("duplicate edges from 'source' to 'aggregate'"));
    }

    #[test]
    fn rejects_late_event_route_pathologies() {
        // Unknown route target.
        let mut job = base_job();
        job.sources[0].time.late_event_route = Some("ghost".into());
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("late-event route target 'ghost'"));

        // Route target is the source itself.
        let mut job = base_job();
        job.sources[0].time.late_event_route = Some("source".into());
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("must not be a Source or itself"));

        // Route target duplicated as a normal dataflow edge.
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "source-late".into(),
            from: "source".into(),
            to: "late_sink".into(),
            partitioned: false,
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("must be a side target, not a normal edge"));
    }

    #[test]
    fn rejects_source_and_sink_binding_mismatches() {
        let mut job = base_job();
        job.sources[0].operator_id = "ghost".into();
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("source references unknown operator 'ghost'"));

        let mut job = base_job();
        job.sources[0].operator_id = "aggregate".into();
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("source 'aggregate' must reference a Source operator"));

        let mut job = base_job();
        job.sinks[0].operator_id = "ghost".into();
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("sink references unknown operator 'ghost'"));

        let mut job = base_job();
        job.sinks[0].operator_id = "aggregate".into();
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("sink 'aggregate' must reference a Sink operator"));
    }

    /// Regression (duplicate bindings): one operator bound twice — as two
    /// sources or two sinks — validated before, but the runtime only ever
    /// used the first match and silently ignored the rest.
    #[test]
    fn rejects_duplicate_source_and_sink_bindings() {
        let mut job = base_job();
        let duplicate = job.sources[0].clone();
        job.sources.push(duplicate);
        let error = job.validate().unwrap_err();
        assert!(
            error.to_string().contains("more than once"),
            "duplicate source binding must be rejected: {error}"
        );

        let mut job = base_job();
        let duplicate = job.sinks[0].clone();
        job.sinks.push(duplicate);
        let error = job.validate().unwrap_err();
        assert!(
            error.to_string().contains("more than once"),
            "duplicate sink binding must be rejected: {error}"
        );
    }

    /// Regression (ordinary reachability): a source whose ONLY path to a sink
    /// ran through the late-event Route validated before — but ordinary
    /// records never follow a Route, so they were acknowledged with no
    /// downstream at all.
    #[test]
    fn rejects_source_whose_only_sink_is_behind_a_late_event_route() {
        let mut job = base_job();
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        // Remove every ordinary edge: the late-event Route is the source's
        // ONLY link to anything.
        job.edges.clear();
        job.sources[0].time.late_event_route = Some("late_sink".into());
        job.sinks = vec![SinkSpec {
            codec: None,
            operator_id: "late_sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        }];
        let error = job.validate().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot reach any executable sink"),
            "{error}"
        );
    }

    #[test]
    fn rejects_invalid_checkpoint_and_state_fields() {
        let mut job = base_job();
        job.checkpoint.as_mut().unwrap().interval_ms = 0;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("interval and retention must be positive"));

        let mut job = base_job();
        job.checkpoint.as_mut().unwrap().retention = 0;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("interval and retention must be positive"));

        let mut job = base_job();
        job.checkpoint.as_mut().unwrap().object_store_uri = "   ".into();
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("object_store_uri is required"));

        let mut job = base_job();
        job.state.as_mut().unwrap().root = Some("  ".into());
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("state root must not be empty"));
    }

    #[test]
    fn rejects_invalid_time_specs() {
        // Processing-time sources cannot declare a watermark.
        let mut job = base_job();
        job.sources[0].time.mode = TimeMode::ProcessingTime;
        job.sources[0].time.watermark = Some(WatermarkSpec {
            strategy: WatermarkStrategy::BoundedOutOfOrderness,
            out_of_orderness_ms: 0,
            idle_timeout_ms: None,
        });
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("cannot define a watermark"));

        // Event-time sources need a non-empty timestamp field.
        let mut job = base_job();
        job.sources[0].time.timestamp_field = None;
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("requires timestamp_field"));

        let mut job = base_job();
        job.sources[0].time.timestamp_field = Some(String::new());
        assert!(job
            .validate()
            .unwrap_err()
            .to_string()
            .contains("requires timestamp_field"));
    }

    #[test]
    fn assignments_for_node_report_queued_attempts() {
        let plan = JobPlan::compile(base_job()).unwrap();
        let attempts = plan.assignments_for_node("node-a");
        assert_eq!(attempts.len(), plan.tasks.len());
        assert_eq!(attempts[0].id, "source-0:node-a:0");
        assert_eq!(attempts[0].task_id, "source-0");
        assert_eq!(attempts[0].job_id, JobId::new("orders").unwrap());
        assert_eq!(attempts[0].job_version, JobVersion(1));
        assert_eq!(attempts[0].generation, 0);
        assert!(attempts
            .iter()
            .all(|attempt| attempt.state == TaskAttemptState::Queued));
    }

    #[test]
    fn assignments_without_nodes_are_empty() {
        let plan = JobPlan::compile(base_job()).unwrap();
        assert!(plan.assignments_for_nodes(&[], 1).unwrap().is_empty());
    }

    #[test]
    fn side_edge_assignment_validation_rejects_duplicates() {
        let mut job = base_job();
        job.placement = PlacementStrategy::Split;
        job.parallelism = 1;
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());
        let plan = JobPlan::compile(job).unwrap();
        let mut assignments = plan.assignments_for_nodes(&["a".into()], 1).unwrap();
        assignments.push(assignments[0].clone());
        let error = plan
            .validate_side_edge_assignments(&assignments)
            .unwrap_err()
            .to_string();
        assert!(error.contains("duplicate task assignment"), "{error}");
    }

    #[test]
    fn side_edge_node_validation_requires_every_participating_task() {
        let mut job = base_job();
        job.placement = PlacementStrategy::Split;
        job.parallelism = 1;
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());
        let plan = JobPlan::compile(job).unwrap();
        let assignments = plan.assignments_for_nodes(&["a".into()], 1).unwrap();
        let complete: BTreeMap<String, String> = assignments
            .iter()
            .map(|attempt| (attempt.task_id.clone(), attempt.node_id.clone()))
            .collect();
        plan.validate_side_edge_nodes(&complete).unwrap();

        let mut missing_target = complete.clone();
        missing_target.remove("late_sink-0");
        let error = plan
            .validate_side_edge_nodes(&missing_target)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing assignment for task 'late_sink-0'"),
            "{error}"
        );

        let mut missing_source = complete;
        missing_source.remove("source-0");
        let error = plan
            .validate_side_edge_nodes(&missing_source)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("missing assignment for task 'source-0'"),
            "{error}"
        );
    }

    #[test]
    fn colocated_placement_spreads_disconnected_components() {
        let mut job = base_job();
        // A side edge keeps the late sink inside the main component, and a
        // second source/sink pair forms a disconnected component.
        job.operators.push(OperatorSpec {
            id: "late_sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "aux-source".into(),
            kind: OperatorKind::Source,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.operators.push(OperatorSpec {
            id: "aux-sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        });
        job.edges.push(EdgeSpec {
            id: "aux-flow".into(),
            from: "aux-source".into(),
            to: "aux-sink".into(),
            partitioned: false,
        });
        job.sources[0].time.late_event_route = Some("late_sink".into());
        job.sources.push(SourceSpec {
            codec: None,
            operator_id: "aux-source".into(),
            input_type: "memory".into(),
            config: serde_json::json!({}),
            time: TimeSpec {
                mode: TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: LateEventPolicy::Drop,
                late_event_route: None,
            },
        });
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "late_sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        });
        job.sinks.push(SinkSpec {
            codec: None,
            operator_id: "aux-sink".into(),
            output_type: "drop".into(),
            config: serde_json::json!({}),
        });
        let plan = JobPlan::compile(job).unwrap();
        let assignments = plan
            .assignments_for_nodes(&["node-a".into(), "node-b".into()], 1)
            .unwrap();
        let node_of = |task_id: &str| {
            assignments
                .iter()
                .find(|attempt| attempt.task_id == task_id)
                .unwrap()
                .node_id
                .clone()
        };
        // The connected main component (source, aggregate, sink and the
        // side-routed late sink) shares one node.
        for task in ["source-0", "aggregate-0", "sink-0", "late_sink-0"] {
            assert_eq!(node_of(task), "node-a", "main component stays together");
        }
        // The disconnected auxiliary component lands on the other node.
        assert_eq!(node_of("aux-source-0"), "node-b");
        assert_eq!(node_of("aux-sink-0"), "node-b");
    }

    #[test]
    fn key_group_helpers_reject_invalid_input() {
        assert!(key_group_for_key(b"customer-1", 0).is_err());
        let plan = JobPlan::compile(base_job()).unwrap();
        assert!(key_group_for_key(b"customer-1", plan.spec.max_parallelism).is_ok());
        let error = task_for_key(&plan, "ghost-operator", b"customer-1")
            .unwrap_err()
            .to_string();
        assert!(error.contains("no task owns key group"), "{error}");
    }

    #[test]
    fn task_attempt_controller_covers_start_stop_and_supersede() {
        let attempt = TaskAttempt {
            id: "aggregate-0:node-a:0".into(),
            job_id: JobId::new("orders").unwrap(),
            job_version: JobVersion(1),
            task_id: "aggregate-0".into(),
            generation: 2,
            node_id: "node-a".into(),
            state: TaskAttemptState::Queued,
        };
        let mut controller = TaskAttemptController::new(attempt);
        assert!(controller.is_stale(1));
        assert!(
            controller.start(1).is_err(),
            "a stale generation is refused"
        );
        controller.start(2).unwrap();
        assert_eq!(controller.attempt().state, TaskAttemptState::Running);
        assert!(
            !controller.cancellation_token().is_cancelled(),
            "start does not cancel"
        );
        assert!(controller.stop(1).is_err(), "stale stop is refused");
        controller.stop(2).unwrap();
        assert_eq!(controller.attempt().state, TaskAttemptState::Stopping);
        assert!(
            controller.cancellation_token().is_cancelled(),
            "stop cancels the token"
        );
        controller.supersede();
        assert_eq!(controller.attempt().state, TaskAttemptState::Superseded);
        assert!(controller.stop(3).is_err(), "a superseded attempt is stale");
    }

    #[test]
    fn bounded_job_channel_transmits_values() {
        let (sender, receiver) = bounded_job_channel::<u8>(2).unwrap();
        sender.send(9).unwrap();
        assert_eq!(receiver.recv().unwrap(), 9);
    }

    #[test]
    fn key_group_range_bounds_are_inclusive() {
        let range = KeyGroupRange { start: 2, end: 5 };
        assert!(!range.contains(1));
        assert!(range.contains(2));
        assert!(range.contains(5));
        assert!(!range.contains(6));
    }
}
