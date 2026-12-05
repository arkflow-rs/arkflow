//! Process-local supervision primitives for control-plane managed Streams.

use crate::config::EngineConfig;
use crate::control::{
    ControlEvent, ConvergenceState, DesiredState, OperationRecord, OperationState,
    RuntimeErrorEvent, StreamMetricsSnapshot, StreamState, StreamStatus,
};
use crate::stream::StreamConfig;
use crate::Error;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock};
use tokio::task::JoinHandle;
use tokio::time::{timeout, Duration};
use tokio_util::sync::CancellationToken;

const MAX_RECENT_ERRORS: usize = 32;
const MAX_EVENTS: usize = 128;
const MAX_OPERATIONS: usize = 256;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on the startup handshake (component connect + WAL open/recovery).
/// Deliberately separate from and much larger than the shutdown budget: an
/// object-store WAL backlog can take minutes to recover, and timing that out
/// fails the whole stream start (and leaves an unabortable blocking task
/// holding the WAL lock).
const STARTUP_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Default)]
pub struct EventStore {
    events: Arc<Mutex<VecDeque<ControlEvent>>>,
}

/// Bounded in-memory administrative operation registry. The domain layer owns
/// lifecycle execution; transport layers only observe these records.
#[derive(Clone, Default)]
pub struct OperationStore {
    operations: Arc<RwLock<BTreeMap<String, OperationRecord>>>,
}

impl OperationStore {
    pub async fn find_or_create(
        &self,
        operation: impl Into<String>,
        resource_type: impl Into<String>,
        resource_id: impl Into<String>,
        correlation_id: Option<String>,
    ) -> OperationRecord {
        let operation = operation.into();
        let resource_type = resource_type.into();
        let resource_id = resource_id.into();
        let mut operations = self.operations.write().await;
        if let Some(active) = operations.values().find(|record| {
            record.operation == operation
                && record.resource_type == resource_type
                && record.resource_id == resource_id
                && matches!(
                    record.state,
                    OperationState::Queued | OperationState::Running
                )
        }) {
            return active.clone();
        }
        let now = now_ms();
        let id = format!("op-{}", OPERATION_SEQUENCE.fetch_add(1, Ordering::Relaxed));
        let record = OperationRecord {
            id: id.clone(),
            operation,
            resource_type,
            resource_id,
            state: OperationState::Queued,
            progress: 0,
            created_at_ms: now,
            started_at_ms: None,
            finished_at_ms: None,
            correlation_id,
            error: None,
            result: None,
        };
        if operations.len() >= MAX_OPERATIONS {
            if let Some(oldest) = operations.keys().next().cloned() {
                operations.remove(&oldest);
            }
        }
        operations.insert(id, record.clone());
        record
    }

    pub async fn create(
        &self,
        operation: impl Into<String>,
        resource_type: impl Into<String>,
        resource_id: impl Into<String>,
        correlation_id: Option<String>,
    ) -> OperationRecord {
        let now = now_ms();
        let id = format!("op-{}", OPERATION_SEQUENCE.fetch_add(1, Ordering::Relaxed));
        let record = OperationRecord {
            id: id.clone(),
            operation: operation.into(),
            resource_type: resource_type.into(),
            resource_id: resource_id.into(),
            state: OperationState::Queued,
            progress: 0,
            created_at_ms: now,
            started_at_ms: None,
            finished_at_ms: None,
            correlation_id,
            error: None,
            result: None,
        };
        let mut operations = self.operations.write().await;
        if operations.len() >= MAX_OPERATIONS {
            if let Some(oldest) = operations.keys().next().cloned() {
                operations.remove(&oldest);
            }
        }
        operations.insert(id, record.clone());
        record
    }

    /// Atomically claim a queued operation for execution. Concurrent callers
    /// that received the same Queued record must not each spawn a worker for
    /// it; only the caller that wins this CAS executes it.
    pub async fn claim_for_dispatch(&self, id: &str) -> bool {
        let mut operations = self.operations.write().await;
        let Some(record) = operations.get_mut(id) else {
            return false;
        };
        if record.state != OperationState::Queued {
            return false;
        }
        record.state = OperationState::Running;
        record.progress = 10;
        if record.started_at_ms.is_none() {
            record.started_at_ms = Some(now_ms());
        }
        true
    }

    pub async fn update(
        &self,
        id: &str,
        state: OperationState,
        progress: u8,
        error: Option<String>,
    ) -> Option<OperationRecord> {
        let mut operations = self.operations.write().await;
        let record = operations.get_mut(id)?;
        if matches!(
            record.state,
            OperationState::Succeeded
                | OperationState::Failed
                | OperationState::Cancelled
                | OperationState::TimedOut
        ) {
            return Some(record.clone());
        }
        let now = now_ms();
        record.state = state;
        record.progress = progress;
        if record.started_at_ms.is_none() && state == OperationState::Running {
            record.started_at_ms = Some(now);
        }
        if matches!(
            state,
            OperationState::Succeeded
                | OperationState::Failed
                | OperationState::Cancelled
                | OperationState::TimedOut
        ) {
            record.finished_at_ms = Some(now);
        }
        record.error = error;
        Some(record.clone())
    }

    pub async fn set_result(
        &self,
        id: &str,
        result: std::collections::BTreeMap<String, String>,
    ) -> Option<OperationRecord> {
        let mut operations = self.operations.write().await;
        let record = operations.get_mut(id)?;
        record.result = Some(result);
        Some(record.clone())
    }

    pub async fn get(&self, id: &str) -> Option<OperationRecord> {
        self.operations.read().await.get(id).cloned()
    }

    pub async fn list(&self) -> Vec<OperationRecord> {
        let mut records: Vec<_> = self.operations.read().await.values().cloned().collect();
        records.sort_by_key(|record| std::cmp::Reverse(record.created_at_ms));
        records
    }

    pub async fn cancel(&self, id: &str) -> Option<OperationRecord> {
        self.update(
            id,
            OperationState::Cancelled,
            100,
            Some("Cancelled by operator".into()),
        )
        .await
    }
}

static OPERATION_SEQUENCE: AtomicU64 = AtomicU64::new(1);

impl EventStore {
    pub async fn record(&self, event: ControlEvent) {
        let mut events = self.events.lock().await;
        if events.len() == MAX_EVENTS {
            events.pop_front();
        }
        events.push_back(event);
    }

    pub async fn snapshot(&self) -> Vec<ControlEvent> {
        self.events.lock().await.iter().cloned().collect()
    }
}

/// Runtime counters shared by a Stream task and control-plane snapshots.
pub struct RuntimeMetrics {
    pub input_batches: AtomicU64,
    pub input_messages: AtomicU64,
    pub processing_errors: AtomicU64,
    pub output_batches: AtomicU64,
    pub output_messages: AtomicU64,
    pub input_errors: AtomicU64,
    pub input_reconnects: AtomicU64,
    pub output_errors: AtomicU64,
    pub restarts: AtomicU64,
    pub kernel: Arc<crate::executor::metrics::KernelMetrics>,
}

impl RuntimeMetrics {
    pub fn snapshot(&self) -> StreamMetricsSnapshot {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let kernel = self.kernel.snapshot();
        let in_flight = kernel
            .chains
            .values()
            .map(|metrics| metrics.in_flight)
            .sum();
        let mean_latency_us = kernel
            .chains
            .values()
            .map(|metrics| metrics.mean_latency_us)
            .max()
            .unwrap_or_default();
        StreamMetricsSnapshot {
            input_batches: load(&self.input_batches),
            input_messages: load(&self.input_messages),
            processing_errors: load(&self.processing_errors),
            output_batches: load(&self.output_batches),
            output_messages: load(&self.output_messages),
            input_errors: load(&self.input_errors),
            input_reconnects: load(&self.input_reconnects),
            output_errors: load(&self.output_errors),
            restarts: load(&self.restarts),
            kernel_chains: kernel.chains,
            in_flight,
            mean_latency_us,
            checkpoint_duration_ms: kernel.checkpoint_duration_ms,
            checkpoint_failures: kernel.checkpoint_failures,
            watermark_lag_ms: kernel.watermark_lag_ms,
            late_events: kernel.late_events,
            wal_flush_failures: kernel.wal_flush_failures,
        }
    }
}

impl Default for RuntimeMetrics {
    fn default() -> Self {
        Self {
            input_batches: AtomicU64::new(0),
            input_messages: AtomicU64::new(0),
            processing_errors: AtomicU64::new(0),
            output_batches: AtomicU64::new(0),
            output_messages: AtomicU64::new(0),
            input_errors: AtomicU64::new(0),
            input_reconnects: AtomicU64::new(0),
            output_errors: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
            kernel: Arc::new(crate::executor::metrics::KernelMetrics::default()),
        }
    }
}

/// Mutable state associated with one registered Stream.
pub struct RuntimeEntry {
    pub id: String,
    pub config: StreamConfig,
    /// Registration index (for deterministic legacy stream-id derivation).
    pub index: usize,
    pub state: StreamState,
    pub cancellation: CancellationToken,
    pub handle: Option<JoinHandle<Result<(), Error>>>,
    pub metrics: Arc<RuntimeMetrics>,
    pub started_at_ms: Option<u64>,
    pub active_operation_id: Option<String>,
    pub desired_state: DesiredState,
    pub desired_generation: u64,
    pub desired_config_version: Option<String>,
    pub observed_generation: Option<u64>,
    pub observed_config_version: Option<String>,
    pub convergence: ConvergenceState,
    pub intent_id: Option<String>,
    pub attempt_id: Option<String>,
    pub last_completed_action_id: Option<String>,
    pub retry_count: u32,
    pub next_retry_at_ms: Option<u64>,
    pub node_id: String,
    pub recent_errors: VecDeque<RuntimeErrorEvent>,
    /// A restart cycle is between its initial stop and its final start. A
    /// `stop()` arriving in that window records `stop_requested` instead of
    /// reporting success and letting the restart resurrect the stream.
    pub restart_in_progress: bool,
    pub stop_requested: bool,
}

impl RuntimeEntry {
    pub fn new(id: String, config: StreamConfig, index: usize) -> Self {
        Self {
            id,
            config,
            index,
            state: StreamState::Created,
            cancellation: CancellationToken::new(),
            handle: None,
            metrics: Arc::new(RuntimeMetrics::default()),
            started_at_ms: None,
            active_operation_id: None,
            desired_state: DesiredState::Stopped,
            desired_generation: 0,
            desired_config_version: None,
            observed_generation: None,
            observed_config_version: None,
            convergence: ConvergenceState::InSync,
            intent_id: None,
            attempt_id: None,
            last_completed_action_id: None,
            retry_count: 0,
            next_retry_at_ms: None,
            node_id: "local-node".to_string(),
            recent_errors: VecDeque::with_capacity(MAX_RECENT_ERRORS),
            restart_in_progress: false,
            stop_requested: false,
        }
    }

    pub fn record_error(&mut self, stage: impl Into<String>, message: impl Into<String>) {
        if self.recent_errors.len() == MAX_RECENT_ERRORS {
            self.recent_errors.pop_front();
        }
        self.recent_errors.push_back(RuntimeErrorEvent {
            occurred_at_ms: now_ms(),
            stage: stage.into(),
            message: message.into(),
        });
    }

    pub fn snapshot(&self) -> StreamStatus {
        StreamStatus {
            id: self.id.clone(),
            state: self.state,
            desired_state: Some(self.desired_state),
            desired_generation: self.desired_generation,
            desired_config_version: self.desired_config_version.clone(),
            observed_generation: self.observed_generation,
            observed_config_version: self.observed_config_version.clone(),
            convergence: self.convergence,
            intent_id: self.intent_id.clone(),
            attempt_id: self.attempt_id.clone(),
            last_completed_action_id: self.last_completed_action_id.clone(),
            retry_count: self.retry_count,
            next_retry_at_ms: self.next_retry_at_ms,
            transition_started_at_ms: self.started_at_ms,
            active_operation_id: self.active_operation_id.clone(),
            node_id: Some(self.node_id.clone()),
            started_at_ms: self.started_at_ms,
            last_error: self.recent_errors.back().cloned(),
            metrics: self.metrics.snapshot(),
        }
    }
}

/// Registry of live kernel Job metrics keyed by Job id. The local Job runner
/// registers each spawned Job's `KernelMetrics` so observability export can
/// snapshot running Jobs without holding their handles. Locks are never held
/// across awaits.
#[derive(Clone, Default)]
pub struct JobMetricsRegistry {
    jobs: Arc<std::sync::Mutex<BTreeMap<String, Arc<crate::executor::metrics::KernelMetrics>>>>,
}

impl JobMetricsRegistry {
    pub fn register(
        &self,
        job_id: impl Into<String>,
        metrics: Arc<crate::executor::metrics::KernelMetrics>,
    ) {
        self.jobs.lock().unwrap().insert(job_id.into(), metrics);
    }

    pub fn unregister(&self, job_id: &str) {
        self.jobs.lock().unwrap().remove(job_id);
    }

    pub fn get(&self, job_id: &str) -> Option<Arc<crate::executor::metrics::KernelMetrics>> {
        self.jobs.lock().unwrap().get(job_id).cloned()
    }

    /// Snapshot every registered Job's kernel metrics.
    pub fn snapshots(&self) -> BTreeMap<String, crate::executor::metrics::KernelMetricsSnapshot> {
        self.jobs
            .lock()
            .unwrap()
            .iter()
            .map(|(job_id, metrics)| (job_id.clone(), metrics.snapshot()))
            .collect()
    }
}

/// Lifecycle state of one standalone local Job under the engine's
/// `job_failure_policy` supervision. `Succeeded` also covers a Job stopped
/// by engine cancellation (a normal exit, never a failure).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalJobState {
    Starting,
    Running,
    Restarting,
    Succeeded,
    Failed,
}

/// Lightweight lifecycle snapshot of one local Job: state plus the restart /
/// failure counters the Prometheus export renders. Error text is kept out of
/// metrics labels; it lives only in `last_error`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LocalJobStatus {
    pub job_id: String,
    pub state: LocalJobState,
    pub restarts: u64,
    pub failures: u64,
    pub last_error: Option<String>,
}

impl LocalJobStatus {
    fn new(job_id: impl Into<String>) -> Self {
        Self {
            job_id: job_id.into(),
            state: LocalJobState::Starting,
            restarts: 0,
            failures: 0,
            last_error: None,
        }
    }
}

/// Registry of local Job lifecycle statuses keyed by Job id, mirrored after
/// [`JobMetricsRegistry`]: the engine's per-Job supervision tasks record
/// state transitions and the observability export snapshots them. Locks are
/// never held across awaits; entries are created at engine startup for every
/// declared Job, so a healthy Job exports zero-value counters.
#[derive(Clone, Default)]
pub struct LocalJobStatusRegistry {
    jobs: Arc<std::sync::Mutex<BTreeMap<String, LocalJobStatus>>>,
}

impl LocalJobStatusRegistry {
    /// Create the entry for a declared Job (no-op when it already exists —
    /// counters are never reset by re-registration).
    pub fn register(&self, job_id: impl Into<String>) {
        let job_id = job_id.into();
        self.jobs
            .lock()
            .unwrap()
            .entry(job_id.clone())
            .or_insert_with(|| LocalJobStatus::new(job_id));
    }

    pub fn set_running(&self, job_id: &str) {
        self.transition(job_id, LocalJobState::Running);
    }

    /// Count one failed startup or run attempt and remember its error.
    pub fn record_failure(&self, job_id: &str, error: impl Into<String>) {
        let mut jobs = self.jobs.lock().unwrap();
        let status = jobs
            .entry(job_id.to_string())
            .or_insert_with(|| LocalJobStatus::new(job_id.to_string()));
        status.failures += 1;
        status.last_error = Some(error.into());
    }

    /// Enter a bounded-backoff restart wait (counts the restart).
    pub fn set_restarting(&self, job_id: &str) {
        let mut jobs = self.jobs.lock().unwrap();
        let status = jobs
            .entry(job_id.to_string())
            .or_insert_with(|| LocalJobStatus::new(job_id.to_string()));
        status.restarts += 1;
        status.state = LocalJobState::Restarting;
    }

    pub fn set_succeeded(&self, job_id: &str) {
        self.transition(job_id, LocalJobState::Succeeded);
    }

    /// Terminal isolated failure: the Job stops retrying (restart budget
    /// exhausted) or never started under the `isolate` policy.
    pub fn set_failed(&self, job_id: &str) {
        self.transition(job_id, LocalJobState::Failed);
    }

    fn transition(&self, job_id: &str, state: LocalJobState) {
        let mut jobs = self.jobs.lock().unwrap();
        if let Some(status) = jobs.get_mut(job_id) {
            status.state = state;
        }
    }

    /// Snapshot every registered Job's lifecycle status, sorted by Job id.
    pub fn snapshot(&self) -> BTreeMap<String, LocalJobStatus> {
        self.jobs.lock().unwrap().clone()
    }
}

/// Process-local registry of independently managed Stream runtimes.
#[derive(Clone)]
pub struct RuntimeManager {
    entries: Arc<RwLock<BTreeMap<String, Arc<Mutex<RuntimeEntry>>>>>,
    events: EventStore,
    observed_config_version: Arc<RwLock<Option<String>>>,
    job_metrics: JobMetricsRegistry,
    local_job_statuses: LocalJobStatusRegistry,
    /// Monotonically increasing stream-index counter: never reused after
    /// de-registration, so derived job IDs / state namespaces / checkpoint
    /// paths cannot collide across the registry's lifetime.
    next_index: Arc<AtomicU64>,
    /// Settlement bookkeeping for EOS-bounded termination: how many
    /// supervised stream tasks are alive right now, plus a notifier fired
    /// each time one finishes. The engine's embedded mode awaits
    /// `outstanding == 0` instead of joining task handles — joining would
    /// either abort a healthy stream at the shutdown timeout
    /// (`wait_all`/`await_task`) or take the handles out of the registry,
    /// breaking the subsequent stop/`wait_all` teardown.
    settlement: Arc<StreamSettlement>,
}

/// Completion counter + notifier shared with every supervised task wrapper.
/// The decrement fires from a `Drop` guard inside the wrapper so a panicking
/// stream task still unblocks `wait_streams_settled`.
#[derive(Default)]
struct StreamSettlement {
    outstanding: std::sync::atomic::AtomicUsize,
    notify: tokio::sync::Notify,
}

struct SettlementGuard(Arc<StreamSettlement>);

impl Drop for SettlementGuard {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        self.0.outstanding.fetch_sub(1, Ordering::SeqCst);
        self.0.notify.notify_one();
    }
}

impl Default for RuntimeManager {
    fn default() -> Self {
        Self {
            entries: Arc::new(RwLock::new(BTreeMap::new())),
            events: EventStore::default(),
            observed_config_version: Arc::new(RwLock::new(None)),
            job_metrics: JobMetricsRegistry::default(),
            local_job_statuses: LocalJobStatusRegistry::default(),
            next_index: Arc::new(AtomicU64::new(0)),
            settlement: Arc::new(StreamSettlement::default()),
        }
    }
}

impl RuntimeManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Metrics registry for locally running kernel Jobs (observability).
    pub fn job_metrics(&self) -> JobMetricsRegistry {
        self.job_metrics.clone()
    }

    /// Lifecycle registry of the standalone local Jobs declared in the
    /// engine configuration (observability).
    pub fn local_job_statuses(&self) -> LocalJobStatusRegistry {
        self.local_job_statuses.clone()
    }

    /// Register a Stream without awaiting while holding the registry lock.
    pub async fn register(&self, id: String, config: StreamConfig) -> Result<(), Error> {
        let mut entries = self.entries.write().await;
        if entries.contains_key(&id) {
            return Err(Error::Config(format!(
                "Stream runtime already registered: {id}"
            )));
        }
        // Global monotonic index: never reused after de-registration, so
        // derived job IDs / state namespaces / checkpoint paths cannot
        // collide across the registry's lifetime (replace_config's
        // stop→remove→register used to shrink len() and reuse indices).
        let index = self.next_index.fetch_add(1, Ordering::Relaxed) as usize;
        entries.insert(
            id.clone(),
            Arc::new(Mutex::new(RuntimeEntry::new(id, config, index))),
        );
        Ok(())
    }

    pub async fn get(&self, id: &str) -> Option<Arc<Mutex<RuntimeEntry>>> {
        self.entries.read().await.get(id).cloned()
    }

    pub async fn set_active_operation(&self, id: &str, operation_id: Option<String>) {
        if let Some(entry) = self.get(id).await {
            entry.lock().await.active_operation_id = operation_id;
        }
    }

    pub async fn set_last_completed_action(&self, id: &str, action_id: String) {
        if let Some(entry) = self.get(id).await {
            entry.lock().await.last_completed_action_id = Some(action_id);
        }
    }

    pub async fn set_observed_config_version(&self, version: String) {
        *self.observed_config_version.write().await = Some(version.clone());
        let entries = self.entries.read().await;
        for entry in entries.values() {
            entry.lock().await.observed_config_version = Some(version.clone());
        }
    }

    pub async fn observed_config_version(&self) -> Option<String> {
        self.observed_config_version.read().await.clone()
    }

    pub async fn remove(&self, id: &str) -> Option<Arc<Mutex<RuntimeEntry>>> {
        self.entries.write().await.remove(id)
    }

    pub async fn ids(&self) -> Vec<String> {
        self.entries.read().await.keys().cloned().collect()
    }

    pub fn event_store(&self) -> EventStore {
        self.events.clone()
    }

    async fn record_event(
        &self,
        event_type: impl Into<String>,
        stream_id: Option<String>,
        outcome: impl Into<String>,
        message: Option<String>,
    ) {
        self.events
            .record(ControlEvent {
                occurred_at_ms: now_ms(),
                event_type: event_type.into(),
                stream_id,
                outcome: outcome.into(),
                message,
                operation_id: None,
                correlation_id: None,
                actor: None,
            })
            .await;
    }

    /// Snapshot entries after releasing the registry read lock, so individual
    /// entry locks are never held while the registry is being accessed.
    pub async fn snapshots(&self) -> Vec<StreamStatus> {
        let entries: Vec<_> = self.entries.read().await.values().cloned().collect();
        let mut snapshots = Vec::with_capacity(entries.len());
        for entry in entries {
            snapshots.push(entry.lock().await.snapshot());
        }
        snapshots.sort_by(|a, b| a.id.cmp(&b.id));
        snapshots
    }

    /// Build and start one registered Stream. The build happens outside the
    /// entry lock so component construction cannot block lifecycle commands.
    pub async fn start(&self, id: &str) -> Result<(), Error> {
        let entry = self
            .get(id)
            .await
            .ok_or_else(|| Error::Config(format!("Unknown stream runtime: {id}")))?;

        let (config, cancellation, stale_handle) = {
            let mut runtime = entry.lock().await;
            match runtime.state {
                StreamState::Created | StreamState::Stopped | StreamState::Failed => {}
                _ => {
                    return Err(Error::Config(format!(
                        "Stream runtime '{}' is already transitioning or running",
                        id
                    )))
                }
            }
            runtime.state = StreamState::Starting;
            runtime.cancellation = CancellationToken::new();
            (
                runtime.config.clone(),
                runtime.cancellation.clone(),
                runtime.handle.take(),
            )
        };

        if let Some(handle) = stale_handle {
            let wait_result = await_task(handle).await;
            settle_detached_task(&entry, &wait_result, "stale-startup-task").await;
            wait_result?;
        }

        let metrics = entry.lock().await.metrics.clone();
        let index = entry.lock().await.index;
        // Compile under the Stream's stable control-plane id. An unnamed
        // config would otherwise derive its kernel Job id from the registry
        // index, which a hot replacement changes: the Job id would move
        // (losing state) and could collide with an explicit `stream-N` id in
        // the same configuration.
        let mut compile_config = config.clone();
        if compile_config.id.as_deref().is_none_or(str::is_empty) {
            compile_config.id = Some(id.to_string());
        }
        let spec = match crate::executor::stream_compiler::compile_stream(&compile_config, index) {
            Ok(spec) => spec,
            Err(error) => {
                let mut runtime = entry.lock().await;
                runtime.state = StreamState::Failed;
                runtime.record_error("build", error.to_string());
                drop(runtime);
                self.record_event(
                    "stream_start",
                    Some(id.to_string()),
                    "failed",
                    Some(error.to_string()),
                )
                .await;
                return Err(error);
            }
        };
        let stream_id = id.to_string();

        // Dry-run: compile + component construction + graph build so config
        // errors (unknown inputs/processors, broken graphs) surface in `start`
        // synchronously — reconciliation relies on that. The validation WAL
        // (durability-enabled streams) is closed on every path — including
        // build failures — so the real runtime can reopen the same redb path
        // without an exclusive-lock failure. The discarded graph is rebuilt
        // by the spawned run.
        {
            let adapter = match crate::executor::stream_adapter::StreamJobAdapter::with_temporary(
                config.durability.as_ref(),
                config.temporary.clone(),
            ) {
                Ok(adapter) => adapter,
                Err(error) => {
                    let mut runtime = entry.lock().await;
                    runtime.state = StreamState::Failed;
                    runtime.record_error("build", error.to_string());
                    drop(runtime);
                    self.record_event(
                        "stream_start",
                        Some(id.to_string()),
                        "failed",
                        Some(error.to_string()),
                    )
                    .await;
                    return Err(error);
                }
            };
            let build_result = async {
                let resource = adapter.build_resource()?;
                let plan = crate::job::JobPlan::compile(spec.clone())?;
                crate::executor::graph::ExecutionGraphBuilder::default()
                    .build(&plan, &adapter, &resource)?;
                Ok::<(), Error>(())
            }
            .await;
            let close_result = adapter.close().await;
            match (build_result, close_result) {
                (Ok(()), Ok(())) => {}
                (Err(error), _) => {
                    let mut runtime = entry.lock().await;
                    runtime.state = StreamState::Failed;
                    runtime.record_error("build", error.to_string());
                    drop(runtime);
                    self.record_event(
                        "stream_start",
                        Some(id.to_string()),
                        "failed",
                        Some(error.to_string()),
                    )
                    .await;
                    return Err(error);
                }
                (Ok(()), Err(error)) => {
                    let mut runtime = entry.lock().await;
                    runtime.state = StreamState::Failed;
                    runtime.record_error("close", error.to_string());
                    drop(runtime);
                    self.record_event(
                        "stream_start",
                        Some(id.to_string()),
                        "failed",
                        Some(error.to_string()),
                    )
                    .await;
                    return Err(error);
                }
            }
        }

        let (startup_tx, startup_rx) = tokio::sync::oneshot::channel();
        let startup_cancel = cancellation.clone();
        let handle = self.spawn_supervised(entry.clone(), async move {
            // Adapter construction builds the WAL — the object-store
            // backend's recovery GETs every segment — so keep it off the
            // async workers.
            let durability = config.durability.clone();
            let temporary = config.temporary.clone();
            let adapter = tokio::task::spawn_blocking(move || {
                crate::executor::stream_adapter::StreamJobAdapter::with_temporary(
                    durability.as_ref(),
                    temporary,
                )
            })
            .await
            .map_err(|e| {
                Error::Process(format!("stream adapter construction task failed: {e}")
                )
            })??;
            // The adapter owns the WAL flusher. Close it even when resource
            // construction or graph startup fails before the graph takes
            // ownership of the source.
            let run_result = async {
                let mut resource = adapter.build_resource()?;
                crate::executor::run_job_with_metrics_started(
                    &spec,
                    &adapter,
                    &mut resource,
                    cancellation,
                    Some(metrics),
                    Some(startup_tx),
                )
                .await
            }
            .await;
            let close_result = adapter.close().await;
            match (run_result, close_result) {
                (Err(error), _) => {
                    tracing::warn!(stream_id = %stream_id, %error, "kernel stream run failed");
                    Err(error)
                }
                (Ok(()), Err(error)) => {
                    tracing::warn!(stream_id = %stream_id, %error, "kernel stream adapter close failed");
                    Err(error)
                }
                (Ok(()), Ok(())) => Ok(()),
            }
        });

        {
            // Make the task joinable from spawn time, not only after the
            // startup handshake: the spawned adapter already opened the WAL,
            // so a stop() during `Starting` must await THIS task before
            // reporting `Stopped` (an immediate start() would otherwise race
            // the old adapter for the exclusive WAL lock).
            entry.lock().await.handle = Some(handle);
        }

        match timeout(STARTUP_TIMEOUT, startup_rx).await {
            Ok(Ok(Ok(()))) => {
                let mut runtime = entry.lock().await;
                if runtime.state != StreamState::Starting {
                    let state = runtime.state;
                    let task_handle = runtime.handle.take();
                    drop(runtime);
                    let result = match task_handle {
                        Some(task_handle) => await_task(task_handle).await,
                        // A concurrent stop()/restart() already joined the task.
                        None => Ok(()),
                    };
                    return match result {
                        Ok(()) if matches!(state, StreamState::Stopped) => Ok(()),
                        Ok(()) => Err(Error::Process(format!(
                            "stream '{}' left startup in unexpected state {:?}",
                            id, state
                        ))),
                        Err(error) => Err(error),
                    };
                }
                runtime.state = StreamState::Running;
                runtime.started_at_ms = Some(now_ms());
                drop(runtime);
                self.record_event("stream_start", Some(id.to_string()), "succeeded", None)
                    .await;
                Ok(())
            }
            Ok(Ok(Err(message))) => {
                let startup_error = Error::Process(format!(
                    "stream '{}' resource startup failed: {message}",
                    id
                ));
                let task_handle = entry.lock().await.handle.take();
                let wait_result = match task_handle {
                    Some(task_handle) => await_task(task_handle).await,
                    // A concurrent stop() joined the task and settled the state.
                    None => Ok(()),
                };
                settle_detached_task(&entry, &wait_result, "startup").await;
                if wait_result.is_ok() {
                    let mut runtime = entry.lock().await;
                    runtime.state = StreamState::Failed;
                    runtime.record_error("startup", startup_error.to_string());
                    Err(startup_error)
                } else {
                    Err(wait_result.expect_err("startup task result was checked"))
                }
            }
            Ok(Err(_)) => {
                let startup_error = Error::Process(format!(
                    "stream '{}' stopped before reporting startup readiness",
                    id
                ));
                let task_handle = entry.lock().await.handle.take();
                let wait_result = match task_handle {
                    Some(task_handle) => await_task(task_handle).await,
                    // A concurrent stop() joined the task and settled the state.
                    None => Ok(()),
                };
                settle_detached_task(&entry, &wait_result, "startup").await;
                if wait_result.is_ok() {
                    let mut runtime = entry.lock().await;
                    runtime.state = StreamState::Failed;
                    runtime.record_error("startup", startup_error.to_string());
                    Err(startup_error)
                } else {
                    Err(wait_result.expect_err("startup task result was checked"))
                }
            }
            Err(_elapsed) => {
                // The startup handshake never arrived. Bounded cleanup keeps
                // `start()` from hanging forever when a component neither
                // connects nor reports failure; the control plane can then
                // reconcile the stream instead of dropping the future.
                let mut runtime = entry.lock().await;
                let task_handle = runtime.handle.take();
                runtime.state = StreamState::Failed;
                runtime.record_error("startup", "startup handshake timed out");
                drop(runtime);
                if let Some(mut task_handle) = task_handle {
                    startup_cancel.cancel();
                    if timeout(Duration::from_secs(1), &mut task_handle)
                        .await
                        .is_err()
                    {
                        task_handle.abort();
                        let _ = timeout(Duration::from_secs(1), task_handle).await;
                    }
                }
                self.record_event(
                    "stream_start",
                    Some(id.to_string()),
                    "timed_out",
                    Some("startup handshake timed out".into()),
                )
                .await;
                Err(Error::Timeout)
            }
        }
    }

    fn spawn_supervised<F>(
        &self,
        entry: Arc<Mutex<RuntimeEntry>>,
        future: F,
    ) -> JoinHandle<Result<(), Error>>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        let events = self.events.clone();
        // Balance: +1 here, -1 from the guard when the wrapper task finishes
        // (normally or by unwinding). `wait_streams_settled` never counts a
        // task that was never spawned.
        let settlement = self.settlement.clone();
        settlement
            .outstanding
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            let _settlement_guard = SettlementGuard(settlement);
            let result = future.await;
            let event = {
                let mut runtime = entry.lock().await;
                let id = runtime.id.clone();
                match &result {
                    Ok(()) => {
                        runtime.state = StreamState::Stopped;
                        ("stream_stop", id, "succeeded", None)
                    }
                    Err(error) => {
                        runtime.state = StreamState::Failed;
                        runtime.record_error("runtime", error.to_string());
                        ("stream_failure", id, "failed", Some(error.to_string()))
                    }
                }
            };
            events
                .record(ControlEvent {
                    occurred_at_ms: now_ms(),
                    event_type: event.0.to_string(),
                    stream_id: Some(event.1),
                    outcome: event.2.to_string(),
                    message: event.3,
                    operation_id: None,
                    correlation_id: None,
                    actor: None,
                })
                .await;
            result
        })
    }

    /// Resolves once every supervised stream task spawned by this registry
    /// has finished (success or failure). EOS-bounded termination waits here
    /// instead of joining handles: joining would either abort a healthy
    /// stream at the shutdown timeout (`wait_all`/`await_task`) or take the
    /// handles out of the registry, breaking the subsequent stop/`wait_all`
    /// teardown. Re-checks the outstanding count under the notify permit to
    /// avoid missed-notification races.
    pub async fn wait_streams_settled(&self) {
        loop {
            let notified = self.settlement.notify.notified();
            if self
                .settlement
                .outstanding
                .load(std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                return;
            }
            notified.await;
        }
    }

    /// The recorded failure of the first stream whose supervised task
    /// settled in `Failed`, if any. Used by EOS-bounded termination to
    /// surface a stream error that completed the run.
    pub async fn first_failed_stream_error(&self) -> Option<Error> {
        let entries = self.entries.read().await;
        for entry in entries.values() {
            let runtime = entry.lock().await;
            if runtime.state == StreamState::Failed {
                let message = runtime
                    .recent_errors
                    .back()
                    .map(|event| event.message.clone())
                    .unwrap_or_else(|| "unknown error".to_string());
                return Some(Error::Process(format!(
                    "stream '{}' failed: {message}",
                    runtime.id
                )));
            }
        }
        None
    }

    pub async fn start_all(&self) -> Result<(), Error> {
        for id in self.ids().await {
            self.start(&id).await?;
        }
        Ok(())
    }

    /// Reconcile registered runtimes with a validated candidate configuration.
    /// Unchanged entries remain untouched; changed/new entries are rebuilt.
    /// A failed reconciliation attempts to restore the complete prior snapshot.
    pub async fn replace_config(&self, config: &EngineConfig) -> Result<Vec<String>, Error> {
        let new_ids = config.stream_ids()?;
        let current = self.config_snapshot().await;
        let mut affected = Vec::new();

        let result = async {
            for (id, old_config, old_state) in &current {
                let new_config = new_ids
                    .iter()
                    .position(|new_id| new_id == id)
                    .map(|index| &config.streams[index]);
                let changed = match new_config {
                    Some(new_config) => {
                        serde_json::to_value(old_config)? != serde_json::to_value(new_config)?
                    }
                    None => true,
                };
                if changed {
                    self.stop(id).await?;
                    self.remove(id).await;
                    affected.push(id.clone());
                    if let Some(new_config) = new_config {
                        self.register(id.clone(), new_config.clone()).await?;
                        if is_active(*old_state) {
                            self.start(id).await?;
                        }
                    }
                }
            }

            for (index, id) in new_ids.iter().enumerate() {
                if !current.iter().any(|(current_id, _, _)| current_id == id) {
                    self.register(id.clone(), config.streams[index].clone())
                        .await?;
                    self.start(id).await?;
                    affected.push(id.clone());
                }
            }
            Ok::<(), Error>(())
        }
        .await;

        if let Err(error) = result {
            if let Err(restore_error) = self.restore_snapshot(&current).await {
                return Err(Error::Process(format!(
                    "Configuration apply failed: {error}; restoration also failed: {restore_error}"
                )));
            }
            return Err(error);
        }
        Ok(affected)
    }

    async fn config_snapshot(&self) -> Vec<(String, StreamConfig, StreamState)> {
        let entries: Vec<_> = self.entries.read().await.values().cloned().collect();
        let mut snapshot = Vec::with_capacity(entries.len());
        for entry in entries {
            let runtime = entry.lock().await;
            snapshot.push((runtime.id.clone(), runtime.config.clone(), runtime.state));
        }
        snapshot
    }

    /// Reconcile the registry back to a previous snapshot without touching
    /// streams whose configuration is unchanged. The old implementation
    /// stopped and rebuilt every stream, so a failed apply also restarted
    /// streams that never participated in it; a second failure then left the
    /// remaining streams removed.
    async fn restore_snapshot(
        &self,
        snapshot: &[(String, StreamConfig, StreamState)],
    ) -> Result<(), Error> {
        let snapshot_ids: BTreeSet<&str> = snapshot.iter().map(|(id, _, _)| id.as_str()).collect();
        let mut first_error: Option<Error> = None;

        // Drop runtimes that the failed reconciliation introduced.
        for id in self.ids().await {
            if !snapshot_ids.contains(id.as_str()) {
                if let Err(error) = self.stop(&id).await {
                    first_error.get_or_insert(error);
                }
                self.remove(&id).await;
            }
        }

        for (id, config, state) in snapshot {
            let rebuild = match self.get(id).await {
                None => true,
                Some(entry) => {
                    let runtime = entry.lock().await;
                    serde_json::to_value(&runtime.config).ok() != serde_json::to_value(config).ok()
                }
            };
            if rebuild {
                if let Err(error) = self.stop(id).await {
                    first_error.get_or_insert(error);
                }
                self.remove(id).await;
                if let Err(error) = self.register(id.clone(), config.clone()).await {
                    first_error.get_or_insert(error);
                    continue;
                }
                if is_active(*state) {
                    if let Err(error) = self.start(id).await {
                        first_error.get_or_insert(error);
                    }
                }
            } else if is_active(*state) {
                // Unchanged configuration: keep the live instance. Only
                // restart it if the failed apply left it stopped.
                let needs_start = match self.get(id).await {
                    Some(entry) => {
                        let runtime = entry.lock().await;
                        matches!(
                            runtime.state,
                            StreamState::Created | StreamState::Stopped | StreamState::Failed
                        )
                    }
                    None => true,
                };
                if needs_start {
                    if let Err(error) = self.start(id).await {
                        first_error.get_or_insert(error);
                    }
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Stop one Stream and await its task after releasing the entry lock.
    pub async fn stop(&self, id: &str) -> Result<(), Error> {
        let entry = self
            .get(id)
            .await
            .ok_or_else(|| Error::Config(format!("Unknown stream runtime: {id}")))?;

        let handle = {
            let mut runtime = entry.lock().await;
            match runtime.state {
                StreamState::Created | StreamState::Stopped => {
                    // A restart that has finished its stop phase but has not
                    // called start() yet leaves the entry in Stopped with
                    // restart_in_progress set. Record the stop intent so the
                    // restart's final start is suppressed.
                    if runtime.restart_in_progress {
                        runtime.stop_requested = true;
                    }
                    return Ok(());
                }
                // A restart in progress already cancelled the token and took
                // the handle (atomically, above); its internal stop phase
                // fulfils the stop intent. Record the intent: the restart
                // checks it before (and after) starting the replacement.
                StreamState::Restarting => {
                    runtime.stop_requested = true;
                    return Ok(());
                }
                StreamState::Stopping => {
                    return Err(Error::Config(format!(
                        "Stream runtime '{}' is already stopping",
                        id
                    )))
                }
                _ => {}
            }
            runtime.state = StreamState::Stopping;
            runtime.cancellation.cancel();
            runtime.handle.take()
        };

        let wait_result = match handle {
            Some(handle) => await_task(handle).await,
            None => Ok(()),
        };
        let mut runtime = entry.lock().await;
        match &wait_result {
            Ok(()) => runtime.state = StreamState::Stopped,
            Err(error) => {
                runtime.state = StreamState::Failed;
                runtime.record_error("shutdown", error.to_string());
            }
        }
        drop(runtime);
        wait_result?;
        self.record_event("stream_stop", Some(id.to_string()), "succeeded", None)
            .await;
        Ok(())
    }

    pub async fn stop_all(&self) -> Result<(), Error> {
        let mut first_error = None;
        for id in self.ids().await {
            if let Err(error) = self.stop(&id).await {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    pub async fn restart(&self, id: &str) -> Result<(), Error> {
        let entry = self
            .get(id)
            .await
            .ok_or_else(|| Error::Config(format!("Unknown stream runtime: {id}")))?;
        // State transition + cancellation + handle extraction in ONE lock
        // block: a concurrent stop() seeing Restarting must not find the
        // handle still present (the old two-block structure let stop take
        // the handle, join, set Stopped, return Ok — then restart's start()
        // resurrected the stream).
        let handle = {
            let mut runtime = entry.lock().await;
            match runtime.state {
                StreamState::Running | StreamState::Failed | StreamState::Stopped => {
                    if runtime.restart_in_progress {
                        return Err(Error::Config(format!(
                            "Stream runtime '{}' is already restarting",
                            id
                        )));
                    }
                    runtime.restart_in_progress = true;
                    runtime.stop_requested = false;
                    runtime.state = StreamState::Restarting;
                    runtime.cancellation.cancel();
                    runtime.handle.take()
                }
                _ => {
                    return Err(Error::Config(format!(
                        "Stream runtime '{}' is already transitioning",
                        id
                    )))
                }
            }
        };
        let wait_result = match handle {
            Some(handle) => await_task(handle).await,
            None => Ok(()),
        };
        let stop_before_start = {
            let mut runtime = entry.lock().await;
            match &wait_result {
                Ok(()) => runtime.state = StreamState::Stopped,
                Err(error) => {
                    runtime.state = StreamState::Failed;
                    runtime.record_error("restart", error.to_string());
                }
            }
            runtime.metrics.restarts.fetch_add(1, Ordering::Relaxed);
            if wait_result.is_err() {
                runtime.restart_in_progress = false;
                runtime.stop_requested = false;
                false
            } else if runtime.stop_requested {
                // A stop arrived while the old task was shutting down (or
                // during the Stopped window): last intent wins, do not start.
                runtime.restart_in_progress = false;
                runtime.stop_requested = false;
                runtime.state = StreamState::Stopped;
                true
            } else {
                false
            }
        };
        wait_result?;
        if stop_before_start {
            self.record_event(
                "stream_restart",
                Some(id.to_string()),
                "cancelled",
                Some("stop requested during restart".into()),
            )
            .await;
            return Ok(());
        }
        self.record_event("stream_restart", Some(id.to_string()), "requested", None)
            .await;
        let start_result = self.start(id).await;
        // A stop can also arrive after the pre-start check but before (or
        // during) start(). Once the replacement has settled, honour it.
        let stop_after_start = {
            let mut runtime = entry.lock().await;
            runtime.restart_in_progress = false;
            let requested = runtime.stop_requested;
            runtime.stop_requested = false;
            requested
        };
        if stop_after_start {
            if start_result.is_ok() {
                self.stop(id).await?;
            }
            return Ok(());
        }
        start_result
    }

    /// Await all currently owned tasks. Natural EOF completion and explicit
    /// shutdown both remove the handle from the registry before this method
    /// returns.
    pub async fn wait_all(&self) -> Result<(), Error> {
        let entries: Vec<_> = self.entries.read().await.values().cloned().collect();
        for entry in entries {
            let handle = entry.lock().await.handle.take();
            if let Some(handle) = handle {
                let wait_result = await_task(handle).await;
                settle_detached_task(&entry, &wait_result, "wait-all").await;
                wait_result?;
            }
        }
        Ok(())
    }
}

/// A task handle is removed from its registry before it is awaited.  If the
/// bounded wait expires, the task is aborted and no supervisor continuation is
/// left to move the entry out of `Stopping`, `Restarting`, or `Running`.  Keep
/// the registry truthful for every caller that owns a detached handle,
/// including startup and `wait_all` paths.
async fn settle_detached_task(
    entry: &Arc<Mutex<RuntimeEntry>>,
    result: &Result<(), Error>,
    phase: &str,
) {
    let mut runtime = entry.lock().await;
    match result {
        Ok(()) => {
            if matches!(
                runtime.state,
                StreamState::Starting
                    | StreamState::Running
                    | StreamState::Stopping
                    | StreamState::Restarting
            ) {
                runtime.state = StreamState::Stopped;
            }
        }
        Err(error) => {
            runtime.state = StreamState::Failed;
            runtime.record_error(phase, error.to_string());
        }
    }
}

async fn await_task(mut handle: JoinHandle<Result<(), Error>>) -> Result<(), Error> {
    match timeout(SHUTDOWN_TIMEOUT, &mut handle).await {
        Ok(result) => {
            result.map_err(|error| Error::Process(format!("Stream task join failed: {error}")))?
        }
        Err(_) => {
            handle.abort();
            // Await the cancellation briefly so resource guards (WAL
            // flushers, temporary stores, and source connections) are
            // dropped before the caller is allowed to restart the stream.
            // A task stuck in a non-cooperative blocking call must not make
            // shutdown wait forever, so the original timeout remains the
            // reported lifecycle error.
            let _ = timeout(Duration::from_secs(1), handle).await;
            Err(Error::Timeout)
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

fn is_active(state: StreamState) -> bool {
    matches!(
        state,
        StreamState::Starting
            | StreamState::Running
            | StreamState::Stopping
            | StreamState::Restarting
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{EngineConfig, LoggingConfig, NodeConfig};
    use crate::input::InputConfig;
    use crate::output::OutputConfig;
    use crate::pipeline::PipelineConfig;
    pub(super) fn stream_config() -> StreamConfig {
        StreamConfig {
            dlq: None,
            id: Some("orders".into()),
            input: InputConfig {
                input_type: "memory".into(),
                name: None,
                codec: None,
                config: None,
            },
            pipeline: PipelineConfig {
                thread_num: 1,
                processors: vec![],
            },
            output: OutputConfig {
                on_error: None,
                output_type: "stdout".into(),
                name: None,
                codec: None,
                config: None,
            },
            error_output: None,
            buffer: None,
            durability: None,
            state: None,
            temporary: None,
        }
    }

    #[tokio::test]
    async fn operation_store_is_idempotently_terminal() {
        let store = OperationStore::default();
        let record = store
            .create("start", "stream", "orders", Some("corr-1".into()))
            .await;
        assert_eq!(record.state, OperationState::Queued);
        store
            .update(&record.id, OperationState::Running, 10, None)
            .await;
        let cancelled = store.cancel(&record.id).await.unwrap();
        assert_eq!(cancelled.state, OperationState::Cancelled);
        let unchanged = store
            .update(&record.id, OperationState::Succeeded, 100, None)
            .await
            .unwrap();
        assert_eq!(unchanged.state, OperationState::Cancelled);
        assert_eq!(unchanged.correlation_id.as_deref(), Some("corr-1"));
    }

    #[tokio::test]
    async fn operation_store_covers_success_failure_concurrency_timeout_and_isolation() {
        let store = OperationStore::default();
        let orders = store
            .find_or_create("start", "stream", "orders", Some("orders-corr".into()))
            .await;
        store
            .update(&orders.id, OperationState::Running, 10, None)
            .await;
        let succeeded = store
            .update(&orders.id, OperationState::Succeeded, 100, None)
            .await
            .unwrap();
        assert_eq!(succeeded.state, OperationState::Succeeded);
        assert_eq!(succeeded.progress, 100);

        let metrics = store
            .find_or_create("start", "stream", "metrics", Some("metrics-corr".into()))
            .await;
        let (duplicate_left, duplicate_right) = tokio::join!(
            store.find_or_create("stop", "stream", "metrics", None),
            store.find_or_create("stop", "stream", "metrics", None),
        );
        assert_eq!(duplicate_left.id, duplicate_right.id);
        assert_ne!(duplicate_left.id, orders.id);
        assert_eq!(metrics.resource_id, "metrics");

        let failed = store
            .update(
                &duplicate_left.id,
                OperationState::Failed,
                100,
                Some("expected failure".into()),
            )
            .await
            .unwrap();
        assert_eq!(failed.state, OperationState::Failed);
        assert_eq!(failed.error.as_deref(), Some("expected failure"));

        let timed_out = store.create("restart", "stream", "orders", None).await;
        store
            .update(
                &timed_out.id,
                OperationState::TimedOut,
                100,
                Some("operation deadline exceeded".into()),
            )
            .await;
        let stable_timeout = store
            .update(&timed_out.id, OperationState::Succeeded, 100, None)
            .await
            .unwrap();
        assert_eq!(stable_timeout.state, OperationState::TimedOut);
        assert_eq!(
            stable_timeout.error.as_deref(),
            Some("operation deadline exceeded")
        );
        let terminal_cancel = store.cancel(&timed_out.id).await.unwrap();
        assert_eq!(terminal_cancel.state, OperationState::TimedOut);
        let mut observed = std::collections::BTreeMap::new();
        observed.insert("observed_state".into(), "stopped".into());
        let reconciled = store.set_result(&timed_out.id, observed).await.unwrap();
        assert_eq!(
            reconciled
                .result
                .as_ref()
                .and_then(|result| result.get("observed_state"))
                .map(String::as_str),
            Some("stopped")
        );

        let records = store.list().await;
        assert_eq!(
            records
                .iter()
                .filter(|record| record.resource_id == "orders")
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| record.resource_id == "metrics")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn manager_registers_and_snapshots_entries() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let entry = manager.get("orders").await.unwrap();
        entry.lock().await.state = StreamState::Running;

        let snapshots = manager.snapshots().await;
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].id, "orders");
        assert_eq!(snapshots[0].state, StreamState::Running);
        assert!(manager.get("missing").await.is_none());
    }

    #[tokio::test]
    async fn manager_rejects_duplicate_and_can_remove_entries() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        assert!(manager
            .register("orders".into(), stream_config())
            .await
            .is_err());
        assert!(manager.remove("orders").await.is_some());
        assert!(manager.ids().await.is_empty());
    }

    #[tokio::test]
    async fn manager_waits_for_registered_task_completion() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let entry = manager.get("orders").await.unwrap();
        entry.lock().await.handle = Some(tokio::spawn(async { Ok(()) }));

        manager.wait_all().await.unwrap();
        assert!(entry.lock().await.handle.is_none());
    }

    #[tokio::test]
    async fn manager_shutdown_stops_all_registered_tasks() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let entry = manager.get("orders").await.unwrap();
        let cancellation = entry.lock().await.cancellation.clone();
        entry.lock().await.state = StreamState::Running;
        entry.lock().await.handle = Some(tokio::spawn(async move {
            cancellation.cancelled().await;
            Ok(())
        }));

        manager.stop_all().await.unwrap();
        assert_eq!(entry.lock().await.state, StreamState::Stopped);
    }

    #[tokio::test]
    async fn one_supervised_failure_does_not_change_another_runtime() {
        let manager = RuntimeManager::new();
        manager
            .register("failed".into(), stream_config())
            .await
            .unwrap();
        let mut healthy_config = stream_config();
        healthy_config.id = Some("healthy".into());
        manager
            .register("healthy".into(), healthy_config)
            .await
            .unwrap();

        let failed = manager.get("failed").await.unwrap();
        let healthy = manager.get("healthy").await.unwrap();
        failed.lock().await.state = StreamState::Running;
        healthy.lock().await.state = StreamState::Running;
        let handle = manager.spawn_supervised(failed.clone(), async {
            Err(Error::Process("expected failure".into()))
        });
        handle.await.unwrap().unwrap_err();

        assert_eq!(failed.lock().await.state, StreamState::Failed);
        assert_eq!(healthy.lock().await.state, StreamState::Running);
    }

    #[tokio::test]
    async fn stopping_one_runtime_leaves_another_running() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let mut metrics_config = stream_config();
        metrics_config.id = Some("metrics".into());
        manager
            .register("metrics".into(), metrics_config)
            .await
            .unwrap();

        for id in ["orders", "metrics"] {
            let entry = manager.get(id).await.unwrap();
            let cancellation = entry.lock().await.cancellation.clone();
            entry.lock().await.state = StreamState::Running;
            entry.lock().await.handle = Some(tokio::spawn(async move {
                cancellation.cancelled().await;
                Ok(())
            }));
        }

        manager.stop("orders").await.unwrap();
        assert_eq!(
            manager.get("orders").await.unwrap().lock().await.state,
            StreamState::Stopped
        );
        assert_eq!(
            manager.get("metrics").await.unwrap().lock().await.state,
            StreamState::Running
        );
        manager.stop("metrics").await.unwrap();
    }

    #[tokio::test]
    async fn replacing_empty_configuration_is_a_noop() {
        let manager = RuntimeManager::new();
        let config = EngineConfig {
            streams: vec![],
            jobs: Vec::new(),
            job_failure_policy: crate::config::JobFailurePolicy::default(),
            logging: crate::config::LoggingConfig::default(),
            node: crate::config::NodeConfig::default(),
        };
        assert!(manager.replace_config(&config).await.unwrap().is_empty());
        assert!(manager.ids().await.is_empty());
    }

    #[tokio::test]
    async fn replacing_configuration_reconciles_remove_without_starting_new_components() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let config = EngineConfig {
            streams: vec![],
            jobs: Vec::new(),
            job_failure_policy: crate::config::JobFailurePolicy::default(),
            logging: LoggingConfig::default(),
            node: NodeConfig::default(),
        };
        let affected = manager.replace_config(&config).await.unwrap();
        assert_eq!(affected, vec!["orders"]);
        assert!(manager.get("orders").await.is_none());
        assert!(manager.ids().await.is_empty());
    }

    #[tokio::test]
    async fn failed_reconciliation_restores_previous_registry_snapshot() {
        let manager = RuntimeManager::new();
        manager
            .register("orders".into(), stream_config())
            .await
            .unwrap();
        let mut invalid = stream_config();
        invalid.id = Some("broken".into());
        invalid.input.input_type = "missing-input".into();
        let config = EngineConfig {
            streams: vec![invalid],
            jobs: Vec::new(),
            job_failure_policy: crate::config::JobFailurePolicy::default(),
            logging: LoggingConfig::default(),
            node: NodeConfig::default(),
        };
        assert!(manager.replace_config(&config).await.is_err());
        assert!(manager.get("broken").await.is_none());
        assert!(manager.get("orders").await.is_some());
    }

    #[test]
    fn runtime_types_are_usable_in_engine_configs() {
        let config = EngineConfig {
            streams: vec![stream_config()],
            jobs: Vec::new(),
            job_failure_policy: crate::config::JobFailurePolicy::default(),
            logging: LoggingConfig::default(),
            node: NodeConfig::default(),
        };
        assert_eq!(config.stream_ids().unwrap(), ["orders"]);
    }

    #[test]
    fn metrics_snapshot_and_recent_errors_are_bounded() {
        let metrics = RuntimeMetrics::default();
        metrics.input_batches.fetch_add(2, Ordering::Relaxed);
        metrics.output_messages.fetch_add(5, Ordering::Relaxed);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.input_batches, 2);
        assert_eq!(snapshot.output_messages, 5);

        let mut entry = RuntimeEntry::new("orders".into(), stream_config(), 0);
        for index in 0..(MAX_RECENT_ERRORS + 1) {
            entry.record_error("test", index.to_string());
        }
        assert_eq!(entry.recent_errors.len(), MAX_RECENT_ERRORS);
        assert_eq!(
            entry.snapshot().last_error.unwrap().message,
            MAX_RECENT_ERRORS.to_string()
        );
    }
}

// ---------- durability / WAL lifecycle tests (task 2.4) ----------

#[cfg(test)]
mod durability_tests;

#[cfg(test)]
mod settlement_tests;

#[cfg(test)]
mod startup_failure_tests;

#[cfg(test)]
mod validation_lifecycle_tests;

#[cfg(test)]
mod race_tests;

#[cfg(test)]
mod coverage_tests;
