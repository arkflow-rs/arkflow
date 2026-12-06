//! Lifecycle tracking for the standalone local Jobs declared in the engine
//! configuration (see `crate::config::JobFailurePolicy`): one entry per
//! declared Job, updated by the engine's per-Job supervision tasks and
//! snapshotted by the observability export.

use std::collections::BTreeMap;
use std::sync::Arc;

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
/// [`crate::runtime::JobMetricsRegistry`]: the engine's per-Job supervision
/// tasks record state transitions and the observability export snapshots
/// them. Locks are never held across awaits; entries are created at engine
/// startup for every declared Job, so a healthy Job exports zero-value
/// counters.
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
