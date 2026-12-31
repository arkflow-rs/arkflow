//! Behavioral tests for the local Job failure isolation policy
//! (`job_failure_policy`): `fail_fast` backward compatibility, `isolate`
//! sibling survival, `restart` bounded exponential backoff (schedule,
//! exhaustion, cancellation awareness, healthy-window reset, EOS), and the
//! `/ready` boundary when every local Job fails at startup.
//!
//! Time-driven cases run with `#[tokio::test(start_paused = true)]`: the
//! supervision loop only ever awaits `tokio::time::sleep`, so virtual time
//! advances deterministically and no test waits on wall-clock backoff.

use super::*;
use crate::config::{EngineConfig, JobFailurePolicy, LocalJobRestartConfig};
use crate::input::{Input, InputBuilder};
use crate::output::{Output, OutputBuilder};
use crate::runtime::{LocalJobState, LocalJobStatus, LocalJobStatusRegistry};
// The engine module glob-imports `std::error::Error`; the fixtures below need
// the crate's own error type, so this named import shadows the glob.
use crate::Error;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Fault-injection components (registered per test; the registry is global,
// names are unique within the test binary, duplicate registration errors are
// ignored).
// ---------------------------------------------------------------------------

struct ConnectFailureInput;

#[async_trait::async_trait]
impl Input for ConnectFailureInput {
    async fn connect(&self) -> Result<(), Error> {
        Err(Error::Connection("injected connect failure".into()))
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        Err(Error::EOF)
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct ConnectFailureInputBuilder;

impl InputBuilder for ConnectFailureInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(ConnectFailureInput))
    }
}

/// Connects fine, then fails the job at RUNTIME on the first sink write.
struct FailWriteOutput;

#[async_trait::async_trait]
impl Output for FailWriteOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: crate::MessageBatchRef) -> Result<(), Error> {
        Err(Error::Process("injected sink write failure".into()))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct FailWriteOutputBuilder;

impl OutputBuilder for FailWriteOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(FailWriteOutput))
    }
}

/// Emits one batch, then a clean EOS: the job finishes with `Ok(())`. The
/// emit-once flag is per instance (a fresh instance is built per attempt),
/// so parallel tests never share emission state.
struct EofInput {
    emitted: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl Input for EofInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        if self.emitted.swap(true, Ordering::SeqCst) {
            return Err(Error::EOF);
        }
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let batch: crate::MessageBatchRef = Arc::new(crate::MessageBatch::new_arrow(batch));
        Ok((batch, Arc::new(crate::input::NoopAck)))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct EofInputBuilder;

impl InputBuilder for EofInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(EofInput {
            emitted: std::sync::atomic::AtomicBool::new(false),
        }))
    }
}

/// Blocks in `read` forever: the job runs (healthy) until engine cancellation.
struct HangingInput;

#[async_trait::async_trait]
impl Input for HangingInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        std::future::pending().await
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct HangingInputBuilder;

impl InputBuilder for HangingInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(HangingInput))
    }
}

struct NullOutput;

#[async_trait::async_trait]
impl Output for NullOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: crate::MessageBatchRef) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct NullOutputBuilder;

impl OutputBuilder for NullOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(NullOutput))
    }
}

/// Succeeds on the second and later `connect` (the first fails), then emits
/// one batch every 50ms of virtual time — used to drive a multi-second
/// healthy run window for the backoff-reset rule.
static FLAKY_CONNECTS: AtomicU64 = AtomicU64::new(0);

struct FlakyIntervalInput;

#[async_trait::async_trait]
impl Input for FlakyIntervalInput {
    async fn connect(&self) -> Result<(), Error> {
        if FLAKY_CONNECTS.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Error::Connection("flaky first connect".into()));
        }
        Ok(())
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let batch: crate::MessageBatchRef = Arc::new(crate::MessageBatch::new_arrow(batch));
        Ok((batch, Arc::new(crate::input::NoopAck)))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct FlakyIntervalInputBuilder;

impl InputBuilder for FlakyIntervalInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(FlakyIntervalInput))
    }
}

/// Writes succeed until the `FAIL_AT_WRITE`-th write (global counter, this
/// module's only user resets it at test start), then fail the job at runtime.
static WRITES: AtomicU64 = AtomicU64::new(0);
const FAIL_AT_WRITE: u64 = 6;

struct FailAfterNWritesOutput;

#[async_trait::async_trait]
impl Output for FailAfterNWritesOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: crate::MessageBatchRef) -> Result<(), Error> {
        if WRITES.fetch_add(1, Ordering::SeqCst) + 1 >= FAIL_AT_WRITE {
            return Err(Error::Process("injected late sink failure".into()));
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct FailAfterNWritesOutputBuilder;

impl OutputBuilder for FailAfterNWritesOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(FailAfterNWritesOutput))
    }
}

fn register_fixtures() {
    let _ = crate::input::register_input_builder(
        "policy-connect-failure-input",
        Arc::new(ConnectFailureInputBuilder),
    );
    let _ = crate::output::register_output_builder(
        "policy-fail-write-output",
        Arc::new(FailWriteOutputBuilder),
    );
    let _ = crate::input::register_input_builder("policy-eof-input", Arc::new(EofInputBuilder));
    let _ =
        crate::input::register_input_builder("policy-hanging-input", Arc::new(HangingInputBuilder));
    let _ =
        crate::output::register_output_builder("policy-null-output", Arc::new(NullOutputBuilder));
    let _ = crate::input::register_input_builder(
        "policy-flaky-interval-input",
        Arc::new(FlakyIntervalInputBuilder),
    );
    let _ = crate::output::register_output_builder(
        "policy-fail-after-n-writes-output",
        Arc::new(FailAfterNWritesOutputBuilder),
    );
}

// ---------------------------------------------------------------------------
// Config / harness helpers.
// ---------------------------------------------------------------------------

fn config_from_yaml(yaml: &str) -> EngineConfig {
    config_from("yaml", yaml)
}

/// Parse a configuration document with an explicit file extension: the
/// extension selects the format, so JSON/TOML documents are not fed through
/// the YAML parser.
fn config_from(extension: &str, content: &str) -> EngineConfig {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(format!("policy.{extension}"));
    std::fs::write(&path, content).unwrap();
    EngineConfig::from_file(path.to_str().unwrap()).unwrap()
}

fn local_job_yaml(id: &str, input_type: &str, output_type: &str) -> String {
    format!(
        r#"
  - id: {id}
    version: 1
    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - id: e1
        from: source
        to: sink
        partitioned: true
    sources:
      - operator_id: source
        input_type: {input_type}
        time: {{mode: processing_time}}
    sinks:
      - operator_id: sink
        output_type: {output_type}
"#
    )
}

fn policy_yaml(policy: Option<&str>) -> String {
    match policy {
        Some(policy) => format!("job_failure_policy: {policy}\n"),
        None => String::new(),
    }
}

/// Poll (with virtual-time sleeps) until the registry shows a Job matching
/// `pred`, and return the matched snapshot.
async fn wait_for(
    statuses: &LocalJobStatusRegistry,
    job: &str,
    pred: impl Fn(&LocalJobStatus) -> bool,
) -> LocalJobStatus {
    for _ in 0..20_000 {
        if let Some(status) = statuses.snapshot().get(job) {
            if pred(status) {
                return status.clone();
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!(
        "condition not reached for job {job}: {:?}",
        statuses.snapshot()
    );
}

/// Start `engine` on `token` in the background with signal watchers off and
/// return the run future's join handle (`Box<dyn Error>` is not `Send`, so
/// the result is stringified for the assertion).
fn spawn_engine(
    engine: Engine,
    token: CancellationToken,
) -> tokio::task::JoinHandle<Result<(), String>> {
    tokio::spawn(async move {
        engine
            .run_with_cancellation(token.clone())
            .await
            .map_err(|error| error.to_string())
    })
}

// ---------------------------------------------------------------------------
// fail_fast (default) keeps the current abort semantics.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn fail_fast_startup_failure_aborts_engine_and_stops_sibling() {
    register_fixtures();
    // The healthy Job is declared FIRST so it is already running when the
    // bad Job's startup failure aborts the engine — that is the teardown the
    // fail_fast contract demands.
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(None),
        local_job_yaml("healthy-job", "policy-hanging-input", "policy-null-output"),
        local_job_yaml(
            "bad-job",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("fail_fast must abort promptly")
        .unwrap();
    assert!(
        result.is_err(),
        "a fail_fast startup failure must abort the engine with an error"
    );
    let snapshot = statuses.snapshot();
    assert_eq!(snapshot["bad-job"].state, LocalJobState::Failed);
    assert_eq!(snapshot["bad-job"].failures, 1);
    // The sibling was torn down by the abort and reports a clean stop.
    assert_eq!(snapshot["healthy-job"].state, LocalJobState::Succeeded);
}

// ---------------------------------------------------------------------------
// isolate: a failing Job never takes down siblings or the engine.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn isolate_startup_failure_does_not_poison_sibling() {
    register_fixtures();
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(Some("isolate")),
        local_job_yaml(
            "bad-job",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
        local_job_yaml("healthy-job", "policy-hanging-input", "policy-null-output"),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    let bad = wait_for(&statuses, "bad-job", |status| {
        status.state == LocalJobState::Failed
    })
    .await;
    assert_eq!(
        bad.failures, 1,
        "the startup failure is counted exactly once"
    );
    let healthy = wait_for(&statuses, "healthy-job", |status| {
        status.state == LocalJobState::Running
    })
    .await;
    assert_eq!(healthy.failures, 0);
    assert_eq!(healthy.restarts, 0);

    // The engine stays alive until cancelled, then exits cleanly.
    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(
        result.is_ok(),
        "isolate keeps the engine healthy despite the failed sibling: {result:?}"
    );
    let snapshot = statuses.snapshot();
    assert_eq!(snapshot["bad-job"].state, LocalJobState::Failed);
    assert_eq!(snapshot["healthy-job"].state, LocalJobState::Succeeded);
}

#[tokio::test(start_paused = true)]
async fn isolate_runtime_failure_keeps_sibling_running() {
    register_fixtures();
    // Job A connects fine but fails at runtime on its first sink write; Job B
    // hangs in read() and only ends when the engine is cancelled.
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(Some("isolate")),
        local_job_yaml("doomed-job", "policy-eof-input", "policy-fail-write-output"),
        local_job_yaml("healthy-job", "policy-hanging-input", "policy-null-output"),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    let doomed = wait_for(&statuses, "doomed-job", |status| {
        status.state == LocalJobState::Failed
    })
    .await;
    assert_eq!(doomed.failures, 1);
    assert!(doomed.last_error.is_some(), "the runtime error is retained");
    let healthy = wait_for(&statuses, "healthy-job", |status| {
        status.state == LocalJobState::Running
    })
    .await;
    assert_eq!(healthy.restarts, 0, "siblings are untouched");

    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(
        result.is_ok(),
        "runtime failure is isolated, engine returns Ok"
    );
    assert_eq!(
        statuses.snapshot()["healthy-job"].state,
        LocalJobState::Succeeded
    );
}

// ---------------------------------------------------------------------------
// restart: bounded exponential backoff, exhaustion, cancellation, reset, EOS.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn restart_backoff_schedule_exhausts_and_isolates_without_touching_sibling() {
    register_fixtures();
    // Backoff schedule 100ms -> 200ms -> 250ms (cap); every attempt fails.
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(Some(
            "{mode: restart, max_restarts: 3, initial_backoff_ms: 100, max_backoff_ms: 250}"
        )),
        local_job_yaml(
            "bad-job",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
        local_job_yaml("healthy-job", "policy-hanging-input", "policy-null-output"),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    // 4 failures (first attempt + 3 restart attempts), 3 restarts, then the
    // terminal isolated Failed state — while the sibling keeps running.
    let bad = wait_for(&statuses, "bad-job", |status| {
        status.state == LocalJobState::Failed
    })
    .await;
    assert_eq!(bad.restarts, 3, "backoff schedule: 100ms -> 200ms -> 250ms");
    assert_eq!(bad.failures, 4);
    assert!(bad.last_error.is_some());
    let healthy = wait_for(&statuses, "healthy-job", |status| {
        status.state == LocalJobState::Running
    })
    .await;
    assert_eq!(
        healthy.restarts, 0,
        "the exhausted sibling never bleeds over"
    );

    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(
        result.is_ok(),
        "restart exhaustion isolates the Job: {result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn restart_backoff_responds_to_cancellation_immediately() {
    register_fixtures();
    // A 30s backoff window must not delay engine shutdown.
    let yaml = format!(
        "{}streams: []\njobs:\n{}",
        policy_yaml(Some(
            "{mode: restart, max_restarts: 5, initial_backoff_ms: 30000, max_backoff_ms: 30000}"
        )),
        local_job_yaml(
            "bad-job",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    wait_for(&statuses, "bad-job", |status| {
        status.state == LocalJobState::Restarting
    })
    .await;
    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), run)
        .await
        .expect("cancellation must cut the 30s backoff short")
        .unwrap();
    assert!(
        result.is_ok(),
        "cancel during backoff is a clean exit: {result:?}"
    );
    assert_eq!(
        statuses.snapshot()["bad-job"].state,
        LocalJobState::Succeeded,
        "a stopped Job must not stay Restarting after the engine exits"
    );
}

#[tokio::test(start_paused = true)]
async fn restart_policy_eos_marks_succeeded_without_restart() {
    register_fixtures();
    // A finite source reaches EOS: the Job succeeds and never restarts.
    let yaml = format!(
        "{}streams: []\njobs:\n{}",
        policy_yaml(Some("restart")),
        local_job_yaml("finite-job", "policy-eof-input", "policy-null-output"),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    let finite = wait_for(&statuses, "finite-job", |status| {
        status.state == LocalJobState::Succeeded
    })
    .await;
    assert_eq!(finite.restarts, 0, "a clean EOS never restarts");
    assert_eq!(finite.failures, 0);

    // Daemon mode: the engine keeps running after the Job's EOS until cancel.
    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(result.is_ok(), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn restart_healthy_window_resets_backoff_and_consecutive_failures() {
    register_fixtures();
    FLAKY_CONNECTS.store(0, Ordering::SeqCst);
    WRITES.store(0, Ordering::SeqCst);
    // max_restarts: 2 — WITHOUT the healthy-window reset the Job would turn
    // terminally Failed on its third failure. Each successful attempt emits
    // one batch per 50ms and dies on the 6th write (~300ms in), which is the
    // healthy window (max_backoff_ms: 250), so every failure resets the
    // consecutive counter and restarts keep going (100ms, 100ms, 100ms...).
    let yaml = format!(
        "{}streams: []\njobs:\n{}",
        policy_yaml(Some(
            "{mode: restart, max_restarts: 2, initial_backoff_ms: 100, max_backoff_ms: 250}"
        )),
        local_job_yaml(
            "flaky-job",
            "policy-flaky-interval-input",
            "policy-fail-after-n-writes-output"
        ),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    // Three restarts with max_restarts: 2 is only reachable through the
    // healthy-window reset.
    let flaky = wait_for(&statuses, "flaky-job", |status| status.restarts >= 3).await;
    assert_ne!(
        flaky.state,
        LocalJobState::Failed,
        "the reset must keep the Job inside its restart budget: {flaky:?}"
    );
    assert_eq!(flaky.failures, 3, "each failed attempt counts once");

    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(result.is_ok(), "{result:?}");
}

// ---------------------------------------------------------------------------
// eos_termination compatibility with the isolation policies.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn eos_termination_converges_and_returns_ok_with_an_isolated_failure() {
    register_fixtures();
    // Job A fails at runtime and is isolated; Job B reaches a clean EOS. In
    // EOS-bounded mode the engine waits for BOTH to settle and then returns
    // Ok (observers read the terminal states from the status registry) —
    // unlike fail_fast, which surfaces the failure as an error.
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(Some("isolate")),
        local_job_yaml("doomed-job", "policy-eof-input", "policy-fail-write-output"),
        local_job_yaml("finite-job", "policy-eof-input", "policy-null-output"),
    );
    let engine = Engine::new(config_from_yaml(&yaml))
        .with_eos_termination(true)
        .with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token);

    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("eos_termination must converge")
        .unwrap();
    assert!(
        result.is_ok(),
        "isolate returns Ok even with a settled failure: {result:?}"
    );
    let snapshot = statuses.snapshot();
    assert_eq!(snapshot["doomed-job"].state, LocalJobState::Failed);
    assert_eq!(snapshot["finite-job"].state, LocalJobState::Succeeded);
    assert_eq!(snapshot["doomed-job"].failures, 1);
    assert_eq!(snapshot["finite-job"].restarts, 0);
}

// ---------------------------------------------------------------------------
// /ready boundary: only-local-Job engine whose every Job failed at startup.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn all_jobs_failed_at_startup_keep_readiness_false_but_process_alive() {
    register_fixtures();
    let yaml = format!(
        "{}streams: []\njobs:\n{}{}",
        policy_yaml(Some("isolate")),
        local_job_yaml(
            "bad-a",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
        local_job_yaml(
            "bad-b",
            "policy-connect-failure-input",
            "policy-null-output"
        ),
    );
    let engine = Engine::new(config_from_yaml(&yaml)).with_signal_watchers(false);
    let statuses = engine.runtime_manager().local_job_statuses();
    let health = engine.control_plane().health();
    let token = CancellationToken::new();
    let run = spawn_engine(engine, token.clone());

    wait_for(&statuses, "bad-a", |status| {
        status.state == LocalJobState::Failed
    })
    .await;
    wait_for(&statuses, "bad-b", |status| {
        status.state == LocalJobState::Failed
    })
    .await;
    // Give the startup loop a beat to finish its readiness decision.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !health.is_ready(),
        "an all-failed jobs-only engine must not report ready"
    );
    assert!(
        health.is_running(),
        "the process stays alive for troubleshooting"
    );

    token.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("engine must stop on cancellation")
        .unwrap();
    assert!(result.is_ok(), "{result:?}");
}

// ---------------------------------------------------------------------------
// Backoff schedule unit test.
// ---------------------------------------------------------------------------

#[test]
fn restart_backoff_doubles_then_caps() {
    let config = LocalJobRestartConfig {
        max_restarts: 10,
        initial_backoff_ms: 100,
        max_backoff_ms: 250,
    };
    let delay = |consecutive: u32| super::local_job_restart_backoff_ms(&config, consecutive);
    assert_eq!(delay(1), 100);
    assert_eq!(delay(2), 200);
    assert_eq!(delay(3), 250, "capped at max_backoff_ms");
    assert_eq!(delay(9), 250);
    // saturating_mul must not panic or wrap on extreme parameters.
    let huge = LocalJobRestartConfig {
        max_restarts: 10,
        initial_backoff_ms: u64::MAX,
        max_backoff_ms: u64::MAX,
    };
    assert_eq!(super::local_job_restart_backoff_ms(&huge, 8), u64::MAX);
}

// ---------------------------------------------------------------------------
// job_failure_policy parsing and validation gates.
// ---------------------------------------------------------------------------

#[test]
fn policy_parses_identically_across_yaml_json_toml() {
    let yaml = format!(
        "job_failure_policy: {{mode: restart, max_restarts: 7, initial_backoff_ms: 250, max_backoff_ms: 4000}}\nstreams: []\njobs:\n{}",
        local_job_yaml("orders", "policy-eof-input", "policy-null-output"),
    );
    let json = r#"{"job_failure_policy": {"mode": "restart", "max_restarts": 7, "initial_backoff_ms": 250, "max_backoff_ms": 4000}, "streams": [], "jobs": [{"id": "orders", "version": 1, "operators": [{"id": "source", "kind": "source"}, {"id": "sink", "kind": "sink"}], "edges": [{"id": "e1", "from": "source", "to": "sink", "partitioned": true}], "sources": [{"operator_id": "source", "input_type": "policy-eof-input", "time": {"mode": "processing_time"}}], "sinks": [{"operator_id": "sink", "output_type": "policy-null-output"}]}]}"#;
    let toml = r#"
# Root scalar keys precede every table header; the policy table closes the
# document so its keys are not absorbed into a preceding table.
streams = []

[[jobs]]
id = "orders"
version = 1
[[jobs.operators]]
id = "source"
kind = "source"
[[jobs.operators]]
id = "sink"
kind = "sink"
[[jobs.edges]]
id = "e1"
from = "source"
to = "sink"
partitioned = true
[[jobs.sources]]
operator_id = "source"
input_type = "policy-eof-input"
[jobs.sources.time]
mode = "processing_time"
[[jobs.sinks]]
operator_id = "sink"
output_type = "policy-null-output"

[job_failure_policy]
mode = "restart"
max_restarts = 7
initial_backoff_ms = 250
max_backoff_ms = 4000
"#;
    let from_yaml = config_from_yaml(&yaml).job_failure_policy;
    let from_json = config_from("json", json).job_failure_policy;
    let from_toml = config_from("toml", toml).job_failure_policy;
    let expected = JobFailurePolicy::Restart(LocalJobRestartConfig {
        max_restarts: 7,
        initial_backoff_ms: 250,
        max_backoff_ms: 4000,
    });
    assert_eq!(from_yaml, expected);
    assert_eq!(from_json, expected);
    assert_eq!(from_toml, expected);
    // The string shorthand equals the default-parameter object form.
    assert_eq!(
        config_from_yaml("job_failure_policy: restart\nstreams: []\n").job_failure_policy,
        JobFailurePolicy::Restart(LocalJobRestartConfig::default())
    );
    // Serialization round-trips the object form.
    let serialized = serde_json::to_string(&expected).unwrap();
    let reparsed: JobFailurePolicy = serde_json::from_str(&serialized).unwrap();
    assert_eq!(reparsed, expected);
}

#[test]
fn invalid_restart_parameters_fail_validation_before_startup() {
    let cases: [(&str, &str); 4] = [
        ("max_restarts: 0", "max_restarts"),
        ("initial_backoff_ms: 0", "initial_backoff_ms"),
        ("max_backoff_ms: 0", "max_backoff_ms"),
        (
            "initial_backoff_ms: 500, max_backoff_ms: 100",
            "max_backoff_ms",
        ),
    ];
    for (params, expected_path_fragment) in cases {
        let yaml = format!("job_failure_policy: {{mode: restart, {params}}}\nstreams: []\n",);
        let report = crate::configuration::validate_config(&config_from_yaml(&yaml));
        assert!(
            !report.valid,
            "invalid restart parameters ({params}) must fail validation"
        );
        let issue = report
            .errors
            .iter()
            .find(|issue| issue.path == "job_failure_policy")
            .expect("the issue is reported under job_failure_policy");
        assert!(
            issue.message.contains(expected_path_fragment),
            "error for {params} should mention {expected_path_fragment}: {}",
            issue.message
        );
    }
}

#[test]
fn omitted_policy_defaults_to_fail_fast_in_every_format() {
    let yaml = "streams: []\n";
    assert_eq!(
        config_from_yaml(yaml).job_failure_policy,
        JobFailurePolicy::FailFast
    );
    let json = r#"{"streams": []}"#;
    assert_eq!(
        config_from("json", json).job_failure_policy,
        JobFailurePolicy::FailFast
    );
    let toml = "streams = []\n";
    assert_eq!(
        config_from("toml", toml).job_failure_policy,
        JobFailurePolicy::FailFast
    );
}

// BTreeMap import guard: the registry snapshot type is asserted nowhere
// directly, but keeping the type visible documents the sort order contract
// for the observability export (jobs render sorted by id).
#[allow(dead_code)]
type SnapshotOrder = BTreeMap<String, LocalJobStatus>;
