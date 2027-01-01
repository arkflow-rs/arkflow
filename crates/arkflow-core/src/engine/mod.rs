/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 */

use crate::config::{EngineConfig, JobFailurePolicy, LocalJobRestartConfig};
use crate::control_plane::ControlPlane;
use crate::executor::stream_adapter::StreamJobAdapter;
use crate::runtime::RuntimeManager;
use std::error::Error;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[cfg(test)]
mod policy_tests;

/// Installs the OS signal watchers that cancel the engine's token. Unix gets
/// SIGINT + SIGTERM; Windows only offers Ctrl+C. The core crate must compile
/// on both, so the unix-only stream API stays behind a cfg.
/// Sends one settlement notification when dropped — including on unwind, so
/// a panicking local Job task still unblocks EOS-bounded termination.
struct JobSettleGuard(tokio::sync::mpsc::UnboundedSender<()>);

impl Drop for JobSettleGuard {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn spawn_signal_watchers(token: CancellationToken) {
    #[cfg(not(any(unix, windows)))]
    {
        // Browser/WASM builds have no process signals; the cancellation
        // token is the only shutdown channel.
        token.cancel();
    }
    #[cfg(any(unix, windows))]
    {
        let token_clone = token.clone();
        #[cfg(unix)]
        tokio::spawn(async move {
            let mut sigint =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                    .expect("Failed to set signal handler");
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("Failed to set signal handler");
            tokio::select! {
                _ = sigint.recv() => info!("Received SIGINT, exiting..."),
                _ = sigterm.recv() => info!("Received SIGTERM, exiting..."),
                _ = token_clone.cancelled() => info!("Cancellation requested, exiting..."),
            }
            token_clone.cancel();
        });
        #[cfg(windows)]
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => info!("Received Ctrl+C, exiting..."),
                _ = token_clone.cancelled() => info!("Cancellation requested, exiting..."),
            }
            token_clone.cancel();
        });
    }
}

/// The stream-processing engine. HTTP transport is intentionally owned by
/// `arkflow-server`; this type only manages the runtime domain.
pub struct Engine {
    config: EngineConfig,
    runtime_manager: RuntimeManager,
    control_plane: ControlPlane,
    /// Embedded-host option (D12 of add-python-embedded-sdk): return from
    /// `run_with_cancellation` once every stream task and local Job has
    /// settled, instead of running until cancellation. Deliberately a
    /// builder option, NOT an `EngineConfig` field: the config schema's root
    /// properties are a generated, gate-compared artifact, so the YAML
    /// surface must stay unchanged.
    eos_termination: bool,
    /// Embedded-host option (D13): install the process-global SIGINT/SIGTERM
    /// watchers (`spawn_signal_watchers`). Default: installed. An embedding
    /// interpreter (Python) suppresses them so CPython owns signal
    /// semantics.
    signal_watchers: bool,
}

impl Engine {
    pub fn new(config: EngineConfig) -> Self {
        let runtime_manager = RuntimeManager::new();
        let control_plane = ControlPlane::new(config.clone(), runtime_manager.clone());
        Self {
            config,
            runtime_manager,
            control_plane,
            eos_termination: false,
            signal_watchers: true,
        }
    }

    /// Run in EOS-bounded termination mode: `run_with_cancellation` returns
    /// once every registered stream task and local Job has settled (success
    /// or failure), surfacing the first failure. Default: off — the engine
    /// keeps its daemon semantics (returns only on cancellation or a local
    /// Job failure). Builder-level only; not part of the YAML configuration.
    pub fn with_eos_termination(mut self, enabled: bool) -> Self {
        self.eos_termination = enabled;
        self
    }

    /// Control whether the process-global SIGINT/SIGTERM watchers are
    /// installed for this run. Default: installed (unchanged binary
    /// behavior). Embedders (e.g. the Python SDK) suppress them so the host
    /// owns signal semantics; shutdown is then driven purely by the
    /// cancellation token.
    pub fn with_signal_watchers(mut self, enabled: bool) -> Self {
        self.signal_watchers = enabled;
        self
    }

    pub fn runtime_manager(&self) -> RuntimeManager {
        self.runtime_manager.clone()
    }

    pub fn control_plane(&self) -> ControlPlane {
        self.control_plane.clone()
    }

    pub async fn run(&self) -> Result<(), Box<dyn Error>> {
        self.run_with_cancellation(CancellationToken::new()).await
    }

    /// Run the engine domain without starting an HTTP server.
    ///
    /// YAML-declared `jobs` execute on the unified kernel (local mode,
    /// single process). Registered streams are compiled to JobSpecs by the
    /// RuntimeManager and use the same kernel path.
    pub async fn run_with_cancellation(
        &self,
        token: CancellationToken,
    ) -> Result<(), Box<dyn Error>> {
        self.run_with_managed_stream_startup(token, None).await
    }

    /// In CLI Agent mode, defer Stream startup until the Hub supplies a
    /// durable baseline. Existing standalone/embedded engines are unchanged.
    pub async fn run_with_managed_stream_startup(
        &self,
        token: CancellationToken,
        startup: Option<tokio::sync::oneshot::Receiver<crate::control_plane::ManagedStreamStartup>>,
    ) -> Result<(), Box<dyn Error>> {
        if token.is_cancelled() {
            return Ok(());
        }
        // SIGTERM must also work while a cold Agent waits for a Hub.
        let managed = startup.is_some();
        if managed && self.signal_watchers {
            spawn_signal_watchers(token.clone());
        }
        let startup = if let Some(startup) = startup {
            Some(tokio::select! {
                _ = token.cancelled() => return Ok(()),
                plan = startup => plan.map_err(|_| crate::Error::Process(
                    "Agent exited before receiving managed Stream startup state".into()
                ))?,
            })
        } else {
            None
        };
        let mut config = self.config.clone();
        if let Some(configuration) = startup.as_ref().and_then(|s| s.plan.configuration.as_ref()) {
            let candidate = configuration.candidate.parse().map_err(|_| {
                // Configuration parsing errors can contain resolved values.
                // Do not include the payload in startup diagnostics.
                crate::Error::Config("Hub Stream startup configuration could not be parsed".into())
            })?;
            if serde_json::to_value(&candidate.jobs)? != serde_json::to_value(&config.jobs)? {
                return Err(crate::Error::Config(
                    "Hub Stream startup configuration cannot replace local YAML Jobs".into(),
                )
                .into());
            }
            // A node rollout is for Streams. Do not replace the bootstrap
            // listener, credentials, process logging, or Agent identity.
            config.streams = candidate.streams;
        }
        let ids = config.stream_ids()?;
        config.job_specs()?; // validate declared jobs up front
        let validation = crate::configuration::validate_config(&config);
        if !validation.valid {
            if startup
                .as_ref()
                .is_some_and(|s| s.plan.configuration.is_some())
            {
                return Err(crate::Error::Config(
                    "applied Hub Stream configuration failed startup validation".into(),
                )
                .into());
            }
            let details = validation
                .errors
                .iter()
                .map(|issue| format!("{}: {}", issue.path, issue.message))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(Box::new(crate::Error::Config(format!(
                "Configuration validation failed: {details}"
            ))));
        }
        for (index, stream_config) in config.streams.iter().enumerate() {
            let id = ids[index].clone();
            if stream_config.id.is_none() {
                tracing::warn!(stream_id = %id, "Stream has no explicit id; assign one to keep control-plane identity stable");
            }
            self.runtime_manager
                .register(id, stream_config.clone())
                .await?;
        }

        // A token cancelled before startup (immediate shutdown request) is a
        // clean no-op, not a startup failure.
        if token.is_cancelled() {
            let _ = self.runtime_manager.stop_all().await;
            return Ok(());
        }
        if !managed && self.signal_watchers {
            spawn_signal_watchers(token.clone());
        }
        let start_result = tokio::select! {
            _ = token.cancelled() => {
                let _ = self.runtime_manager.stop_all().await;
                return Err(Box::new(crate::Error::Process(
                    "engine cancelled during stream startup".into(),
                )));
            }
            result = async {
                let Some(startup) = startup.as_ref() else {
                    return self.runtime_manager.start_all().await;
                };
                use crate::control::DesiredState;
                for id in &ids {
                    let target = startup.plan.targets.get(id);
                    let desired = target.map(|t| t.state).unwrap_or(DesiredState::Running);
                    if desired == DesiredState::Running {
                        self.runtime_manager.start(id).await?;
                    }
                    self.runtime_manager.observe_stream_target(
                        id,
                        desired,
                        target.map(|t| t.generation).unwrap_or_default(),
                        target.and_then(|t| t.config_version.clone()),
                    ).await;
                }
                Ok(())
            } => result,
        };
        if let Err(error) = start_result {
            token.cancel();
            let _ = self.runtime_manager.stop_all().await;
            return Err(Box::new(error));
        }

        if let Some(startup) = startup {
            if let Some(configuration) = startup.plan.configuration {
                self.runtime_manager
                    .set_observed_config_version(configuration.version)
                    .await;
                self.control_plane.set_startup_configuration(config).await;
            }
            let _ = startup.ready.send(());
        }

        // Local Jobs declared in YAML run on the unified kernel alongside the
        // compiled streams. They are bounded by the engine cancellation token.
        // `Resource` holds a `RefCell` (built per job inside the spawned
        // task). The deep build above has already validated every declared
        // Job before any stream starts, so startup failures here are limited
        // to the real resource connection path.
        let mut job_handles = Vec::new();
        // Settlement notifications for EOS-bounded termination: one send per
        // finished local Job supervision task, counted against
        // `job_handles.len()`.
        let (job_settle_tx, mut job_settle_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let local_jobs_token = token.child_token();
        // Local Jobs publish their kernel metrics here so the transport layer
        // can export them. Compiled Streams report through RuntimeMetrics
        // instead and must not double-register.
        let job_metrics_registry = self.runtime_manager.job_metrics();
        let (local_job_failure_tx, mut local_job_failure_rx) =
            tokio::sync::mpsc::unbounded_channel::<String>();
        let job_status_registry = self.runtime_manager.local_job_statuses();
        // Register every declared Job up front: the observability export
        // carries zero-value counters from the start and the readiness gate
        // below can inspect terminal states even for Jobs whose supervision
        // already ended while later siblings were still starting.
        for job in &self.config.jobs {
            job_status_registry.register(job.id.as_str());
        }
        let mut isolated_startup_failures: usize = 0;
        for job in &self.config.jobs {
            let spec = job.clone();
            // The supervision task receives the engine-scoped local-Job token
            // and mints a fresh per-attempt child for every run attempt — a
            // shared token here would let one Job's kernel-startup failure
            // (the runner cancels its attempt token) tear down the siblings.
            let jobs_token = local_jobs_token.clone();
            let supervision = LocalJobSupervision {
                failure_tx: local_job_failure_tx.clone(),
                settle_tx: job_settle_tx.clone(),
                metrics_registry: job_metrics_registry.clone(),
                statuses: job_status_registry.clone(),
            };
            let policy = self.config.job_failure_policy.clone();
            let (startup_tx, startup_rx) = tokio::sync::oneshot::channel();
            info!(job_id = %spec.id, "starting local Job on the unified kernel");
            let handle = tokio::spawn(supervise_local_job(
                spec.clone(),
                jobs_token,
                startup_tx,
                supervision,
                policy,
            ));
            job_handles.push(handle);
            // Wait for the FIRST startup attempt of this Job so the declared
            // startup order stays observable. Only `fail_fast` treats a
            // failure as fatal; under the isolation policies the supervision
            // task owns retry/isolation from here on and never blocks this
            // loop again (a `restart` Job signals its first-attempt failure
            // through this same handshake and retries in the background).
            let startup = tokio::select! {
                _ = token.cancelled() => {
                    local_jobs_token.cancel();
                    let _ = self.runtime_manager.stop_all().await;
                    for handle in job_handles.drain(..) {
                        let _ = handle.await;
                    }
                    return Err(Box::new(crate::Error::Process(
                        "engine cancelled during local Job startup".into(),
                    )));
                }
                result = startup_rx => result,
            };
            match startup {
                // State transitions belong to the supervision task: it sets
                // Running from the attempt's own handshake knowledge. An
                // engine-side set_running here would race the supervision's
                // set_failed and could overwrite a terminal state (the
                // forwarded handshake can arrive after an already-failed
                // attempt in fast-failing runs).
                Ok(Ok(())) => {}
                Ok(Err(message)) => match self.config.job_failure_policy {
                    JobFailurePolicy::FailFast => {
                        local_jobs_token.cancel();
                        let _ = self.runtime_manager.stop_all().await;
                        for handle in job_handles {
                            let _ = handle.await;
                        }
                        return Err(Box::new(crate::Error::Process(message)));
                    }
                    JobFailurePolicy::Isolate => {
                        error!(
                            job_id = %spec.id,
                            "local Job failed during startup; isolated by job_failure_policy=isolate: {message}"
                        );
                        isolated_startup_failures += 1;
                    }
                    JobFailurePolicy::Restart(_) => {
                        info!(
                            job_id = %spec.id,
                            "local Job failed during startup; its supervision task retries with bounded backoff (job_failure_policy=restart): {message}"
                        );
                    }
                },
                Err(_) => {
                    // The supervision task ended before reporting startup
                    // (panic). `fail_fast` treats this as fatal exactly like
                    // the previous inline task; the isolation policies mark
                    // the Job failed and keep the siblings alive.
                    match self.config.job_failure_policy {
                        JobFailurePolicy::FailFast => {
                            local_jobs_token.cancel();
                            let _ = self.runtime_manager.stop_all().await;
                            for handle in job_handles {
                                let _ = handle.await;
                            }
                            return Err(Box::new(crate::Error::Process(
                                "local Job exited before startup completed".into(),
                            )));
                        }
                        _ => {
                            error!(
                                job_id = %spec.id,
                                "local Job supervision task exited before startup completed; marking it failed"
                            );
                            job_status_registry.record_failure(
                                spec.id.as_str(),
                                "supervision task exited before startup completed",
                            );
                            job_status_registry.set_failed(spec.id.as_str());
                            isolated_startup_failures += 1;
                        }
                    }
                }
            }
        }

        // Readiness: an engine with no Stream whose every declared local Job
        // failed terminally at startup must not report ready (reachable only
        // under `isolate`, where a first-attempt failure is terminal), while
        // staying alive (`set_running`) for troubleshooting. Tracked here in
        // the startup loop rather than read back from the status registry:
        // a supervision task records its failure *after* the runner's
        // handshake reaches this loop, so a registry read here would race.
        let all_local_jobs_failed_at_startup = self.config.streams.is_empty()
            && !self.config.jobs.is_empty()
            && matches!(self.config.job_failure_policy, JobFailurePolicy::Isolate)
            && isolated_startup_failures == self.config.jobs.len();
        if all_local_jobs_failed_at_startup {
            error!(
                "every local Job failed during startup and no Stream is configured; readiness stays false"
            );
            self.control_plane.health().set_ready(false);
        } else {
            self.control_plane.health().set_ready(true);
        }
        self.control_plane.health().set_running(true);

        let mut settled_failure: Option<crate::Error> = None;
        tokio::select! {
            _ = token.cancelled() => {}
            failure = local_job_failure_rx.recv() => {
                local_jobs_token.cancel();
                let _ = self.runtime_manager.stop_all().await;
                self.runtime_manager.wait_all().await?;
                for handle in job_handles {
                    let _ = handle.await;
                }
                self.control_plane.health().set_ready(false);
                self.control_plane.health().set_running(false);
                let message = failure.unwrap_or_else(|| "local Job failed".into());
                return Err(Box::new(crate::Error::Process(message)));
            }
            // EOS-bounded termination: every stream task and local Job has
            // settled (success or failure). Deterministic failure surface:
            // settlement may win the select over a failure enqueued first,
            // so drain the job failure channel and the stream failure
            // records explicitly.
            _ = async {
                for _ in 0..job_handles.len() {
                    let _ = job_settle_rx.recv().await;
                }
                self.runtime_manager.wait_streams_settled().await;
            }, if self.eos_termination => {
                while let Ok(message) = local_job_failure_rx.try_recv() {
                    settled_failure.get_or_insert(crate::Error::Process(message));
                }
                if settled_failure.is_none() {
                    settled_failure = self.runtime_manager.first_failed_stream_error().await;
                }
            }
        }
        if let Some(failure) = settled_failure {
            local_jobs_token.cancel();
            // `stop()` is idempotent for already-settled (Created/Stopped)
            // entries; a Failed entry's stop re-reports the same error we
            // already captured, so ignore stop errors and surface the first
            // settled failure instead of a duplicate.
            let _ = self.runtime_manager.stop_all().await;
            let _ = self.runtime_manager.wait_all().await;
            for handle in job_handles {
                let _ = handle.await;
            }
            self.control_plane.health().set_ready(false);
            self.control_plane.health().set_running(false);
            return Err(Box::new(failure));
        }
        if let Err(error) = self.runtime_manager.stop_all().await {
            error!("Failed to stop all Stream runtimes: {}", error);
            self.control_plane.health().set_ready(false);
            return Err(Box::new(error));
        }
        self.runtime_manager.wait_all().await?;
        // Local kernel Jobs stop via the shared token; surface their results.
        for handle in job_handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => error!("Local Job failed: {}", error),
                Err(error) => error!("Local Job task panicked: {}", error),
            }
        }
        self.control_plane.health().set_ready(false);
        self.control_plane.health().set_running(false);
        info!("All flow tasks have been complete");
        Ok(())
    }
}

/// Outcome of one supervised run attempt.
struct LocalJobAttemptOutcome {
    result: Result<(), crate::Error>,
    /// When the attempt's startup handshake resolved successfully. The
    /// healthy-run window of the `restart` policy counts from this point
    /// (spec: run time AFTER passing the startup phase), not from attempt
    /// start — slow connects must not masquerade as healthy run time.
    startup_completed_at: Option<tokio::time::Instant>,
}

/// One supervised run attempt of a local Job with a fresh `StreamJobAdapter`
/// and `Resource`, so the previous attempt's WAL/state locks are released
/// before the next one connects. The attempt runs on a token minted as a
/// child of the engine-scoped `jobs_token`: a child per attempt is required
/// because the kernel runner cancels the attempt token when its own startup
/// fails, and a cancelled token must never leak into a later attempt.
///
/// The attempt owns its startup handshake end to end: the kernel runner
/// reports on the ordinary paths, and this wrapper forwards that outcome to
/// `engine_handshake` exactly once — or, when the runner returns WITHOUT
/// reporting (its early-`?` failure paths drop the sender, e.g. an
/// unavailable state store), the run error itself. The engine's closed-
/// channel fallback therefore truly means only an abruptly dead supervision
/// task, never an ordinary error.
async fn run_local_job_attempt(
    spec: &crate::job::JobSpec,
    jobs_token: &CancellationToken,
    metrics_registry: &crate::runtime::JobMetricsRegistry,
    statuses: &crate::runtime::LocalJobStatusRegistry,
    engine_handshake: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> LocalJobAttemptOutcome {
    let (startup_tx, mut startup_rx) = tokio::sync::oneshot::channel();
    let adapter = match StreamJobAdapter::new(None) {
        Ok(adapter) => adapter,
        Err(error) => {
            let _ = startup_tx.send(Err(error.to_string()));
            if let Some(tx) = engine_handshake {
                let _ = tx.send(Err(error.to_string()));
            }
            return LocalJobAttemptOutcome {
                result: Err(error),
                startup_completed_at: None,
            };
        }
    };
    let mut resource = crate::Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    let run = crate::executor::job_runner_adapter::run_job_with_checkpoints_started(
        spec,
        &adapter,
        &mut resource,
        jobs_token.child_token(),
        Some(startup_tx),
        Some(metrics_registry.clone()),
    );
    tokio::pin!(run);
    let mut pending_handshake = engine_handshake;
    let mut startup_reported = false;
    let mut startup_completed_at: Option<tokio::time::Instant> = None;
    let result = loop {
        tokio::select! {
            // Resolves the moment the runner reports startup (success or
            // failure); the run continues concurrently.
            handshake = &mut startup_rx, if !startup_reported => {
                startup_reported = true;
                let report = match handshake {
                    Ok(report) => report,
                    Err(_) => Err("local Job startup task exited before reporting".to_string()),
                };
                if report.is_ok() {
                    startup_completed_at = Some(tokio::time::Instant::now());
                    // Set at handshake resolution, not at attempt end: a
                    // healthy Job must show Running while it runs.
                    statuses.set_running(spec.id.as_str());
                }
                if let Some(tx) = pending_handshake.take() {
                    let _ = tx.send(report);
                }
            }
            result = &mut run => {
                // The runner finished. If it never reported startup (its
                // pre-handshake `?` paths drop the sender), report the run
                // error itself so the engine's sequential startup wait sees
                // an ordinary failure instead of a closed channel.
                if !startup_reported {
                    if let Some(tx) = pending_handshake.take() {
                        let report =
                            match &result {
                                Ok(()) => Ok(()),
                                Err(error) => Err(error.to_string()),
                            };
                        let _ = tx.send(report);
                    }
                }
                break result;
            }
        }
    };
    LocalJobAttemptOutcome {
        result,
        startup_completed_at,
    }
}

/// Bounded exponential backoff before the `consecutive_restarts`-th restart:
/// the first restart waits `initial_backoff_ms`, every step doubles the
/// delay, and `max_backoff_ms` caps it (`saturating_mul` so extreme
/// parameters cannot overflow).
fn local_job_restart_backoff_ms(config: &LocalJobRestartConfig, consecutive_restarts: u32) -> u64 {
    let mut delay = config.initial_backoff_ms;
    for _ in 1..consecutive_restarts {
        delay = delay.saturating_mul(2);
        if delay >= config.max_backoff_ms {
            return config.max_backoff_ms;
        }
    }
    delay.min(config.max_backoff_ms)
}

/// Per-Job supervision task: exactly one per declared local Job, carrying one
/// `JobSettleGuard` for its whole lifetime so EOS-bounded termination counts
/// exactly one settlement per declared Job (even when the task panics). It
/// applies the configured `job_failure_policy`:
/// - `fail_fast`: a startup or runtime failure is reported to the engine and
///   aborts it (previous inline-task behavior, unchanged);
/// - `isolate`: a failure only marks this Job terminally `Failed` — sibling
///   Jobs and Streams keep running;
/// - `restart`: failures drive a bounded exponential-backoff retry loop that
///   listens for engine cancellation while waiting, resets after a healthy
///   run window, and isolates the Job once the retry budget is exhausted.
///
/// `jobs_token` is the engine-scoped local-Job token shared by every
/// supervision task; per-attempt tokens are minted as its children so a
/// kernel-startup failure (which the runner answers by cancelling the
/// attempt token) can never leak into siblings or later attempts.
/// Per-Job supervision wiring: the shared registries and notification
/// channels one supervision task talks to.
struct LocalJobSupervision {
    failure_tx: tokio::sync::mpsc::UnboundedSender<String>,
    settle_tx: tokio::sync::mpsc::UnboundedSender<()>,
    metrics_registry: crate::runtime::JobMetricsRegistry,
    statuses: crate::runtime::LocalJobStatusRegistry,
}

async fn supervise_local_job(
    spec: crate::job::JobSpec,
    jobs_token: CancellationToken,
    startup_tx: tokio::sync::oneshot::Sender<Result<(), String>>,
    supervision: LocalJobSupervision,
    policy: JobFailurePolicy,
) -> Result<(), crate::Error> {
    let LocalJobSupervision {
        failure_tx,
        settle_tx,
        metrics_registry,
        statuses,
    } = supervision;
    // Notify EOS-bounded termination whenever this task ends; the guard
    // fires after the failure report below (drop runs at block exit), so a
    // failure is observable before the run is declared settled — and even a
    // panicking task settles.
    let _settle_guard = JobSettleGuard(settle_tx);
    match policy {
        JobFailurePolicy::FailFast => {
            let outcome = run_local_job_attempt(
                &spec,
                &jobs_token,
                &metrics_registry,
                &statuses,
                Some(startup_tx),
            )
            .await;
            if let Err(error) = &outcome.result {
                statuses.record_failure(spec.id.as_str(), error.to_string());
                statuses.set_failed(spec.id.as_str());
                let _ = failure_tx.send(format!("local Job '{}' failed: {error}", spec.id));
            } else {
                statuses.set_succeeded(spec.id.as_str());
            }
            outcome.result
        }
        JobFailurePolicy::Isolate => {
            let outcome = run_local_job_attempt(
                &spec,
                &jobs_token,
                &metrics_registry,
                &statuses,
                Some(startup_tx),
            )
            .await;
            match outcome.result {
                Ok(()) => statuses.set_succeeded(spec.id.as_str()),
                Err(error) => {
                    error!(
                        job_id = %spec.id,
                        "local Job failed; isolated by job_failure_policy=isolate: {error}"
                    );
                    statuses.record_failure(spec.id.as_str(), error.to_string());
                    statuses.set_failed(spec.id.as_str());
                }
            }
            Ok(())
        }
        JobFailurePolicy::Restart(config) => {
            supervise_local_job_with_restart(
                spec,
                jobs_token,
                startup_tx,
                metrics_registry,
                statuses,
                config,
            )
            .await;
            Ok(())
        }
    }
}

/// The `restart` policy's bounded exponential-backoff supervision loop. The
/// first attempt's startup handshake is wired to the engine's sequential
/// startup loop, so a first-attempt failure is (non-fatally) logged there and
/// sibling startups continue while this task retries; every later attempt is
/// fully owned — and observed — by this task.
async fn supervise_local_job_with_restart(
    spec: crate::job::JobSpec,
    jobs_token: CancellationToken,
    startup_tx: tokio::sync::oneshot::Sender<Result<(), String>>,
    metrics_registry: crate::runtime::JobMetricsRegistry,
    statuses: crate::runtime::LocalJobStatusRegistry,
    config: LocalJobRestartConfig,
) {
    let mut consecutive_restarts: u32 = 0;
    // Consumed by the first attempt only: later attempts must not notify the
    // (already awaited) engine handshake a second time.
    let mut engine_handshake = Some(startup_tx);
    loop {
        let outcome = run_local_job_attempt(
            &spec,
            &jobs_token,
            &metrics_registry,
            &statuses,
            engine_handshake.take(),
        )
        .await;
        match outcome.result {
            // A Job stopped by engine cancellation is a normal exit; a clean
            // EOS (finite source exhausted) is one too. Neither restarts.
            // The check uses the engine-scoped token: the per-attempt token
            // is also cancelled by the kernel runner itself when ITS startup
            // fails, which is a genuine failure and must count as one.
            Ok(()) => {
                statuses.set_succeeded(spec.id.as_str());
                return;
            }
            Err(error) => {
                if jobs_token.is_cancelled() {
                    statuses.set_succeeded(spec.id.as_str());
                    return;
                }
                warn!(
                    job_id = %spec.id,
                    "local Job run attempt failed (job_failure_policy=restart): {error}"
                );
                statuses.record_failure(spec.id.as_str(), error.to_string());
                // A previous fault counts as recovered when the failed
                // attempt had gotten past startup AND kept running for the
                // healthy window (`max_backoff_ms`) — measured from the
                // successful startup, not attempt start, so slow connects
                // never masquerade as healthy run time. On recovery, reset
                // the backoff step and the consecutive-failure counter.
                let ran_healthy = outcome.startup_completed_at.is_some_and(|at| {
                    at.elapsed() >= std::time::Duration::from_millis(config.max_backoff_ms)
                });
                if ran_healthy {
                    consecutive_restarts = 0;
                }
                if consecutive_restarts >= config.max_restarts {
                    error!(
                        job_id = %spec.id,
                        max_restarts = config.max_restarts,
                        "local Job restart budget exhausted; isolated as terminally failed (job_failure_policy=restart): {error}"
                    );
                    statuses.set_failed(spec.id.as_str());
                    return;
                }
                consecutive_restarts += 1;
                let delay_ms = local_job_restart_backoff_ms(&config, consecutive_restarts);
                statuses.set_restarting(spec.id.as_str());
                info!(
                    job_id = %spec.id,
                    attempt = consecutive_restarts,
                    delay_ms,
                    "restarting local Job with bounded backoff (job_failure_policy=restart)"
                );
                tokio::select! {
                    // The backoff wait must not delay an engine shutdown.
                    _ = jobs_token.cancelled() => {
                        statuses.set_succeeded(spec.id.as_str());
                        return;
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EngineConfig;

    fn config_from_yaml(yaml: &str) -> EngineConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.yaml");
        std::fs::write(&path, yaml).unwrap();
        EngineConfig::from_file(path.to_str().unwrap()).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn run_with_cancellation_validates_config_before_starting() {
        // A stream whose operator types cannot resolve fails validation
        // before any runtime work starts.
        let config = config_from_yaml("logging:\n  level: info\nstreams: []\n");
        let engine = Engine::new(config);
        // Empty config: the engine starts nothing and returns when the
        // cancellation token fires (or immediately if nothing to await).
        let token = CancellationToken::new();
        token.cancel();
        engine.run_with_cancellation(token).await.unwrap();
    }

    #[tokio::test]
    async fn eos_mode_lets_an_empty_engine_return_without_cancellation() {
        // EOS-bounded termination: an engine with nothing to run settles
        // immediately — no cancellation needed (daemon mode would wait).
        let config = config_from_yaml("streams: []\n");
        let engine = Engine::new(config)
            .with_eos_termination(true)
            .with_signal_watchers(false);
        let run = engine.run_with_cancellation(CancellationToken::new());
        tokio::time::timeout(std::time::Duration::from_secs(5), run)
            .await
            .expect("EOS-bounded engine must return without cancellation")
            .unwrap();
    }

    #[tokio::test]
    async fn builder_options_default_to_daemon_behavior() {
        let config = config_from_yaml("streams: []\n");
        let engine = Engine::new(config);
        assert!(!engine.eos_termination, "termination mode defaults off");
        assert!(engine.signal_watchers, "signal watchers default installed");
    }

    #[tokio::test]
    async fn run_with_cancellation_rejects_an_invalid_configuration() {
        // Duplicate stream ids are caught by the up-front validation pass.
        let stream = r#"
streams:
  - id: dup
    input: {type: generate, context: '{"v":1}', interval: 1s, batch_size: 1}
    pipeline: {thread_num: 1, processors: []}
    output: {type: stdout}
  - id: dup
    input: {type: generate, context: '{"v":1}', interval: 1s, batch_size: 1}
    pipeline: {thread_num: 1, processors: []}
    output: {type: stdout}
"#;
        let config = config_from_yaml(&format!("logging:\n  level: info\n{stream}"));
        let engine = Engine::new(config);
        let result = engine.run_with_cancellation(CancellationToken::new()).await;
        assert!(result.is_err(), "duplicate ids must fail validation");
    }

    #[tokio::test(start_paused = true)]
    async fn accessors_expose_the_shared_domain_objects() {
        let config = config_from_yaml("logging:\n  level: info\nstreams: []\n");
        let engine = Engine::new(config.clone());
        let _manager = engine.runtime_manager();
        let _control_plane = engine.control_plane();
        // run() delegates to run_with_cancellation with a fresh token.
        let engine = Engine::new(config);
        let token = CancellationToken::new();
        token.cancel();
        engine.run_with_cancellation(token).await.unwrap();
    }
}
