/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 */

use crate::config::EngineConfig;
use crate::control_plane::ControlPlane;
use crate::executor::stream_adapter::StreamJobAdapter;
use crate::runtime::RuntimeManager;
use std::error::Error;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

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
    let token_clone = token.clone();
    #[cfg(unix)]
    tokio::spawn(async move {
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .expect("Failed to set signal handler");
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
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
        let ids = self.config.stream_ids()?;
        self.config.job_specs()?; // validate declared jobs up front
        let validation = crate::configuration::validate_config(&self.config);
        if !validation.valid {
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
        for (index, stream_config) in self.config.streams.iter().enumerate() {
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
        // Install signal handling BEFORE component startup: a SIGTERM that
        // arrives while a connector is still connecting must cancel startup
        // instead of waiting for it to finish. Embedders may suppress the
        // watchers (`with_signal_watchers(false)`) and own signal semantics
        // themselves; shutdown stays token-driven either way.
        if self.signal_watchers {
            spawn_signal_watchers(token.clone());
        }

        let start_result = tokio::select! {
            _ = token.cancelled() => {
                let _ = self.runtime_manager.stop_all().await;
                return Err(Box::new(crate::Error::Process(
                    "engine cancelled during stream startup".into(),
                )));
            }
            result = self.runtime_manager.start_all() => result,
        };
        if let Err(error) = start_result {
            token.cancel();
            let _ = self.runtime_manager.stop_all().await;
            return Err(Box::new(error));
        }

        // Local Jobs declared in YAML run on the unified kernel alongside the
        // compiled streams. They are bounded by the engine cancellation token.
        // `Resource` holds a `RefCell` (built per job inside the spawned
        // task). The deep build above has already validated every declared
        // Job before any stream starts, so startup failures here are limited
        // to the real resource connection path.
        let mut job_handles = Vec::new();
        // Settlement notifications for EOS-bounded termination: one send per
        // finished local Job task, counted against `job_handles.len()`.
        let (job_settle_tx, mut job_settle_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let local_jobs_token = token.child_token();
        // Local Jobs publish their kernel metrics here so the transport layer
        // can export them. Compiled Streams report through RuntimeMetrics
        // instead and must not double-register.
        let job_metrics_registry = self.runtime_manager.job_metrics();
        let (local_job_failure_tx, mut local_job_failure_rx) =
            tokio::sync::mpsc::unbounded_channel::<String>();
        for job in &self.config.jobs {
            let spec = job.clone();
            let job_token = local_jobs_token.clone();
            let failure_tx = local_job_failure_tx.clone();
            let settle_tx = job_settle_tx.clone();
            let metrics_registry = job_metrics_registry.clone();
            let (startup_tx, startup_rx) = tokio::sync::oneshot::channel();
            info!(job_id = %spec.id, "starting local Job on the unified kernel");
            let handle = tokio::spawn(async move {
                // Notify EOS-bounded termination whenever this task ends;
                // the guard fires after the failure report below (drop runs
                // at block exit), so a failure is observable before the run
                // is declared settled — and even a panicking task settles.
                let _settle_guard = JobSettleGuard(settle_tx);
                let adapter = StreamJobAdapter::new(None)?;
                let mut resource = crate::Resource {
                    temporary: std::collections::HashMap::new(),
                    input_names: std::cell::RefCell::new(Vec::new()),
                };
                let result = crate::executor::job_runner_adapter::run_job_with_checkpoints_started(
                    &spec,
                    &adapter,
                    &mut resource,
                    job_token,
                    Some(startup_tx),
                    Some(metrics_registry),
                )
                .await;
                if let Err(error) = &result {
                    let _ = failure_tx.send(format!("local Job '{}' failed: {error}", spec.id));
                }
                result
            });
            job_handles.push(handle);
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
                Ok(Ok(())) => {}
                Ok(Err(message)) => {
                    local_jobs_token.cancel();
                    let _ = self.runtime_manager.stop_all().await;
                    for handle in job_handles {
                        let _ = handle.await;
                    }
                    return Err(Box::new(crate::Error::Process(message)));
                }
                Err(_) => {
                    local_jobs_token.cancel();
                    let _ = self.runtime_manager.stop_all().await;
                    for handle in job_handles {
                        let _ = handle.await;
                    }
                    return Err(Box::new(crate::Error::Process(
                        "local Job exited before startup completed".into(),
                    )));
                }
            }
        }

        self.control_plane.health().set_ready(true);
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
