/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

use arkflow_core::cli::signal::{
    ignore_sigpipe, install_broken_pipe_hook, restore_sigpipe_default,
};
use arkflow_core::cli::Cli;
use arkflow_core::engine::Engine;
use arkflow_plugin::initialize;
use arkflow_server::{agent, serve, serve_observability, ServerConfig};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Pipe robustness first (体检 P0-1): `| head` must not panic. Unix dies
    // quietly on SIGPIPE (exit 141); the hook covers Windows and any stdout
    // failure that slips past the signal on the engine path.
    install_broken_pipe_hook();
    restore_sigpipe_default();
    initialize()?;
    let mut cli = Cli::default();
    cli.parse()?;
    let Some(config) = cli.config() else {
        return cli.run().await;
    };
    // The engine writes to network sockets, where SIGPIPE death would kill a
    // healthy daemon over a client disconnect: connectors must observe EPIPE
    // errors instead (Rust's default disposition). Console pipe scenarios
    // never reach this point.
    ignore_sigpipe();
    // The ANSI-gated logging subscriber is installed right after parsing so
    // every engine event (startup through shutdown) flows through it.
    arkflow_core::cli::init_logging(&config);
    let engine = Engine::new(config.clone());
    // The wall-clock baseline for the graceful-shutdown summary line.
    let started_at = std::time::Instant::now();
    let cancellation = CancellationToken::new();
    let server_config = ServerConfig::from_engine(&config);
    let agent_config = agent::NodeAgentConfig::from_engine(&config);
    // The observability listener is skipped only when this very process also
    // serves the control-plane API router, which already exposes the same
    // endpoints under the server address.
    let local_api_server = agent_config.is_none() && server_config.enabled;
    // A disabled listener must not be spawned at all: `serve` returns Ok(())
    // immediately when disabled, which the supervision loop below would
    // misread as an abnormal exit and tear down a healthy data-plane process
    // (the documented `health_check.enabled: false` deployment).
    let mut server_task = if agent_config.is_none() && server_config.enabled {
        Some(tokio::spawn(serve(
            engine.control_plane(),
            server_config.clone(),
            cancellation.clone(),
        )))
    } else {
        None
    };
    let mut observability_task = if !local_api_server && server_config.observability.enabled {
        Some(tokio::spawn(serve_observability(
            engine.control_plane(),
            server_config,
            cancellation.clone(),
        )))
    } else {
        None
    };
    let mut agent_task = agent_config.map(|agent_config| {
        tokio::spawn(agent::run(
            engine.control_plane(),
            agent_config,
            cancellation.clone(),
        ))
    });
    // The engine future is pinned locally (its error is not `Send`, so it
    // cannot be spawned) and raced against the serve tasks: both `serve`
    // loops are supposed to run until cancelled, so either one exiting
    // while the engine still runs is abnormal — typically the standalone
    // startup guard refusing an unsafe bind, or a bind failure. Surfacing
    // that immediately (cancel + fail) keeps the guard's refusal from
    // being an invisible side-task error while the engine streams on
    // without its control API. (`agent::run` keeps its original
    // await-after-engine semantics: it owns its own retry/reconnect loop.)
    let engine_fut = engine.run_with_cancellation(cancellation.clone());
    tokio::pin!(engine_fut);
    let mut engine_result: Option<Result<(), Box<dyn std::error::Error>>> = None;
    loop {
        if engine_result.is_some() {
            break;
        }
        tokio::select! {
            result = &mut engine_fut => {
                engine_result = Some(result);
            }
            result = async { server_task.as_mut().unwrap().await }, if server_task.is_some() => {
                // Graceful shutdown completes every listener on the same
                // token while the engine is still draining — only an exit
                // with the token still live is abnormal (standalone startup
                // guard refusal, bind failure).
                if cancellation.is_cancelled() {
                    // The handle's output was just consumed: polling it again
                    // panics ("JoinHandle polled after completion"), and
                    // re-looping would spin. Disarm the branch so the loop
                    // simply waits for the engine to finish draining.
                    server_task = None;
                    continue;
                }
                let result = result
                    .unwrap_or_else(|e: tokio::task::JoinError| Err(e.into()));
                cancellation.cancel();
                engine_result = Some(match result {
                    Ok(()) => Err("control API server exited before cancellation".into()),
                    Err(e) => Err(format!("control API server failed: {e}").into()),
                });
            }
            result = async { observability_task.as_mut().unwrap().await }, if observability_task.is_some() => {
                // Observability is deliberately non-fatal by contract:
                // disabled or a failed bind must never block the data plane
                // (its own failures are logged inside `serve_observability`).
                let _ = result;
                observability_task = None;
            }
            result = async { agent_task.as_mut().unwrap().await }, if agent_task.is_some() => {
                if cancellation.is_cancelled() {
                    // Same completed-handle hazard as the server branch.
                    agent_task = None;
                    continue;
                }
                // The Agent owns registration and its own reconnect loop, so
                // an exit before cancellation is a fatal startup error (e.g.
                // an invalid data-plane TLS config rejected before
                // registration): surface it immediately instead of leaving a
                // "ready" process the Hub never hears from. `unwrap_or_else`
                // folds a JoinError (task panic) into the same error shape.
                let result = result
                    .unwrap_or_else(|e: tokio::task::JoinError| Err(e.into()));
                cancellation.cancel();
                engine_result = Some(match result {
                    Ok(()) => Err("agent exited before cancellation".into()),
                    Err(e) => Err(format!("agent failed: {e}").into()),
                });
            }
        }
    }
    cancellation.cancel();
    let engine_result = engine_result.expect("the loop always sets the result");
    if engine_result.is_ok() {
        if let Some(server_task) = server_task {
            let result = server_task.await?;
            result.map_err(|error| -> Box<dyn std::error::Error> { error.to_string().into() })?;
        }
        if let Some(observability_task) = observability_task {
            let result = observability_task.await?;
            result.map_err(|error| -> Box<dyn std::error::Error> { error.to_string().into() })?;
        }
        if let Some(agent_task) = agent_task {
            let result = agent_task.await?;
            result.map_err(|error| -> Box<dyn std::error::Error> { error.to_string().into() })?;
        }
    }
    // A graceful stop (Ctrl+C/SIGTERM) prints one honest line: the real
    // counters, not estimates. Stream-level processed messages plus each
    // local Job's source-chain rows, and the dead letters routed by every
    // chain (streams and local Jobs alike). The line goes to stderr: a
    // stdout sink writing JSONL must keep its data stream parseable.
    if engine_result.is_ok() {
        print_shutdown_summary(&engine, started_at).await;
    }
    engine_result?;
    // Flush buffered OTel spans before the process exits so the tail of the
    // trace is not lost.
    arkflow_core::cli::shutdown_otel_tracing();
    Ok(())
}

/// The one-line shutdown summary for a graceful Ctrl+C/SIGTERM exit: real
/// counters read back from the runtime registries. Finished local Jobs'
/// final snapshots are retained by the registry, so their counters survive
/// shutdown.
async fn print_shutdown_summary(engine: &Engine, started_at: std::time::Instant) {
    let mut processed = 0u64;
    let mut dlq = 0u64;
    for status in engine.runtime_manager().snapshots().await {
        processed += status.metrics.input_messages;
        dlq += status
            .metrics
            .kernel_chains
            .values()
            .map(|chain| chain.dlq_routed)
            .sum::<u64>();
    }
    for snapshot in engine.runtime_manager().job_metrics().snapshots().values() {
        // Job input rows live on the marked source chains only (downstream
        // chains re-count traversals, so the whole map must not be summed).
        processed += snapshot
            .chains
            .values()
            .filter(|chain| chain.is_source)
            .map(|chain| chain.rows)
            .sum::<u64>();
        dlq += snapshot
            .chains
            .values()
            .map(|chain| chain.dlq_routed)
            .sum::<u64>();
    }
    eprintln!(
        "summary: processed {} messages, dlq {}, elapsed {:.1}s",
        processed,
        dlq,
        started_at.elapsed().as_secs_f32()
    );
}
