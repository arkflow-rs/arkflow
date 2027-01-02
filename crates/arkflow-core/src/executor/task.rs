//! Per-chain event loops: the pipelined execution core.
//!
//! Each chain runs its own task. Source chains pull from their input, run the
//! chain's processors, and push envelopes downstream; interior/sink chains
//! receive from their inbound channels. Because every chain runs concurrently
//! and edges are bounded, a slow consumer backpressures its producer while
//! other chains keep flowing.

use super::envelope::Envelope;
use super::graph::{Chain, EdgeTarget, ExecutionGraph};
use crate::input::{fanout_ack, Ack, ConcurrentAck, Input};
use crate::output::Output;
use crate::processor::Processor;
use crate::Bytes;
use crate::Error;
use crate::ProcessResult;
use datafusion::arrow::array::{
    Array, BinaryArray, Date32Array, Date64Array, Decimal128Array, Int16Array, Int32Array,
    Int64Array, Int8Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

/// Upper bound on how long a source chain waits for in-flight (non-held)
/// acknowledgements to drain before sealing a checkpoint cut. Exceeding it
/// fails the barrier round (the last valid checkpoint is retained) instead of
/// blocking the source indefinitely behind a wedged sink.
const BARRIER_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Upper bound on how long a chain's control-event fence waits for the
/// processor worker pool to publish an in-flight delivery. A pool whose worker
/// or collector exited without recording a failure cannot advance its sequence,
/// and an unbounded fence would park the chain with no error and no checkpoint
/// progress; exceeding this bound reports the condition instead.
const FLUSH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Bound on submitted-but-not-yet-published pool deliveries. The bounded
/// work/result channels do not cover deliveries that the collector has
/// already moved into its reorder map: a slow earliest batch lets a fast
/// worker keep completing later batches, each carrying a source
/// acknowledgement and staged state. Capping the distance between
/// `submitted` and `flushed` backpressures the chain loop instead.
const MAX_UNPUBLISHED_DELIVERIES: u64 = 64;

/// Upper bound on joining a pool's result collector during shutdown. The
/// collector's final drain flushes downstream, which can block on a full edge
/// whose consumer already stopped.
const COLLECTOR_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Upper bound on one component close. A hung connector must not prevent the
/// remaining processor/sink/source close paths from running.
const COMPONENT_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Bound on one sink write: a hung external system fails the chain (and
/// thereby unblocks shutdown) instead of parking the loop body forever.
/// Generous for legitimately slow bulk uploads — this catches dead
/// connections, not slow ones.
const SINK_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// Test override for the sink-write bound (0 = use the default).
#[cfg(test)]
static SINK_WRITE_TIMEOUT_OVERRIDE_MS: AtomicU64 = AtomicU64::new(0);

fn sink_write_timeout() -> std::time::Duration {
    #[cfg(test)]
    {
        let override_ms = SINK_WRITE_TIMEOUT_OVERRIDE_MS.load(Ordering::Acquire);
        if override_ms > 0 {
            return std::time::Duration::from_millis(override_ms);
        }
    }
    SINK_WRITE_TIMEOUT
}

/// Shrink the sink-write bound. Test-only.
#[cfg(test)]
pub(crate) fn override_sink_write_timeout_for_tests(timeout: std::time::Duration) {
    SINK_WRITE_TIMEOUT_OVERRIDE_MS.store(timeout.as_millis() as u64, Ordering::Release);
}

/// Drive every chain in the graph to completion (cancellation or all-source
/// end-of-stream). Connects inputs/outputs first and closes them after.
/// Optional per-chain checkpoint hook: barriers injected at sources are
/// forwarded with data; chains report snapshots through the sender.
/// Checkpoint-plane concerns of a chain's runtime hook set: where snapshots
/// and snapshot failures are reported, where injected barriers arrive, which
/// state backend to snapshot, and the task identity stamps those reports.
#[derive(Clone, Default)]
pub(crate) struct CheckpointHook {
    /// Report snapshots for this chain's entry task (source chains report
    /// their input positions; stateful chains report their keyed state).
    pub reporter: Option<tokio::sync::mpsc::UnboundedSender<super::barrier::ChainSnapshot>>,
    /// Report a checkpoint-local snapshot failure without terminating the
    /// data-plane chain. A failed checkpoint must leave normal processing
    /// running so the next barrier can retry.
    pub failure_reporter: Option<
        tokio::sync::mpsc::UnboundedSender<(Option<crate::checkpoint::CheckpointBarrier>, Error)>,
    >,
    /// Barrier reception point for source chains (injected by a coordinator).
    pub barrier_rx: Option<Arc<tokio::sync::Mutex<flume::Receiver<super::envelope::Envelope>>>>,
    /// State backend to snapshot when a barrier passes this chain.
    pub state: Option<Arc<dyn crate::state::StateBackend>>,
    /// Stable task identity for checkpoint reports.
    pub task_id: Option<String>,
    /// Reports this chain's exit to the coordinator: a chain whose event loop
    /// returned can no longer process barriers or send checkpoint reports, so
    /// barrier rounds must exempt it from the required participant set.
    pub finished_reporter: Option<tokio::sync::mpsc::UnboundedSender<String>>,
}

/// Event-time concerns of a chain's runtime hook set: the watermark gate
/// driving row-level hold/emit decisions on source chains (an absent gate
/// means processing time) and the source partition the gate observes.
#[derive(Clone, Default)]
pub(crate) struct EventTimeBinding {
    /// Event-time gate for source chains (None = processing time).
    pub gate: Arc<tokio::sync::Mutex<Option<super::event_time_gate::EventTimeGate>>>,
    /// Source partition bound to this chain (event-time observation).
    pub partition: Option<u32>,
}

/// The full runtime hook set handed to each chain's event loop: checkpoint
/// reporting, event-time binding, and runtime counters, decomposed by
/// concern. Constructed by the graph runner / kernel handle.
#[derive(Clone, Default)]
pub(crate) struct ChainHooks {
    pub checkpoint: CheckpointHook,
    pub event_time: EventTimeBinding,
    /// Runtime counters for control-plane snapshots (source chains bump
    /// input counts; dispatch paths bump output/error counts).
    pub metrics: Option<Arc<crate::runtime::RuntimeMetrics>>,
    /// This chain's kernel counters, resolved once at hook construction.
    /// The dispatch paths used to re-resolve them through
    /// `KernelMetrics::chain` (Mutex + String alloc + BTreeMap lookup)
    /// twice per batch.
    pub chain_metrics: Option<Arc<super::metrics::ChainMetrics>>,
}

#[cfg(test)]
pub(crate) async fn run_graph(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
) -> Result<(), Error> {
    run_graph_with_hooks(graph, cancellation, BTreeMap::new()).await
}

/// Run the graph with runtime metrics: source chains count input
/// batches/rows, processing errors and outputs update on every envelope
/// result, mirroring the legacy runtime counters.
#[cfg(test)]
pub(crate) async fn run_graph_with_metrics(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    metrics: Option<Arc<crate::runtime::RuntimeMetrics>>,
) -> Result<(), Error> {
    run_graph_with_metrics_startup(graph, cancellation, metrics, None).await
}

/// Metrics-enabled graph runner variant that reports when all graph resources
/// have connected. Runtime-managed streams use this handshake to publish
/// `Running` only after the asynchronous resource phase has succeeded.
pub(crate) async fn run_graph_with_metrics_startup(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    metrics: Option<Arc<crate::runtime::RuntimeMetrics>>,
    startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> Result<(), Error> {
    // Chain-level metric plumbing rides the hooks map: each source chain
    // gets a metrics-enabled hook so its loop can bump counters.
    let mut hooks = BTreeMap::new();
    if let Some(metrics) = &metrics {
        for chain in &graph.chains {
            hooks.insert(
                chain.entry_task_id().to_owned(),
                ChainHooks {
                    metrics: Some(metrics.clone()),
                    chain_metrics: Some(metrics.kernel.chain(chain.entry_task_id())),
                    ..Default::default()
                },
            );
        }
    }
    run_graph_with_hooks_startup(graph, cancellation, hooks, false, startup).await
}

/// Run the graph with per-chain checkpoint hooks keyed by entry task id.
#[cfg(test)]
pub(crate) async fn run_graph_with_hooks(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    hooks: BTreeMap<String, ChainHooks>,
) -> Result<(), Error> {
    run_graph_inner(graph, cancellation, hooks, false, None).await
}

/// Internal runner variant used by command-driven Jobs to await resource
/// startup before returning a handle to the caller.
pub(crate) async fn run_graph_with_hooks_startup(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    hooks: BTreeMap<String, ChainHooks>,
    sources_preconnected: bool,
    startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> Result<(), Error> {
    run_graph_inner(graph, cancellation, hooks, sources_preconnected, startup).await
}

async fn run_graph_inner(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    hooks: BTreeMap<String, ChainHooks>,
    sources_preconnected: bool,
    startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> Result<(), Error> {
    // Root span for this graph execution. The future is instrumented (never
    // enter-guarded across await points), so every span and event created
    // within becomes a child of job.run.
    let job_span = tracing::info_span!("job.run", chains = graph.chains.len() as i64,);
    run_graph_inner_instrumented(graph, cancellation, hooks, sources_preconnected, startup)
        .instrument(job_span)
        .await
}

async fn run_graph_inner_instrumented(
    graph: ExecutionGraph,
    cancellation: CancellationToken,
    hooks: BTreeMap<String, ChainHooks>,
    sources_preconnected: bool,
    mut startup: Option<tokio::sync::oneshot::Sender<Result<(), String>>>,
) -> Result<(), Error> {
    // Connect every resource in dependency order (temporary stores first,
    // then sources and sinks) before any task loop spawns: a processor's
    // first `get` cannot race a temporary's `connect`, and a partial startup
    // closes what it opened in reverse order.
    let sources: Vec<Arc<dyn Input>> = graph
        .chains
        .iter()
        .filter_map(|chain| chain.source.clone())
        .collect();
    let sinks: Vec<Arc<dyn Output>> = graph
        .chains
        .iter()
        .filter_map(|chain| chain.sink.clone())
        .collect();
    let mut states: Vec<(String, Arc<dyn crate::state::StateBackend>)> = Vec::new();
    for hook in hooks.values() {
        if let Some(state) = &hook.checkpoint.state {
            if !states
                .iter()
                .any(|(_, existing)| Arc::ptr_eq(existing, state))
            {
                states.push((
                    hook.checkpoint.task_id.clone().unwrap_or_default(),
                    state.clone(),
                ));
            }
        }
    }
    let guard = if sources_preconnected {
        // Recovery path: the caller connected the sources and restored their
        // positions before spawning; connect the remaining sinks.
        match super::resource_guard::JobResourceGuard::connect(
            &graph.temporaries,
            &[],
            &sinks,
            &states,
        )
        .await
        {
            Ok(guard) => guard,
            Err(error) => {
                // These inputs were connected by the recovery preparer and
                // are not yet owned by a chain task.
                for source in sources.iter().rev() {
                    let _ = source.close().await;
                }
                let _ = startup
                    .take()
                    .map(|sender| sender.send(Err(error.to_string())));
                return Err(error);
            }
        }
    } else {
        match super::resource_guard::JobResourceGuard::connect(
            &graph.temporaries,
            &sources,
            &sinks,
            &states,
        )
        .await
        {
            Ok(guard) => guard,
            Err(error) => {
                let _ = startup
                    .take()
                    .map(|sender| sender.send(Err(error.to_string())));
                return Err(error);
            }
        }
    };

    // At this point every resource is connected and the graph can be
    // considered started. Only now let a caller publish readiness.
    let _ = startup.take().map(|sender| sender.send(Ok(())));

    let mut tasks = FuturesUnordered::new();
    for chain in graph.chains {
        let token = cancellation.clone();
        let hook = hooks
            .get(chain.entry_task_id())
            .cloned()
            .unwrap_or_default();
        // Created while the job span is entered, so this span is its child.
        // tokio child tasks do not inherit span context: the span is moved
        // into the task and entered there.
        let chain_span = tracing::info_span!("chain.run", task = chain.entry_task_id());
        tasks.push(tokio::spawn(
            async move {
                let edge_failures = chain.edge_failures.clone();
                let Some(edge_failures) = edge_failures else {
                    return run_chain(chain, hook, token).await;
                };
                // Remote-edge failure watcher: an idle chain (blocked on input)
                // never observes a dead edge on its own send path, so a manager
                // failure cancels the chain and surfaces as its result. The chain
                // still exits through its own cancellation path, closing every
                // owned resource.
                let (failure_tx, mut failure_rx) = tokio::sync::oneshot::channel::<Error>();
                let watcher_token = token.clone();
                let watcher = tokio::spawn(async move {
                    if let Ok(error) = edge_failures.recv_async().await {
                        // Publish the cause BEFORE cancelling: a chain that
                        // finishes its cleanup between the two steps would
                        // otherwise observe an empty `failure_rx` and report
                        // success, losing the remote-edge error.
                        let _ = failure_tx.send(error);
                        watcher_token.cancel();
                    }
                });
                let result = run_chain(chain, hook, token).await;
                let result = match (result, failure_rx.try_recv()) {
                    (Ok(()), Ok(error)) => Err(error),
                    (result, _) => result,
                };
                watcher.abort();
                result
            }
            .instrument(chain_span),
        ));
    }
    // The chains own their source/sink close paths from here on.
    guard.hand_off_stream_resources();

    let mut first_error = None;
    while let Some(result) = tasks.next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                if first_error.is_none() {
                    cancellation.cancel();
                    first_error = Some(error);
                }
            }
            Err(join_error) => {
                if first_error.is_none() {
                    cancellation.cancel();
                    first_error =
                        Some(Error::Process(format!("chain task panicked: {join_error}")));
                }
            }
        }
    }

    // Close temporary stores and state backends after every chain exited
    // (reverse dependency order). A close failure surfaces alongside the
    // chain error rather than being swallowed.
    let close_result = guard.close().await;
    match (first_error, close_result) {
        (Some(error), _) => Err(error),
        (None, Err(error)) => Err(error),
        (None, Ok(())) => Ok(()),
    }
}

/// The event loop of one chain.
async fn run_chain(
    chain: Chain,
    hook: ChainHooks,
    cancellation: CancellationToken,
) -> Result<(), Error> {
    // Catch a panicking event loop so the owned components are still closed:
    // `hand_off_stream_resources` gave the chains their source/sink close
    // paths, and an unwinding panic would otherwise skip every close and
    // leak the connector/WAL handles for the remaining process lifetime.
    let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(run_chain_inner(
        &chain,
        &hook,
        &cancellation,
    )))
    .await
    .unwrap_or_else(|panic| {
        Err(Error::Process(format!(
            "chain task panicked: {}",
            panic_payload(&panic)
        )))
    });

    // The event loop has returned: this chain can no longer process barriers
    // or send checkpoint reports. Tell the coordinator on every exit path so
    // barrier rounds stop requiring (and stop injecting barriers into) it.
    if let Some(finished) = &hook.checkpoint.finished_reporter {
        if let Some(task_id) = hook.checkpoint.task_id.as_deref() {
            let _ = finished.send(task_id.to_owned());
        }
    }

    // Close owned components on every exit path, keeping the first close
    // failure observable while still attempting every remaining component.
    let mut close_error = None;
    for processor in &chain.processors {
        if let Some(error) =
            close_chain_component(chain.entry_task_id(), "processor", processor.close()).await
        {
            close_error.get_or_insert(error);
        }
    }
    if let Some(sink) = &chain.sink {
        if let Some(error) =
            close_chain_component(chain.entry_task_id(), "sink", sink.close()).await
        {
            close_error.get_or_insert(error);
        }
    }
    if let Some(source) = &chain.source {
        if let Some(error) =
            close_chain_component(chain.entry_task_id(), "source", source.close()).await
        {
            close_error.get_or_insert(error);
        }
    }
    match result {
        Err(error) => Err(error),
        Ok(()) => close_error.map_or(Ok(()), Err),
    }
}

/// Close one owned component with a panic and a hang boundary. A panicking
/// or wedged close must not skip the other components' explicit close paths
/// after the job-level resource guard has already handed them over.
async fn close_chain_component<F>(chain_id: &str, what: &'static str, close: F) -> Option<Error>
where
    F: std::future::Future<Output = Result<(), Error>>,
{
    match tokio::time::timeout(
        COMPONENT_CLOSE_TIMEOUT,
        futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(close)),
    )
    .await
    {
        Ok(Ok(Ok(()))) => None,
        Ok(Ok(Err(error))) => {
            tracing::warn!(%error, task = chain_id, what, "failed to close chain component");
            Some(error)
        }
        Ok(Err(panic)) => {
            let error = Error::Process(format!("{what} close panicked: {}", panic_payload(&panic)));
            tracing::warn!(%error, task = chain_id, what, "chain component close panicked");
            Some(error)
        }
        Err(_) => {
            let error = Error::Process(format!(
                "{what} close exceeded {}s",
                COMPONENT_CLOSE_TIMEOUT.as_secs()
            ));
            tracing::warn!(%error, task = chain_id, what, "chain component close timed out");
            Some(error)
        }
    }
}

async fn run_chain_inner(
    chain: &Chain,
    hook: &ChainHooks,
    cancellation: &CancellationToken,
) -> Result<(), Error> {
    if let Some(chain_metrics) = &hook.chain_metrics {
        for processor in &chain.processors {
            processor.set_metrics(Arc::clone(chain_metrics));
        }
    }
    match (&chain.source, chain.inputs.len()) {
        (Some(source), 0) => run_source_chain(chain, source, hook, cancellation).await,
        (None, _) if !chain.inputs.is_empty() => {
            run_interior_chain(chain, hook, cancellation).await
        }
        _ => Err(Error::Config(format!(
            "chain '{}' has neither a source nor input channels",
            chain.entry_task_id()
        ))),
    }
}

/// Source chain: read batches, run the chain, push downstream. A bounded
/// source ends with `Error::EOF`, which finishes this chain normally; the
/// channel close then drains downstream chains.
///
/// When a checkpoint hook carries a barrier receiver, the coordinator's
/// barriers are interleaved between reads: the barrier flows downstream in
/// FIFO order with the data and the source reports its positions.
///
/// Event-time sources gate batches through `EventTimeGate` (hold/emit/route/
/// drop per row, watermark tracking, deferred acks while rows are held).
async fn run_source_chain(
    chain: &Chain,
    source: &Arc<dyn Input>,
    hook: &ChainHooks,
    cancellation: &CancellationToken,
) -> Result<(), Error> {
    let mut barrier_rx = hook.checkpoint.barrier_rx.clone();
    let event_gate = hook.event_time.gate.clone();
    // Seals each barrier's acknowledged cut: positions and watermark frozen
    // at injection time, before the barrier flows downstream.
    let frontier = super::commit::CommitFrontier::new();
    // In-flight acknowledgement tracker for barrier draining: the source
    // waits (bounded) until every dispatched, non-held acknowledgement has
    // fully completed — state apply, WAL-cursor advance, and source-side
    // commit — so the sealed positions and the committed state snapshot
    // describe the same acknowledged set.
    let tracker = Arc::new(super::commit::AckTracker::new());
    // Local stream execution and callers that use the plain graph runner do
    // not need to manufacture a gate map themselves.  The graph carries the
    // source time contract, so initialize the same gate used by Agent mode at
    // the source boundary.
    if let Some(time) = &chain.source_time {
        if time.mode == crate::job::TimeMode::EventTime {
            let mut guard = event_gate.lock().await;
            if guard.is_none() {
                *guard = Some(super::event_time_gate::EventTimeGate::new(
                    time,
                    chain.window_timings.clone(),
                )?);
            }
            drop(guard);
            seed_event_time_partitions(source, &event_gate, hook).await?;
        }
    }
    let mut idle_tick = tokio::time::interval(std::time::Duration::from_millis(100));
    idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let read = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                // Stop pulling new source data, release any event-time rows
                // already accepted, and close the downstream data plane with
                // an explicit EOS.  Unprocessed input acks are intentionally
                // left unacknowledged so WAL-backed sources can replay them.
                return shutdown_source_chain(chain, hook).await;
            }
            barrier = async {
                match barrier_rx.as_ref() {
                    Some(receiver) => receiver.lock().await.recv_async().await,
                    None => std::future::pending().await,
                }
            } => {
                let Some(barrier) = barrier.ok() else {
                    // Coordinator dropped the barrier channel: stop injecting.
                    barrier_rx = None;
                    continue;
                };
                let Envelope::Barrier(barrier) = barrier else {
                    continue;
                };
                // Drain in-flight (non-held) acknowledgements before sealing.
                // An acknowledgement completes only after its state apply and
                // source-side commit; held acknowledgements (gate/window
                // buffers whose mutations stay staged in the journal) are
                // excluded, so an open window never stalls a barrier.
                {
                    let drain = async {
                        while tracker.blocking() > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                        }
                    };
                    tokio::select! {
                        _ = cancellation.cancelled() => {
                            return shutdown_source_chain(chain, hook).await;
                        }
                        _ = drain => {}
                        _ = tokio::time::sleep(BARRIER_DRAIN_TIMEOUT) => {
                            if let Some(reporter) = &hook.checkpoint.failure_reporter {
                                let _ = reporter.send((
                                    Some(barrier.clone()),
                                    Error::Process(format!(
                                        "checkpoint barrier drain timed out with {} acknowledgements still in flight",
                                        tracker.blocking()
                                    )),
                                ));
                            }
                            // Abort the round: the barrier is consumed but not
                            // sealed and not forwarded, so no cut can persist
                            // positions ahead of acknowledgements still in
                            // flight (recovery would lose that window). The
                            // reported failure fails the round; the next round
                            // injects a fresh barrier once the pipeline drains.
                            continue;
                        }
                    }
                }
                let positions = tokio::select! {
                    _ = cancellation.cancelled() => {
                        return shutdown_source_chain(chain, hook).await;
                    }
                    positions = source.current_positions() => match positions {
                        Ok(positions) => positions,
                        Err(error) => {
                            // Fail the round closed: seeding the frontier with an
                            // empty vec would seal stale (or first-round empty)
                            // positions while the reported error races the report
                            // drain and can be lost. The barrier is consumed but
                            // not sealed and not forwarded, like the drain
                            // timeout, so no cut can persist positions this chain
                            // cannot vouch for.
                            if let Some(reporter) = &hook.checkpoint.failure_reporter {
                                let _ = reporter.send((Some(barrier.clone()), error));
                            }
                            continue;
                        }
                    },
                };
                let (watermark_ms, watermark_partitions) = hook
                    .event_time
                    .gate
                    .lock()
                    .await
                    .as_ref()
                    .map(|gate| (gate.watermark(), gate.watermark_positions()))
                    .unwrap_or((None, Vec::new()));
                // Seal the acknowledged cut before the barrier flows
                // downstream. The source loop is single-threaded: the cut's
                // positions and watermark are frozen at this instant and the
                // report cannot observe acknowledgements completing after
                // the seal. Pre-cut outputs with pending acknowledgements
                // stay outside the cut; recovery replays them from the
                // sealed positions.
                frontier.seed(&positions);
                let cut = frontier.seal(watermark_ms);
                // Capture the source chain's state before forwarding the
                // barrier. Forwarding first would let the next loop turn
                // around, process post-barrier input, and mutate the same
                // backend while a detached snapshot was still reading it.
                // The snapshot uses spawn_blocking internally, so this only
                // yields this source loop and does not block the async
                // runtime's worker threads.
                let state = match hook.checkpoint.state.clone() {
                    Some(backend) => tokio::select! {
                        _ = cancellation.cancelled() => {
                            return shutdown_source_chain(chain, hook).await;
                        }
                        state = super::barrier::snapshot_state(backend) => state,
                    },
                    None => Ok(crate::state::StateSnapshot::new(1, Vec::new())),
                };
                match state {
                    Ok(state) => {
                        tokio::select! {
                            _ = cancellation.cancelled() => {
                                return shutdown_source_chain(chain, hook).await;
                            }
                            result = send_downstream(
                                chain,
                                Envelope::Barrier(barrier.clone()),
                            ) => result?,
                        }
                        if let Some(reporter) = &hook.checkpoint.reporter {
                            let task_id = hook
                                .checkpoint
                                .task_id
                                .clone()
                                .unwrap_or_else(|| chain.entry_task_id().to_owned());
                            let _ = reporter.send(super::barrier::ChainSnapshot {
                                task_id: task_id.clone(),
                                barrier: barrier.clone(),
                                state,
                                source_positions: cut.positions,
                                watermark_ms: cut.watermark_ms,
                                watermark_partitions,
                            });
                        }
                    }
                    Err(error) => {
                        if let Some(reporter) = &hook.checkpoint.failure_reporter {
                            let _ = reporter.send((Some(barrier.clone()), error));
                        }
                        tokio::select! {
                            _ = cancellation.cancelled() => {
                                return shutdown_source_chain(chain, hook).await;
                            }
                            result = send_downstream(
                                chain,
                                Envelope::Barrier(barrier.clone()),
                            ) => result?,
                        }
                    }
                }
                continue;
            }
            _ = idle_tick.tick() => {
                // Idle tick: refresh held rows (idle partitions unblock the
                // watermark) and fire acks that are no longer deferred.
                // Kafka group assignment can become visible after connect;
                // discover it before refreshing so an idle physical
                // partition participates in the minimum even before its
                // first record arrives.
                if let Err(error) = seed_event_time_partitions(source, &event_gate, hook).await {
                    let _ = abort_event_time_held(&hook.event_time).await;
                    return Err(error);
                }
                // `refresh` is synchronous, but extracting its result first
                // lets us release the gate mutex before compensating held
                // acknowledgements on an error.  A connector/backend error
                // must not leave the source delivery permanently held.
                let decision_result = {
                    let mut guard = event_gate.lock().await;
                    match guard.as_mut() {
                        None => Ok(None),
                        Some(gate) => gate.refresh().map(Some),
                    }
                };
                let decision = match decision_result {
                    Ok(Some(decision)) => decision,
                    Ok(None) => continue,
                    Err(error) => {
                        let _ = abort_event_time_held(&hook.event_time).await;
                        return Err(error);
                    }
                };
                let (
                    ready,
                    ready_acks,
                    ready_invalid_timestamps,
                    dropped_acks,
                    watermark,
                    late_rows,
                    current_ready_start,
                ) = (
                    decision.ready,
                    decision.ready_acks,
                    decision.ready_invalid_timestamps,
                    decision.dropped_acks,
                    decision.watermark_ms,
                    decision.late_event_rows,
                    decision.current_ready_start,
                );
                dispatch_gate_outputs(
                    chain,
                    hook,
                    ready,
                    ready_acks,
                    ready_invalid_timestamps,
                    dropped_acks,
                    watermark,
                    late_rows,
                    true,
                    current_ready_start,
                )
                .await?;
                continue;
            }
            result = source.read() => match result {
                Ok(read) => read,
                Err(Error::EOF) => {
                    let (
                        ready,
                        ready_acks,
                        ready_invalid_timestamps,
                        dropped_acks,
                        watermark,
                        late_rows,
                        current_ready_start,
                    ) = {
                        let mut guard = event_gate.lock().await;
                        match guard.as_mut() {
                            None => (Vec::new(), Vec::new(), Vec::new(), Vec::new(), None, 0, None),
                            Some(gate) => {
                                let decision = gate.finish().await?;
                                (
                                    decision.ready,
                                    decision.ready_acks,
                                    decision.ready_invalid_timestamps,
                                    decision.dropped_acks,
                                    decision.watermark_ms,
                                    decision.late_event_rows,
                                    decision.current_ready_start,
                                )
                            }
                        }
                    };
                    dispatch_gate_outputs(
                        chain,
                        hook,
                        ready,
                        ready_acks,
                        ready_invalid_timestamps,
                        dropped_acks,
                        watermark,
                        late_rows,
                        true,
                        current_ready_start,
                    )
                    .await?;
                    // Preserve the explicit EOS contract for downstream
                    // vertices. Channel closure remains the fallback for
                    // consumers that only use bounded-source completion.
                    send_downstream(chain, Envelope::Eos).await?;
                    return Ok(());
                }
                // Inputs must classify a retryable receive loss as
                // `Disconnection`.  A plain `Connection` is also used for
                // permanent setup/state errors (for example an input that is
                // not connected), so retrying every Connection forever would
                // hide a broken Job and wedge shutdown.  Kafka and the other
                // reconnecting connectors normalize transient receive errors
                // to Disconnection before reaching this loop.
                // This three-way contract (EOF = graceful end of a bounded
                // source, Disconnection = reconnect, everything else =
                // fatal) is normative in
                // openspec/specs/connector-recovery-contract and pinned by
                // arkflow-plugin's connector_error_contract test.
                Err(Error::Disconnection) => {
                    if let Some(metrics) = &hook.metrics {
                        metrics
                            .input_errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    // Reconnect with the legacy backoff cadence.
                    loop {
                        let reconnect = tokio::select! {
                            _ = cancellation.cancelled() => {
                                return shutdown_source_chain(chain, hook).await;
                            }
                            reconnect = source.connect() => reconnect,
                        };
                        match reconnect {
                            Ok(()) => {
                                if let Some(metrics) = &hook.metrics {
                                    metrics.input_reconnects.fetch_add(
                                        1,
                                        std::sync::atomic::Ordering::Relaxed,
                                    );
                                }
                                break;
                            }
                            Err(error) => {
                                if let Some(metrics) = &hook.metrics {
                                    metrics.input_errors.fetch_add(
                                        1,
                                        std::sync::atomic::Ordering::Relaxed,
                                    );
                                }
                                tracing::warn!(%error, "source reconnect failed");
                                tokio::select! {
                                    _ = cancellation.cancelled() => {
                                        return shutdown_source_chain(chain, hook).await;
                                    }
                                    _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {}
                                }
                            }
                        }
                    }
                    continue;
                }
                Err(error) => {
                    if let Some(metrics) = &hook.metrics {
                        metrics
                            .input_errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    return Err(error);
                }
            },
        };
        let (batch, source_ack) = read;
        let event_time_enabled = event_gate.lock().await.is_some();
        if event_time_enabled {
            // A subscription-mode connector may only expose its complete
            // physical assignment after the first receive. Seed it before
            // observing this batch, otherwise a fast partition can advance a
            // tracker that has not yet included an idle sibling.
            if let Err(error) = seed_event_time_partitions(source, &event_gate, hook).await {
                let _ = source_ack.abort().await;
                return Err(error);
            }
        }
        if let Some(metrics) = &hook.metrics {
            use std::sync::atomic::Ordering;
            metrics.input_batches.fetch_add(1, Ordering::Relaxed);
            metrics
                .input_messages
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
        }
        let ack: Arc<dyn crate::input::Ack> =
            super::commit::TrackingAck::new(tracker.clone(), source_ack);
        // Structured-DLQ codec isolation: a codec built with `on_error: dlq`
        // carries bad messages as marker rows (`__arkflow_row_error`). Split
        // them off here and route the dead-letter part through the source
        // task's error edge, BEFORE the event-time gate or the processor
        // chain sees the batch. The two parts share one fan-out
        // acknowledgement, so the source cursor advances only after both the
        // main path and the DLQ sink confirm.
        let (maybe_batch, ack) =
            match split_codec_marker_rows(chain, batch, ack, hook.chain_metrics.as_ref()).await {
                Ok(split) => split,
                Err(error) => {
                    // split_codec_marker_rows aborted what it could; the
                    // delivery's acknowledgement was not committed, so replay
                    // covers the data under at-least-once.
                    return Err(error);
                }
            };
        let Some(batch) = maybe_batch else {
            // Every message of the delivery was dead-lettered; the main
            // branch is already settled.
            continue;
        };
        match event_time_enabled {
            false => {
                dispatch_data(
                    chain,
                    batch,
                    ack,
                    hook.metrics.as_ref(),
                    hook.chain_metrics.as_ref(),
                )
                .await?;
            }
            true => {
                let partitions =
                    match super::event_time_gate::split_by_physical_partition_for_source(
                        &batch,
                        hook.event_time.partition.unwrap_or(0),
                        Some(chain.entry_task_id()),
                    ) {
                        Ok(partitions) => partitions,
                        Err(error) => {
                            let _ = ack.abort().await;
                            return Err(error);
                        }
                    };
                let parent_ack = ack.clone();
                if partitions.is_empty() {
                    // Only an empty batch produces no partition slices: there
                    // is nothing to observe and nothing to lose, so settle the
                    // delivery. Leaving the tracking ack unsettled would park
                    // every later checkpoint drain at its timeout.
                    ack.ack().await?;
                    continue;
                }
                let child_acks = crate::input::fanout_ack(ack, partitions.len());
                let (
                    ready,
                    ready_acks,
                    ready_invalid_timestamps,
                    dropped_acks,
                    watermark,
                    late_rows,
                    current_ready_start,
                ) = {
                    let mut guard = event_gate.lock().await;
                    let gate = guard
                        .as_mut()
                        .expect("event-time gate disappeared while processing a source batch");
                    let decision_result = gate.observe_physical_partitioned_with_ack(
                        partitions
                            .into_iter()
                            .zip(child_acks)
                            .map(|((partition, slice), slice_ack)| (partition, slice, slice_ack))
                            .collect(),
                    );
                    drop(guard);
                    let decision = match decision_result {
                        Ok(decision) => decision,
                        Err(error) => {
                            let _ = abort_event_time_held(&hook.event_time).await;
                            let _ = parent_ack.abort().await;
                            return Err(error);
                        }
                    };
                    (
                        decision.ready,
                        decision.ready_acks,
                        decision.ready_invalid_timestamps,
                        decision.dropped_acks,
                        decision.watermark_ms,
                        decision.late_event_rows,
                        decision.current_ready_start,
                    )
                };
                dispatch_gate_outputs(
                    chain,
                    hook,
                    ready,
                    ready_acks,
                    ready_invalid_timestamps,
                    dropped_acks,
                    watermark,
                    late_rows,
                    true,
                    current_ready_start,
                )
                .await?;
            }
        }
    }
}

async fn seed_event_time_partitions(
    source: &Arc<dyn Input>,
    event_gate: &Arc<tokio::sync::Mutex<Option<super::event_time_gate::EventTimeGate>>>,
    hook: &ChainHooks,
) -> Result<(), Error> {
    let source_id = hook.checkpoint.task_id.as_deref().unwrap_or("source");
    let mut assigned = source
        .watermark_partitions()
        .await?
        .into_iter()
        .map(|partition| partition.with_source_identity(source_id))
        .collect::<Vec<_>>();
    if assigned.is_empty() {
        if let Some(partition) = hook.event_time.partition {
            assigned.push(crate::event_time::EventTimePartition::for_source(
                source_id, partition,
            ));
        }
    }
    if !assigned.is_empty() {
        let mut guard = event_gate.lock().await;
        if let Some(gate) = guard.as_mut() {
            gate.seed_partitions(&assigned);
        }
    }
    Ok(())
}

/// Dispatch one event-time gate decision without leaking acknowledgements when
/// a later ready slice or a dropped slice fails. A gate can split one source
/// delivery into several ready/held/dropped outcomes; returning on the first
/// error must still settle every outcome that will no longer be dispatched.
#[allow(clippy::too_many_arguments)]
async fn dispatch_gate_outputs(
    chain: &Chain,
    hook: &ChainHooks,
    ready: Vec<(crate::MessageBatchRef, crate::event_time::WindowAction)>,
    ready_acks: Vec<Arc<dyn Ack>>,
    ready_invalid_timestamps: Vec<bool>,
    dropped_acks: Vec<Arc<dyn Ack>>,
    watermark: Option<i64>,
    late_rows: u64,
    forward_watermark: bool,
    current_ready_start: Option<usize>,
) -> Result<(), Error> {
    record_watermark_lag(hook.metrics.as_deref(), chain.entry_task_id(), watermark);
    record_late_event_rows(hook.metrics.as_deref(), late_rows);

    if ready.len() != ready_acks.len() || ready.len() != ready_invalid_timestamps.len() {
        let error = Error::Process(format!(
            "event-time gate returned mismatched output vectors: ready={}, acks={}, invalid={}",
            ready.len(),
            ready_acks.len(),
            ready_invalid_timestamps.len()
        ));
        let mut acknowledgements = ready_acks;
        acknowledgements.extend(dropped_acks);
        let _ = abort_event_time_held(&hook.event_time).await;
        return Err(error_after_ack_abort(error, acknowledgements).await);
    }

    let dynamic_session = chain
        .window_timings
        .iter()
        .any(|timing| matches!(timing, super::event_time_gate::WindowTiming::Session { .. }));
    let current_ready_start = dynamic_session.then_some(current_ready_start).flatten();
    let mut watermark_forwarded = false;
    let mut ready = ready
        .into_iter()
        .zip(ready_acks)
        .zip(ready_invalid_timestamps);
    let mut published = Vec::new();
    let mut ready_index = 0;
    while let Some((((batch, action), ack), invalid_timestamp)) = ready.next() {
        let current_ack = ack.clone();
        if current_ready_start == Some(ready_index) {
            if let Some(watermark) = watermark {
                if let Err(error) = send_downstream(chain, Envelope::Watermark(watermark)).await {
                    let mut acknowledgements = std::mem::take(&mut published);
                    acknowledgements.push(current_ack);
                    acknowledgements.extend(ready.map(|((_, ack), _)| ack));
                    acknowledgements.extend(dropped_acks);
                    let _ = abort_event_time_held(&hook.event_time).await;
                    return Err(error_after_ack_abort(error, acknowledgements).await);
                }
                watermark_forwarded = true;
            }
        }
        if let Err(error) = dispatch_gated(chain, hook, batch, action, ack, invalid_timestamp).await
        {
            // `dispatch_gated` owns the current acknowledgement on every
            // failure path. Compensate already-published outcomes as well as
            // aborting outcomes that have not reached a downstream consumer;
            // an earlier invalid/drop outcome may already have completed the
            // fan-out parent before a later slice failed.
            let mut acknowledgements = std::mem::take(&mut published);
            acknowledgements.extend(ready.map(|((_, ack), _)| ack));
            acknowledgements.extend(dropped_acks);
            let _ = abort_event_time_held(&hook.event_time).await;
            return Err(error_after_ack_abort(error, acknowledgements).await);
        }
        published.push(current_ack);
        ready_index += 1;
    }

    // A current source batch may contain only Drop/Route outcomes. There is no
    // ready slice at which to insert the control envelope, but a dynamic
    // Session still needs its latest watermark before the next data delivery.
    if current_ready_start == Some(ready_index) {
        if let Some(watermark) = watermark {
            if let Err(error) = send_downstream(chain, Envelope::Watermark(watermark)).await {
                let mut acknowledgements = std::mem::take(&mut published);
                acknowledgements.extend(dropped_acks);
                let _ = abort_event_time_held(&hook.event_time).await;
                return Err(error_after_ack_abort(error, acknowledgements).await);
            }
            watermark_forwarded = true;
        }
    }

    let mut dropped = dropped_acks.into_iter();
    let mut dropped_published = Vec::new();
    while let Some(ack) = dropped.next() {
        let current_ack = ack.clone();
        if let Err(error) = ack.ack().await {
            let mut acknowledgements = std::mem::take(&mut published);
            acknowledgements.extend(std::mem::take(&mut dropped_published));
            acknowledgements.push(current_ack);
            acknowledgements.extend(dropped);
            let _ = abort_event_time_held(&hook.event_time).await;
            return Err(error_after_ack_abort(error, acknowledgements).await);
        }
        dropped_published.push(current_ack);
    }

    if forward_watermark && !watermark_forwarded {
        if let Some(watermark) = watermark {
            if let Err(error) = send_downstream(chain, Envelope::Watermark(watermark)).await {
                let mut acknowledgements = std::mem::take(&mut published);
                acknowledgements.extend(dropped_published);
                let _ = abort_event_time_held(&hook.event_time).await;
                return Err(error_after_ack_abort(error, acknowledgements).await);
            }
        }
    }
    Ok(())
}

/// Abort deliveries that are still retained by the source event-time gate
/// after a refresh or downstream dispatch failure.  The gate lock is released
/// before awaiting acknowledgement futures so cleanup cannot deadlock with a
/// connector or operator that needs another runtime lock.
async fn abort_event_time_held(event_time: &EventTimeBinding) -> Result<(), Error> {
    let held = {
        let mut guard = event_time.gate.lock().await;
        guard
            .as_mut()
            .map(|gate| gate.take_held_acknowledgements())
            .unwrap_or_default()
    };
    let mut first_error = None;
    for ack in held.into_iter().rev() {
        if let Err(error) = ack.abort().await {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn shutdown_source_chain(chain: &Chain, hook: &ChainHooks) -> Result<(), Error> {
    let (ready, ready_acks, ready_invalid_timestamps, dropped_acks, late_rows, current_ready_start) = {
        let mut guard = hook.event_time.gate.lock().await;
        match guard.as_mut() {
            Some(gate) => match gate.finish().await {
                Ok(decision) => (
                    decision.ready,
                    decision.ready_acks,
                    decision.ready_invalid_timestamps,
                    decision.dropped_acks,
                    decision.late_event_rows,
                    decision.current_ready_start,
                ),
                Err(error) => {
                    tracing::debug!(%error, task = chain.entry_task_id(), "failed to flush source event-time gate during cancellation");
                    (Vec::new(), Vec::new(), Vec::new(), Vec::new(), 0, None)
                }
            },
            None => (Vec::new(), Vec::new(), Vec::new(), Vec::new(), 0, None),
        }
    };
    if let Err(error) = dispatch_gate_outputs(
        chain,
        hook,
        ready,
        ready_acks,
        ready_invalid_timestamps,
        dropped_acks,
        None,
        late_rows,
        false,
        current_ready_start,
    )
    .await
    {
        tracing::debug!(%error, task = chain.entry_task_id(), "discarding source output during cancellation");
    }
    if let Err(error) = send_downstream(chain, Envelope::Eos).await {
        tracing::debug!(%error, task = chain.entry_task_id(), "downstream already closed during source cancellation");
    }
    Ok(())
}

// A remote abort is best effort: an unavailable peer must not keep a
// cancelled kernel alive. Not sending an abort never acknowledges data.
const REMOTE_SHUTDOWN_RECEIPT_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

async fn abort_shutdown_envelope(
    chain: &Chain,
    envelope: Envelope,
    deadline: Option<tokio::time::Instant>,
) {
    let Envelope::Data(_, ack) = envelope else {
        return;
    };
    let result = match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, ack.abort()).await {
            Ok(result) => result,
            Err(_) => {
                tracing::debug!(
                    task = chain.entry_task_id(),
                    "remote abort receipt deadline expired; data stays unacknowledged"
                );
                return;
            }
        },
        None => ack.abort().await,
    };
    if let Err(error) = result {
        tracing::debug!(
            %error,
            task = chain.entry_task_id(),
            "failed to abort queued data during cancellation"
        );
    }
}

async fn shutdown_interior_chain(
    chain: &Chain,
    pool: Option<ProcessorWorkerPool>,
) -> Result<(), Error> {
    // Stop and join every worker before flushing or closing the processors.
    // A detached worker must never publish into a chain whose processors are
    // already being torn down.
    if let Some(pool) = pool {
        if let Err(error) = pool.cancel_and_join().await {
            tracing::debug!(
                %error,
                task = chain.entry_task_id(),
                "processor worker failed during cancellation"
            );
        }
    }
    // Local producers share the cancellation token and close their senders.
    // Drain them as before so their staged state and WAL acks are aborted.
    let first_remote = chain.first_remote_input.unwrap_or(chain.inputs.len());
    for receiver in &chain.inputs[..first_remote] {
        while let Ok(envelope) = receiver.recv_async().await {
            abort_shutdown_envelope(chain, envelope, None).await;
        }
    }
    // Remote senders are owned by the network manager and can outlive this
    // kernel (including while reconnecting). Waiting for their channel to
    // close would prevent the kernel from finishing and its routes from
    // being removed. Abort only the local queue at this cancellation cut;
    // later arrivals are never processed or acknowledged and are replayable
    // by durable upstreams. Keep one receipt budget even with many inputs.
    let deadline = tokio::time::Instant::now() + REMOTE_SHUTDOWN_RECEIPT_BUDGET;
    for receiver in &chain.inputs[first_remote..] {
        for _ in 0..receiver.len() {
            let Ok(envelope) = receiver.try_recv() else {
                break;
            };
            abort_shutdown_envelope(chain, envelope, Some(deadline)).await;
        }
    }
    if let Err(error) = finish_chain(chain).await {
        tracing::debug!(%error, task = chain.entry_task_id(), "failed to flush chain during cancellation");
        let _ = send_downstream(chain, Envelope::Eos).await;
    }
    Ok(())
}

fn record_watermark_lag(
    metrics: Option<&crate::runtime::RuntimeMetrics>,
    source: &str,
    watermark: Option<i64>,
) {
    let Some(watermark) = watermark else { return };
    let now = crate::state::now_ms() as i64;
    let lag = now.saturating_sub(watermark).max(0);
    if let Some(metrics) = metrics {
        metrics.kernel.record_watermark_lag(source, lag);
    }
}

fn record_late_event_rows(metrics: Option<&crate::runtime::RuntimeMetrics>, rows: u64) {
    if rows == 0 {
        return;
    }
    if let Some(metrics) = metrics {
        metrics
            .kernel
            .late_events
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Dispatch one gated batch slice according to its window action. Route and
/// Update forward with their marker columns attached (legacy semantics);
/// Emit/Hold-equivalent rows flow through the chain normally.
async fn dispatch_gated(
    chain: &Chain,
    hook: &ChainHooks,
    batch: crate::MessageBatchRef,
    action: crate::event_time::WindowAction,
    ack: Arc<dyn crate::input::Ack>,
    invalid_timestamp: bool,
) -> Result<(), Error> {
    if action == crate::event_time::WindowAction::Route {
        let last_task = chain.task_ids.last().map(String::as_str).unwrap_or("");
        if let Some(targets) = chain.late_event_outputs.get(last_task) {
            let batch = if invalid_timestamp {
                match mark_event_batch(batch, "__arkflow_invalid_timestamp_route") {
                    Ok(batch) => batch,
                    Err(error) => return Err(error_after_ack_abort(error, vec![ack]).await),
                }
            } else {
                batch
            };
            let batch = match mark_event_batch(batch, "__arkflow_late_event_route") {
                Ok(batch) => batch,
                Err(error) => return Err(error_after_ack_abort(error, vec![ack]).await),
            };
            return send_to_targets(Some(targets), Envelope::Data(batch, ack), true).await;
        }
        // An invalid timestamp cannot be admitted to a window. If the route
        // target is absent, acknowledge and drop it rather than sending an
        // impossible update through the main path.
        if invalid_timestamp {
            return match ack.ack().await {
                Ok(()) => Ok(()),
                Err(error) => Err(error_after_ack_abort(error, vec![ack]).await),
            };
        }
        // A valid late row without a declared route target remains on the
        // main path as an Update for backwards compatibility.
        let batch = match mark_event_batch(batch, "__arkflow_late_event_update") {
            Ok(batch) => batch,
            Err(error) => return Err(error_after_ack_abort(error, vec![ack]).await),
        };
        return dispatch_data(
            chain,
            batch,
            ack,
            hook.metrics.as_ref(),
            hook.chain_metrics.as_ref(),
        )
        .await;
    }
    let batch = match action {
        crate::event_time::WindowAction::Update => {
            match mark_event_batch(batch, "__arkflow_late_event_update") {
                Ok(batch) => batch,
                Err(error) => return Err(error_after_ack_abort(error, vec![ack]).await),
            }
        }
        _ => batch,
    };
    let ack_for_error = ack.clone();
    match dispatch_data(
        chain,
        batch,
        ack,
        hook.metrics.as_ref(),
        hook.chain_metrics.as_ref(),
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = ack_for_error.abort().await;
            Err(error)
        }
    }
}

/// Attach a boolean marker column to a batch (late-event routing metadata).
fn mark_event_batch(
    batch: crate::MessageBatchRef,
    marker: &str,
) -> Result<crate::MessageBatchRef, Error> {
    use datafusion::arrow::array::{ArrayRef, BooleanArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    if batch.record_batch().column_by_name(marker).is_some() {
        return Ok(batch);
    }
    let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
    let mut columns = batch.columns().to_vec();
    fields.push(Arc::new(Field::new(marker, DataType::Boolean, false)));
    columns.push(Arc::new(BooleanArray::from(vec![true; batch.len()])) as ArrayRef);
    let marked_schema = Schema::new_with_metadata(fields, batch.schema().metadata().clone());
    let marked = RecordBatch::try_new(Arc::new(marked_schema), columns)
        .map_err(|error| Error::Process(format!("mark late event batch: {error}")))?;
    let mut marked = crate::MessageBatch::new_arrow(marked);
    marked.set_input_name(batch.get_input_name());
    Ok(Arc::new(marked))
}

/// Interior/sink chain: consume inbound channels. Barriers align across the
/// chain's inputs (`Aligner`), snapshot the chain's state, and flow onward.
async fn run_interior_chain(
    chain: &Chain,
    hook: &ChainHooks,
    cancellation: &CancellationToken,
) -> Result<(), Error> {
    let mut pool = ProcessorWorkerPool::start(chain, hook, cancellation);
    let result = run_interior_chain_loop(chain, hook, cancellation, &mut pool).await;
    if let Err(error) = result {
        // Every error path, including a timer, receiver, barrier, or pool
        // submission failure, must stop the workers before the caller closes
        // the chain's processors. The loop consumes the pool only on normal
        // EOS/cancellation paths, so it remains available here for cleanup.
        if let Some(pool) = pool.take() {
            if let Err(cleanup_error) = pool.cancel_and_join().await {
                tracing::debug!(
                    %cleanup_error,
                    task = chain.entry_task_id(),
                    "processor worker cleanup failed after chain error"
                );
            }
        }
        Err(error)
    } else {
        result
    }
}

async fn run_interior_chain_loop(
    chain: &Chain,
    hook: &ChainHooks,
    cancellation: &CancellationToken,
    pool: &mut Option<ProcessorWorkerPool>,
) -> Result<(), Error> {
    let mut readers = FuturesUnordered::new();
    for (index, receiver) in chain.inputs.iter().enumerate() {
        readers.push(recv_envelope(index, receiver.clone()));
    }
    // Alignment buffering shares one bound across the vertex's inputs. Remote
    // inputs add an RTT-sized in-flight window each, so scale the bound with
    // the input count instead of letting a wide fan-in starve each edge's
    // share and trip checkpoint rounds on slow networks.
    let alignment_bound = 1024usize.max(512 * chain.inputs.len());
    let mut aligner = super::barrier::Aligner::new(chain.inputs.len(), alignment_bound);
    let mut ended_inputs = BTreeSet::new();
    // Watermarks arriving on different input edges represent independent
    // progress. Keep one value per edge and only forward the minimum once
    // every active input has reported; using the latest/max value would let a
    // fast partition close a window while a lagging partition can still
    // deliver data for it.
    // (watermark, last arrival) per input edge; the arrival instant drives
    // idle exclusion in `effective_watermark`.
    let mut upstream_watermarks = BTreeMap::<usize, (i64, std::time::Instant)>::new();
    let chain_started = std::time::Instant::now();
    // Last watermark forwarded downstream; clamps re-joining inputs so the
    // downstream frontier stays monotonic.
    let mut last_forwarded_watermark: Option<i64> = None;
    let mut idle_tick = tokio::time::interval(std::time::Duration::from_millis(100));
    idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Bounded, ordered processor worker pool (`pipeline.thread_num`): data
    // deliveries fan out to N workers while the chain's control flow
    // (barriers, watermarks, EOS, ticks) stays in this loop. A reorder
    // collector preserves per-delivery output order.
    // The window operator counts its own session-late/invalid rows (the
    // source gate cannot classify them); surface the counter's delta into
    // the kernel `late_events` metric every iteration (best-effort).
    let window_late_rows = chain.window_late_event_rows.clone();
    let mut surfaced_late_rows = window_late_rows.as_ref().map_or(0, |counter| {
        counter.load(std::sync::atomic::Ordering::Relaxed)
    });
    loop {
        if let Some(counter) = &window_late_rows {
            let current = counter.load(std::sync::atomic::Ordering::Relaxed);
            let delta = current.saturating_sub(surfaced_late_rows);
            if delta > 0 {
                surfaced_late_rows = current;
                record_late_event_rows(hook.metrics.as_deref(), delta);
            }
        }
        let read = tokio::select! {
            _ = cancellation.cancelled() => {
                return finish_interior_after_envelope(
                    chain, pool.take(), &mut aligner, Vec::new(), ChainEnd::Cancelled,
                ).await;
            }
            _ = idle_tick.tick() => {
                // The tick is a control event that can generate data; fence
                // the pool first so tick output cannot overtake deliveries
                // the workers are still publishing (same discipline as the
                // barrier and watermark paths). A cancellation that races
                // the fence must surface as the clean shutdown path, not as
                // a chain failure (a SIGTERM would otherwise be recorded as
                // StreamState::Failed depending on tick timing).
                if let Some(pool_ref) = pool.as_ref() {
                    if let Err(error) = pool_ref.flush().await {
                        if cancellation.is_cancelled() {
                            let pool = pool.take();
                            return shutdown_interior_chain(chain, pool).await;
                        }
                        return Err(error);
                    }
                }
                tick_chain(chain).await?;
                continue;
            }
            failure = async {
                match pool.as_ref() {
                    Some(pool) => pool.fail().await,
                    None => std::future::pending().await,
                }
            } => {
                // A pool that exits because the chain is shutting down is not
                // a failure: `cancel_and_join` cancels the pool, its workers
                // and collector drop the failure channel, and the disconnect
                // must not be reported as a fault (the same judgement the tick
                // arm above makes). Only a disconnect while the chain is still
                // running is the silent-death case.
                if cancellation.is_cancelled() {
                    let pool = pool.take();
                    return shutdown_interior_chain(chain, pool).await;
                }
                if let Some(pool) = pool.take() {
                    let _ = pool.cancel_and_join().await;
                }
                return Err(failure);
            }
            read = readers.next() => read,
        };
        let Some((index, read)) = read else {
            // All input channels closed: end of stream. Drain the worker
            // pool first so its outputs precede the terminal flush.
            if let Some(pool) = pool.take() {
                pool.drain().await?;
            }
            finish_chain(chain).await?;
            return Ok(());
        };
        let envelope = match read {
            Ok(envelope) => envelope,
            Err(Error::InputChannelClosed) => {
                // Producer dropped its sender: end-of-stream for this channel.
                // Treat closure as an explicit EOS so processors flush and
                // downstream sinks observe the same terminal ordering as a
                // source that returned Envelope::Eos. Keep polling the
                // remaining channels for a multi-input vertex.
                match aligner.observe(index, Envelope::Eos) {
                    Ok(Some(barrier)) => {
                        if handle_completed_barrier(
                            chain,
                            hook,
                            barrier,
                            &mut aligner,
                            &mut ended_inputs,
                            pool,
                            &mut upstream_watermarks,
                            chain_started,
                            &mut last_forwarded_watermark,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                    }
                    Ok(None) => {
                        if let Some(envelope) = aligner.take_passthrough() {
                            if let Some(reason) = handle_envelope(
                                chain,
                                hook,
                                index,
                                envelope,
                                &mut ended_inputs,
                                pool.as_ref(),
                                &mut upstream_watermarks,
                                chain_started,
                                &mut last_forwarded_watermark,
                            )
                            .await?
                            {
                                return finish_interior_after_envelope(
                                    chain,
                                    pool.take(),
                                    &mut aligner,
                                    Vec::new(),
                                    reason,
                                )
                                .await;
                            }
                        }
                    }
                    Err(error) => return Err(error),
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        // Barrier alignment: hold data back until every input delivered the
        // current barrier. Single-input chains pass straight through because
        // the aligner completes immediately; multi-input chains buffer other
        // inputs' data until the last barrier arrives.
        match aligner.observe(index, envelope) {
            Ok(Some(barrier)) => {
                if handle_completed_barrier(
                    chain,
                    hook,
                    barrier,
                    &mut aligner,
                    &mut ended_inputs,
                    pool,
                    &mut upstream_watermarks,
                    chain_started,
                    &mut last_forwarded_watermark,
                )
                .await?
                {
                    return Ok(());
                }
            }
            Ok(None) => {
                // The aligner may have parked a pass-through envelope even
                // while alignment is in progress: pre-barrier data from an
                // input whose own barrier has not arrived must be processed
                // before the snapshot. Post-barrier data is retained inside
                // the aligner and `take_passthrough` returns None.
                if let Some(envelope) = aligner.take_passthrough() {
                    if let Some(reason) = handle_envelope(
                        chain,
                        hook,
                        index,
                        envelope,
                        &mut ended_inputs,
                        pool.as_ref(),
                        &mut upstream_watermarks,
                        chain_started,
                        &mut last_forwarded_watermark,
                    )
                    .await?
                    {
                        return finish_interior_after_envelope(
                            chain,
                            pool.take(),
                            &mut aligner,
                            Vec::new(),
                            reason,
                        )
                        .await;
                    }
                }
            }
            Err(error) => {
                // Alignment overflow: release what was buffered and keep the
                // data flowing; the barrier round fails upstream.
                if let Some(reporter) = &hook.checkpoint.failure_reporter {
                    let _ = reporter
                        .send((aligner.failed_barrier(), Error::Process(error.to_string())));
                }
                if let Some(pool) = pool.as_ref() {
                    pool.flush().await?;
                }
                let mut released = aligner.release().into_iter();
                while let Some((buffered_index, buffered)) = released.next() {
                    if let Some(reason) = handle_envelope(
                        chain,
                        hook,
                        buffered_index,
                        buffered,
                        &mut ended_inputs,
                        pool.as_ref(),
                        &mut upstream_watermarks,
                        chain_started,
                        &mut last_forwarded_watermark,
                    )
                    .await?
                    {
                        return finish_interior_after_envelope(
                            chain,
                            pool.take(),
                            &mut aligner,
                            released.collect(),
                            reason,
                        )
                        .await;
                    }
                }
                tracing::warn!(%error, "barrier alignment overflowed");
            }
        }
        // Restart the reader for the channel just drained so the channel
        // stays continuously polled.
        if !ended_inputs.contains(&index) {
            if let Some(receiver) = chain.inputs.get(index) {
                readers.push(recv_envelope(index, receiver.clone()));
            }
        }
    }
}

/// Extract a printable message from a caught panic payload.
pub(crate) fn panic_payload(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Finish one aligned barrier before releasing post-barrier envelopes. EOS is
/// allowed to be part of the released buffer when a bounded input ended while
/// another input was still aligning the barrier.
/// Build the `chain.barrier` span for one aligned barrier. When the barrier
/// carries a remote trace context (cross-node propagation), the span parents
/// to it so a trace continues across the hop instead of re-rooting per node.
fn barrier_span(chain: &Chain, barrier: &crate::checkpoint::CheckpointBarrier) -> tracing::Span {
    let span = tracing::info_span!(
        "chain.barrier",
        task = chain.entry_task_id(),
        checkpoint_id = %barrier.checkpoint_id,
        generation = barrier.generation,
    );
    if let Some(trace_context) = &barrier.trace_context {
        if let Some(remote_context) = super::remote::extract_trace_context(trace_context) {
            use tracing_opentelemetry::OpenTelemetrySpanExt as _;
            // Telemetry-only: a failed parent link never affects the barrier.
            if let Err(e) = span.set_parent(remote_context) {
                tracing::debug!("barrier span remote parent not applied: {e}");
            }
        }
    }
    span
}

#[allow(clippy::too_many_arguments)]
async fn handle_completed_barrier(
    chain: &Chain,
    hook: &ChainHooks,
    barrier: crate::checkpoint::CheckpointBarrier,
    aligner: &mut super::barrier::Aligner,
    ended_inputs: &mut BTreeSet<usize>,
    pool: &mut Option<ProcessorWorkerPool>,
    upstream_watermarks: &mut BTreeMap<usize, (i64, std::time::Instant)>,
    chain_started: std::time::Instant,
    last_forwarded_watermark: &mut Option<i64>,
) -> Result<bool, Error> {
    let span = barrier_span(chain, &barrier);
    return async move {
        handle_completed_barrier_inner(
            chain,
            hook,
            barrier,
            aligner,
            ended_inputs,
            pool,
            upstream_watermarks,
            chain_started,
            last_forwarded_watermark,
        )
        .await
    }
    .instrument(span)
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_completed_barrier_inner(
    chain: &Chain,
    hook: &ChainHooks,
    barrier: crate::checkpoint::CheckpointBarrier,
    aligner: &mut super::barrier::Aligner,
    ended_inputs: &mut BTreeSet<usize>,
    pool: &mut Option<ProcessorWorkerPool>,
    upstream_watermarks: &mut BTreeMap<usize, (i64, std::time::Instant)>,
    chain_started: std::time::Instant,
    last_forwarded_watermark: &mut Option<i64>,
) -> Result<bool, Error> {
    // A barrier is a control fence for the data submitted before it. Do not
    // snapshot or forward it while a worker can still publish pre-barrier
    // output.
    if let Some(pool) = pool.as_ref() {
        pool.flush().await?;
    }
    // Capture the committed state epoch BEFORE releasing buffered post-barrier
    // data. The snapshot therefore cannot observe a mutation from after this
    // barrier's cut.
    let state = match hook.checkpoint.state.clone() {
        Some(backend) => super::barrier::snapshot_state(backend).await,
        None => Ok(crate::state::StateSnapshot::new(1, Vec::new())),
    };
    match state {
        Ok(state) => {
            send_downstream(chain, Envelope::Barrier(barrier.clone())).await?;
            if let Some(reporter) = &hook.checkpoint.reporter {
                let task_id = hook
                    .checkpoint
                    .task_id
                    .clone()
                    .unwrap_or_else(|| chain.entry_task_id().to_owned());
                let _ = reporter.send(super::barrier::ChainSnapshot {
                    task_id: task_id.clone(),
                    barrier: barrier.clone(),
                    state,
                    source_positions: Vec::new(),
                    watermark_ms: None,
                    watermark_partitions: Vec::new(),
                });
            }
        }
        Err(error) => {
            if let Some(reporter) = &hook.checkpoint.failure_reporter {
                let _ = reporter.send((Some(barrier.clone()), error));
            }
            send_downstream(chain, Envelope::Barrier(barrier.clone())).await?;
        }
    }
    let mut released = aligner.release().into_iter();
    while let Some((buffered_index, buffered)) = released.next() {
        if let Some(reason) = handle_envelope(
            chain,
            hook,
            buffered_index,
            buffered,
            ended_inputs,
            pool.as_ref(),
            upstream_watermarks,
            chain_started,
            last_forwarded_watermark,
        )
        .await?
        {
            finish_interior_after_envelope(chain, pool.take(), aligner, released.collect(), reason)
                .await?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Append the join input-side tag column (`__meta_input_index`) to a batch.
fn tag_input_index(
    batch: datafusion::arrow::record_batch::RecordBatch,
    input_index: u32,
) -> Result<datafusion::arrow::record_batch::RecordBatch, Error> {
    use datafusion::arrow::array::UInt32Array;
    let schema = batch.schema();
    if schema
        .index_of(crate::executor::join::META_INPUT_INDEX)
        .is_ok()
    {
        return Ok(batch);
    }
    let mut fields: Vec<datafusion::arrow::datatypes::Field> =
        schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(datafusion::arrow::datatypes::Field::new(
        crate::executor::join::META_INPUT_INDEX,
        datafusion::arrow::datatypes::DataType::UInt32,
        false,
    ));
    let mut columns = batch.columns().to_vec();
    columns.push(std::sync::Arc::new(UInt32Array::from(vec![
        input_index;
        batch.num_rows()
    ])));
    datafusion::arrow::record_batch::RecordBatch::try_new(
        std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
        columns,
    )
    .map_err(|error| Error::Process(format!("failed to tag join input index: {error}")))
}

/// How long an input may go without emitting a watermark before it is
/// excluded from the multi-input watermark frontier. Generous by design:
/// normal watermark cadences are seconds, so only genuinely silent sources
/// (e.g. processing-time inputs mixed into an event-time fan-in) hit it.
/// Excluding them keeps watermark-driven progress — gate releases, window
/// firing, state cleanup — from freezing forever; their late rows follow the
/// configured late policy when they resume.
const WATERMARK_INPUT_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// The downstream watermark frontier never moves backwards: a re-joining
/// idle input can carry a stale value, and downstream consumers (window
/// firing, state cleanup) assume monotonicity.
fn clamp_forwarded_watermark(previous: Option<i64>, candidate: i64) -> i64 {
    previous.map_or(candidate, |last| last.max(candidate))
}

/// The effective watermark across a vertex's inputs: the minimum over every
/// active input that reported recently, or `None` while some recently-active
/// input has never reported. Inputs idle longer than `idle_timeout` (never
/// reported counts from `started`) and ended inputs are excluded, mirroring
/// the upstream contract but bounded in time.
fn effective_watermark(
    watermarks: &BTreeMap<usize, (i64, std::time::Instant)>,
    ended_inputs: &BTreeSet<usize>,
    input_count: usize,
    now: std::time::Instant,
    started: std::time::Instant,
    idle_timeout: std::time::Duration,
) -> Option<i64> {
    let mut minimum = None;
    for index in 0..input_count {
        if ended_inputs.contains(&index) {
            continue;
        }
        let last_arrival = watermarks
            .get(&index)
            .map(|(_, arrived)| *arrived)
            .unwrap_or(started);
        if now.duration_since(last_arrival) > idle_timeout {
            continue; // idle: outside both the gate and the minimum
        }
        let Some((watermark, _)) = watermarks.get(&index) else {
            return None; // recently active but has not reported yet
        };
        let watermark = *watermark;
        minimum = Some(minimum.map_or(watermark, |current: i64| current.min(watermark)));
    }
    minimum
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChainEnd {
    Eos,
    Cancelled,
}

/// A normal final EOS drains already submitted work. Cancellation is instead
/// a replayable cut: settle data still parked by the aligner (including the
/// tail of a previously released buffer) before the shared shutdown path.
async fn finish_interior_after_envelope(
    chain: &Chain,
    pool: Option<ProcessorWorkerPool>,
    aligner: &mut super::barrier::Aligner,
    released: Vec<(usize, Envelope)>,
    reason: ChainEnd,
) -> Result<(), Error> {
    match reason {
        ChainEnd::Eos => {
            if let Some(pool) = pool {
                pool.drain().await?;
            }
            finish_chain(chain).await
        }
        ChainEnd::Cancelled => {
            let receipt_deadline = tokio::time::Instant::now() + REMOTE_SHUTDOWN_RECEIPT_BUDGET;
            for (index, envelope) in released.into_iter().chain(aligner.release()) {
                let deadline = chain
                    .first_remote_input
                    .filter(|start| index >= *start)
                    .map(|_| receipt_deadline);
                abort_shutdown_envelope(chain, envelope, deadline).await;
            }
            if let Some(Envelope::Data(_, ack)) = aligner.take_passthrough() {
                let _ = ack.abort().await;
            }
            shutdown_interior_chain(chain, pool).await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_envelope(
    chain: &Chain,
    hook: &ChainHooks,
    input_index: usize,
    envelope: Envelope,
    ended_inputs: &mut BTreeSet<usize>,
    pool: Option<&ProcessorWorkerPool>,
    upstream_watermarks: &mut BTreeMap<usize, (i64, std::time::Instant)>,
    chain_started: std::time::Instant,
    last_forwarded_watermark: &mut Option<i64>,
) -> Result<Option<ChainEnd>, Error> {
    match envelope {
        Envelope::Data(batch, ack) => {
            // Join chains consume multiple inbound edges through one
            // processor; tag the batch with its input index (0 = left,
            // 1 = right) so the join operator can tell the sides apart.
            let batch = if chain.tags_input_index {
                std::sync::Arc::new(crate::MessageBatch::new_arrow(tag_input_index(
                    batch.record_batch().clone(),
                    input_index as u32,
                )?))
            } else {
                batch
            };
            if let Some(pool) = pool {
                // The pool owns this delivery's processing; ordering and
                // backpressure are the pool's contract.
                let abort_ack = ack.clone();
                if let Err(error) = pool.submit((batch, ack)).await {
                    // `send_async` consumes the delivery before reporting a
                    // closed queue.  The pool cannot process it after that
                    // point, so settle its source/journal acknowledgement
                    // explicitly instead of leaking a fan-out parent or a
                    // staged state transaction.
                    let _ = abort_ack.abort().await;
                    return Err(error);
                }
            } else {
                dispatch_data(
                    chain,
                    batch,
                    ack,
                    hook.metrics.as_ref(),
                    hook.chain_metrics.as_ref(),
                )
                .await?;
            }
            Ok(None)
        }
        Envelope::Barrier(_) => {
            // Barrier handling lands with the checkpoint task; forward
            // transparently so ordering is preserved. The span keeps a
            // passthrough barrier on the remote trace it arrived with.
            let span = match &envelope {
                Envelope::Barrier(barrier) => barrier_span(chain, barrier),
                _ => tracing::Span::none(),
            };
            async {
                if let Some(pool) = pool {
                    pool.flush().await?;
                }
                send_downstream(chain, envelope).await?;
                Ok(None)
            }
            .instrument(span)
            .await
        }
        Envelope::Eos | Envelope::Watermark(_) => {
            let ended = if let Envelope::Watermark(watermark) = envelope {
                upstream_watermarks.insert(input_index, (watermark, std::time::Instant::now()));
                false
            } else {
                ended_inputs.insert(input_index);
                upstream_watermarks.remove(&input_index);
                if ended_inputs.len() == chain.inputs.len() {
                    return Ok(Some(ChainEnd::Eos));
                }
                // Removing a slow or silent input can unblock a watermark already
                // reported by a sibling. The sibling need not send another one.
                true
            };
            // Every still-active, non-idle input must have reported before
            // the first aggregate fires; subsequent values use the slowest
            // such input's progress. Ended inputs were removed above, and an
            // input idle beyond WATERMARK_INPUT_IDLE_TIMEOUT is excluded so a
            // source that never emits watermarks cannot freeze
            // watermark-driven progress forever.
            let Some(candidate) = effective_watermark(
                upstream_watermarks,
                ended_inputs,
                chain.inputs.len(),
                std::time::Instant::now(),
                chain_started,
                WATERMARK_INPUT_IDLE_TIMEOUT,
            ) else {
                return Ok(None);
            };
            // A re-joining idle input can carry a stale value; never move
            // the downstream frontier backwards.
            let watermark = clamp_forwarded_watermark(*last_forwarded_watermark, candidate);
            if ended && *last_forwarded_watermark == Some(watermark) {
                return Ok(None); // EOS did not advance the frontier.
            }
            if let Some(pool) = pool {
                // Watermarks must not overtake data already accepted by the
                // worker pool.
                if ended {
                    if !pool.flush_until_cancelled().await? {
                        return Ok(Some(ChainEnd::Cancelled));
                    }
                } else {
                    pool.flush().await?;
                }
            }
            *last_forwarded_watermark = Some(watermark);
            dispatch_watermark(chain, watermark).await?;
            send_downstream(chain, Envelope::Watermark(watermark)).await?;
            Ok(None)
        }
    }
}

/// One data delivery submitted to a worker pool.
type PoolDelivery = (crate::MessageBatchRef, Arc<dyn crate::input::Ack>);

/// Bounded, ordered, cancellable processor worker pool for one chain.
/// Present only when the chain's configured concurrency exceeds 1; the data
/// path otherwise stays on the chain's single event loop.
struct ProcessorWorkerPool {
    work: flume::Sender<(u64, PoolDelivery)>,
    pending_work: flume::Receiver<(u64, PoolDelivery)>,
    failure: flume::Receiver<Error>,
    submitted: std::sync::atomic::AtomicU64,
    flushed: Arc<std::sync::atomic::AtomicU64>,
    failed: Arc<std::sync::atomic::AtomicBool>,
    progress: Arc<tokio::sync::Notify>,
    cancellation: CancellationToken,
    /// Reorder collector: awaited on the chain's end-of-stream path so the
    /// terminal EOS never overtakes in-flight pool deliveries.
    collector: tokio::task::JoinHandle<()>,
    /// Worker handles are retained so cancellation and EOS can wait until all
    /// processor calls have stopped before the chain closes its components.
    workers: Vec<tokio::task::JoinHandle<()>>,
}

enum PoolResult {
    Outputs(ChainOutput),
    ProcessorFailure(ProcessorFailure),
}

impl ProcessorWorkerPool {
    /// Start a pool for `chain` (no-op returning `None` when the configured
    /// concurrency is 1 or the chain has no processors). Workers are
    /// detached tasks bounded by the cancellation token; the reorder
    /// collector is joined on end-of-stream so ordered delivery finishes
    /// before the terminal control envelope flows downstream.
    fn start(chain: &Chain, hook: &ChainHooks, cancellation: &CancellationToken) -> Option<Self> {
        if chain.processor_parallelism <= 1 || chain.processors.is_empty() {
            return None;
        }
        let parallelism = chain.processor_parallelism;
        let shared = Arc::new(chain.share_for_workers());
        let metrics = hook.metrics.clone();
        let chain_metrics = hook.chain_metrics.clone();
        let (work_tx, work_rx) = flume::bounded::<(u64, PoolDelivery)>(64.min(parallelism * 8));
        // Bounded so a blocked reorder collector backpressures the workers
        // and, through the submit queue, the chain loop and the source. When
        // the collector exits (cancellation), dropping its receiver fails
        // every blocked send with `SendError`, which the workers handle by
        // aborting the delivery's acknowledgements.
        let (done_tx, done_rx) = flume::bounded::<(u64, PoolResult)>(parallelism * 2);
        let (fail_tx, fail_rx) = flume::bounded::<Error>(1);
        let error_targets = chain.error_outputs.clone();
        let collector_chain_metrics = hook.chain_metrics.clone();
        let flushed = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let progress = Arc::new(tokio::sync::Notify::new());
        let mut workers = Vec::with_capacity(parallelism);
        for _ in 0..parallelism {
            let shared = shared.clone();
            let metrics = metrics.clone();
            let chain_metrics = chain_metrics.clone();
            let work_rx = work_rx.clone();
            let done_tx = done_tx.clone();
            let fail_tx = fail_tx.clone();
            let failed = failed.clone();
            let progress = progress.clone();
            let cancellation = cancellation.clone();
            workers.push(tokio::spawn(async move {
                loop {
                    let submit = tokio::select! {
                        _ = cancellation.cancelled() => return,
                        submit = work_rx.recv_async() => match submit {
                            Ok(submit) => submit,
                            Err(_) => return,
                        },
                    };
                    let (sequence, (batch, ack)) = submit;
                    match process_chain(
                        &shared,
                        batch,
                        ack,
                        metrics.as_ref(),
                        chain_metrics.as_ref(),
                    )
                    .await
                    {
                        Ok(outputs) => {
                            // Publish asynchronously: a blocking send here
                            // would park a tokio worker thread and, once the
                            // result channel fills, freeze the whole runtime
                            // (the collector shares the same worker pool).
                            if let Err(flume::SendError((_, PoolResult::Outputs(outputs)))) =
                                done_tx
                                    .send_async((sequence, PoolResult::Outputs(outputs)))
                                    .await
                            {
                                let mut acks = outputs
                                    .outputs
                                    .into_iter()
                                    .map(|output| output.ack)
                                    .collect::<Vec<_>>();
                                acks.extend(outputs.dlq.into_iter().map(|delivery| delivery.ack));
                                let _ = abort_acknowledgements(acks).await;
                                return;
                            }
                        }
                        Err(error) => match error {
                            ProcessChainError::Sink(failure) => {
                                // A sink write failure fails the worker like
                                // a fatal; the abort decision (dead-letter
                                // vs fail) belongs to the chain loop, which
                                // has the sink task's disposition.
                                failed.store(true, std::sync::atomic::Ordering::Release);
                                progress.notify_waiters();
                                let SinkFailure {
                                    error,
                                    batches,
                                    kernel_timed_out,
                                } = failure;
                                let acknowledgements =
                                    batches.into_iter().map(|(_, ack)| ack).collect();
                                let _ = kernel_timed_out;
                                let _ = fail_tx.try_send(
                                    abort_fatal_failure(FatalFailure {
                                        error,
                                        acknowledgements,
                                    })
                                    .await,
                                );
                            }
                            ProcessChainError::Processor(failure) => {
                                // Keep the failed batch and its source
                                // acknowledgement in the ordered result
                                // stream. The collector routes it through
                                // the configured error edge at the same
                                // sequence position as ordinary output.
                                if let Err(flume::SendError((
                                    _,
                                    PoolResult::ProcessorFailure(failure),
                                ))) = done_tx
                                    .send_async((sequence, PoolResult::ProcessorFailure(failure)))
                                    .await
                                {
                                    let _ = abort_processor_failure(failure).await;
                                    return;
                                }
                            }
                            ProcessChainError::Fatal(failure) => {
                                // Keep draining so the bounded queue never
                                // deadlocks the chain loop; the chain
                                // observes the fatal failure through
                                // `fail` and cancels.
                                failed.store(true, std::sync::atomic::Ordering::Release);
                                progress.notify_waiters();
                                let _ = fail_tx.try_send(abort_fatal_failure(failure).await);
                            }
                        },
                    }
                }
            }));
        }
        // Reorder collector: outputs leave in submission order (the legacy
        // Stream contract requires ordered delivery).
        let collector_shared = shared.clone();
        let collector_cancellation = cancellation.clone();
        let collector_flushed = flushed.clone();
        let collector_failed = failed.clone();
        let collector_progress = progress.clone();
        let collector_fail_tx = fail_tx.clone();
        let collector = tokio::spawn(async move {
            let mut pending: BTreeMap<u64, PoolResult> = BTreeMap::new();
            let mut next_sequence = 0u64;
            loop {
                let done = tokio::select! {
                    _ = collector_cancellation.cancelled() => {
                        abort_pool_results(&mut pending).await;
                        return;
                    }
                    done = done_rx.recv_async() => match done {
                        Ok(done) => done,
                        Err(_) => {
                            // All workers exited: flush what is left.
                            while let Some(result) = pending.remove(&next_sequence) {
                                if let Err(error) = flush_pool_result_bounded(
                                    &collector_shared,
                                    result,
                                    &error_targets,
                                    collector_chain_metrics.as_ref(),
                                )
                                .await
                                {
                                    collector_failed.store(
                                        true,
                                        std::sync::atomic::Ordering::Release,
                                    );
                                    let _ = collector_fail_tx.try_send(error);
                                    abort_pool_results(&mut pending).await;
                                    collector_progress.notify_waiters();
                                    return;
                                }
                                next_sequence += 1;
                                collector_flushed
                                    .store(next_sequence, std::sync::atomic::Ordering::Release);
                                collector_progress.notify_waiters();
                            }
                            abort_pool_results(&mut pending).await;
                            return;
                        }
                    },
                };
                let (sequence, result) = done;
                pending.insert(sequence, result);
                while let Some(result) = pending.remove(&next_sequence) {
                    if let Err(error) = flush_pool_result_bounded(
                        &collector_shared,
                        result,
                        &error_targets,
                        collector_chain_metrics.as_ref(),
                    )
                    .await
                    {
                        collector_failed.store(true, std::sync::atomic::Ordering::Release);
                        let _ = collector_fail_tx.try_send(error);
                        abort_pool_results(&mut pending).await;
                        collector_progress.notify_waiters();
                        return;
                    }
                    next_sequence += 1;
                    collector_flushed.store(next_sequence, std::sync::atomic::Ordering::Release);
                    collector_progress.notify_waiters();
                }
            }
        });
        Some(Self {
            work: work_tx,
            pending_work: work_rx.clone(),
            failure: fail_rx,
            submitted: std::sync::atomic::AtomicU64::new(0),
            flushed,
            failed,
            progress,
            cancellation: cancellation.clone(),
            collector,
            workers,
        })
    }

    /// Drain the pool: close the submission queue, let every worker finish
    /// its in-flight delivery, and wait until the reorder collector has
    /// forwarded all outputs. Called on the chain's end-of-stream path.
    async fn drain(self) -> Result<(), Error> {
        let ProcessorWorkerPool {
            work,
            pending_work,
            failure,
            failed,
            collector,
            workers,
            ..
        } = self;
        drop(work);
        let mut join_error = None;
        for worker in workers {
            if let Err(error) = worker.await {
                join_error.get_or_insert_with(|| {
                    Error::Process(format!("processor worker task failed: {error}"))
                });
            }
        }
        let pending_work = pending_work;
        while let Ok((_, (_, ack))) = pending_work.try_recv() {
            let _ = ack.abort().await;
        }
        // The collector's shutdown drain flushes downstream over an edge that
        // may itself be blocked (a full channel whose consumer already
        // stopped), which would park this join forever on the failure path
        // where the cancellation token is not set. Bound the join: exceeding
        // it fails the chain — the drain never completed, so outputs may be
        // missing — and stops the collector before the caller closes the
        // sink, so a retired collector can neither write into a closed sink
        // nor publish deliveries past EOS.
        let mut collector = collector;
        match tokio::time::timeout(COLLECTOR_DRAIN_TIMEOUT, &mut collector).await {
            Ok(Ok(())) => {}
            // The collector panicked: its buffered deliveries were never
            // published and their acknowledgements were never settled, which
            // is a failure the chain must not report as a clean drain.
            Ok(Err(error)) => {
                join_error.get_or_insert_with(|| {
                    Error::Process(format!("processor result collector failed: {error}"))
                });
            }
            Err(_elapsed) => {
                tracing::warn!(
                    timeout_secs = COLLECTOR_DRAIN_TIMEOUT.as_secs(),
                    "processor result collector did not finish draining; aborting the join"
                );
                collector.abort();
                let _ = collector.await;
                join_error.get_or_insert_with(|| {
                    Error::Process(format!(
                        "processor result collector did not finish draining within {}s",
                        COLLECTOR_DRAIN_TIMEOUT.as_secs()
                    ))
                });
            }
        }
        if let Some(error) = join_error {
            return Err(error);
        }
        if let Ok(error) = failure.try_recv() {
            return Err(error);
        }
        if failed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Process("processor worker pool failed".into()));
        }
        Ok(())
    }

    /// Cancel and join all workers before the chain's processors are closed.
    /// In-flight calls are allowed to finish, but no new queued delivery is
    /// started and the collector cannot publish after cancellation.
    async fn cancel_and_join(self) -> Result<(), Error> {
        self.cancellation.cancel();
        self.drain().await
    }

    /// Submit one data delivery; the bounded queue applies backpressure to
    /// the chain loop exactly like a bounded inter-chain channel.
    async fn submit(&self, delivery: PoolDelivery) -> Result<(), Error> {
        // Bound everything submitted but not yet published downstream. The
        // collector's reorder map is where out-of-order completions pile up;
        // neither bounded channel limits that map once an early sequence is
        // slow, so the submitter itself must stop feeding the pool.
        loop {
            let published = self.flushed.load(std::sync::atomic::Ordering::Acquire);
            let submitted = self.submitted.load(std::sync::atomic::Ordering::Acquire);
            if submitted.saturating_sub(published) < MAX_UNPUBLISHED_DELIVERIES {
                break;
            }
            if self.failed.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Process(
                    "processor worker pool failed while backpressuring submissions".into(),
                ));
            }
            // Register before re-checking: the collector signals with
            // `notify_waiters`, which stores no permit.
            let notified = self.progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let published = self.flushed.load(std::sync::atomic::Ordering::Acquire);
            let submitted = self.submitted.load(std::sync::atomic::Ordering::Acquire);
            if submitted.saturating_sub(published) < MAX_UNPUBLISHED_DELIVERIES {
                break;
            }
            tokio::select! {
                _ = self.cancellation.cancelled() => {
                    return Err(Error::Process(
                        "processor worker pool was cancelled while backpressuring submissions"
                            .into(),
                    ));
                }
                _ = &mut notified => {}
            }
        }
        // Sequence numbers are local to this pool. A process-global counter
        // makes a newly created pool wait forever for sequence zero after an
        // earlier pool has already consumed it.
        let sequence = self
            .submitted
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.work
            .send_async((sequence, delivery))
            .await
            .map_err(|_| Error::Process("processor worker pool is closed".into()))
    }

    /// Wait until every delivery submitted before this control event has been
    /// published downstream.
    ///
    /// The wait is bounded: a worker that panicked without recording a failure
    /// (or one otherwise stuck on a poisoned shared lock) leaves the collector
    /// unable to advance its sequence, and an unbounded fence would park the
    /// chain forever with no error, no output, and no checkpoint progress.
    async fn flush(&self) -> Result<(), Error> {
        if self.flush_until_cancelled().await? {
            Ok(())
        } else {
            Err(Error::Process("processor worker pool was cancelled".into()))
        }
    }

    /// Returns false only when cancellation interrupted the wait. Real
    /// worker failures and timeouts stay errors.
    async fn flush_until_cancelled(&self) -> Result<bool, Error> {
        let target = self.submitted.load(std::sync::atomic::Ordering::Acquire);
        let deadline = tokio::time::Instant::now() + FLUSH_TIMEOUT;
        loop {
            if self.failed.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Process(
                    "processor worker pool failed before control fence".into(),
                ));
            }
            // Register interest before checking the condition: the collector
            // signals with `notify_waiters`, which stores no permit, so a
            // store+notify landing between a condition check and waiter
            // registration would otherwise be lost and park this fence
            // forever.
            let notified = self.progress.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.flushed.load(std::sync::atomic::Ordering::Acquire) >= target {
                return Ok(true);
            }
            let tick = tokio::time::sleep_until(deadline);
            tokio::pin!(tick);
            tokio::select! {
                _ = self.cancellation.cancelled() => {
                    return Ok(false);
                }
                _ = &mut tick => {
                    return Err(Error::Process(format!(
                        "processor worker pool did not publish delivery {target} within {}s",
                        FLUSH_TIMEOUT.as_secs()
                    )));
                }
                _ = &mut notified => {}
            }
        }
    }

    /// Await the first worker failure (called from the chain loop's select).
    ///
    /// A disconnected failure channel is a failure too: it means every worker
    /// and the collector exited without recording an error (a panicking worker
    /// drops its sender). Treating that as a clean shutdown dropped the pool
    /// without settling its queued deliveries, which strands the source
    /// frontier and silently disables this chain's ordering fences.
    async fn fail(&self) -> Error {
        pool_failure(&self.failure).await
    }
}

/// Map one failure-channel outcome to the chain's error. A disconnected channel
/// is a failure, not a clean shutdown (see `ProcessorWorkerPool::fail`).
async fn pool_failure(failure: &flume::Receiver<Error>) -> Error {
    match failure.recv_async().await {
        Ok(error) => error,
        Err(_) => Error::Process("processor worker pool exited without recording a failure".into()),
    }
}

/// Publish one ordered worker result. Processor failures retain their failed
/// delivery and use the same error-only routing path as the single-threaded
/// chain instead of being converted into an opaque error and dropped.
#[allow(clippy::too_many_arguments)]
async fn flush_pool_result(
    chain: &Chain,
    result: PoolResult,
    error_targets: &BTreeMap<String, Vec<EdgeTarget>>,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<(), Error> {
    match result {
        PoolResult::Outputs(ChainOutput { outputs, mut dlq }) => {
            while let Some(DlqDelivery {
                batch,
                ack,
                task_id,
            }) = dlq.first()
            {
                let task_id = task_id.clone();
                let rows = batch.len() as u64;
                let Some(targets) = chain.error_outputs.get(task_id.as_str()) else {
                    let mut acknowledgements = outputs
                        .iter()
                        .map(|output| output.ack.clone())
                        .collect::<Vec<_>>();
                    acknowledgements.extend(dlq.iter().map(|delivery| delivery.ack.clone()));
                    let abort_error = abort_acknowledgements(acknowledgements).await;
                    dlq.clear();
                    return Err(match abort_error {
                        Some(abort_error) => Error::Process(format!(
                            "dead-letter routing failed for task '{task_id}': no error_output \
                             edge; acknowledgement abort also failed: {abort_error}"
                        )),
                        None => Error::Process(format!(
                            "dead-letter routing failed for task '{task_id}': no error_output edge"
                        )),
                    });
                };
                if let Err(route_error) = send_to_targets(
                    Some(targets),
                    Envelope::Data(batch.clone(), ack.clone()),
                    false,
                )
                .await
                {
                    let mut acknowledgements = outputs
                        .iter()
                        .map(|output| output.ack.clone())
                        .collect::<Vec<_>>();
                    acknowledgements.extend(dlq.iter().map(|delivery| delivery.ack.clone()));
                    let abort_error = abort_acknowledgements(acknowledgements).await;
                    dlq.clear();
                    return Err(match abort_error {
                        Some(abort_error) => Error::Process(format!(
                            "dead-letter routing failed for task '{task_id}': {route_error}; \
                             acknowledgement abort also failed: {abort_error}"
                        )),
                        None => Error::Process(format!(
                            "dead-letter routing failed for task '{task_id}': {route_error}"
                        )),
                    });
                }
                dlq.remove(0);
                if let Some(chain_metrics) = chain_metrics {
                    chain_metrics
                        .dlq_routed
                        .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
                }
            }
            if flush_outputs(chain, outputs).await.is_err() {
                let acks = dlq
                    .iter()
                    .map(|delivery| delivery.ack.clone())
                    .collect::<Vec<_>>();
                let _ = abort_acknowledgements(acks).await;
                return Err(Error::Process(
                    "main output publication failed after dead-letter routing".into(),
                ));
            }
            Ok(())
        }
        PoolResult::ProcessorFailure(failure) => {
            // The pooled path applies the SAME policy handling as the serial
            // path (CodeRabbit #1414): explicit `fail` fails without
            // routing; structured mode wraps legacy failures into the
            // envelope; only a legacy failure outside structured mode keeps
            // the raw-batch routing.
            let disposition = chain
                .error_dispositions
                .get(&failure.failed_task_id)
                .copied()
                .unwrap_or(super::dlq::OperatorDisposition::Legacy);
            if disposition == super::dlq::OperatorDisposition::Fail {
                let ProcessorFailure {
                    error,
                    ack,
                    siblings,
                    ..
                } = failure;
                let mut acknowledgements = vec![ack];
                acknowledgements.extend(siblings.into_iter().map(|s| s.ack));
                let abort_error = abort_acknowledgements(acknowledgements).await;
                return Err(match abort_error {
                    Some(abort_error) => Error::Process(format!(
                        "processor failed: {error}; acknowledgement abort also failed: \
                         {abort_error}"
                    )),
                    None => error,
                });
            }
            if let Some(context) = chain.dlq.as_ref().filter(|c| c.structured()) {
                return wrap_legacy_failure(chain, context, failure, chain_metrics).await;
            }
            let targets = error_targets.get(&failure.failed_task_id);
            let Some(targets) = targets else {
                return Err(abort_processor_failure(failure).await);
            };
            let failure_message = failure.error.to_string();
            route_processor_failure(targets, failure)
                .await
                .map_err(|route_error| {
                    Error::Process(format!(
                        "processor failed and error output routing failed: {failure_message}; route error: {route_error}"
                    ))
                })
        }
    }
}

/// Flush one ordered result with a bounded downstream wait. Without this,
/// a full downstream edge parks the collector forever while the workers
/// block on the bounded result channel and `drain()` waits on the workers
/// before it ever applies its collector timeout.
async fn flush_pool_result_bounded(
    chain: &Chain,
    result: PoolResult,
    error_targets: &BTreeMap<String, Vec<EdgeTarget>>,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<(), Error> {
    // A dropped timeout future cannot run `flush_outputs`' own abort path;
    // clone every acknowledgement first so the timed-out delivery is still
    // settled exactly once.
    let abort_on_timeout: Vec<Arc<dyn crate::input::Ack>> = match &result {
        PoolResult::Outputs(outputs) => outputs
            .outputs
            .iter()
            .map(|output| output.ack.clone())
            .chain(outputs.dlq.iter().map(|delivery| delivery.ack.clone()))
            .collect(),
        PoolResult::ProcessorFailure(failure) => {
            let mut acks = Vec::with_capacity(failure.siblings.len() + 1);
            acks.push(failure.ack.clone());
            acks.extend(failure.siblings.iter().map(|sibling| sibling.ack.clone()));
            acks
        }
    };
    match tokio::time::timeout(
        COLLECTOR_DRAIN_TIMEOUT,
        flush_pool_result(chain, result, error_targets, chain_metrics),
    )
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => {
            let _ = abort_acknowledgements(abort_on_timeout).await;
            Err(Error::Process(format!(
                "processor result flush exceeded the {}s drain deadline",
                COLLECTOR_DRAIN_TIMEOUT.as_secs()
            )))
        }
    }
}

async fn abort_pool_results(pending: &mut BTreeMap<u64, PoolResult>) {
    let results = std::mem::take(pending);
    for (_, result) in results {
        match result {
            PoolResult::Outputs(outputs) => {
                let _ = abort_acknowledgements(
                    outputs
                        .outputs
                        .into_iter()
                        .map(|output| output.ack)
                        .chain(outputs.dlq.into_iter().map(|delivery| delivery.ack))
                        .collect(),
                )
                .await;
            }
            PoolResult::ProcessorFailure(failure) => {
                let _ = abort_processor_failure(failure).await;
            }
        }
    }
}

/// Forward pool outputs through the chain's outbound edges.
async fn flush_outputs(chain: &Chain, outputs: Vec<ProcessedBatch>) -> Result<(), Error> {
    let mut published = Vec::new();
    let mut remaining = outputs.into_iter();
    while let Some(ProcessedBatch { batch, ack }) = remaining.next() {
        let current_ack = ack.clone();
        let last_task = chain.task_ids.last().map(String::as_str).unwrap_or("");
        let is_late_route = batch
            .record_batch()
            .column_by_name("__arkflow_late_event_route")
            .is_some();
        let result = if is_late_route {
            // Dynamic Session lateness is decided by the window operator, so
            // its marked copy must leave through the window task's late side
            // edge rather than re-entering the normal downstream aggregate.
            send_to_targets(
                chain.late_event_outputs.get(last_task),
                Envelope::Data(batch, ack),
                true,
            )
            .await
        } else {
            send_downstream(chain, Envelope::Data(batch, ack)).await
        };
        match result {
            Ok(()) => published.push(current_ack),
            Err(error) => {
                let mut acknowledgements = published;
                acknowledgements.push(current_ack);
                acknowledgements.extend(remaining.map(|output| output.ack));
                let abort_error = abort_acknowledgements(acknowledgements).await;
                return match abort_error {
                    Some(abort_error) => Err(Error::Process(format!(
                        "downstream routing failed: {error}; acknowledgement abort failed: {abort_error}"
                    ))),
                    None => Err(error),
                };
            }
        }
    }
    Ok(())
}

/// Undo a set of acknowledgements in reverse publication order.  A failed
/// composite delivery must settle every sibling, including outputs which
/// were already queued before a later edge failed.
async fn abort_acknowledgements(acknowledgements: Vec<Arc<dyn Ack>>) -> Option<Error> {
    let mut first_error = None;
    for ack in acknowledgements.into_iter().rev() {
        if let Err(error) = ack.abort().await {
            first_error.get_or_insert(error);
        }
    }
    first_error
}

/// Abort every acknowledgement owned by a failed processor delivery.  The
/// processor failure path deliberately retains the failed input, already
/// generated siblings, and still-unprocessed inputs; dropping any of those
/// Arcs would leave a fan-out parent or a staged journal transaction pending
/// forever.
async fn abort_processor_failure(failure: ProcessorFailure) -> Error {
    let ProcessorFailure {
        error,
        batch: _,
        ack,
        siblings,
        ..
    } = failure;
    let failure_message = error.to_string();
    let mut acknowledgements = Vec::with_capacity(siblings.len() + 1);
    acknowledgements.push(ack);
    acknowledgements.extend(siblings.into_iter().map(|output| output.ack));
    let abort_error = abort_acknowledgements(acknowledgements).await;
    match abort_error {
        Some(abort_error) => Error::Process(format!(
            "processor failed: {failure_message}; acknowledgement abort failed: {abort_error}"
        )),
        None => error,
    }
}

async fn abort_fatal_failure(failure: FatalFailure) -> Error {
    let FatalFailure {
        error,
        acknowledgements,
    } = failure;
    let failure_message = error.to_string();
    match abort_acknowledgements(acknowledgements).await {
        Some(abort_error) => Error::Process(format!(
            "processing failed: {failure_message}; acknowledgement abort failed: {abort_error}"
        )),
        None => error,
    }
}

fn result_to_batches(result: ProcessResult) -> Vec<ProcessedBatch> {
    match result {
        ProcessResult::Single(batch) => {
            vec![ProcessedBatch {
                batch,
                ack: Arc::new(crate::input::NoopAck),
            }]
        }
        ProcessResult::Multiple(batches) => batches
            .into_iter()
            .map(|batch| ProcessedBatch {
                batch,
                ack: Arc::new(crate::input::NoopAck),
            })
            .collect(),
        ProcessResult::SingleWithAck(batch, ack) => {
            vec![ProcessedBatch { batch, ack }]
        }
        ProcessResult::MultipleWithAck(batches) => batches
            .into_iter()
            .map(|(batch, ack)| ProcessedBatch { batch, ack })
            .collect(),
        ProcessResult::Deferred | ProcessResult::None => Vec::new(),
    }
}

async fn process_generated_batches(
    processor: &Arc<dyn crate::processor::Processor>,
    batches: Vec<ProcessedBatch>,
) -> Result<Vec<ProcessedBatch>, Error> {
    let mut next: Vec<ProcessedBatch> = Vec::new();
    let mut remaining = batches.into_iter();
    while let Some(ProcessedBatch { batch, ack }) = remaining.next() {
        let result = match processor.process_with_ack(batch, ack.clone()).await {
            Ok(result) => result,
            Err(error) => {
                let mut acknowledgements: Vec<Arc<dyn Ack>> =
                    next.into_iter().map(|output| output.ack).collect();
                acknowledgements.push(ack);
                acknowledgements.extend(remaining.map(|output| output.ack));
                return Err(error_after_ack_abort(error, acknowledgements).await);
            }
        };
        match result {
            ProcessResult::Single(output) => next.push(ProcessedBatch { batch: output, ack }),
            ProcessResult::Multiple(outputs) => {
                if outputs.is_empty() {
                    if let Err(error) = ack.ack().await {
                        let mut acknowledgements = next
                            .into_iter()
                            .map(|output| output.ack)
                            .collect::<Vec<_>>();
                        acknowledgements.push(ack);
                        acknowledgements.extend(remaining.map(|output| output.ack));
                        return Err(error_after_ack_abort(error, acknowledgements).await);
                    }
                } else {
                    let output_count = outputs.len();
                    next.extend(
                        outputs
                            .into_iter()
                            .zip(fanout_ack(ack, output_count))
                            .map(|(batch, ack)| ProcessedBatch { batch, ack }),
                    );
                }
            }
            ProcessResult::SingleWithAck(output, replacement_ack) => next.push(ProcessedBatch {
                batch: output,
                ack: replacement_ack,
            }),
            ProcessResult::MultipleWithAck(outputs) => next.extend(
                outputs
                    .into_iter()
                    .map(|(batch, ack)| ProcessedBatch { batch, ack }),
            ),
            ProcessResult::None => {
                if let Err(error) = ack.ack().await {
                    let mut acknowledgements = next
                        .into_iter()
                        .map(|output| output.ack)
                        .collect::<Vec<_>>();
                    acknowledgements.push(ack);
                    acknowledgements.extend(remaining.map(|output| output.ack));
                    return Err(error_after_ack_abort(error, acknowledgements).await);
                }
            }
            ProcessResult::Deferred => {}
        }
    }
    Ok(next)
}

async fn error_after_ack_abort(error: Error, acknowledgements: Vec<Arc<dyn Ack>>) -> Error {
    match abort_acknowledgements(acknowledgements).await {
        Some(abort_error) => Error::Process(format!(
            "processing failed: {error}; acknowledgement abort failed: {abort_error}"
        )),
        None => error,
    }
}

#[derive(Clone, Copy)]
enum ProcessorControl {
    Finish,
    Tick,
    Watermark(i64),
}

/// Run a control event through a fused processor chain in order.  Generated
/// batches from an earlier processor are processed by every later processor
/// before that later processor's own control hook runs; this preserves the
/// same zero-channel semantics as ordinary data processing.
async fn dispatch_processor_control(chain: &Chain, control: ProcessorControl) -> Result<(), Error> {
    let mut pending = Vec::new();
    for processor in &chain.processors {
        pending = process_generated_batches(processor, pending).await?;
        let control_result = match control {
            ProcessorControl::Finish => processor.finish().await,
            ProcessorControl::Tick => processor.on_tick().await,
            ProcessorControl::Watermark(watermark_ms) => processor.on_watermark(watermark_ms).await,
        };
        let result = match control_result {
            Ok(result) => result,
            Err(error) => {
                let acknowledgements = pending.into_iter().map(|output| output.ack).collect();
                return Err(error_after_ack_abort(error, acknowledgements).await);
            }
        };
        pending.extend(result_to_batches(result));
    }
    flush_outputs(chain, pending).await
}

async fn dispatch_watermark(chain: &Chain, watermark_ms: i64) -> Result<(), Error> {
    dispatch_processor_control(chain, ProcessorControl::Watermark(watermark_ms)).await
}

/// Flush processor-owned buffers before forwarding EOS.  Generated output is
/// passed through the remaining fused processors before the terminal EOS.
async fn finish_chain(chain: &Chain) -> Result<(), Error> {
    dispatch_processor_control(chain, ProcessorControl::Finish).await?;
    send_downstream(chain, Envelope::Eos).await
}

/// Run processor-owned processing-time timers while an interior chain has no
/// inbound data. Timer outputs use the same downstream acknowledgement path as
/// normal processor results.
async fn tick_chain(chain: &Chain) -> Result<(), Error> {
    dispatch_processor_control(chain, ProcessorControl::Tick).await
}

async fn recv_envelope(
    index: usize,
    receiver: flume::Receiver<Envelope>,
) -> (usize, Result<Envelope, Error>) {
    match receiver.recv_async().await {
        Ok(envelope) => (index, Ok(envelope)),
        // A closed channel is end-of-stream when the producer finished; only
        // a mid-flight cancellation surfaces it as an error via the caller.
        Err(_) => (index, Err(Error::InputChannelClosed)),
    }
}

/// One batch that is ready to leave a non-sink chain, carrying the
/// acknowledgement for its logical source delivery.
pub(crate) struct ProcessedBatch {
    batch: crate::MessageBatchRef,
    ack: Arc<dyn crate::input::Ack>,
}

/// A processor failure retains the failed delivery and every sibling delivery
/// that was produced or queued before the chain could publish them. The error
/// side output must settle the whole logical source delivery, otherwise a
/// dropped sibling can leave a fan-out acknowledgement pending forever.
struct ProcessorFailure {
    error: Error,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn crate::input::Ack>,
    siblings: Vec<ProcessedBatch>,
    failed_task_id: String,
}

enum ProcessChainError {
    Processor(ProcessorFailure),
    Sink(SinkFailure),
    Fatal(FatalFailure),
}

/// A failed sink write, carrying the deliveries that were being written so
/// the caller can classify, dead-letter or discard them (structured-dlq
/// design D7). `kernel_timed_out` distinguishes the kernel's own sink-write
/// timeout (never routable) from a component-surfaced timeout (routable).
struct SinkFailure {
    error: Error,
    batches: Vec<(crate::MessageBatchRef, Arc<dyn Ack>)>,
    kernel_timed_out: bool,
}

struct FatalFailure {
    error: Error,
    acknowledgements: Vec<Arc<dyn Ack>>,
}

impl From<Error> for ProcessChainError {
    fn from(error: Error) -> Self {
        Self::Fatal(FatalFailure {
            error,
            acknowledgements: Vec::new(),
        })
    }
}

/// Split a source delivery that carries codec isolation marker rows
/// (`__arkflow_row_error`, `__arkflow_row_payload`) into the clean main
/// batch (marker columns projected out) and the DLQ envelope, which is
/// routed through the source task's error edge. The two parts share one
/// [`crate::input::fanout_ack`], so the returned acknowledgement settles
/// only after both the main path and the DLQ sink confirm.
///
/// Returns `(batch, ack)` unchanged when the codec used no marker rows.
async fn split_codec_marker_rows(
    chain: &Chain,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn crate::input::Ack>,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<(Option<crate::MessageBatchRef>, Arc<dyn crate::input::Ack>), Error> {
    let Some(context) = chain.dlq.as_ref().filter(|c| c.codec_split_enabled()) else {
        return Ok((Some(batch), ack));
    };
    let record = batch.record_batch();
    let Some(error_column) = record
        .column_by_name(crate::codec::ROW_ERROR_COLUMN)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
    else {
        return Ok((Some(batch), ack));
    };
    let payload_column = record
        .column_by_name(crate::codec::ROW_PAYLOAD_COLUMN)
        .and_then(|column| column.as_any().downcast_ref::<BinaryArray>());

    let mut good_indices = Vec::new();
    let mut bad_indices = Vec::new();
    for row in 0..record.num_rows() {
        if error_column.is_null(row) {
            good_indices.push(row as u32);
        } else {
            bad_indices.push(row as u32);
        }
    }
    if bad_indices.is_empty() {
        // Defensive: a marker column with no marked rows — strip the
        // internal columns and continue.
        let cleaned = project_out_marker_columns(batch.record_batch())?;
        return Ok((Some(Arc::new(crate::MessageBatch::new_arrow(cleaned))), ack));
    }

    // Build the DLQ envelope: one row per bad message, payload = raw bytes.
    let operator = context.codec_label();
    let error_msgs: Vec<String> = bad_indices
        .iter()
        .map(|&row| error_column.value(row as usize).to_string())
        .collect();
    let raw_payloads: Vec<Bytes> = bad_indices
        .iter()
        .map(|&row| {
            payload_column
                .and_then(|column| {
                    (!column.is_null(row as usize)).then(|| column.value(row as usize).to_vec())
                })
                .unwrap_or_default()
        })
        .collect::<Vec<Bytes>>();
    let envelope = super::dlq::build_envelope_batch(
        context.job_id(),
        &operator,
        super::dlq::dlq_error_kind(
            super::dlq::DlqStage::Codec,
            &Error::Process(String::new()),
            false,
        ),
        &error_msgs,
        None,
        Some(&raw_payloads),
        context.settings().max_payload_bytes,
    )?;
    let dlq_batch: crate::MessageBatchRef = Arc::new(crate::MessageBatch::new_arrow(envelope));

    // Breaker fold (design D8): outcomes in row order — good rows reset,
    // dead-lettered rows extend. The trip check runs BEFORE anything is
    // routed; a trip aborts the delivery and fails the source.
    if let Some(threshold) = context.settings().max_consecutive_errors {
        let breaker = context.breaker_for(chain.entry_task_id());
        let mut outcomes = vec![false; record.num_rows()];
        for &row in &bad_indices {
            outcomes[row as usize] = true;
        }
        if breaker.fold(&outcomes) {
            if let Some(chain_metrics) = chain_metrics {
                chain_metrics
                    .circuit_breaker_trips
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            tracing::error!(
                operator = %chain.entry_task_id(),
                ?threshold,
                "consecutive-error circuit breaker tripped on codec failures; \
                 falling back to fail"
            );
            let abort_error = abort_acknowledgements(vec![ack]).await;
            return Err(match abort_error {
                Some(abort_error) => Error::Process(format!(
                    "codec dead-letter breaker tripped; acknowledgement abort also failed: \
                     {abort_error}"
                )),
                None => Error::Process("codec dead-letter breaker tripped".into()),
            });
        }
    }

    // Dual barrier: main part and DLQ part settle the delivery together.
    let mut children = crate::input::fanout_ack(ack, 2);
    let dlq_ack = children.pop().expect("fanout_ack returned two children");
    let main_ack = children.pop().expect("fanout_ack returned two children");

    // Route the DLQ part through the source task's error edge, BEFORE the
    // main part enters the chain: if the DLQ route fails, nothing reached
    // the main sink yet and the replay is clean. `send_to_targets` awaits a
    // bounded channel slot, so a slow DLQ sink backpressures the source.
    let entry_task = chain.entry_task_id();
    let route = chain.error_outputs.get(entry_task);
    if route.is_none() {
        let abort_error = abort_acknowledgements(vec![main_ack, dlq_ack]).await;
        return Err(match abort_error {
            Some(abort_error) => Error::Process(format!(
                "codec produced dead-letter rows but the stream has no error_output edge from \
                 '{entry_task}'; acknowledgement abort also failed: {abort_error}"
            )),
            None => Error::Process(format!(
                "codec produced dead-letter rows but the stream has no error_output edge from \
                 '{entry_task}'; configure error_output for on_error: dlq"
            )),
        });
    }
    if let Err(route_error) =
        send_to_targets(route, Envelope::Data(dlq_batch, dlq_ack), false).await
    {
        let abort_error = abort_acknowledgements(vec![main_ack]).await;
        return Err(match abort_error {
            Some(abort_error) => Error::Process(format!(
                "codec dead-letter routing failed: {route_error}; acknowledgement abort also \
                 failed: {abort_error}"
            )),
            None => Error::Process(format!("codec dead-letter routing failed: {route_error}")),
        });
    }

    // Main part: the surviving rows with the marker columns stripped.
    let main_batch: Option<crate::MessageBatchRef> = if good_indices.is_empty() {
        // Every message in the batch was bad: nothing to process; settle the
        // main branch directly so the fan-out parent can complete once the
        // DLQ write confirms, and skip the main dispatch entirely.
        main_ack.ack().await?;
        None
    } else {
        Some(Arc::new(crate::MessageBatch::new_arrow({
            let sliced = datafusion::arrow::compute::take_record_batch(
                record,
                &datafusion::arrow::array::UInt32Array::from(good_indices),
            )
            .map_err(|error| Error::Process(format!("codec marker split: {error}")))?;
            project_out_marker_columns(&sliced)?
        })))
    };
    Ok((main_batch, main_ack))
}

/// Rebuild a batch without the internal codec/row-error marker columns.
fn project_out_marker_columns(record: &RecordBatch) -> Result<RecordBatch, Error> {
    let is_marker = |name: &str| {
        name == crate::codec::ROW_PAYLOAD_COLUMN
            || name == crate::codec::ROW_ERROR_COLUMN
            || name == crate::codec::ROW_INDEX_COLUMN
    };
    let kept: Vec<Arc<dyn Array>> = record
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !is_marker(field.name()))
        .map(|(index, _)| record.column(index).clone())
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        record
            .schema()
            .fields()
            .iter()
            .filter(|field| !is_marker(field.name()))
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>(),
        record.schema().metadata().clone(),
    ));
    if schema.fields().is_empty() {
        // Every message in the batch was bad: the projected batch has no
        // columns, only a row count.
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(record.num_rows()));
        return RecordBatch::try_new_with_options(schema, Vec::new(), &options)
            .map_err(|error| Error::Process(format!("codec marker split: {error}")));
    }
    RecordBatch::try_new(schema, kept)
        .map_err(|error| Error::Process(format!("codec marker split: {error}")))
}

/// One dead-letter delivery produced inside a chain: the envelope batch,
/// the acknowledgement branch that settles with the main path, and the task
/// whose error edge routes it.
pub(crate) struct DlqDelivery {
    pub batch: crate::MessageBatchRef,
    pub ack: Arc<dyn Ack>,
    pub task_id: String,
}

/// One delivery's outcome leaving a chain: ordinary outputs plus any
/// dead-letter deliveries produced under the structured-DLQ policy. The
/// caller publishes the DLQ part BEFORE the main outputs (design D6), so a
/// DLQ route failure leaves the replay clean.
pub(crate) struct ChainOutput {
    pub outputs: Vec<ProcessedBatch>,
    pub dlq: Vec<DlqDelivery>,
}

/// The per-stage accumulator for dead-letter rows inside one
/// `process_chain` call: failed rows (as single-row input slices), their
/// acknowledgement branches and reasons, folded into one envelope when the
/// stage ends.
struct DlqStageAccumulator {
    rows: Vec<RecordBatch>,
    acks: Vec<Arc<dyn Ack>>,
    reasons: Vec<String>,
    task_id: String,
}

impl DlqStageAccumulator {
    fn new(task_id: String) -> Self {
        Self {
            rows: Vec::new(),
            acks: Vec::new(),
            reasons: Vec::new(),
            task_id,
        }
    }

    fn push(&mut self, row: RecordBatch, ack: Arc<dyn Ack>, reason: String) {
        self.rows.push(row);
        self.acks.push(ack);
        self.reasons.push(reason);
    }

    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Process one data envelope and either route successful outputs normally or
/// route a processor failure through the error-only side edges. A configured
/// error output is a side route: successful data never enters it and the
/// source acknowledgement is committed only after that output writes.
async fn dispatch_data(
    chain: &Chain,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn crate::input::Ack>,
    metrics: Option<&Arc<crate::runtime::RuntimeMetrics>>,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<(), Error> {
    if let Some(chain_metrics) = chain_metrics {
        chain_metrics
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    // Batch-level trace slice covering processing through downstream flush.
    // `Instrument` keeps the span entered only while this dispatch polls; with
    // tracing disabled the callsite is off and the span is never created.
    let rows = batch.len();
    let result = async {
        match process_chain(chain, batch, ack, metrics, chain_metrics).await {
            Ok(ChainOutput { outputs, mut dlq }) => {
                // Design D6: the DLQ part is published BEFORE the main
                // outputs, so a DLQ route failure leaves nothing at the main
                // sink and the replay is clean. A slow DLQ sink
                // backpressures through the bounded error edge.
                let pending_dlq = &mut dlq;
                while let Some(DlqDelivery { batch, ack, task_id }) = pending_dlq.first() {
                    let task_id = task_id.clone();
                    let rows = batch.len() as u64;
                    // Fail closed when the declaring task has no error edge:
                    // send_to_targets(None) would silently drop the row AND
                    // its acknowledgement, wedging the fan-out parent.
                    let Some(targets) = chain.error_outputs.get(task_id.as_str()) else {
                        let mut acknowledgements =
                            outputs.iter().map(|output| output.ack.clone()).collect::<Vec<_>>();
                        acknowledgements.extend(
                            pending_dlq.iter().map(|delivery| delivery.ack.clone()),
                        );
                        let abort_error = abort_acknowledgements(acknowledgements).await;
                        pending_dlq.clear();
                        return Err(match abort_error {
                            Some(abort_error) => Error::Process(format!(
                                "dead-letter routing failed for task '{task_id}': no error_output \
                                 edge; acknowledgement abort also failed: {abort_error}"
                            )),
                            None => Error::Process(format!(
                                "dead-letter routing failed for task '{task_id}': no error_output \
                                 edge"
                            )),
                        });
                    };
                    // Retain the ack clone so a later main-publication
                    // failure can abort this queued delivery too.
                    if let Err(route_error) =
                        send_to_targets(Some(targets), Envelope::Data(batch.clone(), ack.clone()), false)
                            .await
                    {
                        let mut acknowledgements =
                            outputs.iter().map(|output| output.ack.clone()).collect::<Vec<_>>();
                        acknowledgements.extend(
                            pending_dlq.iter().map(|delivery| delivery.ack.clone()),
                        );
                        let abort_error = abort_acknowledgements(acknowledgements).await;
                        pending_dlq.clear();
                        return Err(match abort_error {
                            Some(abort_error) => Error::Process(format!(
                                "dead-letter routing failed for task '{task_id}': {route_error}; \
                                 acknowledgement abort also failed: {abort_error}"
                            )),
                            None => Error::Process(format!(
                                "dead-letter routing failed for task '{task_id}': {route_error}"
                            )),
                        });
                    }
                    pending_dlq.remove(0);
                    if let Some(chain_metrics) = chain_metrics {
                        chain_metrics
                            .dlq_routed
                            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                if flush_outputs(chain, outputs).await.is_err() {
                    // The main publication failed; the routed DLQ deliveries
                    // are queued in the error channel — abort them so their
                    // fan-out parents never commit (flush_outputs already
                    // aborted the main acks).
                    let mut acks = Vec::new();
                    for delivery in &dlq {
                        acks.push(delivery.ack.clone());
                    }
                    let _ = abort_acknowledgements(acks).await;
                    return Err(Error::Process(
                        "main output publication failed after dead-letter routing".into(),
                    ));
                }
                Ok(())
            }
            Err(ProcessChainError::Processor(failure)) => {
                tracing::info!(
                    operator = %failure.failed_task_id,
                    error = %failure.error,
                    "operator processing failed; routing to error outputs"
                );
                // An explicit `fail` never routes, even with an error sink:
                // the operator fails and the delivery replays.
                let disposition = chain
                    .error_dispositions
                    .get(&failure.failed_task_id)
                    .copied()
                    .unwrap_or(super::dlq::OperatorDisposition::Legacy);
                if disposition == super::dlq::OperatorDisposition::Fail {
                    let ProcessorFailure { error, ack, siblings, .. } = failure;
                    let mut acknowledgements = vec![ack];
                    acknowledgements.extend(siblings.into_iter().map(|s| s.ack));
                    let abort_error = abort_acknowledgements(acknowledgements).await;
                    return Err(match abort_error {
                        Some(abort_error) => Error::Process(format!(
                            "processor failed: {error}; acknowledgement abort also failed: \
                             {abort_error}"
                        )),
                        None => error,
                    });
                }
                // Structured mode wraps legacy-policy failures into the
                // envelope and guards them with the breaker (design D2/D8);
                // outside structured mode the raw batch keeps flowing.
                if let Some(context) = chain.dlq.as_ref().filter(|c| c.structured()) {
                    return wrap_legacy_failure(chain, context, failure, chain_metrics).await;
                }
                match chain.error_outputs.get(&failure.failed_task_id) {
                    None => Err(abort_processor_failure(failure).await),
                    Some(targets) => {
                        let failure_message = failure.error.to_string();
                        route_processor_failure(targets, failure)
                            .await
                            .map_err(|route_error| {
                                Error::Process(format!(
                                    "processor failed and error output routing failed: {failure_message}; route error: {route_error}"
                                ))
                            })
                    }
                }
            }
            Err(ProcessChainError::Sink(failure)) => {
                let SinkFailure {
                    error,
                    batches,
                    kernel_timed_out,
                } = failure;
                let sink_task = chain.entry_task_id();
                let disposition = chain
                    .error_dispositions
                    .get(sink_task)
                    .copied()
                    .unwrap_or(super::dlq::OperatorDisposition::Legacy);
                // Drop needs no error sink and no DLQ context; Dlq requires
                // both (validation + graph derivation guarantee them).
                let policy_active = matches!(
                    disposition,
                    super::dlq::OperatorDisposition::Dlq
                        | super::dlq::OperatorDisposition::Drop
                ) && super::dlq::classify_sink_error(&error, kernel_timed_out)
                    == super::dlq::SinkErrorClass::Routable;
                if !policy_active {
                    // Omitted policy, explicit fail, or an outage-class
                    // error: the operator fails exactly as it would without
                    // a policy (design D7's never-routable set).
                    let acknowledgements =
                        batches.into_iter().map(|(_, ack)| ack).collect::<Vec<_>>();
                    let abort_error = abort_acknowledgements(acknowledgements).await;
                    return Err(match abort_error {
                        Some(abort_error) => Error::Process(format!(
                            "sink write failed: {error}; acknowledgement abort also failed: \
                             {abort_error}"
                        )),
                        None => error,
                    });
                }
                // Drop needs no context; Dlq requires it (validation
                // guarantees an error sink whenever the policy is dlq).
                let context = chain.dlq.as_ref();
                if disposition == super::dlq::OperatorDisposition::Dlq && context.is_none() {
                    let acknowledgements =
                        batches.into_iter().map(|(_, ack)| ack).collect::<Vec<_>>();
                    let abort_error = abort_acknowledgements(acknowledgements).await;
                    return Err(match abort_error {
                        Some(abort_error) => Error::Process(format!(
                            "sink on_error: dlq but no DLQ context; acknowledgement abort also \
                             failed: {abort_error}"
                        )),
                        None => Error::Process("sink on_error: dlq but no DLQ context".into()),
                    });
                }
                // Breaker fold: every row of the delivery is disposed.
                let total_rows: usize = batches.iter().map(|(batch, _)| batch.len()).sum();
                let threshold = context.and_then(|c| c.settings().max_consecutive_errors);
                if let Some(threshold) = threshold {
                    let breaker =
                        context.expect("threshold implies a DLQ context").breaker_for(sink_task);
                    let outcomes = vec![true; total_rows];
                    if breaker.fold(&outcomes) {
                        if let Some(chain_metrics) = chain_metrics {
                            chain_metrics
                                .circuit_breaker_trips
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        tracing::error!(
                            operator = %sink_task,
                            ?threshold,
                            "consecutive-error circuit breaker tripped on sink failures; \
                             falling back to fail"
                        );
                        let acknowledgements =
                            batches.into_iter().map(|(_, ack)| ack).collect::<Vec<_>>();
                        let abort_error = abort_acknowledgements(acknowledgements).await;
                        return Err(match abort_error {
                            Some(abort_error) => Error::Process(format!(
                                "operator '{sink_task}' hit the consecutive-error circuit \
                                 breaker ({threshold:?} disposed records); last error: {error}; \
                                 acknowledgement abort also failed: {abort_error}"
                            )),
                            None => Error::Process(format!(
                                "operator '{sink_task}' hit the consecutive-error circuit \
                                 breaker ({threshold:?} disposed records); last error: {error}"
                            )),
                        });
                    }
                }
                // Envelope: one row per failed record, payload = the row as
                // JSON (the rows the sink was given). Drop settles the
                // acknowledgements directly from the batches — no
                // normalization, so a merge-hostile batch cannot fail a drop.
                let total: usize = batches.iter().map(|(batch, _)| batch.len()).sum();
                let kind = super::dlq::dlq_error_kind(
                    super::dlq::DlqStage::Output,
                    &error,
                    kernel_timed_out,
                );
                let rows: Vec<RecordBatch> = batches
                    .iter()
                    .map(|(batch, _)| batch.record_batch().clone())
                    .collect();
                let mut acknowledgements =
                    batches.into_iter().map(|(_, ack)| ack).collect::<Vec<_>>();
                let envelope = if disposition == super::dlq::OperatorDisposition::Drop {
                    for ack in acknowledgements.drain(..) {
                        ack.ack().await?;
                    }
                    if let Some(chain_metrics) = chain_metrics {
                        chain_metrics
                            .dlq_dropped
                            .fetch_add(total as u64, std::sync::atomic::Ordering::Relaxed);
                    }
                    tracing::warn!(
                        operator = %sink_task,
                        rows = total,
                        %error,
                        "sink write failed; delivery dropped (on_error: drop)"
                    );
                    None
                } else {
                    let rows = match crate::batch_merge::normalize_and_concat(&rows) {
                        Ok(rows) => rows,
                        Err(e) => {
                            let abort_error =
                                abort_acknowledgements(acknowledgements.clone()).await;
                            return Err(Error::Process(match abort_error {
                                Some(abort_error) => format!(
                                    "structured dlq wrap: {e}; acknowledgement abort also \
                                     failed: {abort_error}"
                                ),
                                None => format!("structured dlq wrap: {e}"),
                            }));
                        }
                    };
                    Some(super::dlq::build_envelope_batch(
                        context.expect("dlq disposition implies a DLQ context").job_id(),
                        &context
                            .expect("dlq disposition implies a DLQ context")
                            .label_for(sink_task),
                        kind,
                        &vec![error.to_string(); rows.num_rows()],
                        Some(&rows),
                        None,
                        context
                            .expect("dlq disposition implies a DLQ context")
                            .settings()
                            .max_payload_bytes,
                    )?)
                };
                match envelope {
                    None => {}
                    Some(envelope) => {
                        let rows_routed = envelope.num_rows() as u64;
                        let delivery_ack = Arc::new(ConcurrentAck(acknowledgements));
                        let envelope_batch: crate::MessageBatchRef =
                            Arc::new(crate::MessageBatch::new_arrow(envelope));
                        match send_to_targets(
                            chain.error_outputs.get(sink_task),
                            Envelope::Data(envelope_batch, delivery_ack),
                            false,
                        )
                        .await
                        {
                            Ok(()) => {
                                if let Some(chain_metrics) = chain_metrics {
                                    chain_metrics
                                        .dlq_routed
                                        .fetch_add(rows_routed, std::sync::atomic::Ordering::Relaxed);
                                }
                            }
                            Err(route_error) => {
                                return Err(Error::Process(format!(
                                    "dead-letter routing failed for task '{sink_task}': \
                                     {route_error}; sink error: {error}"
                                )));
                            }
                        }
                    }
                }
                Ok(())
            }
            Err(ProcessChainError::Fatal(failure)) => Err(abort_fatal_failure(failure).await),
        }
    }
    .instrument(tracing::info_span!(
        "chain.batch",
        rows,
        task = chain.entry_task_id(),
    ))
    .await;
    if let Some(chain_metrics) = &chain_metrics {
        chain_metrics
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
    result
}

/// Run a batch through the chain's processors. Sink chains write the final
/// result and acknowledge only after the write succeeds; interior chains
/// return output/ack pairs for downstream routing.
async fn process_chain(
    chain: &Chain,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn crate::input::Ack>,
    metrics: Option<&Arc<crate::runtime::RuntimeMetrics>>,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<ChainOutput, ProcessChainError> {
    let started = Instant::now();
    // Dead-letter rows accumulate per processor stage; each stage's rows
    // fold into one envelope with that stage's operator label.
    let mut dlq_stage = DlqStageAccumulator::new(String::new());
    let mut dlq_deliveries: Vec<DlqDelivery> = Vec::new();
    if let Some(chain_metrics) = chain_metrics {
        chain_metrics
            .batches_in
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        chain_metrics
            .rows
            .fetch_add(batch.len() as u64, std::sync::atomic::Ordering::Relaxed);
    }
    let mut batches = vec![(batch, ack)];
    for (processor_index, processor) in chain.processors.iter().enumerate() {
        let task_id = chain
            .task_ids
            .get(processor_index)
            .cloned()
            .unwrap_or_else(|| chain.entry_task_id().to_owned());
        let disposition = chain
            .error_dispositions
            .get(&task_id)
            .copied()
            .unwrap_or(super::dlq::OperatorDisposition::Legacy);
        // Dropping a bad record is local to the processor, not a delivery
        // to an error sink. Without a DLQ, only an opted-in processor may
        // designate successful output rows for disposal via marker columns.
        let standalone_drop =
            chain.dlq.is_none() && disposition == super::dlq::OperatorDisposition::Drop;
        // Close the previous stage's dead-letter accumulator: its rows fold
        // into one envelope with the stage's own operator label.
        if !dlq_stage.is_empty() {
            dlq_deliveries.push(dlq_stage_into_delivery(&mut dlq_stage, chain)?);
            dlq_stage = DlqStageAccumulator::new(task_id.clone());
        } else {
            dlq_stage.task_id = task_id.clone();
        }
        let mut next = Vec::with_capacity(batches.len());
        let mut remaining = batches.into_iter();
        while let Some((batch, ack)) = remaining.next() {
            let failed_batch = batch.clone();
            let row_protocol = if standalone_drop {
                processor.standalone_row_errors(&batch)
            } else {
                Ok(false)
            };
            let (row_protocol, result) = match row_protocol {
                Ok(marked) => (
                    marked,
                    processor.process_with_ack(batch.clone(), ack.clone()).await,
                ),
                Err(error) => (false, Err(error)),
            };
            match result {
                Ok(result) => {
                    let effective_disposition = if chain.dlq.is_some() || row_protocol {
                        disposition
                    } else {
                        super::dlq::OperatorDisposition::Legacy
                    };
                    let absorbed = absorb_processor_result(
                        task_id.as_str(),
                        effective_disposition,
                        &failed_batch,
                        result,
                        ack,
                        &mut dlq_stage,
                        chain_metrics,
                    )
                    .await?;
                    // Breaker fold BEFORE any row is routed downstream
                    // (design D8): succeeded rows reset, disposed rows
                    // extend; error_column rows are not disposed.
                    if let Some(context) = chain.dlq.as_ref() {
                        if let Some(threshold) = context.settings().max_consecutive_errors {
                            let breaker = context.breaker_for(&task_id);
                            if breaker.fold(&absorbed.outcomes) {
                                if let Some(chain_metrics) = &chain_metrics {
                                    chain_metrics
                                        .circuit_breaker_trips
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                                tracing::error!(
                                    operator = %task_id,
                                    ?threshold,
                                    "consecutive-error circuit breaker tripped on protocol-\
                                     marked rows; falling back to fail"
                                );
                                let mut acknowledgements = absorbed
                                    .outputs
                                    .iter()
                                    .map(|output| output.ack.clone())
                                    .collect::<Vec<_>>();
                                acknowledgements.extend(
                                    absorbed
                                        .error_column
                                        .as_ref()
                                        .map(|(_, acks)| acks.clone())
                                        .unwrap_or_default(),
                                );
                                return Err(ProcessChainError::Fatal(FatalFailure {
                                    error: Error::Process(format!(
                                        "operator '{task_id}' hit the consecutive-error circuit \
                                         breaker ({threshold:?} disposed records)"
                                    )),
                                    acknowledgements,
                                }));
                            }
                        }
                    }
                    match absorbed.error_column {
                        None => next.extend(
                            absorbed
                                .outputs
                                .into_iter()
                                .map(|output| (output.batch, output.ack)),
                        ),
                        Some((annotated, mut all_acks)) => {
                            // One merged delivery: annotated failing rows
                            // (input columns + `__error`) joined with the
                            // good outputs through the union schema.
                            let mut parts: Vec<RecordBatch> = vec![annotated];
                            for output in &absorbed.outputs {
                                parts.push(output.batch.record_batch().clone());
                            }
                            all_acks
                                .extend(absorbed.outputs.iter().map(|output| output.ack.clone()));
                            let merged = crate::batch_merge::normalize_and_concat(&parts).map_err(
                                |error| {
                                    ProcessChainError::Fatal(FatalFailure {
                                        error,
                                        acknowledgements: all_acks.clone(),
                                    })
                                },
                            )?;
                            next.push((
                                Arc::new(crate::MessageBatch::new_arrow(merged)),
                                Arc::new(ConcurrentAck(all_acks)),
                            ));
                        }
                    }
                }
                Err(error) => {
                    if let Some(metrics) = metrics {
                        metrics
                            .processing_errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    if let Some(chain_metrics) = &chain_metrics {
                        chain_metrics
                            .errors
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    // Window admission pressure is transient state, not a
                    // malformed record. Never bisect, drop, or send it down
                    // a legacy/structured error edge: those paths can settle
                    // its source offset even though no aggregate was applied.
                    if matches!(&error, Error::WindowCapacity(_)) {
                        let mut acknowledgements: Vec<_> =
                            next.into_iter().map(|(_, ack)| ack).collect();
                        acknowledgements.push(ack);
                        acknowledgements.extend(remaining.map(|(_, ack)| ack));
                        acknowledgements.extend(dlq_stage.acks);
                        acknowledgements
                            .extend(dlq_deliveries.into_iter().map(|delivery| delivery.ack));
                        return Err(ProcessChainError::Fatal(FatalFailure {
                            error,
                            acknowledgements,
                        }));
                    }
                    // A protocol processor has already isolated its bad rows.
                    // An Err from it is a batch failure (e.g. invalid schema).
                    let effective_disposition = if chain.dlq.is_some()
                        || (standalone_drop
                            && !row_protocol
                            && processor.can_isolate_record_error(&failed_batch, &error))
                    {
                        disposition
                    } else {
                        super::dlq::OperatorDisposition::Legacy
                    };
                    match effective_disposition {
                        super::dlq::OperatorDisposition::Dlq
                        | super::dlq::OperatorDisposition::Drop => {
                            // Row-level isolation by bisection (design D5):
                            // re-invoke the processor on halves of the batch
                            // until every failing part is one row. Good rows
                            // continue downstream; failing rows follow the
                            // policy.
                            let initial_error = error.to_string();
                            let outcome = bisect_isolate(
                                processor,
                                failed_batch.clone(),
                                ack,
                                standalone_drop.then_some(error),
                            )
                            .await?;
                            // Fold the delivery's record outcomes in row
                            // order; the trip check runs BEFORE anything is
                            // published (design D8).
                            let mut outcomes = vec![false; failed_batch.len()];
                            for (index, ..) in outcome.bad.iter() {
                                outcomes[*index] = true;
                            }
                            if let Some(threshold) = chain
                                .dlq
                                .as_ref()
                                .and_then(|c| c.settings().max_consecutive_errors)
                            {
                                let breaker = chain
                                    .dlq
                                    .as_ref()
                                    .expect("threshold implies a DLQ context")
                                    .breaker_for(&task_id);
                                if breaker.fold(&outcomes) {
                                    if let Some(chain_metrics) = &chain_metrics {
                                        chain_metrics
                                            .circuit_breaker_trips
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    }
                                    tracing::error!(
                                        operator = %task_id,
                                        threshold = ?threshold,
                                        "consecutive-error circuit breaker tripped;                                              falling back to fail"
                                    );
                                    let mut acknowledgements: Vec<Arc<dyn Ack>> =
                                        next.into_iter().map(|(_, ack)| ack).collect();
                                    acknowledgements.extend(remaining.map(|(_, ack)| ack));
                                    acknowledgements
                                        .extend(outcome.good.into_iter().map(|output| output.ack));
                                    acknowledgements
                                        .extend(outcome.bad.into_iter().map(|(_, _, ack, _)| ack));
                                    return Err(ProcessChainError::Fatal(FatalFailure {
                                        error: Error::Process(format!(
                                            "operator '{task_id}' hit the consecutive-error \
                                                 circuit breaker ({threshold:?} disposed records); \
                                                 last error: {initial_error}"
                                        )),
                                        acknowledgements,
                                    }));
                                }
                            }
                            for (index, row, row_ack, row_error) in outcome.bad {
                                match effective_disposition {
                                    super::dlq::OperatorDisposition::Drop => {
                                        row_ack.ack().await?;
                                        if let Some(chain_metrics) = &chain_metrics {
                                            chain_metrics
                                                .dlq_dropped
                                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        }
                                        tracing::warn!(
                                            operator = %task_id,
                                            row = index,
                                            %row_error,
                                            "processor row failed; dropped (on_error: drop)"
                                        );
                                    }
                                    _ => {
                                        dlq_stage.push(
                                            row.record_batch().clone(),
                                            row_ack,
                                            row_error.to_string(),
                                        );
                                    }
                                }
                            }
                            next.extend(
                                outcome
                                    .good
                                    .into_iter()
                                    .map(|output| (output.batch, output.ack)),
                            );
                        }
                        _ => {
                            let mut siblings = next
                                .into_iter()
                                .map(|(batch, ack)| ProcessedBatch { batch, ack })
                                .collect::<Vec<_>>();
                            siblings.extend(
                                remaining.map(|(batch, ack)| ProcessedBatch { batch, ack }),
                            );
                            return Err(ProcessChainError::Processor(ProcessorFailure {
                                error,
                                batch: failed_batch,
                                ack,
                                siblings,
                                failed_task_id: task_id,
                            }));
                        }
                    }
                }
            }
        }
        batches = next;
        if batches.is_empty() {
            break;
        }
    }
    if let Some(sink) = &chain.sink {
        if !batches.is_empty() {
            let output_batches = batches
                .iter()
                .map(|(batch, _)| batch.clone())
                .collect::<Vec<_>>();
            // A hung external sink (dead connection) must not park the
            // chain forever — this await sits in the loop body where the
            // cancellation token is not polled, so it also blocks shutdown.
            // The timeout cancels the write; any partial external effect is
            // absorbed by at-least-once replay (same treatment as a write
            // error).
            let sink_timeout = sink_write_timeout();
            let send = async {
                if chain.direct_sink {
                    if let [(batch, ack)] = batches.as_slice() {
                        if let Some(context) = ack.direct_context() {
                            return sink
                                .write_direct(crate::output::DirectDelivery { batch, context })
                                .await;
                        }
                    }
                }
                sink.write_batch(&output_batches).await
            };
            let mut write = tokio::time::timeout(sink_timeout, send)
                .await
                .map(|outcome| outcome.map_err(|error| (error, false)))
                .map_err(|_| {
                    (
                        Error::Process(format!("sink write timed out after {sink_timeout:?}")),
                        true,
                    )
                })
                .and_then(|outcome| outcome);
            // The error-sink chain retries transient write failures with
            // capped backoff (design D7: bounded retry on the DLQ path,
            // none on the main path) so a DLQ blip cannot tear down a
            // healthy main pipeline.
            if chain.is_error_sink {
                // The retry budget is configurable per stream (`dlq.` block);
                // the defaults keep the historical 30 attempts / 5 s cap.
                let (max_attempts, backoff_cap_ms) = chain
                    .dlq
                    .as_ref()
                    .map(|context| {
                        let settings = context.settings();
                        (
                            settings.sink_retry_max_attempts,
                            settings.sink_retry_max_backoff_ms,
                        )
                    })
                    .unwrap_or((
                        super::dlq::DLQ_SINK_RETRY_MAX_ATTEMPTS,
                        super::dlq::DLQ_SINK_RETRY_MAX_MS,
                    ));
                for attempt in 0..max_attempts {
                    let retryable = match &write {
                        Err((error, kernel_timed_out)) => {
                            super::dlq::dlq_sink_retryable(error, *kernel_timed_out)
                        }
                        Ok(()) => false,
                    };
                    if !retryable {
                        break;
                    }
                    // Real retry attempts surface in the metrics so a flapping
                    // error sink is observable (P2-7). The chain counter is
                    // the single write site; the stream snapshot sums it.
                    if let Some(chain_metrics) = &chain_metrics {
                        chain_metrics
                            .dlq_sink_retries
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    tracing::warn!(
                        attempt,
                        total = max_attempts,
                        "dlq sink write failed; retrying after backoff"
                    );
                    let sleep = if cfg!(test) {
                        super::dlq::dlq_retry_sleep(attempt)
                    } else {
                        std::time::Duration::from_millis(super::dlq::dlq_retry_backoff_ms_capped(
                            attempt,
                            backoff_cap_ms,
                        ))
                    };
                    tokio::time::sleep(sleep).await;
                    write = tokio::time::timeout(sink_timeout, sink.write_batch(&output_batches))
                        .await
                        .map(|outcome| outcome.map_err(|error| (error, false)))
                        .map_err(|_| {
                            (
                                Error::Process(format!(
                                    "sink write timed out after {sink_timeout:?}"
                                )),
                                true,
                            )
                        })
                        .and_then(|outcome| outcome);
                }
            }
            if let Err((error, kernel_timed_out)) = write {
                if let Some(metrics) = metrics {
                    metrics
                        .output_errors
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if let Some(chain_metrics) = &chain_metrics {
                    chain_metrics
                        .errors
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                return Err(ProcessChainError::Sink(SinkFailure {
                    error,
                    batches,
                    kernel_timed_out,
                }));
            }
            if let Some(metrics) = metrics {
                use std::sync::atomic::Ordering;
                metrics.output_batches.fetch_add(1, Ordering::Relaxed);
                metrics.output_messages.fetch_add(
                    output_batches.iter().map(|batch| batch.len() as u64).sum(),
                    Ordering::Relaxed,
                );
            }
            if let Some(chain_metrics) = &chain_metrics {
                chain_metrics
                    .batches_out
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                chain_metrics.processing_us_total.fetch_add(
                    started.elapsed().as_micros() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            // The write succeeded as a whole. Only now commit all source
            // acknowledgements represented by the output batches.
            let acknowledgements: Vec<Arc<dyn Ack>> =
                batches.into_iter().map(|(_, ack)| ack).collect();
            let source_ack = crate::input::ConcurrentAck(acknowledgements.clone());
            if let Err(error) = source_ack.ack().await {
                return Err(ProcessChainError::Fatal(FatalFailure {
                    error,
                    acknowledgements,
                }));
            }
        }
        if !dlq_stage.is_empty() {
            dlq_deliveries.push(dlq_stage_into_delivery(&mut dlq_stage, chain)?);
        }
        return Ok(ChainOutput {
            outputs: Vec::new(),
            dlq: dlq_deliveries,
        });
    }
    if let Some(chain_metrics) = &chain_metrics {
        chain_metrics
            .batches_out
            .fetch_add(batches.len() as u64, std::sync::atomic::Ordering::Relaxed);
        chain_metrics.processing_us_total.fetch_add(
            started.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    if !dlq_stage.is_empty() {
        dlq_deliveries.push(dlq_stage_into_delivery(&mut dlq_stage, chain)?);
    }
    Ok(ChainOutput {
        outputs: batches
            .into_iter()
            .map(|(batch, ack)| ProcessedBatch { batch, ack })
            .collect(),
        dlq: dlq_deliveries,
    })
}

/// Fold one processor stage's accumulated dead-letter rows into a single
/// envelope delivery carrying a combined acknowledgement.
fn dlq_stage_into_delivery(
    stage: &mut DlqStageAccumulator,
    chain: &Chain,
) -> Result<DlqDelivery, Error> {
    let rows: Vec<RecordBatch> = std::mem::take(&mut stage.rows);
    let acks: Vec<Arc<dyn Ack>> = std::mem::take(&mut stage.acks);
    let reasons = std::mem::take(&mut stage.reasons);
    let task_id = std::mem::take(&mut stage.task_id);
    let context = chain
        .dlq
        .as_ref()
        .ok_or_else(|| Error::Process("dlq rows accumulated without a DLQ context".into()))?;
    let rows = crate::batch_merge::normalize_and_concat(&rows)?;
    let envelope = super::dlq::build_envelope_batch(
        context.job_id(),
        &context.label_for(&task_id),
        super::dlq::dlq_error_kind(
            super::dlq::DlqStage::Processor,
            &Error::Process(String::new()),
            false,
        ),
        &reasons,
        Some(&rows),
        None,
        context.settings().max_payload_bytes,
    )?;
    Ok(DlqDelivery {
        batch: Arc::new(crate::MessageBatch::new_arrow(envelope)),
        ack: Arc::new(ConcurrentAck(acks)),
        task_id,
    })
}

/// The outcome of row-level bisection over one failing batch (design D5):
/// surviving outputs continue downstream; every failing row is isolated as
/// a single-row batch with its own acknowledgement branch and reason.
struct BisectOutcome {
    good: Vec<ProcessedBatch>,
    /// (row index within the bisected batch, single-row batch, ack, error)
    bad: Vec<(usize, crate::MessageBatchRef, Arc<dyn Ack>, Error)>,
    /// Fan-out children created by the recursion, for abort on error.
    pending_children: Vec<Arc<dyn Ack>>,
}

impl BisectOutcome {
    fn take_acks_for_abort(&mut self) -> Vec<Arc<dyn Ack>> {
        let mut acks: Vec<Arc<dyn Ack>> = self.good.drain(..).map(|output| output.ack).collect();
        acks.extend(self.bad.drain(..).map(|(_, _, ack, _)| ack));
        acks.append(&mut self.pending_children);
        acks
    }
}

/// Re-invoke a failing processor on halves of the batch (each half carrying
/// a `fanout_ack` child) until every failing part is one row. Good rows are
/// NOT probed again individually: a half that succeeds stops recursing.
async fn bisect_isolate(
    processor: &Arc<dyn Processor>,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn Ack>,
    standalone_error: Option<Error>,
) -> Result<BisectOutcome, ProcessChainError> {
    let mut outcome = BisectOutcome {
        good: Vec::new(),
        bad: Vec::new(),
        pending_children: Vec::new(),
    };
    let standalone_drop = standalone_error.is_some();
    if let Err(error) = bisect_recursion(
        processor,
        batch,
        ack,
        0,
        &mut outcome,
        standalone_drop,
        standalone_error,
    )
    .await
    {
        let acknowledgements = outcome.take_acks_for_abort();
        let abort_error = abort_acknowledgements(acknowledgements).await;
        return Err(ProcessChainError::Fatal(match abort_error {
            Some(abort_error) => FatalFailure {
                error: Error::Process(format!(
                    "processor row split failed: {error}; acknowledgement abort also failed: \
                     {abort_error}"
                )),
                acknowledgements: Vec::new(),
            },
            None => FatalFailure {
                error,
                acknowledgements: Vec::new(),
            },
        }));
    }
    Ok(outcome)
}

/// Split a batch's rows into two halves.
fn split_batch_rows(batch: &RecordBatch) -> Result<Vec<RecordBatch>, Error> {
    let total = batch.num_rows();
    let half = total / 2;
    if half == 0 {
        return Err(Error::Process(
            "processor row split: nothing to split".into(),
        ));
    }
    let take = |from: usize, len: usize| {
        let indices: Vec<u32> = (from as u32..(from + len) as u32).collect();
        datafusion::arrow::compute::take_record_batch(
            batch,
            &datafusion::arrow::array::UInt32Array::from(indices),
        )
        .map_err(|error| Error::Process(format!("processor row split: {error}")))
    };
    Ok(vec![take(0, half)?, take(half, total - half)?])
}

fn bisect_recursion<'a>(
    processor: &'a Arc<dyn Processor>,
    batch: crate::MessageBatchRef,
    ack: Arc<dyn Ack>,
    start_index: usize,
    outcome: &'a mut BisectOutcome,
    standalone_drop: bool,
    initial_error: Option<Error>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
    Box::pin(async move {
        // The original delivery already failed. Do not submit it twice in
        // the no-sink case, particularly when it is just one record.
        let result = match initial_error {
            Some(error) => Err(error),
            None => match processor.process_with_ack(batch.clone(), ack.clone()).await {
                Err(error)
                    if standalone_drop && !processor.can_isolate_record_error(&batch, &error) =>
                {
                    return Err(error)
                }
                result => result,
            },
        };
        // A capacity failure during an already-started row isolation must
        // also abort the delivery; it cannot be treated as a bad singleton.
        let result = match result {
            Err(error @ Error::WindowCapacity(_)) => {
                outcome.pending_children.push(ack);
                return Err(error);
            }
            result => result,
        };
        if batch.len() <= 1 {
            match result {
                Ok(result) => match result {
                    ProcessResult::Single(output) => {
                        outcome.good.push(ProcessedBatch { batch: output, ack })
                    }
                    ProcessResult::Multiple(outputs) if !outputs.is_empty() => {
                        let acks = fanout_ack(ack, outputs.len());
                        outcome.good.extend(
                            outputs
                                .into_iter()
                                .zip(acks)
                                .map(|(batch, ack)| ProcessedBatch { batch, ack }),
                        );
                    }
                    ProcessResult::Multiple(_) => {
                        // An empty Multiple consumed the row; settle it.
                        ack.ack().await?;
                    }
                    ProcessResult::SingleWithAck(output, replacement) => {
                        outcome.good.push(ProcessedBatch {
                            batch: output,
                            ack: replacement,
                        })
                    }
                    ProcessResult::MultipleWithAck(outputs) => outcome.good.extend(
                        outputs
                            .into_iter()
                            .map(|(batch, ack)| ProcessedBatch { batch, ack }),
                    ),
                    // None consumed the row; settle the branch. Deferred
                    // holds it (buffered); keep the branch as-is.
                    ProcessResult::None => ack.ack().await?,
                    ProcessResult::Deferred if standalone_drop => {}
                    ProcessResult::Deferred => outcome.good.push(ProcessedBatch { batch, ack }),
                },
                Err(error) => outcome.bad.push((start_index, batch, ack, error)),
            }
            return Ok(());
        }
        match result {
            Ok(result) => {
                // The retry succeeded: process the result through the SAME
                // arms the main loop uses, so transformed Single values,
                // filtered None results, retained Deferred acknowledgements
                // and replacement acknowledgements are honored at any size.
                match result {
                    ProcessResult::Single(output) => {
                        outcome.good.push(ProcessedBatch { batch: output, ack })
                    }
                    ProcessResult::Multiple(outputs) if !outputs.is_empty() => {
                        let acks = fanout_ack(ack, outputs.len());
                        outcome.pending_children.extend(acks.iter().cloned());
                        outcome.good.extend(
                            outputs
                                .into_iter()
                                .zip(acks)
                                .map(|(batch, ack)| ProcessedBatch { batch, ack }),
                        );
                    }
                    ProcessResult::Multiple(_) => {
                        // An empty Multiple consumed the input; settle it.
                        ack.ack().await?;
                    }
                    ProcessResult::SingleWithAck(output, replacement) => {
                        outcome.good.push(ProcessedBatch {
                            batch: output,
                            ack: replacement,
                        })
                    }
                    ProcessResult::MultipleWithAck(outputs) => outcome.good.extend(
                        outputs
                            .into_iter()
                            .map(|(batch, ack)| ProcessedBatch { batch, ack }),
                    ),
                    ProcessResult::None => {
                        // A filter consumed the whole half.
                        ack.ack().await?;
                    }
                    ProcessResult::Deferred if standalone_drop => {}
                    ProcessResult::Deferred => outcome.good.push(ProcessedBatch { batch, ack }),
                }
            }
            Err(_) => {
                let halves = split_batch_rows(batch.record_batch())?;
                let children = fanout_ack(ack, halves.len());
                outcome.pending_children.extend(children.iter().cloned());
                let mut offset = start_index;
                for (half, child) in halves.into_iter().zip(children) {
                    let half_len = half.num_rows();
                    bisect_recursion(
                        processor,
                        Arc::new(crate::MessageBatch::new_arrow(half)),
                        child,
                        offset,
                        outcome,
                        standalone_drop,
                        None,
                    )
                    .await?;
                    offset += half_len;
                }
            }
        }
        Ok(())
    })
}

/// The output of absorbing one successful `process_with_ack` outcome:
/// ordinary outputs for `next`, plus the annotated failing rows and their
/// acknowledgement branches when the policy is `error_column` (the caller
/// merges both into one downstream delivery).
struct Absorbed {
    outputs: Vec<ProcessedBatch>,
    error_column: Option<(RecordBatch, Vec<Arc<dyn Ack>>)>,
    /// Per-row outcomes of this stage in input-row order (true = disposed
    /// by dlq or drop; false = succeeded or passed through). The caller
    /// folds the breaker BEFORE any row is routed downstream.
    outcomes: Vec<bool>,
}

/// Handle one successful `process_with_ack` outcome under the operator's
/// disposition: ordinary outputs continue downstream; rows the processor
/// marked through the row-error protocol follow the policy (design D5).
#[allow(clippy::too_many_arguments)]
async fn absorb_processor_result(
    task_id: &str,
    disposition: super::dlq::OperatorDisposition,
    input: &crate::MessageBatchRef,
    result: ProcessResult,
    ack: Arc<dyn Ack>,
    dlq_stage: &mut DlqStageAccumulator,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<Absorbed, ProcessChainError> {
    // 1. Materialize the ordinary outputs with their acknowledgement splits
    //    (the same arms the legacy loop used).
    let mut pending: Vec<(crate::MessageBatchRef, Arc<dyn Ack>)> = Vec::new();
    match result {
        ProcessResult::Single(output) => pending.push((output, ack)),
        ProcessResult::Multiple(outputs) => {
            if outputs.is_empty() {
                // The old loop aborted the failed acknowledgement branch so
                // a queued sibling cannot complete the parent; keep that.
                if let Err(error) = ack.ack().await {
                    return Err(ProcessChainError::Fatal(FatalFailure {
                        error,
                        acknowledgements: vec![ack],
                    }));
                }
            } else {
                let acks = fanout_ack(ack, outputs.len());
                pending.extend(outputs.into_iter().zip(acks));
            }
        }
        ProcessResult::SingleWithAck(output, replacement_ack) => {
            pending.push((output, replacement_ack));
        }
        ProcessResult::MultipleWithAck(outputs) => pending.extend(outputs),
        ProcessResult::None => {
            // A normal filter consumed its input successfully.
            if let Err(error) = ack.ack().await {
                return Err(ProcessChainError::Fatal(FatalFailure {
                    error,
                    acknowledgements: vec![ack],
                }));
            }
        }
        ProcessResult::Deferred => {
            return Ok(Absorbed {
                outputs: Vec::new(),
                error_column: None,
                outcomes: vec![false; input.num_rows()],
            })
        }
    }

    // 2. Row-error protocol split per output batch. Legacy/Fail policies
    //    strip any stray marker columns defensively.
    let mut outputs: Vec<ProcessedBatch> = Vec::new();
    let mut error_column_parts: Vec<RecordBatch> = Vec::new();
    let mut error_column_acks: Vec<Arc<dyn Ack>> = Vec::new();
    let mut split_indices: Vec<usize> = Vec::new();
    for (output, output_ack) in pending {
        let marked = output
            .record_batch()
            .column_by_name(crate::codec::ROW_ERROR_COLUMN)
            .is_some()
            || output
                .record_batch()
                .column_by_name(crate::codec::ROW_INDEX_COLUMN)
                .is_some();
        if !marked {
            outputs.push(ProcessedBatch {
                batch: output,
                ack: output_ack,
            });
            continue;
        }
        if matches!(
            disposition,
            super::dlq::OperatorDisposition::Legacy | super::dlq::OperatorDisposition::Fail
        ) {
            // Defensive: a marked row under legacy/fail has no kernel
            // disposition — strip the marker and pass through.
            let cleaned = project_out_marker_columns(output.record_batch()).map_err(|error| {
                ProcessChainError::Fatal(FatalFailure {
                    error,
                    acknowledgements: vec![output_ack.clone()],
                })
            })?;
            outputs.push(ProcessedBatch {
                batch: Arc::new(crate::MessageBatch::new_arrow(cleaned)),
                ack: output_ack,
            });
            continue;
        }
        match disposition {
            super::dlq::OperatorDisposition::Legacy | super::dlq::OperatorDisposition::Fail => {
                let cleaned =
                    project_out_marker_columns(output.record_batch()).map_err(|error| {
                        ProcessChainError::Fatal(FatalFailure {
                            error,
                            acknowledgements: vec![output_ack.clone()],
                        })
                    })?;
                outputs.push(ProcessedBatch {
                    batch: Arc::new(crate::MessageBatch::new_arrow(cleaned)),
                    ack: output_ack,
                });
                continue;
            }
            _ => {}
        }
        let Some(split) =
            split_marked_output(output.record_batch(), input.num_rows()).map_err(|error| {
                ProcessChainError::Fatal(FatalFailure {
                    error,
                    acknowledgements: vec![output_ack.clone()],
                })
            })?
        else {
            let cleaned = project_out_marker_columns(output.record_batch()).map_err(|error| {
                ProcessChainError::Fatal(FatalFailure {
                    error,
                    acknowledgements: vec![output_ack.clone()],
                })
            })?;
            outputs.push(ProcessedBatch {
                batch: Arc::new(crate::MessageBatch::new_arrow(cleaned)),
                ack: output_ack,
            });
            continue;
        };
        let bad_count = split.indices.len();
        split_indices.extend(split.indices.iter().copied());
        let mut branches = fanout_ack(output_ack, 1 + bad_count);
        let good_ack = branches.remove(0);
        if split.good.num_rows() > 0 {
            outputs.push(ProcessedBatch {
                batch: Arc::new(crate::MessageBatch::new_arrow(split.good)),
                ack: good_ack,
            });
        } else if let Err(error) = good_ack.ack().await {
            return Err(ProcessChainError::Fatal(FatalFailure {
                error,
                acknowledgements: branches.clone(),
            }));
        }
        // Payloads come from the INPUT rows at the same indices (the
        // protocol is 1:1).
        let input_rows = datafusion::arrow::compute::take_record_batch(
            input.record_batch(),
            &datafusion::arrow::array::UInt32Array::from(
                split
                    .indices
                    .iter()
                    .map(|&index| index as u32)
                    .collect::<Vec<_>>(),
            ),
        )
        .map_err(|error| {
            ProcessChainError::Fatal(FatalFailure {
                error: Error::Process(format!("row-error protocol: {error}")),
                acknowledgements: branches.clone(),
            })
        })?;
        match disposition {
            super::dlq::OperatorDisposition::Drop => {
                for (row_ack, reason) in branches.into_iter().zip(split.reasons.iter()) {
                    if let Err(error) = row_ack.ack().await {
                        return Err(ProcessChainError::Fatal(FatalFailure {
                            error,
                            acknowledgements: Vec::new(),
                        }));
                    }
                    tracing::warn!(
                        operator = %task_id,
                        %reason,
                        "protocol processor row failed; dropped (on_error: drop)"
                    );
                }
                if let Some(chain_metrics) = chain_metrics {
                    chain_metrics
                        .dlq_dropped
                        .fetch_add(bad_count as u64, std::sync::atomic::Ordering::Relaxed);
                }
            }
            super::dlq::OperatorDisposition::ErrorColumn => {
                // The failing rows continue downstream as their input with
                // the reason in `__error`; the kernel renames the marker.
                let annotated =
                    rename_marker_to_error(&input_rows, &split.reasons).map_err(|error| {
                        ProcessChainError::Fatal(FatalFailure {
                            error,
                            acknowledgements: branches.clone(),
                        })
                    })?;
                error_column_parts.push(annotated);
                error_column_acks.extend(branches);
            }
            // Legacy/Fail never reach here (stripped pre-fanout above).
            super::dlq::OperatorDisposition::Legacy | super::dlq::OperatorDisposition::Fail => {}
            super::dlq::OperatorDisposition::Dlq => {
                // Dlq: one envelope row per failed record, payload = the
                // input row. Requires the DLQ context (validation guarantees
                // an error sink whenever the policy is dlq).
                for (chunk_index, row_ack) in branches.into_iter().enumerate() {
                    let single = datafusion::arrow::compute::take_record_batch(
                        &input_rows,
                        &datafusion::arrow::array::UInt32Array::from(vec![chunk_index as u32]),
                    )
                    .map_err(|error| {
                        ProcessChainError::Fatal(FatalFailure {
                            error: Error::Process(format!("row-error protocol: {error}")),
                            acknowledgements: Vec::new(),
                        })
                    })?;
                    let reason = split.reasons.get(chunk_index).cloned().unwrap_or_default();
                    dlq_stage.push(single, row_ack, reason);
                }
            }
        }
    }
    // 3. ErrorColumn: the annotated failing rows are returned to the caller,
    //    which merges them with the good outputs into one downstream
    //    delivery whose acknowledgement covers both.
    // Outcomes: input rows — marked-failed rows (under dlq/drop) are
    // disposed; error_column rows are NOT disposed (visible in data).
    // Unmarked rows succeeded.
    let error_column = if error_column_parts.is_empty() {
        None
    } else {
        Some((
            datafusion::arrow::compute::concat_batches(
                &error_column_parts[0].schema(),
                &error_column_parts,
            )
            .map_err(|error| {
                ProcessChainError::Fatal(FatalFailure {
                    error: Error::Process(format!("error_column merge: {error}")),
                    acknowledgements: error_column_acks.clone(),
                })
            })?,
            error_column_acks,
        ))
    };
    let mut outcomes = vec![false; input.num_rows()];
    if disposition == super::dlq::OperatorDisposition::Dlq
        || disposition == super::dlq::OperatorDisposition::Drop
    {
        for &index in &split_indices {
            outcomes[index] = true;
        }
    }
    Ok(Absorbed {
        outputs,
        error_column,
        outcomes,
    })
}

/// Split an output batch carrying row-error markers into the clean rows
/// (marker columns projected out) and the marked rows with their reasons.
/// `None` when no row is marked.
struct MarkedSplit {
    good: RecordBatch,
    indices: Vec<usize>,
    reasons: Vec<String>,
}

fn split_marked_output(
    record: &RecordBatch,
    input_rows: usize,
) -> Result<Option<MarkedSplit>, Error> {
    let Some(column) = record
        .column_by_name(crate::codec::ROW_ERROR_COLUMN)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
    else {
        return Ok(None);
    };
    let row_index_col = match record.column_by_name(crate::codec::ROW_INDEX_COLUMN) {
        Some(col) => {
            let typed = col
                .as_any()
                .downcast_ref::<datafusion::arrow::array::UInt32Array>()
                .ok_or_else(|| {
                    Error::Process(format!(
                        "row-error protocol: {} must be UInt32, got {:?}",
                        crate::codec::ROW_INDEX_COLUMN,
                        col.data_type()
                    ))
                })?;
            Some(typed)
        }
        None => None,
    };
    let mut good_indices = Vec::new();
    let mut indices = Vec::new();
    let mut reasons = Vec::new();
    for row in 0..record.num_rows() {
        if column.is_null(row) {
            good_indices.push(row as u32);
        } else {
            let source_index = if let Some(index_col) = row_index_col {
                if index_col.is_null(row) {
                    return Err(Error::Process(format!(
                        "row-error protocol: {} is null on marked row {row}",
                        crate::codec::ROW_INDEX_COLUMN
                    )));
                }
                index_col.value(row) as usize
            } else {
                row
            };
            if source_index >= input_rows {
                return Err(Error::Process(format!(
                    "row-error protocol: mapped input row index {source_index} out of bounds \
                     for {input_rows} input row(s)"
                )));
            }
            indices.push(source_index);
            reasons.push(column.value(row).to_string());
        }
    }
    if indices.is_empty() {
        return Ok(None);
    }
    let good = if good_indices.is_empty() {
        let options =
            datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(0));
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new(Vec::<Field>::new())),
            Vec::new(),
            &options,
        )
        .map_err(|error| Error::Process(format!("row-error protocol: {error}")))?
    } else {
        datafusion::arrow::compute::take_record_batch(
            record,
            &datafusion::arrow::array::UInt32Array::from(good_indices),
        )
        .map_err(|error| Error::Process(format!("row-error protocol: {error}")))?
    };
    let good = project_out_marker_columns(&good)?;
    Ok(Some(MarkedSplit {
        good,
        indices,
        reasons,
    }))
}

/// Rename `__arkflow_row_error` to `__error` (structured-dlq `error_column`).
fn rename_marker_to_error(record: &RecordBatch, reasons: &[String]) -> Result<RecordBatch, Error> {
    let mut fields: Vec<Field> = Vec::new();
    let mut columns: Vec<Arc<dyn Array>> = Vec::new();
    let mut renamed = false;
    for (index, field) in record.schema().fields().iter().enumerate() {
        if field.name() == crate::codec::ROW_ERROR_COLUMN {
            fields.push(Field::new("__error", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from_iter(reasons.iter().map(Some))));
            renamed = true;
        } else if field.name() == crate::codec::ROW_PAYLOAD_COLUMN
            || field.name() == crate::codec::ROW_INDEX_COLUMN
        {
            continue;
        } else {
            fields.push(field.as_ref().clone());
            columns.push(record.column(index).clone());
        }
    }
    if !renamed {
        fields.push(Field::new("__error", DataType::Utf8, true));
        columns.push(Arc::new(StringArray::from_iter(reasons.iter().map(Some))));
    }
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        record.schema().metadata().clone(),
    ));
    RecordBatch::try_new(schema, columns)
        .map_err(|error| Error::Process(format!("error_column rename: {error}")))
}

/// Wrap a legacy-policy `ProcessorFailure` into the DLQ envelope in
/// structured mode: one envelope row per failed record, the breaker folded
/// BEFORE routing, the whole delivery settled through one combined
/// acknowledgement routed on the failed task's error edge.
async fn wrap_legacy_failure(
    chain: &Chain,
    context: &Arc<super::dlq::DlqContext>,
    failure: ProcessorFailure,
    chain_metrics: Option<&Arc<super::metrics::ChainMetrics>>,
) -> Result<(), Error> {
    let ProcessorFailure {
        error,
        batch,
        ack,
        siblings,
        failed_task_id,
    } = failure;
    // Breaker outcomes: every record of the delivery is disposed (a
    // processor failure rejects the whole delivery).
    let total_rows = batch.len() + siblings.iter().map(|s| s.batch.len()).sum::<usize>();
    if let Some(threshold) = context.settings().max_consecutive_errors {
        let breaker = context.breaker_for(&failed_task_id);
        let outcomes = vec![true; total_rows];
        if breaker.fold(&outcomes) {
            if let Some(chain_metrics) = chain_metrics {
                chain_metrics
                    .circuit_breaker_trips
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            tracing::error!(
                operator = %failed_task_id,
                ?threshold,
                "consecutive-error circuit breaker tripped; falling back to fail"
            );
            let mut acknowledgements = vec![ack];
            acknowledgements.extend(siblings.into_iter().map(|sibling| sibling.ack));
            let abort_error = abort_acknowledgements(acknowledgements).await;
            return Err(match abort_error {
                Some(abort_error) => Error::Process(format!(
                    "operator '{failed_task_id}' hit the consecutive-error circuit breaker \
                     ({threshold:?} disposed records); last error: {error}; acknowledgement \
                     abort also failed: {abort_error}"
                )),
                None => Error::Process(format!(
                    "operator '{failed_task_id}' hit the consecutive-error circuit breaker \
                     ({threshold:?} disposed records); last error: {error}"
                )),
            });
        }
    }
    let targets = chain.error_outputs.get(failed_task_id.as_str());
    let Some(targets) = targets else {
        // Fail closed: the acknowledgement was not committed, replay covers
        // the delivery.
        let mut acknowledgements = vec![ack];
        acknowledgements.extend(siblings.into_iter().map(|sibling| sibling.ack));
        let abort_error = abort_acknowledgements(acknowledgements).await;
        return Err(match abort_error {
            Some(abort_error) => Error::Process(format!(
                "processor failed: {error}; no error_output edge from '{failed_task_id}' in \
                 structured mode; acknowledgement abort also failed: {abort_error}"
            )),
            None => Error::Process(format!(
                "processor failed: {error}; no error_output edge from '{failed_task_id}' in \
                 structured mode"
            )),
        });
    };
    let mut rows: Vec<RecordBatch> = Vec::with_capacity(siblings.len() + 1);
    rows.push(batch.record_batch().clone());
    for sibling in &siblings {
        rows.push(sibling.batch.record_batch().clone());
    }
    let rows = match crate::batch_merge::normalize_and_concat(&rows) {
        Ok(rows) => rows,
        Err(e) => {
            let mut acknowledgements = vec![ack.clone()];
            acknowledgements.extend(siblings.iter().map(|sibling| sibling.ack.clone()));
            let abort_error = abort_acknowledgements(acknowledgements).await;
            return Err(Error::Process(match abort_error {
                Some(abort_error) => format!(
                    "structured dlq wrap: {e}; acknowledgement abort also failed: {abort_error}"
                ),
                None => format!("structured dlq wrap: {e}"),
            }));
        }
    };
    if rows.num_rows() == 0 {
        // Nothing to dead-letter: settle the delivery directly.
        let mut acknowledgements = vec![ack];
        acknowledgements.extend(siblings.into_iter().map(|sibling| sibling.ack));
        ConcurrentAck(acknowledgements).ack().await?;
        return Ok(());
    }
    let reasons = vec![error.to_string(); rows.num_rows()];
    let envelope = match super::dlq::build_envelope_batch(
        context.job_id(),
        &context.label_for(&failed_task_id),
        super::dlq::dlq_error_kind(super::dlq::DlqStage::Processor, &error, false),
        &reasons,
        Some(&rows),
        None,
        context.settings().max_payload_bytes,
    ) {
        Ok(envelope) => envelope,
        Err(e) => {
            let mut acknowledgements = vec![ack.clone()];
            acknowledgements.extend(siblings.iter().map(|sibling| sibling.ack.clone()));
            let abort_error = abort_acknowledgements(acknowledgements).await;
            return Err(Error::Process(match abort_error {
                Some(abort_error) => format!(
                    "structured dlq wrap: {e}; acknowledgement abort also failed: {abort_error}"
                ),
                None => format!("structured dlq wrap: {e}"),
            }));
        }
    };
    let mut acknowledgements = vec![ack];
    acknowledgements.extend(siblings.into_iter().map(|sibling| sibling.ack));
    let delivery_ack = Arc::new(ConcurrentAck(acknowledgements));
    let rows_routed = envelope.num_rows() as u64;
    let envelope_batch: crate::MessageBatchRef = Arc::new(crate::MessageBatch::new_arrow(envelope));
    if let Err(route_error) = send_to_targets(
        Some(targets),
        Envelope::Data(envelope_batch, delivery_ack),
        false,
    )
    .await
    {
        return Err(Error::Process(format!(
            "structured dlq routing failed for task '{failed_task_id}': {route_error}"
        )));
    }
    if let Some(chain_metrics) = chain_metrics {
        chain_metrics
            .dlq_routed
            .fetch_add(rows_routed, std::sync::atomic::Ordering::Relaxed);
    }
    tracing::info!(
        operator = %failed_task_id,
        rows = rows_routed,
        "legacy-policy failure wrapped into the dead-letter envelope"
    );
    Ok(())
}

/// Route the failed delivery and all of its siblings through the configured
/// error edges. Each call to `send_to_targets` preserves the normal fan-out
/// acknowledgement semantics for that delivery.
async fn route_processor_failure(
    targets: &Vec<EdgeTarget>,
    failure: ProcessorFailure,
) -> Result<(), Error> {
    let ProcessorFailure {
        error,
        batch,
        ack,
        siblings,
        ..
    } = failure;
    let mut deliveries = Vec::with_capacity(siblings.len() + 1);
    deliveries.push(ProcessedBatch { batch, ack });
    deliveries.extend(siblings);
    let mut published = Vec::new();
    let mut remaining = deliveries.into_iter();
    while let Some(ProcessedBatch { batch, ack }) = remaining.next() {
        let current_ack = ack.clone();
        if let Err(route_error) =
            send_to_targets(Some(targets), Envelope::Data(batch, ack), false).await
        {
            let mut acknowledgements = published;
            acknowledgements.push(current_ack);
            acknowledgements.extend(remaining.map(|delivery| delivery.ack));
            let abort_error = abort_acknowledgements(acknowledgements).await;
            return match abort_error {
                Some(abort_error) => Err(Error::Process(format!(
                    "processor failed and error output routing failed: {error}; route error: {route_error}; acknowledgement abort failed: {abort_error}"
                ))),
                None => Err(Error::Process(format!(
                    "processor failed and error output routing failed: {error}; route error: {route_error}"
                ))),
            };
        }
        published.push(current_ack);
    }
    Ok(())
}

/// Route an envelope to every outbound edge of the chain's last task. Data
/// acknowledgements are split across all actual terminal deliveries so a
/// source is committed only after every fan-out branch succeeds.
async fn send_downstream(chain: &Chain, envelope: Envelope) -> Result<(), Error> {
    let last_task = chain.task_ids.last().map(String::as_str).unwrap_or("");
    if matches!(envelope, Envelope::Data(_, _)) {
        return send_to_targets(chain.outputs.get(last_task), envelope, true).await;
    }

    // Barriers carry the current trace context to the next hop. `capture`
    // returns `None` without tracing (barrier bytes stay identical) and on
    // an overwriting hop the captured context replaces the upstream one so
    // the chain continues from this node's `chain.barrier` span.
    let envelope = match envelope {
        Envelope::Barrier(mut barrier) => {
            if let Some(trace_context) = super::remote::capture_trace_context() {
                barrier.trace_context = Some(trace_context);
            }
            Envelope::Barrier(barrier)
        }
        other => other,
    };

    // Control envelopes belong to the whole graph, including an error side
    // sink. Successful data must stay off that side edge, but barriers and EOS
    // must reach it or a checkpoint would wait forever for an error-sink chain
    // that never participates in the control stream.
    let mut control_targets = chain.outputs.get(last_task).cloned().unwrap_or_default();
    if let Some(error_targets) = chain.error_outputs.get(last_task) {
        control_targets.extend(error_targets.iter().cloned());
    }
    if let Some(late_targets) = chain.late_event_outputs.get(last_task) {
        control_targets.extend(late_targets.iter().cloned());
    }
    if control_targets.is_empty() {
        return Ok(());
    }
    send_to_targets(Some(&control_targets), envelope, false).await
}

/// Shared edge routing for normal and error-only outputs.
async fn send_to_targets(
    targets: Option<&Vec<EdgeTarget>>,
    envelope: Envelope,
    ack_if_unrouted: bool,
) -> Result<(), Error> {
    let Some(targets) = targets else {
        if ack_if_unrouted {
            if let Envelope::Data(_, ack) = envelope {
                ack.ack().await?;
            }
        }
        return Ok(());
    };

    if let Envelope::Data(batch, ack) = envelope {
        let mut deliveries = Vec::new();
        for target in targets {
            match target {
                EdgeTarget::Forward(sender) => deliveries.push((sender.clone(), batch.clone())),
                EdgeTarget::Broadcast(senders) => {
                    deliveries.extend(
                        senders
                            .iter()
                            .cloned()
                            .map(|sender| (sender, batch.clone())),
                    );
                }
                EdgeTarget::Partitioned {
                    channels,
                    key_field,
                    key_group_ranges,
                    max_parallelism,
                } => {
                    if channels.len() <= 1 {
                        if let Some(sender) = channels.first() {
                            deliveries.push((sender.clone(), batch.clone()));
                        }
                        continue;
                    }
                    let groups = partition_batch_by_key_hash(
                        &batch,
                        key_field,
                        channels.len(),
                        key_group_ranges,
                        *max_parallelism,
                    )?;
                    for (subtask, group) in groups.into_iter().enumerate() {
                        if let Some(group) = group {
                            deliveries.push((channels[subtask].clone(), group));
                        }
                    }
                }
            }
        }
        if deliveries.is_empty() {
            if ack_if_unrouted {
                ack.ack().await?;
            } else {
                return Err(Error::Process("error output has no deliveries".into()));
            }
            return Ok(());
        }
        let acks = fanout_ack(ack, deliveries.len());
        let all_acks = acks.clone();
        for ((sender, batch), ack) in deliveries.into_iter().zip(acks) {
            if sender.send_async(Envelope::Data(batch, ack)).await.is_err() {
                // Some sibling deliveries may already be queued when a
                // later channel closes. Abort the group, rather than merely
                // undoing each child: queued siblings must be prevented from
                // decrementing the parent after this routing attempt failed.
                let mut abort_error = None;
                for child in all_acks.iter().rev() {
                    if let Err(error) = child.abort().await {
                        abort_error.get_or_insert(error);
                    }
                }
                return match abort_error {
                    Some(error) => Err(Error::Process(format!(
                        "downstream channel closed; acknowledgement abort failed: {error}"
                    ))),
                    None => Err(Error::Process("downstream channel closed".into())),
                };
            }
        }
        return Ok(());
    }

    for target in targets {
        match target {
            EdgeTarget::Forward(sender) => {
                sender
                    .send_async(envelope.clone())
                    .await
                    .map_err(|_| Error::Process("downstream channel closed".into()))?;
            }
            EdgeTarget::Broadcast(senders) => {
                for sender in senders {
                    sender
                        .send_async(envelope.clone())
                        .await
                        .map_err(|_| Error::Process("downstream channel closed".into()))?;
                }
            }
            EdgeTarget::Partitioned {
                channels,
                key_field: _,
                key_group_ranges: _,
                max_parallelism: _,
            } => {
                // Control envelopes broadcast to every partition so each
                // subtask observes barriers, watermarks, and EOS.
                for sender in channels {
                    sender
                        .send_async(envelope.clone())
                        .await
                        .map_err(|_| Error::Process("downstream channel closed".into()))?;
                }
            }
        }
    }
    Ok(())
}

/// Split a batch into per-subtask groups by hashing the key column. Returns
/// one Option per subtask (None when the subtask receives no rows).
fn partition_batch_by_key_hash(
    batch: &crate::MessageBatch,
    key_field: &str,
    subtasks: usize,
    key_group_ranges: &[crate::job::KeyGroupRange],
    max_parallelism: u32,
) -> Result<Vec<Option<crate::MessageBatchRef>>, Error> {
    use datafusion::arrow::array::UInt32Array;
    use datafusion::arrow::compute::take_record_batch;

    if key_field.is_empty() {
        return Ok((0..subtasks)
            .map(|index| (index == 0).then(|| Arc::new(batch.clone())))
            .collect());
    }
    if key_group_ranges.len() != subtasks {
        return Err(Error::Process(format!(
            "partition routing has {} channels but {} key-group ranges",
            subtasks,
            key_group_ranges.len()
        )));
    }
    let Some(column) = batch.record_batch().column_by_name(key_field) else {
        return Err(Error::Process(format!(
            "partition key field '{key_field}' is missing from batch"
        )));
    };
    let key_groups = hash_column(column.as_ref(), max_parallelism)?;
    // Key-group -> owning subtask, built once per call: the key groups live
    // in [0, max_parallelism) and the ranges partition that space (a group
    // claimed by no range — or a row with no group — lands nowhere, exactly
    // like the previous per-subtask membership filter).
    let no_owner = u32::MAX;
    // The subtask ranges tile the key-group space contiguously in subtask
    // order, so ownership is a binary search over ≤ subtasks entries. The
    // previous dense `vec![no_owner; max_parallelism]` turned a huge
    // configured max_parallelism (accepted up to u32::MAX) into a
    // multi-gigabyte allocation even for two physical subtasks.
    let mut ranges: Vec<(usize, &crate::job::KeyGroupRange)> = key_group_ranges
        .iter()
        .take(subtasks)
        .enumerate()
        // Degenerate (empty) ranges — start > end when max_parallelism is
        // smaller than the subtask count — would break the binary search's
        // ordering; they own nothing and are dropped.
        .filter(|(_, range)| range.start <= range.end)
        .collect();
    // Split placement concatenates the local runs and the remote tasks, so
    // the ranges are NOT ordered by key group; sort them and keep each
    // entry's ORIGINAL subtask index (the post-filter position is not the
    // subtask id, and a binary search needs group order to work at all).
    ranges.sort_by_key(|(_, range)| range.start);
    let mut buckets: Vec<Vec<u32>> = (0..subtasks).map(|_| Vec::new()).collect();
    for (row, group) in key_groups.iter().enumerate() {
        let Some(group) = group else {
            continue;
        };
        let owner = ranges
            .binary_search_by(|(_, range)| {
                if range.end < *group {
                    std::cmp::Ordering::Less
                } else if range.start > *group {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .map(|index| ranges[index].0 as u32)
            .unwrap_or(no_owner);
        if owner != no_owner {
            buckets[owner as usize].push(row as u32);
        }
    }
    let mut result = Vec::with_capacity(subtasks);
    for indices in buckets {
        if indices.is_empty() {
            result.push(None);
            continue;
        }
        let gathered = take_record_batch(batch.record_batch(), &UInt32Array::from(indices))
            .map_err(|error| Error::Process(format!("partition batch: {error}")))?;
        let mut gathered_batch = crate::MessageBatch::new_arrow(gathered);
        gathered_batch.set_input_name(batch.get_input_name());
        result.push(Some(Arc::new(gathered_batch)));
    }
    Ok(result)
}

/// Map every row of a key column to the same stable key-group assignment used
/// by `JobPlan::task_for_key`. Keeping this calculation authoritative is
/// important when `max_parallelism` is larger than the number of physical
/// downstream tasks.
fn hash_column(column: &dyn Array, max_parallelism: u32) -> Result<Vec<Option<u32>>, Error> {
    fn key_group(value: &[u8], max_parallelism: u32) -> Result<u32, Error> {
        crate::job::key_group_for_key(value, max_parallelism)
    }
    macro_rules! integer_column {
        ($array:ty, $tag:literal) => {
            if let Some(values) = column.as_any().downcast_ref::<$array>() {
                return values
                    .iter()
                    .map(|value| {
                        let group = match value {
                            Some(value) => key_group(&value.to_be_bytes(), max_parallelism)?,
                            // StatefulOperator uses the same typed sentinel for
                            // nullable keys.  Null is a valid logical key, so it
                            // must be assigned to one owner rather than being
                            // filtered out of the partitioned edge.
                            None => key_group(concat!("null:", $tag).as_bytes(), max_parallelism)?,
                        };
                        Ok(Some(group))
                    })
                    .collect::<Result<Vec<Option<u32>>, Error>>();
            }
        };
    }
    integer_column!(Int8Array, "i8");
    integer_column!(Int16Array, "i16");
    integer_column!(Int32Array, "i32");
    integer_column!(Int64Array, "i64");
    integer_column!(UInt8Array, "u8");
    integer_column!(UInt16Array, "u16");
    integer_column!(UInt32Array, "u32");
    integer_column!(UInt64Array, "u64");
    // Temporal and decimal keys hash their raw integer representation with a
    // type tag: the column type is fixed per operator schema, so the raw
    // value is deterministic across batches and cannot fabricate collisions
    // between distinct logical keys.
    integer_column!(Date32Array, "date32");
    integer_column!(Date64Array, "date64");
    integer_column!(TimestampSecondArray, "ts_s");
    integer_column!(TimestampMillisecondArray, "ts_ms");
    integer_column!(TimestampMicrosecondArray, "ts_us");
    integer_column!(TimestampNanosecondArray, "ts_ns");
    integer_column!(Decimal128Array, "decimal128");
    if let Some(values) = column
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
    {
        return values
            .iter()
            .map(|value| {
                let group = match value {
                    Some(true) => key_group(b"bool:1", max_parallelism)?,
                    Some(false) => key_group(b"bool:0", max_parallelism)?,
                    None => key_group(b"null:bool", max_parallelism)?,
                };
                Ok(Some(group))
            })
            .collect::<Result<Vec<Option<u32>>, Error>>();
    }
    if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
        return values
            .iter()
            .map(|value| {
                let group = match value {
                    Some(value) => key_group(value.as_bytes(), max_parallelism)?,
                    None => key_group(b"null:utf8", max_parallelism)?,
                };
                Ok(Some(group))
            })
            .collect::<Result<Vec<Option<u32>>, Error>>();
    }
    if let Some(values) = column.as_any().downcast_ref::<BinaryArray>() {
        return values
            .iter()
            .map(|value| {
                let group = match value {
                    Some(value) => key_group(value, max_parallelism)?,
                    None => key_group(b"null:binary", max_parallelism)?,
                };
                Ok(Some(group))
            })
            .collect::<Result<Vec<Option<u32>>, Error>>();
    }
    Err(Error::Process(format!(
        "partition key column has unsupported Arrow type {:?}",
        column.data_type()
    )))
}

#[cfg(test)]
mod routing_tests;

#[cfg(test)]
mod worker_pool_tests;

#[cfg(test)]
mod watermark_idle_tests;

/// Unit coverage for the private dispatch/routing helpers of the chain event
/// loops. These tests construct chains and envelopes directly so the error
/// and compensation arms are reachable without racing a full graph.
#[cfg(test)]
mod task_dispatch_tests;

/// Coverage for the chain event loops themselves (source and interior):
/// drain timeouts, reconnect cancellation, event-time gate failures, worker
/// pool supervision, alignment, and shutdown paths that the dispatch-level
/// tests above cannot reach. Everything drives the private loop functions
/// directly over hand-built chains, so no graph construction is needed.
#[cfg(test)]
mod task_loop_tests;
