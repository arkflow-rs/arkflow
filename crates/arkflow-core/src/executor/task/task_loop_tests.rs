use super::*;
use crate::event_time::WatermarkTracker;
use crate::executor::event_time_gate::{EventTimeGate, WindowTiming};
use crate::executor::graph::EdgeTarget;
use crate::input::Ack;
use crate::job::WatermarkStrategy;
use crate::job::{LateEventPolicy, TimeMode, TimeSpec, WatermarkSpec};
use crate::processor::Processor;
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, BinaryArray, Int64Array, Int8Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

const BUDGET: Duration = Duration::from_secs(30);

// ---------- doubles ----------

/// Acknowledgement recording settlements, with injectable failures.
#[derive(Default)]
struct ProbeAck {
    acks: AtomicUsize,
    aborts: AtomicUsize,
    fail_ack: AtomicBool,
    fail_abort: AtomicBool,
}

#[async_trait]
impl Ack for ProbeAck {
    async fn ack(&self) -> Result<(), Error> {
        if self.fail_ack.load(Ordering::SeqCst) {
            return Err(Error::Process("ack failed".into()));
        }
        self.acks.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn abort(&self) -> Result<(), Error> {
        if self.fail_abort.load(Ordering::SeqCst) {
            return Err(Error::Process("abort failed".into()));
        }
        self.aborts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

enum SourceStep {
    Batch(crate::MessageBatchRef, Arc<dyn Ack>),
    Disconnection,
}

/// A source whose `read` sequence and `connect` outcome are scripted.
struct ScriptSource {
    steps: Mutex<VecDeque<SourceStep>>,
    connect_fails: bool,
}

impl ScriptSource {
    fn with_steps(steps: Vec<SourceStep>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into_iter().collect()),
            connect_fails: true,
        })
    }

    fn idle() -> Arc<Self> {
        Self::with_steps(Vec::new())
    }
}

#[async_trait]
impl crate::input::Input for ScriptSource {
    async fn connect(&self) -> Result<(), Error> {
        if self.connect_fails {
            Err(Error::Connection("scripted connect failure".into()))
        } else {
            Ok(())
        }
    }
    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn Ack>), Error> {
        let step = self.steps.lock().unwrap().pop_front();
        match step {
            Some(SourceStep::Batch(batch, ack)) => Ok((batch, ack)),
            Some(SourceStep::Disconnection) => Err(Error::Disconnection),
            None => std::future::pending().await,
        }
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Processor returning `Deferred`: the acknowledgement stays unsettled,
/// which keeps a barrier's acknowledgement drain permanently blocking.
struct RetainAckProcessor {
    seen: Arc<AtomicUsize>,
}

/// A source whose `current_positions` never resolves: the barrier branch
/// parks inside the positions await until cancellation.
struct ParkingPositionsSource;

#[async_trait]
impl crate::input::Input for ParkingPositionsSource {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn Ack>), Error> {
        std::future::pending().await
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn current_positions(&self) -> Result<Vec<crate::checkpoint::SourcePosition>, Error> {
        std::future::pending().await
    }
}

#[async_trait]
impl Processor for RetainAckProcessor {
    async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
        self.seen.fetch_add(1, Ordering::SeqCst);
        Ok(ProcessResult::Deferred)
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Processor returning `None` (a filter), optionally failing `close`.
struct NoneProcessor {
    close_fails: bool,
}

#[async_trait]
impl Processor for NoneProcessor {
    async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
        Ok(ProcessResult::None)
    }
    async fn close(&self) -> Result<(), Error> {
        if self.close_fails {
            Err(Error::Process("close failed".into()))
        } else {
            Ok(())
        }
    }
}

/// Processor that blocks the delivery whose `ts` column matches
/// `gate_ts` on an externally held gate. Results are keyed by the same
/// match, so which worker claims which sequence stays irrelevant.
struct GatedScriptProcessor {
    gate: Arc<tokio::sync::Mutex<()>>,
    gate_ts: i64,
    gated: Mutex<Option<Result<ProcessResult, Error>>>,
    other: Mutex<Option<Result<ProcessResult, Error>>>,
}

impl GatedScriptProcessor {
    fn new(
        gate: Arc<tokio::sync::Mutex<()>>,
        gate_ts: i64,
        gated: Option<Result<ProcessResult, Error>>,
        other: Option<Result<ProcessResult, Error>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            gate,
            gate_ts,
            gated: Mutex::new(gated),
            other: Mutex::new(other),
        })
    }

    /// Every delivery forwards its batch unchanged (the empty slots fall
    /// back to `Single(batch)`); only `gate_ts` blocks.
    fn passthrough(gate: Arc<tokio::sync::Mutex<()>>, gate_ts: i64) -> Arc<Self> {
        Self::new(gate, gate_ts, None, None)
    }

    fn is_gated(&self, batch: &crate::MessageBatchRef) -> bool {
        let column = batch
            .record_batch()
            .column_by_name("ts")
            .and_then(|column| {
                column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
            })
            .expect("gated batches carry an int64 ts column");
        column.value(0) == self.gate_ts
    }
}

#[async_trait]
impl Processor for GatedScriptProcessor {
    async fn process(&self, batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
        let gated = self.is_gated(&batch);
        if gated {
            let _held = self.gate.lock().await;
        }
        let slot = if gated { &self.gated } else { &self.other };
        match slot.lock().unwrap().take() {
            Some(result) => result,
            None => Ok(ProcessResult::Single(batch)),
        }
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct FailingProcessor;

#[async_trait]
impl Processor for FailingProcessor {
    async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
        Err(Error::Process("injected processor failure".into()))
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// A sink that accepts every write.
struct NullOutput;

#[async_trait]
impl crate::output::Output for NullOutput {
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

fn ts_batch(value: i64) -> crate::MessageBatchRef {
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![value])) as ArrayRef],
        )
        .unwrap(),
    ))
}

fn event_time_spec() -> TimeSpec {
    TimeSpec {
        mode: TimeMode::EventTime,
        timestamp_field: Some("ts".into()),
        watermark: Some(WatermarkSpec {
            strategy: WatermarkStrategy::BoundedOutOfOrderness,
            out_of_orderness_ms: 100,
            idle_timeout_ms: Some(1_000),
        }),
        allowed_lateness_ms: 100,
        late_event_policy: LateEventPolicy::Update,
        late_event_route: None,
    }
}

fn barrier(id: &str, generation: u64) -> Envelope {
    Envelope::Barrier(crate::checkpoint::CheckpointBarrier {
        checkpoint_id: id.into(),
        generation,
        trace_context: None,
    })
}

/// Build an interior chain with `inputs` inbound channels.
fn interior_chain(
    parallelism: usize,
    processors: Vec<Arc<dyn Processor>>,
    inputs: usize,
) -> (Chain, Vec<flume::Sender<Envelope>>) {
    let mut chain = Chain::for_pool_test(parallelism, processors);
    chain.task_ids = vec!["m".into()];
    let mut senders = Vec::with_capacity(inputs);
    for _ in 0..inputs {
        let (tx, rx) = flume::bounded::<Envelope>(8192);
        chain.inputs.push(rx);
        senders.push(tx);
    }
    (chain, senders)
}

async fn settle(task: tokio::task::JoinHandle<Result<(), Error>>) -> Result<(), Error> {
    tokio::time::timeout(BUDGET, task)
        .await
        .expect("chain settles within timeout")
        .expect("chain task must not panic")
}

// ---------- source loop: barrier drain timeout ----------

/// A checkpoint barrier whose in-flight (non-held) acknowledgements never
/// drain must abort the round through the bounded timeout instead of
/// parking the source forever. Paused time walks the real 30-second bound
/// instantly.
#[tokio::test(start_paused = true)]
async fn barrier_drain_timeout_aborts_the_round_and_reports() {
    let seen = Arc::new(AtomicUsize::new(0));
    let mut chain =
        Chain::for_pool_test(1, vec![Arc::new(RetainAckProcessor { seen: seen.clone() })]);
    chain.task_ids = vec!["src".into()];
    let (barrier_tx, barrier_rx) = flume::bounded::<Envelope>(4);
    let (fail_tx, mut fail_rx) = tokio::sync::mpsc::unbounded_channel();
    let hook = ChainHooks {
        checkpoint: CheckpointHook {
            failure_reporter: Some(fail_tx),
            barrier_rx: Some(Arc::new(tokio::sync::Mutex::new(barrier_rx))),
            ..Default::default()
        },
        ..Default::default()
    };
    let source = ScriptSource::with_steps(vec![SourceStep::Batch(
        ts_batch(1_000),
        Arc::new(ProbeAck::default()),
    )]);
    chain.source = Some(source);
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, hook, token.clone()));
    // The delivery must be dispatched (and retained by the Deferred
    // processor) before the barrier arrives, so the drain is blocking.
    tokio::time::timeout(BUDGET, async {
        while seen.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the batch is dispatched before the barrier");
    barrier_tx
        .send_async(barrier("c-1", 1))
        .await
        .expect("barrier queued");
    let (_, report) = tokio::time::timeout(4 * BUDGET, fail_rx.recv())
        .await
        .expect("the drain timeout reports a checkpoint failure")
        .expect("reporter alive");
    assert!(
        report
            .to_string()
            .contains("drain timed out with 1 acknowledgements"),
        "{report}"
    );
    token.cancel();
    let result = settle(task).await;
    assert!(
        result.is_ok(),
        "an aborted round must not fail the chain: {result:?}"
    );
}

// ---------- source loop: cancellation inside the barrier branch ----------

/// A barrier branch parked on `current_positions` (or the snapshot and
/// barrier-delivery awaits that follow it) must observe the Job's
/// cancellation token and take the clean shutdown path instead of
/// parking the branch forever.
#[tokio::test]
async fn cancellation_during_barrier_positions_wait_unblocks_the_chain() {
    let mut chain = Chain::for_pool_test(1, vec![]);
    chain.task_ids = vec!["src".into()];
    chain.source = Some(Arc::new(ParkingPositionsSource));
    let (barrier_tx, barrier_rx) = flume::bounded::<Envelope>(4);
    let hook = ChainHooks {
        checkpoint: CheckpointHook {
            barrier_rx: Some(Arc::new(tokio::sync::Mutex::new(barrier_rx))),
            ..Default::default()
        },
        ..Default::default()
    };
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, hook, token.clone()));
    barrier_tx
        .send_async(barrier("c-1", 1))
        .await
        .expect("barrier queued");
    // Let the branch park inside the positions await, then cancel: the
    // chain must settle through the shutdown path, not hang.
    tokio::time::sleep(Duration::from_millis(20)).await;
    token.cancel();
    let result = settle(task).await;
    assert!(result.is_ok(), "{result:?}");
}

// ---------- source loop: structured input-channel closure ----------

/// A closed input channel surfaces as the dedicated `Error`
/// variant — downstream control flow matches the type, never the
/// message string.
#[tokio::test]
async fn closed_input_channel_maps_to_the_dedicated_variant() {
    let (sender, receiver) = flume::unbounded::<Envelope>();
    drop(sender);
    let (_, result) = recv_envelope(0, receiver).await;
    assert!(matches!(result, Err(Error::InputChannelClosed)));
}

// ---------- source loop: cancellation during reconnect backoff ----------

/// Cancelling the chain while a failed reconnect sleeps in its backoff
/// must take the clean shutdown path, not wait out the five-second sleep.
#[tokio::test(start_paused = true)]
async fn cancellation_during_reconnect_backoff_shuts_the_source_down() {
    let mut chain = Chain::for_pool_test(1, vec![]);
    chain.task_ids = vec!["src".into()];
    chain.source = Some(ScriptSource::with_steps(vec![SourceStep::Disconnection]));
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, ChainHooks::default(), token.clone()));
    // Let the chain park inside the reconnect backoff sleep, then cancel
    // well before the (fake) five-second timer can fire.
    tokio::time::sleep(Duration::from_millis(1)).await;
    token.cancel();
    let result = settle(task).await;
    assert!(result.is_ok(), "{result:?}");
}

// ---------- source loop: event-time gate failures ----------

fn poisoned_gate() -> (Arc<std::sync::Mutex<WatermarkTracker>>, EventTimeGate) {
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&event_time_spec()).unwrap(),
    ));
    let gate = EventTimeGate::new_with_shared_tracker(
        &event_time_spec(),
        vec![WindowTiming::Tumbling { size_ms: 1_000 }],
        tracker.clone(),
    )
    .unwrap();
    let poison = tracker.clone();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = poison.lock().unwrap();
        panic!("poison the shared watermark tracker");
    }));
    (tracker, gate)
}

#[tokio::test]
async fn a_poisoned_event_time_tracker_fails_the_source_chain_at_the_idle_tick() {
    let (_tracker, gate) = poisoned_gate();
    let mut chain = Chain::for_pool_test(1, vec![]);
    chain.task_ids = vec!["src".into()];
    chain.source_time = Some(event_time_spec());
    chain.source = Some(ScriptSource::idle());
    let hook = ChainHooks {
        event_time: EventTimeBinding {
            gate: Arc::new(tokio::sync::Mutex::new(Some(gate))),
            ..Default::default()
        },
        ..Default::default()
    };
    let error = settle(tokio::spawn(run_chain(
        chain,
        hook,
        CancellationToken::new(),
    )))
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("tracker lock is poisoned"),
        "{error}"
    );
}

#[tokio::test]
async fn a_poisoned_gate_flush_failure_during_cancellation_is_tolerated() {
    let (_tracker, gate) = poisoned_gate();
    let mut chain = Chain::for_pool_test(1, vec![]);
    chain.task_ids = vec!["src".into()];
    chain.source_time = Some(event_time_spec());
    chain.source = Some(ScriptSource::idle());
    let hook = ChainHooks {
        event_time: EventTimeBinding {
            gate: Arc::new(tokio::sync::Mutex::new(Some(gate))),
            ..Default::default()
        },
        ..Default::default()
    };
    let token = CancellationToken::new();
    token.cancel();
    let result = settle(tokio::spawn(run_chain(chain, hook, token))).await;
    assert!(result.is_ok(), "{result:?}");
}

/// Held gate rows flushed during cancellation whose dispatch fails are
/// discarded (debug-logged), never surfaced as a chain failure.
#[tokio::test]
async fn held_rows_flushed_during_cancellation_ignore_dispatch_failures() {
    let mut gate = EventTimeGate::new(
        &event_time_spec(),
        vec![WindowTiming::Tumbling { size_ms: 60_000 }],
    )
    .unwrap();
    let probe = Arc::new(ProbeAck::default());
    gate.observe_with_ack(0, ts_batch(1_000), probe.clone())
        .unwrap();
    assert!(gate.has_held(), "the row must be held by its open window");
    let mut chain = Chain::for_pool_test(1, vec![Arc::new(FailingProcessor)]);
    chain.task_ids = vec!["src".into()];
    chain.source_time = Some(event_time_spec());
    chain.source = Some(ScriptSource::idle());
    let hook = ChainHooks {
        event_time: EventTimeBinding {
            gate: Arc::new(tokio::sync::Mutex::new(Some(gate))),
            ..Default::default()
        },
        ..Default::default()
    };
    let token = CancellationToken::new();
    token.cancel();
    let result = settle(tokio::spawn(run_chain(chain, hook, token))).await;
    assert!(result.is_ok(), "{result:?}");
    assert!(probe.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn aborting_held_gate_acknowledgements_reports_the_first_failure() {
    let mut gate = EventTimeGate::new(
        &event_time_spec(),
        vec![WindowTiming::Tumbling { size_ms: 60_000 }],
    )
    .unwrap();
    let probe = Arc::new(ProbeAck::default());
    probe.fail_abort.store(true, Ordering::SeqCst);
    gate.observe_with_ack(0, ts_batch(1_000), probe.clone())
        .unwrap();
    let hook = ChainHooks {
        event_time: EventTimeBinding {
            gate: Arc::new(tokio::sync::Mutex::new(Some(gate))),
            ..Default::default()
        },
        ..Default::default()
    };
    let error = abort_event_time_held(&hook.event_time).await.unwrap_err();
    assert!(error.to_string().contains("abort failed"), "{error}");
}

// ---------- interior loop: worker pool supervision ----------

/// A fatal worker failure (acknowledgement failure on a consumed batch)
/// surfaces through the chain's failure arm, and the pool's cleanup error
/// (drain observes the recorded failure flag) is reported through the
/// bounded flush fence first.
#[tokio::test(start_paused = true)]
async fn a_fatal_worker_failure_fails_the_idle_tick_fence_and_the_chain() {
    let (chain, senders) =
        interior_chain(2, vec![Arc::new(NoneProcessor { close_fails: false })], 1);
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), probe.clone()))
        .await
        .unwrap();
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, ChainHooks::default(), token));
    let error = settle(task).await.unwrap_err();
    assert!(
        error.to_string().contains("failed before control fence")
            || error.to_string().contains("ack failed"),
        "the fatal failure must fail the chain: {error}"
    );
    assert!(probe.aborts.load(Ordering::SeqCst) >= 1);
}

/// A multi-input vertex handles one input channel closing while a
/// barrier is in flight and the other inputs keep the round open: the
/// closure contributes exactly one implicit EOS (buffered until the
/// round completes), the closed channel's reader is never re-registered
/// (the branch consumes it and continues), and the chain settles cleanly
/// when the survivors end. PA-P0-01's busy-spin refutation guard: any
/// refactor that lets the closed branch fall through to the tail
/// re-registration would re-poll a dead channel forever.
#[tokio::test(start_paused = true)]
async fn channel_close_during_in_flight_barrier_stays_idle_and_settles() {
    let (mut chain, mut senders) = interior_chain(1, vec![], 3);
    chain.task_ids = vec!["join".into()];
    let (fail_tx, mut fail_rx) = tokio::sync::mpsc::unbounded_channel();
    let hook = ChainHooks {
        checkpoint: CheckpointHook {
            failure_reporter: Some(fail_tx),
            ..Default::default()
        },
        ..Default::default()
    };
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, hook, token.clone()));

    // Barrier in flight: only input 1 received it (slots after the
    // removal below: [survivor = input 1, silent = input 2]).
    senders[1].send_async(barrier("c-1", 1)).await.unwrap();
    // Input 0's producer dies mid-alignment while input 2 stays open and
    // silent, so the round cannot complete from input 0's EOS alone.
    senders.remove(0);
    for value in 0..8 {
        senders[0]
            .send_async(Envelope::Data(
                ts_batch(value),
                Arc::new(ProbeAck::default()),
            ))
            .await
            .unwrap();
    }
    // Under a busy spin the loop never idles, time cannot auto-advance,
    // and this wait would hang instead of returning promptly.
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Input 2's barrier completes the round (input 0's buffered EOS is
    // released with it), then both survivors end; the chain must settle
    // cleanly and promptly.
    senders[1].send_async(barrier("c-1", 1)).await.unwrap();
    senders[0].send_async(barrier("c-2", 1)).await.unwrap();
    senders[0].send_async(Envelope::Eos).await.unwrap();
    senders[1].send_async(Envelope::Eos).await.unwrap();
    senders.clear();
    let result = settle(task).await;
    assert!(
        result.is_ok(),
        "the chain must terminate cleanly: {result:?}"
    );
    if let Ok((_, failure)) = fail_rx.try_recv() {
        panic!("a clean round must not report a checkpoint failure: {failure}");
    }
    token.cancel();
}

/// Cancellation while a worker sits on a gated delivery: the shutdown
/// path's `cancel_and_join` observes the fatal failure recorded just
/// before the worker exits, and the queued-but-unsubmitted delivery's
/// failing abort is only debug-logged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_with_a_wedged_pool_tolerates_cleanup_failures() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = gate.clone().lock_owned().await;
    let processor = GatedScriptProcessor::new(
        gate,
        1,
        Some(Ok(ProcessResult::None)),
        Some(Ok(ProcessResult::None)),
    );
    let (chain, mut senders) = interior_chain(2, vec![processor], 1);
    let wedged = Arc::new(ProbeAck::default());
    wedged.fail_ack.store(true, Ordering::SeqCst);
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), wedged.clone()))
        .await
        .unwrap();
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, ChainHooks::default(), token.clone()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Close the inputs first so the shutdown drain of queued envelopes
    // terminates; the wedged worker is then released into a fatal
    // acknowledgement failure whose cleanup error must be tolerated.
    drop(senders.swap_remove(0));
    token.cancel();
    drop(held);
    let result = settle(task).await;
    assert!(
        result.is_ok(),
        "cleanup failures must not fail shutdown: {result:?}"
    );
}

/// Shutdown with envelopes still queued on the inbound channels: each is
/// aborted (not acknowledged), and a failing abort is only debug-logged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_envelopes_are_aborted_on_cancellation() {
    let (chain, mut senders) = interior_chain(1, vec![], 1);
    let queued = Arc::new(ProbeAck::default());
    queued.fail_abort.store(true, Ordering::SeqCst);
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), queued.clone()))
        .await
        .unwrap();
    drop(senders.swap_remove(0));
    let token = CancellationToken::new();
    token.cancel();
    let result = settle(tokio::spawn(run_chain(chain, ChainHooks::default(), token))).await;
    assert!(result.is_ok(), "{result:?}");
}

/// The manager can keep a remote sender alive until after the kernel returns.
#[tokio::test(start_paused = true)]
async fn cancellation_waits_for_local_sender_but_not_remote_sender() {
    let (mut chain, mut senders) = interior_chain(1, vec![], 2);
    chain.first_remote_input = Some(1);
    let local = Arc::new(ProbeAck::default());
    let remote = Arc::new(ProbeAck::default());
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), local.clone()))
        .await
        .unwrap();
    senders[1]
        .send_async(Envelope::Data(ts_batch(2), remote.clone()))
        .await
        .unwrap();
    let mut cleanup = tokio::spawn(async move { shutdown_interior_chain(&chain, None).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut cleanup)
            .await
            .is_err(),
        "local drain still waits for local sender closure"
    );
    drop(senders.remove(0));
    tokio::time::timeout(Duration::from_secs(1), cleanup)
        .await
        .expect("remote sender does not hold the kernel open")
        .expect("no worker panic")
        .expect("clean cancellation");
    assert_eq!(local.acks.load(Ordering::SeqCst), 0);
    assert_eq!(remote.acks.load(Ordering::SeqCst), 0);
    assert_eq!(local.aborts.load(Ordering::SeqCst), 1);
    assert_eq!(remote.aborts.load(Ordering::SeqCst), 1);
    assert!(
        senders[0].is_disconnected(),
        "the remote sender remained held"
    );
}

/// End of stream on a pooled chain drains the worker pool in order: the
/// collector sees its result channel disconnect and flushes whatever is
/// left before the terminal EOS flows downstream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_close_eos_drains_the_pool_in_order_and_finishes() {
    let (tx, rx) = flume::bounded::<Envelope>(64);
    let (mut chain, mut senders) = interior_chain(
        2,
        vec![GatedScriptProcessor::passthrough(
            Arc::new(tokio::sync::Mutex::new(())),
            1,
        )],
        1,
    );
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    let first = Arc::new(ProbeAck::default());
    let second = Arc::new(ProbeAck::default());
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), first.clone()))
        .await
        .unwrap();
    senders[0]
        .send_async(Envelope::Data(ts_batch(2), second.clone()))
        .await
        .unwrap();
    drop(senders.swap_remove(0));
    let result = settle(tokio::spawn(run_chain(
        chain,
        ChainHooks::default(),
        CancellationToken::new(),
    )))
    .await;
    assert!(result.is_ok(), "{result:?}");
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
    assert!(matches!(rx.try_recv(), Ok(Envelope::Eos)));
    // The source acknowledgements settle only when the downstream
    // consumer acknowledges its fan-out branches, which this test does
    // not model.
    drop((first, second));
}

/// The collector's shutdown join is bounded: a collector stuck flushing
/// into a full, unwatched edge must fail the chain after the bound
/// instead of parking the EOS path forever. Paused time exercises the
/// real 30-second bound instantly.
#[tokio::test(start_paused = true)]
async fn a_collector_stuck_on_a_full_edge_fails_the_drain_within_its_bound() {
    let (tx, _undrained_rx) = flume::bounded::<Envelope>(1);
    let (mut chain, mut senders) = interior_chain(
        2,
        vec![GatedScriptProcessor::passthrough(
            Arc::new(tokio::sync::Mutex::new(())),
            1,
        )],
        1,
    );
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    for value in 1..=3 {
        senders[0]
            .send_async(Envelope::Data(
                ts_batch(value),
                Arc::new(ProbeAck::default()),
            ))
            .await
            .unwrap();
    }
    drop(senders.swap_remove(0));
    let error = tokio::time::timeout(
        4 * BUDGET,
        run_chain(chain, ChainHooks::default(), CancellationToken::new()),
    )
    .await
    .expect("the bounded drain fails the chain")
    .unwrap_err();
    // Either bound proves the contract: the collector's join times out
    // when the EOS drain reached it first, or the control fence times
    // out when the idle tick fenced the stuck pool first.
    assert!(
        error
            .to_string()
            .contains("did not finish draining within 30s")
            || error.to_string().contains("did not publish delivery"),
        "{error}"
    );
}

/// Workers publishing into a collector that already exited (cancellation)
/// settle their results through the abort path; a processor failure is
/// aborted exactly like ordinary output.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_collector_aborts_a_pending_processor_failure() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = gate.clone().lock_owned().await;
    let failure = || Error::Process("pooled operator failure".into());
    let processor =
        GatedScriptProcessor::new(gate.clone(), 1, Some(Err(failure())), Some(Err(failure())));
    let (chain, _senders) = interior_chain(2, vec![processor], 1);
    let token = CancellationToken::new();
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &token).expect("pooled chain");
    let first = Arc::new(ProbeAck::default());
    let second = Arc::new(ProbeAck::default());
    pool.submit((ts_batch(1), first.clone())).await.unwrap();
    pool.submit((ts_batch(2), second.clone())).await.unwrap();
    // Sequence 1 fails fast and parks in the collector's reorder buffer
    // (sequence 0 is still gated); cancellation then aborts it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    token.cancel();
    // Let the collector observe cancellation (aborting the buffered
    // sequence) before the gated sequence publishes into the void.
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(held);
    pool.cancel_and_join()
        .await
        .expect("cancellation drains the pool");
    assert!(first.aborts.load(Ordering::SeqCst) >= 1);
    assert!(second.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_collector_aborts_pending_outputs() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = gate.clone().lock_owned().await;
    let processor = GatedScriptProcessor::passthrough(gate, 1);
    let (chain, _senders) = interior_chain(2, vec![processor], 1);
    let token = CancellationToken::new();
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &token).expect("pooled chain");
    let first = Arc::new(ProbeAck::default());
    let second = Arc::new(ProbeAck::default());
    pool.submit((ts_batch(1), first.clone())).await.unwrap();
    pool.submit((ts_batch(2), second.clone())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    token.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(held);
    pool.cancel_and_join()
        .await
        .expect("cancellation drains the pool");
    assert!(first.aborts.load(Ordering::SeqCst) >= 1);
    assert!(second.aborts.load(Ordering::SeqCst) >= 1);
}

/// A fatal worker failure surfaces through the chain loop's failure arm:
/// the loop consumes the failure report, and the cleanup drain then sees
/// only the recorded failure flag (the message itself is spent).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fatal_worker_failure_surfaces_through_the_failure_arm() {
    let (chain, mut senders) =
        interior_chain(2, vec![Arc::new(NoneProcessor { close_fails: false })], 1);
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), probe.clone()))
        .await
        .unwrap();
    drop(senders.swap_remove(0));
    let error = settle(tokio::spawn(run_chain(
        chain,
        ChainHooks::default(),
        CancellationToken::new(),
    )))
    .await
    .unwrap_err();
    // The same fatal ack failure races to be observed first through one of
    // two surfaces: the chain loop's failure arm ("ack failed") or the
    // control fence noticing the pool's failure flag. Scheduler order
    // decides, so both are valid proofs that the failure surfaced.
    let message = error.to_string();
    assert!(
        message.contains("ack failed")
            || message.contains("worker pool failed before control fence"),
        "the fatal failure must surface: {error}"
    );
    assert!(probe.aborts.load(Ordering::SeqCst) >= 1);
}

/// Deliveries still queued when the pool is cancelled are aborted by the
/// drain instead of leaking their acknowledgements.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_pool_deliveries_are_aborted_by_the_drain() {
    let processor = GatedScriptProcessor::passthrough(Arc::new(tokio::sync::Mutex::new(())), 1);
    let (chain, _senders) = interior_chain(2, vec![processor], 1);
    let token = CancellationToken::new();
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &token).expect("pooled chain");
    // Cancel first: the workers exit without claiming, so the submitted
    // delivery stays in the work queue for the drain to abort.
    token.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let queued = Arc::new(ProbeAck::default());
    pool.submit((ts_batch(1), queued.clone())).await.unwrap();
    pool.cancel_and_join()
        .await
        .expect("the drained pool reports no failure");
    assert!(queued.aborts.load(Ordering::SeqCst) >= 1);
}

/// The control fence reports a pool that already recorded a fatal failure
/// instead of waiting for its publication deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_control_fence_reports_an_already_failed_pool() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = gate.clone().lock_owned().await;
    let processor = GatedScriptProcessor::new(
        gate,
        1,
        Some(Ok(ProcessResult::None)),
        Some(Ok(ProcessResult::None)),
    );
    let (chain, _senders) = interior_chain(2, vec![processor], 1);
    let token = CancellationToken::new();
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &token).expect("pooled chain");
    let probe = Arc::new(ProbeAck::default());
    probe.fail_ack.store(true, Ordering::SeqCst);
    pool.submit((ts_batch(1), probe.clone())).await.unwrap();
    drop(held);
    tokio::time::timeout(BUDGET, async {
        while !pool.failed.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pool records the fatal failure");
    let error = pool.flush().await.unwrap_err();
    assert!(
        error.to_string().contains("failed before control fence"),
        "{error}"
    );
    token.cancel();
    let _ = pool.cancel_and_join().await;
}

// ---------- interior loop: watermark late-row surfacing ----------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn window_late_row_counters_surface_into_the_kernel_metrics() {
    let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (mut chain, mut senders) = interior_chain(1, vec![], 1);
    chain.window_late_event_rows = Some(counter.clone());
    let metrics = Arc::new(crate::runtime::RuntimeMetrics::default());
    let hook = ChainHooks {
        metrics: Some(metrics.clone()),
        ..Default::default()
    };
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, hook, token));
    tokio::time::sleep(Duration::from_millis(50)).await;
    counter.store(7, Ordering::SeqCst);
    tokio::time::timeout(BUDGET, async {
        while metrics.kernel.late_events.load(Ordering::SeqCst) < 7 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the delta surfaces through the idle tick");
    drop(senders.swap_remove(0));
    let result = settle(task).await;
    assert!(result.is_ok(), "{result:?}");
}

/// A bounded input can hold back a watermark a still-open sibling already
/// reported. Ending that input must publish the newly eligible frontier
/// without waiting for another watermark, or ending the entire chain.
#[tokio::test]
async fn eos_releases_an_already_reported_sibling_watermark() {
    let (mut chain, _senders) = interior_chain(1, vec![], 3);
    let (tx, rx) = flume::bounded(16);
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    let hook = ChainHooks::default();
    let mut ended = BTreeSet::new();
    let mut marks = BTreeMap::new();
    let mut last = None;
    let started = std::time::Instant::now();

    for (index, input, expected, finished) in [
        (0, Envelope::Watermark(5), None, false),
        (1, Envelope::Watermark(50), None, false),
        (2, Envelope::Watermark(60), Some(5), false),
        (0, Envelope::Eos, Some(50), false),
        (2, Envelope::Eos, None, false), // retiring a faster input changes nothing
        (1, Envelope::Eos, None, true),  // final EOS stays on the normal finish path
    ] {
        assert_eq!(
            handle_envelope(
                &chain, &hook, index, input, &mut ended, None, &mut marks, started, &mut last,
            )
            .await
            .unwrap(),
            finished.then_some(ChainEnd::Eos)
        );
        if let Some(expected) = expected {
            assert!(
                matches!(rx.try_recv(), Ok(Envelope::Watermark(actual)) if actual == expected),
                "expected downstream watermark {expected}"
            );
        }
        assert!(rx.try_recv().is_err(), "unexpected extra control envelope");
    }
}

/// A non-final EOS may now wait for earlier processor output. Cancellation
/// during that fence is a clean shutdown, never a published watermark or a
/// premature failure. Manually polling the loop before cancelling makes the
/// fence pending deterministically rather than racing the idle tick.
#[tokio::test(start_paused = true)]
async fn cancellation_during_eos_watermark_fence_is_clean() {
    let gate = Arc::new(tokio::sync::Mutex::new(()));
    let held = gate.clone().lock_owned().await;
    let processor = GatedScriptProcessor::new(
        gate,
        1,
        Some(Ok(ProcessResult::None)),
        Some(Ok(ProcessResult::None)),
    );
    let (mut chain, senders) = interior_chain(2, vec![processor], 3);
    let (tx, rx) = flume::bounded(16);
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    let token = CancellationToken::new();
    let hook = ChainHooks::default();
    for (sender, watermark) in senders.iter().zip([5, 50, 60]) {
        sender
            .send_async(Envelope::Watermark(watermark))
            .await
            .unwrap();
    }
    let mut task = Box::pin(run_interior_chain(&chain, &hook, &token));
    assert!(futures::poll!(task.as_mut()).is_pending());
    assert!(matches!(rx.try_recv(), Ok(Envelope::Watermark(5))));
    assert!(rx.try_recv().is_err());

    // The EOS follows a delivery whose worker cannot publish while the
    // gate is held. The reader consumes both, then waits inside the fence.
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), probe()))
        .await
        .unwrap();
    senders[0].send_async(Envelope::Eos).await.unwrap();
    assert!(futures::poll!(task.as_mut()).is_pending());
    assert!(senders[0].is_empty());
    assert!(rx.try_recv().is_err());

    token.cancel();
    drop(senders);
    assert!(futures::poll!(task.as_mut()).is_pending());
    drop(held);
    let result = tokio::time::timeout(BUDGET, task).await.unwrap();
    assert!(
        result.is_ok(),
        "cancelled EOS fence must shut down cleanly: {result:?}"
    );
    assert!(matches!(rx.try_recv(), Ok(Envelope::Eos)));
    assert!(rx.try_recv().is_err());
}

/// A failure of an actual control fence must not be mistaken for a
/// requested shutdown, even when the caller was processing a non-final EOS.
#[tokio::test]
async fn eos_watermark_fence_preserves_worker_failure() {
    let (chain, _senders) =
        interior_chain(2, vec![Arc::new(NoneProcessor { close_fails: false })], 2);
    let token = CancellationToken::new();
    let hook = ChainHooks::default();
    let pool = ProcessorWorkerPool::start(&chain, &hook, &token).unwrap();
    pool.failed.store(true, Ordering::Release);
    let now = std::time::Instant::now();
    let mut marks = BTreeMap::from([(0, (5, now)), (1, (50, now))]);
    let result = handle_envelope(
        &chain,
        &hook,
        0,
        Envelope::Eos,
        &mut BTreeSet::new(),
        Some(&pool),
        &mut marks,
        now,
        &mut Some(5),
    )
    .await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("failed before control fence"));
    let _ = pool.cancel_and_join().await;
}

// ---------- interior loop: alignment ----------

/// A channel that closes while another input still aligns a barrier lets
/// the EOS complete the alignment; a released buffer that ends every
/// input finishes the chain through the ordered EOS path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_inputs_complete_alignment_and_finish_the_chain() {
    let (tx, rx) = flume::bounded::<Envelope>(64);
    let seen = Arc::new(AtomicUsize::new(0));
    let (mut chain, mut senders) = interior_chain(
        2,
        vec![Arc::new(RetainAckProcessor { seen: seen.clone() })],
        2,
    );
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    let token = CancellationToken::new();
    let task = tokio::spawn(run_chain(chain, ChainHooks::default(), token));
    // Input 0: one data envelope, then the barrier, then the producer
    // drops; input 1 closes without a barrier. The data envelope's
    // processing is the deterministic ordering signal.
    senders[0]
        .send_async(Envelope::Data(ts_batch(1), probe()))
        .await
        .unwrap();
    tokio::time::timeout(BUDGET, async {
        while seen.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pre-barrier data is processed first");
    senders[0].send_async(barrier("c-2", 2)).await.unwrap();
    drop(senders.swap_remove(0));
    // Input 0's channel-close surfaces as an EOS buffered behind the
    // in-flight barrier; input 1's close then completes the alignment and
    // the released EOS pair ends the chain.
    tokio::time::sleep(Duration::from_millis(150)).await;
    drop(senders.pop().unwrap());
    let result = settle(task).await;
    assert!(result.is_ok(), "{result:?}");
    let mut saw_barrier = false;
    while let Ok(envelope) = rx.try_recv() {
        if matches!(envelope, Envelope::Barrier(_)) {
            saw_barrier = true;
        }
    }
    assert!(saw_barrier, "the aligned barrier must be forwarded");
}

/// Exceeding the alignment bound fails the round through the failure
/// reporter, flushes the pool, and releases the buffered envelopes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alignment_overflow_fails_the_round_and_releases_the_buffer() {
    let (tx, rx) = flume::bounded::<Envelope>(8192);
    let (mut chain, mut senders) = interior_chain(
        2,
        vec![GatedScriptProcessor::passthrough(
            Arc::new(tokio::sync::Mutex::new(())),
            1,
        )],
        2,
    );
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    let (fail_tx, mut fail_rx) = tokio::sync::mpsc::unbounded_channel();
    let hook = ChainHooks {
        checkpoint: CheckpointHook {
            failure_reporter: Some(fail_tx),
            ..Default::default()
        },
        ..Default::default()
    };
    // Input 0 aligns a barrier, then floods its own post-barrier data to
    // exceed the 1024-envelope bound regardless of the reader
    // interleaving. (Input 0's data is buffered because its barrier has
    // already arrived; data from a still-waiting input would be
    // pre-barrier and must pass through instead.)
    senders[0].send_async(barrier("c-3", 3)).await.unwrap();
    for value in 0..1_100 {
        senders[0]
            .send_async(Envelope::Data(
                ts_batch(value),
                Arc::new(ProbeAck::default()),
            ))
            .await
            .unwrap();
    }
    let task = tokio::spawn(run_chain(chain, hook, CancellationToken::new()));
    let (_, report) = tokio::time::timeout(BUDGET, fail_rx.recv())
        .await
        .expect("the overflow reports a checkpoint failure")
        .expect("reporter alive");
    assert!(report.to_string().contains("exceeded the"), "{report}");
    drop(senders.swap_remove(0));
    drop(senders.pop().unwrap());
    let result = settle(task).await;
    assert!(result.is_ok(), "{result:?}");
    let mut datas = 0;
    while let Ok(envelope) = rx.try_recv() {
        if matches!(envelope, Envelope::Data(_, _)) {
            datas += 1;
        }
    }
    assert!(datas >= 1_000, "released envelopes must flow: {datas}");
}

// ---------- dispatch helpers ----------

fn probe() -> Arc<ProbeAck> {
    Arc::new(ProbeAck::default())
}

fn ready_slice(
    action: crate::event_time::WindowAction,
) -> (crate::MessageBatchRef, crate::event_time::WindowAction) {
    (ts_batch(1), action)
}

fn session_chain(processor: Arc<dyn Processor>) -> Chain {
    let mut chain = Chain::for_pool_test(1, vec![processor]);
    chain.task_ids = vec!["m".into()];
    chain.window_timings = vec![WindowTiming::Session { gap_ms: 100 }];
    chain
}

#[tokio::test]
async fn dynamic_sessions_forward_the_watermark_before_the_current_slice() {
    let (tx, rx) = flume::bounded::<Envelope>(8);
    let mut chain = session_chain(Arc::new(NoneProcessor { close_fails: false }));
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    dispatch_gate_outputs(
        &chain,
        &ChainHooks::default(),
        vec![ready_slice(crate::event_time::WindowAction::Emit)],
        vec![probe()],
        vec![false],
        vec![],
        Some(1_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Watermark(1_000))));

    // The same insertion on a closed edge fails the whole dispatch and
    // aborts every acknowledgement it still owns.
    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let mut chain = session_chain(Arc::new(FailingProcessor));
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(dead_tx)]);
    let ack = probe();
    let error = dispatch_gate_outputs(
        &chain,
        &ChainHooks::default(),
        vec![ready_slice(crate::event_time::WindowAction::Emit)],
        vec![ack.clone()],
        vec![false],
        vec![],
        Some(1_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
    assert!(ack.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn dynamic_sessions_append_the_tail_watermark_past_the_last_slice() {
    let (tx, rx) = flume::bounded::<Envelope>(8);
    let mut chain = session_chain(Arc::new(NoneProcessor { close_fails: false }));
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(tx)]);
    dispatch_gate_outputs(
        &chain,
        &ChainHooks::default(),
        vec![],
        vec![],
        vec![],
        vec![],
        Some(2_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Watermark(2_000))));

    let (dead_tx, dead_rx) = flume::bounded::<Envelope>(1);
    drop(dead_rx);
    let mut chain = session_chain(Arc::new(FailingProcessor));
    chain
        .outputs
        .insert("m".into(), vec![EdgeTarget::Forward(dead_tx)]);
    let error = dispatch_gate_outputs(
        &chain,
        &ChainHooks::default(),
        vec![],
        vec![],
        vec![],
        vec![],
        Some(2_000),
        0,
        true,
        Some(0),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("downstream channel closed"),
        "{error}"
    );
}

#[tokio::test]
async fn a_failing_gated_slice_compensates_published_and_dropped_acknowledgements() {
    let chain = session_chain(Arc::new(FailingProcessor));
    let ready = probe();
    let dropped = probe();
    let error = dispatch_gate_outputs(
        &chain,
        &ChainHooks::default(),
        vec![ready_slice(crate::event_time::WindowAction::Emit)],
        vec![ready.clone()],
        vec![false],
        vec![dropped.clone()],
        None,
        0,
        true,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("injected processor failure"),
        "{error}"
    );
    assert!(ready.aborts.load(Ordering::SeqCst) >= 1);
    assert!(dropped.aborts.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn barrier_spans_parent_onto_a_remote_trace_context() {
    let chain = interior_chain(1, vec![], 0).0;
    let mut with_context = crate::checkpoint::CheckpointBarrier {
        checkpoint_id: "c-9".into(),
        generation: 9,
        trace_context: Some("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01".into()),
    };
    let _span = barrier_span(&chain, &with_context);
    with_context.trace_context = Some("garbage".into());
    let _span = barrier_span(&chain, &with_context);
    with_context.trace_context = None;
    let _span = barrier_span(&chain, &with_context);
}

// ---------- process_chain / process_generated_batches arms ----------

fn simple_chain(processor: Arc<dyn Processor>) -> Chain {
    let mut chain = Chain::for_pool_test(1, vec![processor]);
    chain.task_ids = vec!["m".into()];
    chain
}

#[tokio::test]
async fn an_empty_multiple_result_with_a_failing_ack_is_fatal() {
    struct EmptyMultiple;
    #[async_trait]
    impl Processor for EmptyMultiple {
        async fn process(&self, _batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            Ok(ProcessResult::Multiple(Vec::new()))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let chain = simple_chain(Arc::new(EmptyMultiple));
    let ack = probe();
    ack.fail_ack.store(true, Ordering::SeqCst);
    let error = dispatch_data(&chain, ts_batch(1), ack.clone(), None, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ack failed"), "{error}");
}

#[tokio::test]
async fn a_none_result_with_a_failing_ack_is_fatal() {
    let chain = simple_chain(Arc::new(NoneProcessor { close_fails: false }));
    let ack = probe();
    ack.fail_ack.store(true, Ordering::SeqCst);
    let error = dispatch_data(&chain, ts_batch(1), ack.clone(), None, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ack failed"), "{error}");
}

#[tokio::test]
async fn multiple_with_ack_results_reuse_their_replacement_acknowledgements() {
    struct Replacing;
    #[async_trait]
    impl Processor for Replacing {
        async fn process(&self, batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            let replacement = probe();
            Ok(ProcessResult::MultipleWithAck(vec![(batch, replacement)]))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let chain = simple_chain(Arc::new(Replacing));
    dispatch_data(&chain, ts_batch(1), probe(), None, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn processor_errors_bump_the_runtime_and_chain_metrics() {
    let chain = simple_chain(Arc::new(FailingProcessor));
    let metrics = Arc::new(crate::runtime::RuntimeMetrics::default());
    let chain_metrics = metrics.kernel.chain("m");
    let error = dispatch_data(
        &chain,
        ts_batch(1),
        probe(),
        Some(&metrics),
        Some(&chain_metrics),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("injected processor failure"),
        "{error}"
    );
    assert_eq!(metrics.processing_errors.load(Ordering::SeqCst), 1);
    assert_eq!(chain_metrics.errors.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_sink_acknowledgement_failure_after_a_successful_write_is_fatal() {
    let mut chain = Chain::for_pool_test(1, vec![]);
    chain.task_ids = vec!["m".into()];
    chain.sink = Some(Arc::new(NullOutput));
    let ack = probe();
    ack.fail_ack.store(true, Ordering::SeqCst);
    let error = dispatch_data(&chain, ts_batch(1), ack.clone(), None, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ack failed"), "{error}");
}

#[tokio::test]
async fn generated_single_results_carry_their_acknowledgement_forward() {
    struct SingleOnce {
        used: AtomicBool,
    }
    #[async_trait]
    impl Processor for SingleOnce {
        async fn process(&self, batch: crate::MessageBatchRef) -> Result<ProcessResult, Error> {
            assert!(!self.used.swap(true, Ordering::SeqCst));
            Ok(ProcessResult::Single(batch))
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }
    let processor: Arc<dyn Processor> = Arc::new(SingleOnce {
        used: AtomicBool::new(false),
    });
    let ack = probe();
    let outputs = process_generated_batches(
        &processor,
        vec![ProcessedBatch {
            batch: ts_batch(1),
            ack: ack.clone(),
        }],
    )
    .await
    .unwrap();
    assert_eq!(outputs.len(), 1);
    outputs[0].ack.ack().await.unwrap();
    assert_eq!(ack.acks.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn process_chain_errors_convert_into_fatal_failures() {
    let error = ProcessChainError::from(Error::Process("conversion".into()));
    match error {
        ProcessChainError::Fatal(failure) => {
            assert!(failure.error.to_string().contains("conversion"));
            assert!(failure.acknowledgements.is_empty());
        }
        ProcessChainError::Processor(_) => panic!("plain errors are fatal, not routed"),
        ProcessChainError::Sink(_) => panic!("plain errors are fatal, not sink failures"),
    }
}

// ---------- failure routing / compensation ----------

fn processor_failure_with(ack: Arc<dyn Ack>) -> ProcessorFailure {
    ProcessorFailure {
        error: Error::Process("operator failed".into()),
        batch: ts_batch(1),
        ack,
        siblings: Vec::new(),
        failed_task_id: "m".into(),
    }
}

#[tokio::test]
async fn aborting_a_pooled_failure_with_a_failing_abort_reports_both() {
    let chain = simple_chain(Arc::new(NoneProcessor { close_fails: false }));
    let ack = probe();
    ack.fail_abort.store(true, Ordering::SeqCst);
    let error = flush_pool_result(
        &chain,
        PoolResult::ProcessorFailure(processor_failure_with(ack)),
        &BTreeMap::new(),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("operator failed")
            && error.to_string().contains("acknowledgement abort failed"),
        "{error}"
    );
}

#[tokio::test]
async fn aborting_a_fatal_failure_with_a_failing_abort_reports_both() {
    let ack = probe();
    ack.fail_abort.store(true, Ordering::SeqCst);
    let error = abort_fatal_failure(FatalFailure {
        error: Error::Process("fatal".into()),
        acknowledgements: vec![ack],
    })
    .await;
    assert!(
        error.to_string().contains("fatal")
            && error.to_string().contains("acknowledgement abort failed"),
        "{error}"
    );
}

// ---------- edge routing ----------

#[tokio::test]
async fn partition_mismatch_errors_propagate_from_data_routing() {
    let (tx0, _rx0) = flume::bounded::<Envelope>(1);
    let (tx1, _rx1) = flume::bounded::<Envelope>(1);
    let error = send_to_targets(
        Some(&vec![EdgeTarget::Partitioned {
            channels: vec![tx0, tx1],
            key_field: "ts".into(),
            key_group_ranges: vec![crate::job::KeyGroupRange { start: 0, end: 15 }],
            max_parallelism: 16,
        }]),
        Envelope::Data(ts_batch(1), probe()),
        true,
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("2 channels but 1 key-group ranges"),
        "{error}"
    );
}

#[tokio::test]
async fn a_single_channel_partitioned_edge_routes_without_hashing() {
    let (tx, rx) = flume::bounded::<Envelope>(4);
    let probe = Arc::new(ProbeAck::default());
    send_to_targets(
        Some(&vec![EdgeTarget::Partitioned {
            channels: vec![tx],
            key_field: "absent".into(),
            key_group_ranges: vec![crate::job::KeyGroupRange { start: 0, end: 15 }],
            max_parallelism: 16,
        }]),
        Envelope::Data(ts_batch(1), probe.clone()),
        true,
    )
    .await
    .unwrap();
    assert!(matches!(rx.try_recv(), Ok(Envelope::Data(_, _))));
}

#[test]
fn routing_skips_subtasks_whose_key_group_range_is_empty() {
    let batch = crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)])),
            vec![Arc::new(datafusion::arrow::array::StringArray::from(vec![
                "alpha",
            ]))],
        )
        .unwrap(),
    );
    // The second range covers no key group: its subtask is skipped.
    let routed = partition_batch_by_key_hash(
        &batch,
        "key",
        2,
        &[
            crate::job::KeyGroupRange { start: 0, end: 15 },
            crate::job::KeyGroupRange { start: 1, end: 0 },
        ],
        16,
    )
    .unwrap();
    assert!(routed[0].is_some());
    assert!(routed[1].is_none());
}

#[test]
fn hash_column_covers_the_remaining_null_sentinels() {
    let max_parallelism = 16u32;
    let group = |bytes: &[u8]| crate::job::key_group_for_key(bytes, max_parallelism).unwrap();
    let small_ints = hash_column(&Int8Array::from(vec![Some(1i8), None]), max_parallelism).unwrap();
    assert_eq!(small_ints[0].unwrap(), group(&1i8.to_be_bytes()));
    assert_eq!(small_ints[1].unwrap(), group(b"null:i8"));

    let binaries = hash_column(
        &BinaryArray::from_opt_vec(vec![Some(&b"b"[..]), None]),
        max_parallelism,
    )
    .unwrap();
    assert_eq!(binaries[0].unwrap(), group(b"b"));
    assert_eq!(binaries[1].unwrap(), group(b"null:binary"));
}
