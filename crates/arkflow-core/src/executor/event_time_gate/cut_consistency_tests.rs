use super::*;
use crate::job::{TimeMode, WatermarkSpec, WatermarkStrategy};
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;

fn spec(policy: LateEventPolicy, lateness: u64) -> TimeSpec {
    TimeSpec {
        mode: TimeMode::EventTime,
        timestamp_field: Some("ts".into()),
        watermark: Some(WatermarkSpec {
            strategy: WatermarkStrategy::Monotonous,
            out_of_orderness_ms: 0,
            idle_timeout_ms: None,
        }),
        allowed_lateness_ms: lateness,
        late_event_policy: policy,
        late_event_route: None,
    }
}

fn nullable_batch(times: Vec<Option<i64>>) -> crate::MessageBatchRef {
    let count = times.len();
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, true),
                Field::new("key", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(times)),
                Arc::new(StringArray::from(vec!["a"; count])),
            ],
        )
        .unwrap(),
    ))
}

fn times_of(decision: &GateDecision) -> Vec<Option<i64>> {
    decision
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Task 4.2: the batch watermark advances BEFORE the current rows are
/// classified, so a batch `[2100, 100]` classifies row 100 by the
/// configured late policy and only the genuinely future row stays held.
#[test]
fn batch_watermark_advances_before_classifying_current_rows() {
    // Drop policy: the old row is dropped (its acknowledgement completes
    // immediately); the future row stays held.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(2_100), Some(100)]))
        .unwrap();
    assert!(decision.ready.is_empty(), "Drop: nothing is ready");
    assert_eq!(decision.dropped_acks.len(), 1, "Drop: old row dropped");
    assert!(gate.has_held(), "Drop: future row stays held");

    // Route policy: the old row goes to the side output branch.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Route, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(2_100), Some(100)]))
        .unwrap();
    assert_eq!(decision.ready.len(), 1, "Route: old row routed");
    assert_eq!(decision.ready[0].1, WindowAction::Route);
    assert_eq!(times_of(&decision), vec![Some(100)]);
    assert!(gate.has_held(), "Route: future row stays held");

    // Update policy within allowed lateness: the old row is marked for
    // update against the window aggregate.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Update, 2_000), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(2_100), Some(100)]))
        .unwrap();
    assert_eq!(decision.ready.len(), 1, "Update: old row marked");
    assert_eq!(decision.ready[0].1, WindowAction::Update);
    assert_eq!(times_of(&decision), vec![Some(100)]);
    assert!(gate.has_held(), "Update: future row stays held");
}

/// Task 4.2: a null timestamp cannot compute a window end; it must route
/// (side output) or drop, never stay held holding its acknowledgement.
#[test]
fn null_timestamps_route_or_drop_without_indefinite_hold() {
    // With a Route policy the null row goes to the side output; the
    // valid future row stays held for its window.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Route, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(100), None]))
        .unwrap();
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].1, WindowAction::Route);
    assert_eq!(times_of(&decision), vec![None]);
    assert_eq!(decision.dropped_acks.len(), 0);
    assert!(gate.has_held(), "the valid future row stays held");

    // Without a route, the null row is dropped and acknowledged.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(100), None]))
        .unwrap();
    assert!(decision.ready.is_empty());
    assert_eq!(decision.dropped_acks.len(), 1);
    assert!(gate.has_held(), "the valid future row stays held");
}

/// Task 4.2: a held row whose window closed re-emits (and a null row
/// held by an older gate release also routes/drops instead of looping).
#[test]
fn update_policy_releases_held_rows_through_watermark() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Update, 1_000), vec![1_000]).unwrap();
    let first = gate.observe(0, nullable_batch(vec![Some(100)])).unwrap();
    assert!(first.ready.is_empty());
    assert!(gate.has_held());
    // A later batch closes [0, 1000): the held 100 was a normal future
    // row at observe time, so it emits rather than being treated late.
    let second = gate.observe(0, nullable_batch(vec![Some(1_500)])).unwrap();
    assert!(times_of(&second).contains(&Some(100)));
}

/// Verification 2026-09-11 (repair-unified-runtime-review-regressions
/// task 4.2): exact counter assertions over multi-row batches for every
/// late decision — Drop, Route, and Update — plus rows without a
/// timestamp. `GateDecision::late_event_rows` is the value the runtime
/// feeds into the kernel late-event counter (`executor/task.rs`,
/// `record_late_event_rows`); the unwired `EventTimeMetrics` type is
/// deliberately not asserted here.
#[test]
fn late_event_rows_count_each_late_decision_exactly() {
    // Drop: a batch [2_100, 100, 300, None, 2_500] advances the watermark
    // to 2_500 first; 100 and 300 fall into the closed [0,1000) window
    // (two drops), the null row is invalid (one drop), and the 2_100 and
    // 2_500 rows stay held in the open [2000,3000) window.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(
            0,
            nullable_batch(vec![Some(2_100), Some(100), Some(300), None, Some(2_500)]),
        )
        .unwrap();
    assert_eq!(
        decision.late_event_rows, 3,
        "two late drops plus one invalid timestamp"
    );
    assert!(decision.ready.is_empty(), "Drop: nothing is ready");
    // One acknowledgement per dropped outcome group: the two late rows
    // share one group, the invalid row forms its own.
    assert_eq!(decision.dropped_acks.len(), 2);
    assert!(gate.has_held(), "the two future rows stay held");

    // Route: both late rows are routed to the side output in one grouped
    // delivery and counted; the future row stays held.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Route, 0), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(2_400), Some(100), Some(300)]))
        .unwrap();
    assert_eq!(decision.late_event_rows, 2, "two late routes");
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].1, WindowAction::Route);
    assert_eq!(times_of(&decision), vec![Some(100), Some(300)]);
    assert!(gate.has_held(), "the future row stays held");

    // Update: within allowed lateness both late rows are marked for the
    // window update and counted; the future row stays held.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Update, 2_000), vec![1_000]).unwrap();
    let decision = gate
        .observe(0, nullable_batch(vec![Some(2_100), Some(100), Some(300)]))
        .unwrap();
    assert_eq!(decision.late_event_rows, 2, "two late updates");
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].1, WindowAction::Update);
    assert_eq!(times_of(&decision), vec![Some(100), Some(300)]);
    assert!(gate.has_held(), "the future row stays held");
}

/// Verification (repair-kernel-review-findings task 2.4): the three
/// subtler late-count branches that the multi-row tumbling test cannot
/// reach — a held row counted while still held (Drop marks closed
/// memberships as exclusions immediately), a released row counted
/// through its exclusions although its action is Emit, and a
/// `route_late` row counted exactly once even though `collect_outcomes`
/// publishes a second Route output group for it.
#[test]
fn late_event_rows_count_sliding_exclusions_and_route_late_once() {
    let sliding = vec![WindowTiming::Sliding {
        size_ms: 5,
        slide_ms: 2,
    }];

    // (a) Drop policy: the held ts=4 row is counted the moment its [0,5)
    // membership closes, while it is still held for [2,7) and [4,9).
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), sliding.clone()).unwrap();
    gate.observe(0, nullable_batch(vec![Some(4)])).unwrap();
    let held_count = gate.observe(0, nullable_batch(vec![Some(6)])).unwrap();
    assert_eq!(
        held_count.late_event_rows, 1,
        "held row counted via its closed-membership exclusions"
    );

    // (b) A fresh gate: the release of the held row counts through its
    // exclusions even though its action is Emit (the latest membership
    // is the row's on-time one). The current ts=9 row holds, so it
    // contributes no count.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), sliding.clone()).unwrap();
    gate.observe(0, nullable_batch(vec![Some(4)])).unwrap();
    let released = gate.observe(0, nullable_batch(vec![Some(9)])).unwrap();
    assert_eq!(
        released.late_event_rows, 1,
        "released row counted once through its exclusions"
    );
    assert_eq!(released.ready.len(), 1);
    assert_eq!(released.ready[0].1, WindowAction::Emit);
    let exclusions = released.ready[0]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(exclusions.value(0), "5,7");

    // (c) Route policy: the same release produces TWO output groups (the
    // Emit main path and the Route side output) but the row is counted
    // exactly once.
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Route, 0), sliding).unwrap();
    gate.observe(0, nullable_batch(vec![Some(4)])).unwrap();
    let routed = gate.observe(0, nullable_batch(vec![Some(9)])).unwrap();
    assert_eq!(routed.ready.len(), 2, "Emit group plus Route group");
    assert_eq!(
        routed.late_event_rows, 1,
        "a route_late row is counted once, not once per output group"
    );
}
/// Ack that records which settlement it received (the gate aborts the
/// evicted delivery on a spawned task, so the flag is polled).
struct SettlementRecordingAck {
    acked: std::sync::atomic::AtomicBool,
    aborted: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::input::Ack for SettlementRecordingAck {
    async fn ack(&self) -> Result<(), Error> {
        self.acked.store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
    async fn abort(&self) -> Result<(), Error> {
        self.aborted
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}

/// Pins the eviction semantics end to end: the OLDEST delivery is
/// aborted (observable on its ack — never acknowledged), the survivor
/// stays held with its own data, and a later watermark advance releases
/// the survivor (not the evicted rows).
#[tokio::test]
async fn held_eviction_aborts_the_oldest_delivery_and_keeps_the_survivor() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(1);

    let oldest_ack = Arc::new(SettlementRecordingAck {
        acked: std::sync::atomic::AtomicBool::new(false),
        aborted: std::sync::atomic::AtomicBool::new(false),
    });
    let survivor_ack = Arc::new(SettlementRecordingAck {
        acked: std::sync::atomic::AtomicBool::new(false),
        aborted: std::sync::atomic::AtomicBool::new(false),
    });

    gate.observe_with_ack(0, nullable_batch(vec![Some(2_500)]), oldest_ack.clone())
        .unwrap();
    // The second future row exceeds the cap: the OLDEST delivery is
    // evicted (its abort runs on a spawned task).
    gate.observe_with_ack(0, nullable_batch(vec![Some(2_600)]), survivor_ack.clone())
        .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !oldest_ack
        .aborted
        .load(std::sync::atomic::Ordering::Acquire)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the evicted delivery's abort never ran"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert!(
        !oldest_ack.acked.load(std::sync::atomic::Ordering::Acquire),
        "an evicted delivery is aborted, never acknowledged"
    );
    assert!(
        !survivor_ack
            .aborted
            .load(std::sync::atomic::Ordering::Acquire)
            && !survivor_ack
                .acked
                .load(std::sync::atomic::Ordering::Acquire),
        "the surviving delivery stays pending while held"
    );
    assert_eq!(gate.held_row_totals_for_test(), (1, 1, 1));

    // A later row advances the tracker watermark (observe feeds only the
    // CURRENT batch to the tracker; held rows are not re-fed) past the
    // survivor's window end, releasing the SURVIVOR's row (2_600); the
    // evicted delivery (2_500) is gone. Raise the cap first so the
    // advancing row itself is not evicted.
    gate.set_held_row_cap_for_test(10);
    let released = gate.observe(0, nullable_batch(vec![Some(3_600)])).unwrap();
    assert_eq!(times_of(&released), vec![Some(2_600)]);
    // The advancing row stays held (its own window is still open).
    assert_eq!(gate.held_row_totals_for_test(), (1, 1, 1));
}

#[test]
fn held_rows_are_evicted_beyond_the_cap() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(1);
    // Two future rows in two batches: the second push puts held_rows at
    // 2 > 1, evicting the OLDEST batch (abort + replay semantics).
    gate.observe(0, nullable_batch(vec![Some(2_500)])).unwrap();
    let decision = gate.observe(0, nullable_batch(vec![Some(2_600)])).unwrap();
    assert!(decision.ready.is_empty());
    assert_eq!(gate.held_row_totals_for_test(), (1, 1, 1));
    assert!(gate.has_held());
}

/// An ack whose abort() never completes (holds the settlement in
/// flight) and one whose abort() always fails (retention path).
struct HangingAbortAck {
    gate: std::sync::Arc<tokio::sync::Notify>,
}
#[async_trait::async_trait]
impl crate::input::Ack for HangingAbortAck {
    async fn ack(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn abort(&self) -> Result<(), Error> {
        self.gate.notified().await;
        Err(Error::Process("abort always fails".into()))
    }
}

struct FailingAbortAck {
    attempts: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl crate::input::Ack for FailingAbortAck {
    async fn ack(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn abort(&self) -> Result<(), Error> {
        self.attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Error::Process("abort always fails".into()))
    }
}

/// CR3-1: the outstanding-abort bound fails the observation closed —
/// sustained overflow with slow settlements must not grow detached
/// abort work without limit.
#[tokio::test]
async fn eviction_aborts_are_bounded_and_fail_closed() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(1);
    gate.set_max_outstanding_eviction_aborts_for_test(1);

    // First eviction spawns a settlement that never completes.
    let hang = std::sync::Arc::new(tokio::sync::Notify::new());
    let hanging = Arc::new(HangingAbortAck { gate: hang.clone() });
    gate.observe_with_ack(0, nullable_batch(vec![Some(2_500)]), hanging)
        .unwrap();
    gate.observe_with_ack(
        0,
        nullable_batch(vec![Some(2_600)]),
        Arc::new(FailingAbortAck {
            attempts: std::sync::atomic::AtomicUsize::new(0),
        }),
    )
    .unwrap();
    // Give the spawned (hanging) settlement a moment to be in flight.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // The next overflow exceeds the outstanding bound: closed.
    let Err(error) = gate.observe(0, nullable_batch(vec![Some(2_700)])) else {
        panic!("past the outstanding bound the observation must fail closed");
    };
    let message = error.to_string();
    assert!(
        message.contains("outstanding"),
        "error names the bound: {message}"
    );
    // Release the hanging settlement so the test task can end.
    hang.notify_one();
}

/// CR3-2: a spawned settlement whose abort FAILS is retained on the
/// retry queue and surfaced by the cleanup path — never dropped after
/// a warning.
#[tokio::test]
async fn failed_eviction_abort_is_retained_and_surfaced() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(1);

    let failing = Arc::new(FailingAbortAck {
        attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    gate.observe_with_ack(0, nullable_batch(vec![Some(2_500)]), failing.clone())
        .unwrap();
    gate.observe(0, nullable_batch(vec![Some(2_600)])).unwrap();

    // Wait until the spawned settlement has run (and failed).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while failing.attempts.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "settlement never ran");
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    // The cleanup path retries the retained ack and surfaces the error.
    let cleanup = gate.abort_held().await;
    assert!(cleanup.is_err(), "the retained failed abort must surface");
    assert!(
        failing.attempts.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "the cleanup path retried the settlement"
    );
}

/// CR3-3: off-runtime embedders (no tokio handle) get their evicted
/// acks settled by a SUCCESSFUL finish — driven on a plain executor so
/// `Handle::try_current` fails and the queue path is taken.
#[test]
fn finish_settles_offruntime_evicted_acknowledgements() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(1);

    let oldest = Arc::new(SettlementRecordingAck {
        acked: std::sync::atomic::AtomicBool::new(false),
        aborted: std::sync::atomic::AtomicBool::new(false),
    });
    futures::executor::block_on(async {
        gate.observe_with_ack(0, nullable_batch(vec![Some(2_500)]), oldest.clone())
            .unwrap();
        gate.observe(0, nullable_batch(vec![Some(2_600)])).unwrap();
        // Successful finalization settles the deferred eviction.
        gate.finish().await.unwrap();
    });
    assert!(
        oldest.aborted.load(std::sync::atomic::Ordering::Acquire),
        "finish must settle evicted acknowledgements queued off-runtime"
    );
}

#[test]
fn held_rows_under_the_cap_are_not_evicted() {
    let mut gate = EventTimeGate::new(&spec(LateEventPolicy::Drop, 0), vec![1_000]).unwrap();
    gate.set_held_row_cap_for_test(4);
    gate.observe(0, nullable_batch(vec![Some(2_500)])).unwrap();
    gate.observe(0, nullable_batch(vec![Some(2_600)])).unwrap();
    assert_eq!(gate.held_row_totals_for_test(), (2, 2, 0));
    assert!(gate.has_held());
}

/// The eviction-path acknowledgement helpers all acknowledge normally;
/// only their abort behaviour differs.
#[tokio::test]
async fn eviction_helper_acks_acknowledge_normally() {
    let settled = SettlementRecordingAck {
        acked: std::sync::atomic::AtomicBool::new(false),
        aborted: std::sync::atomic::AtomicBool::new(false),
    };
    crate::input::Ack::ack(&settled).await.unwrap();
    assert!(settled.acked.load(std::sync::atomic::Ordering::Acquire));
    assert!(!settled.aborted.load(std::sync::atomic::Ordering::Acquire));

    let hanging = HangingAbortAck {
        gate: std::sync::Arc::new(tokio::sync::Notify::new()),
    };
    crate::input::Ack::ack(&hanging).await.unwrap();

    let failing = FailingAbortAck {
        attempts: std::sync::atomic::AtomicUsize::new(0),
    };
    crate::input::Ack::ack(&failing).await.unwrap();
    assert_eq!(
        failing.attempts.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "acking never touches the abort counter"
    );
}
