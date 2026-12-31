use super::*;
use crate::job::{TimeMode, WatermarkSpec, WatermarkStrategy};
use datafusion::arrow::array::{Int64Array, StringArray, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;

fn time_spec(lateness: LateEventPolicy) -> TimeSpec {
    TimeSpec {
        mode: TimeMode::EventTime,
        timestamp_field: Some("ts".into()),
        watermark: Some(WatermarkSpec {
            strategy: WatermarkStrategy::Monotonous,
            out_of_orderness_ms: 0,
            idle_timeout_ms: None,
        }),
        allowed_lateness_ms: 0,
        late_event_policy: lateness,
        late_event_route: None,
    }
}

fn batch(times: Vec<i64>) -> crate::MessageBatchRef {
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("key", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(times.clone())),
                Arc::new(StringArray::from(
                    times.iter().map(|_| "a".to_string()).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap(),
    ))
}

fn partitioned_batch(times: Vec<i64>, partitions: Vec<u32>) -> crate::MessageBatchRef {
    assert_eq!(times.len(), partitions.len());
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("key", DataType::Utf8, false),
                Field::new(crate::meta_columns::PARTITION, DataType::UInt32, false),
            ])),
            vec![
                Arc::new(Int64Array::from(times.clone())),
                Arc::new(StringArray::from(
                    times.iter().map(|_| "a".to_string()).collect::<Vec<_>>(),
                )),
                Arc::new(UInt32Array::from(partitions)),
            ],
        )
        .unwrap(),
    ))
}

#[test]
fn holds_rows_until_watermark_opens_window() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    // Two rows in window [0,1000): held (no watermark yet).
    let first = gate.observe(0, batch(vec![100, 200])).unwrap();
    assert!(first.ready.is_empty());
    assert!(gate.has_held());
    // A row at 2_500 advances the watermark to 2_500: windows [0,1000),
    // [1000,2000) and [2000,3000) are all open at or before it, so the
    // held rows release. The 2_500 row itself (window [2000,3000)) is
    // still open — end 3000 > 2500 — but the legacy semantic emits rows
    // whose window already passed; with Monotonous watermark 2500,
    // [2000,3000) has NOT closed, so it stays held.
    let second = gate.observe(0, batch(vec![2_500])).unwrap();
    let emitted: Vec<i64> = second
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(emitted, vec![100, 200]);
    // 2_500 remains held (its window closes at 3000).
    assert!(gate.has_held());
    // Advancing past 3000 releases the 2_500 row; the 3_500 row itself
    // lands in [3000,4000) which is still open, so it stays held.
    let third = gate.observe(0, batch(vec![3_500])).unwrap();
    let emitted: Vec<i64> = third
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(emitted, vec![2_500]);
    assert!(gate.has_held());
    // One more push releases everything up to [5000,6000).
    let fourth = gate.observe(0, batch(vec![6_000])).unwrap();
    let emitted: Vec<i64> = fourth
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(emitted, vec![3_500]);
    assert!(gate.has_held()); // 6_000 held in [6000,7000)
}

#[test]
fn late_rows_are_dropped_with_drop_policy() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    // Watermark 2_000 closes window [0,1000).
    gate.observe(0, batch(vec![2_000])).unwrap();
    // 500 is late for a closed window: dropped with Drop policy.
    let decision = gate.observe(0, batch(vec![500])).unwrap();
    assert!(decision.ready.is_empty());
    // The held 2_000 row (window [2000,3000)) remains — only the late
    // 500 is gone.
    assert!(gate.has_held());
}

#[test]
fn mixed_released_and_late_rows_keep_distinct_actions() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Route), vec![1_000]).unwrap();
    // Keep a future row held while advancing the watermark far enough to
    // close its predecessor window.
    gate.observe(0, batch(vec![2_500])).unwrap();
    let decision = gate.observe(0, batch(vec![500, 4_000])).unwrap();

    assert_eq!(decision.ready.len(), 2);
    assert_eq!(decision.ready_acks.len(), 2);
    assert_eq!(decision.ready[0].1, WindowAction::Emit);
    assert_eq!(decision.ready[1].1, WindowAction::Route);
    let released = decision.ready[0]
        .0
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let routed = decision.ready[1]
        .0
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(released.values(), &[2_500]);
    assert_eq!(routed.values(), &[500]);
    assert!(gate.has_held());
}

#[test]
fn deferred_acks_release_only_when_nothing_held() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    gate.observe(0, batch(vec![100])).unwrap();
    assert!(gate.has_held());
    assert!(gate.take_ready_acks().is_empty());
    // Push far past every window: watermark 6_000 releases all holds.
    gate.observe(0, batch(vec![6_000])).unwrap();
    // 6_000 itself sits in [6000,7000) which is still open.
    assert!(gate.has_held());
    gate.observe(0, batch(vec![8_000])).unwrap();
    assert!(gate.has_held()); // 8_000 held in [8000,9000)
                              // Acks release only when nothing at all is held; feed one more tick.
    gate.observe(0, batch(vec![9_500])).unwrap();
    assert!(gate.has_held()); // 9_500 held in [9000,10000)
}

#[test]
fn processing_time_gate_passes_through() {
    let mut gate = EventTimeGate::processing_time();
    let batch = batch(vec![1, 2, 3]);
    let decision = gate.observe(0, batch.clone()).unwrap();
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].0.len(), 3);
}

fn annotated_batch(times: Vec<i64>) -> crate::MessageBatchRef {
    let mut input = batch(times);
    Arc::make_mut(&mut input)
        .schema_metadata_mut()
        .insert("dataset".into(), "orders".into());
    input
}

#[test]
fn sliding_release_excludes_memberships_that_closed_while_held() {
    let mut gate = EventTimeGate::new(
        &time_spec(LateEventPolicy::Drop),
        vec![WindowTiming::Sliding {
            size_ms: 5,
            slide_ms: 2,
        }],
    )
    .unwrap();
    gate.observe(0, annotated_batch(vec![4])).unwrap();
    assert!(gate.has_held());

    // The [0, 5) membership closes first, while [2, 7) and [4, 9)
    // remain open. The row must stay held, remembering that end 5 has
    // already fired.
    gate.observe(0, batch(vec![6])).unwrap();
    assert!(gate.has_held());

    let decision = gate.observe(0, batch(vec![9])).unwrap();
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].0.schema().metadata()["dataset"], "orders");
    let marker = decision.ready[0]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(marker.value(0), "5,7");
}

#[test]
fn sliding_route_keeps_latest_membership_on_main_path() {
    let mut gate = EventTimeGate::new(
        &time_spec(LateEventPolicy::Route),
        vec![WindowTiming::Sliding {
            size_ms: 5,
            slide_ms: 2,
        }],
    )
    .unwrap();
    gate.observe(0, batch(vec![4])).unwrap();

    // The memberships ending at 5 and 7 are late-routed, while the
    // latest membership ending at 9 remains an ordinary main-path
    // contribution. The current timestamp-9 row is still held.
    let decision = gate.observe(0, batch(vec![9])).unwrap();
    assert_eq!(decision.ready.len(), 2);
    let routed = decision
        .ready
        .iter()
        .find(|(_, action)| *action == WindowAction::Route)
        .expect("closed memberships should be routed");
    let emitted = decision
        .ready
        .iter()
        .find(|(_, action)| *action == WindowAction::Emit)
        .expect("latest membership should stay on the main path");
    for (candidate, _) in [routed, emitted] {
        let values = candidate
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.values(), &[4]);
    }
    let exclusions = emitted
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(exclusions.value(0), "5,7");
}

#[test]
fn sliding_update_marks_only_closed_memberships() {
    let mut spec = time_spec(LateEventPolicy::Update);
    spec.allowed_lateness_ms = 1_000;
    let mut gate = EventTimeGate::new(
        &spec,
        vec![WindowTiming::Sliding {
            size_ms: 5,
            slide_ms: 2,
        }],
    )
    .unwrap();
    gate.observe(0, annotated_batch(vec![4])).unwrap();

    let decision = gate.observe(0, batch(vec![9])).unwrap();
    assert_eq!(decision.ready.len(), 1);
    assert_eq!(decision.ready[0].0.schema().metadata()["dataset"], "orders");
    assert_eq!(decision.ready[0].1, WindowAction::Update);
    let updates = decision.ready[0]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_updates")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(updates.value(0), "5,7");
    assert!(decision.ready[0]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .is_none());
}

#[tokio::test]
async fn finish_classifies_held_memberships_against_real_deadlines() {
    let mut spec = time_spec(LateEventPolicy::Update);
    spec.allowed_lateness_ms = 1_000;
    let mut gate = EventTimeGate::new(
        &spec,
        vec![WindowTiming::Sliding {
            size_ms: 5,
            slide_ms: 2,
        }],
    )
    .unwrap();
    gate.observe(0, batch(vec![4])).unwrap();
    // Watermark 6 closes only the [0,5) membership; [2,7) and [4,9) are
    // still open, so the row stays held.
    gate.observe(0, batch(vec![6])).unwrap();
    assert!(gate.has_held());

    // End-of-stream: the closed [0,5) membership is WITHIN its
    // lateness deadline (5 + 1000 >= 6), so it must be released as an
    // Update. Classifying against a sentinel end-of-time watermark
    // would drop it and permanently truncate the already-emitted
    // [0,5) aggregate. The observe(6) row is also released (all its
    // memberships are still open → on-time Emit).
    let decision = gate.finish().await.unwrap();
    let update_index = decision
        .ready
        .iter()
        .position(|(_, action)| *action == WindowAction::Update)
        .expect("a membership within its deadline must keep the Update policy at EOS");
    let updates = decision.ready[update_index]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_updates")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(updates.value(0), "5");
    assert!(decision.ready[update_index]
        .0
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .is_none());
}

#[test]
fn all_partitions_are_observed_before_current_rows_are_classified() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    // Establish a fast partition before a new, slower physical partition
    // appears in the same source delivery. The common watermark must be
    // lowered to the slow partition before classifying the fast slice.
    gate.observe(0, batch(vec![5_000])).unwrap();
    let decision = gate
        .observe_partitioned_with_ack(vec![
            (
                0,
                partitioned_batch(vec![1_000], vec![0]),
                Arc::new(NoopAck),
            ),
            (1, partitioned_batch(vec![100], vec![1]), Arc::new(NoopAck)),
        ])
        .unwrap();
    assert_eq!(decision.watermark_ms, Some(100));
    assert!(decision.ready.is_empty());
    assert!(gate.has_held());
}

#[test]
fn connector_neutral_sources_get_distinct_watermark_partitions() {
    let source_a = split_by_physical_partition_for_source(&batch(vec![1]), 0, Some("a"))
        .unwrap()
        .remove(0)
        .0;
    let source_b = split_by_physical_partition_for_source(&batch(vec![1]), 0, Some("b"))
        .unwrap()
        .remove(0)
        .0;

    assert_ne!(source_a, source_b);
    assert_eq!(source_a.partition, source_b.partition);
    assert_ne!(source_a.topic, source_b.topic);
}

/// Ack whose abort always fails, used to pin `abort_held` error surfacing.
struct AlwaysFailingAbortAck {
    attempts: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::input::Ack for AlwaysFailingAbortAck {
    async fn ack(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn abort(&self) -> Result<(), Error> {
        self.attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(Error::Process("held abort failed".into()))
    }
}

#[tokio::test]
async fn abort_held_surfaces_a_failing_held_acknowledgement() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    let failing = Arc::new(AlwaysFailingAbortAck {
        attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    gate.observe_with_ack(0, batch(vec![2_500]), failing.clone())
        .unwrap();
    assert!(gate.has_held());
    let error = gate.abort_held().await.unwrap_err();
    assert!(error.to_string().contains("held abort failed"), "{error}");
    assert!(!gate.has_held(), "the held delivery is taken either way");
    assert_eq!(
        failing.attempts.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[test]
fn window_timing_edge_cases_return_no_window_ends() {
    // Session boundaries are owned by the window operator: the gate never
    // converts them into a static event+gap deadline.
    assert!(WindowTiming::Session { gap_ms: 100 }
        .window_ends_for(1_000)
        .is_empty());
    // Degenerate arithmetic produces no memberships instead of panicking.
    assert!(WindowTiming::Tumbling { size_ms: 0 }
        .window_ends_for(1_000)
        .is_empty());
    assert!(WindowTiming::Sliding {
        size_ms: 0,
        slide_ms: 10
    }
    .window_ends_for(1_000)
    .is_empty());
    assert!(WindowTiming::Sliding {
        size_ms: 10,
        slide_ms: 0
    }
    .window_ends_for(1_000)
    .is_empty());
    // Extreme timestamps saturate instead of panicking: the aligned start
    // of i64::MIN with slide 3 cannot be represented.
    assert!(WindowTiming::Sliding {
        size_ms: 5,
        slide_ms: 3
    }
    .window_ends_for(i64::MIN)
    .is_empty());
    // A tumbling end that overflows i64 yields no membership.
    assert!(WindowTiming::Tumbling { size_ms: 4 }
        .window_ends_for(i64::MAX - 1)
        .is_empty());
}

#[test]
fn sliding_enumeration_stops_cleanly_at_the_i64_floor() {
    // Stepping back from the lowest aligned start underflows: the loop
    // breaks after the one representable membership.
    let ends = WindowTiming::Sliding {
        size_ms: 4,
        slide_ms: 2,
    }
    .window_ends_for(i64::MIN);
    assert_eq!(ends, vec![i64::MIN + 4]);
}

#[test]
fn processing_time_gate_reports_no_event_time_state() {
    let gate = EventTimeGate::processing_time();
    assert!(!gate.is_event_time());
    assert_eq!(gate.watermark(), None);
    assert!(gate.watermark_positions().is_empty());
    assert!(gate.known_partitions().is_empty());
    assert_eq!(gate.partition_watermark(0), None);
    assert_eq!(
        gate.physical_partition_watermark(&EventTimePartition::numeric(0)),
        None
    );
    // The mutation hooks are safe no-ops without a tracker.
    let mut gate = EventTimeGate::processing_time();
    gate.seed_partitions(&[EventTimePartition::numeric(0)]);
    gate.restore_partition(0, 1_000);
    gate.restore_partition_key(&EventTimePartition::numeric(1), 1_000);
    let decision = gate.refresh().unwrap();
    assert!(decision.ready.is_empty());
    assert_eq!(decision.watermark_ms, None);
}

#[test]
fn event_time_gate_requires_a_timestamp_field() {
    let mut spec = time_spec(LateEventPolicy::Drop);
    spec.timestamp_field = None;
    let Err(error) = EventTimeGate::new(&spec, vec![1_000]) else {
        panic!("a missing timestamp_field must fail the gate construction");
    };
    assert!(
        error.to_string().contains("timestamp_field"),
        "error names the missing field: {error}"
    );
}

#[test]
fn shared_tracker_gates_expose_partition_watermarks() {
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&time_spec(LateEventPolicy::Drop)).unwrap(),
    ));
    let mut gate = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        vec![1_000],
        tracker.clone(),
    )
    .unwrap();
    assert!(gate.is_event_time());
    gate.observe(0, batch(vec![2_000])).unwrap();

    assert_eq!(gate.partition_watermark(0), Some(2_000));
    assert_eq!(
        gate.physical_partition_watermark(&EventTimePartition::numeric(0)),
        Some(2_000)
    );
    let positions = gate.watermark_positions();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].partition, 0);
    assert_eq!(positions[0].watermark_ms, 2_000);
    assert_eq!(
        gate.known_partitions(),
        vec![EventTimePartition::numeric(0)]
    );

    // Restore paths through the gate reseed the shared tracker and stay
    // observable through the compatibility accessors.
    gate.restore_partition(1, 5_000);
    assert_eq!(gate.partition_watermark(1), Some(5_000));
    gate.restore_partition_key(&EventTimePartition::numeric(2), 6_000);
    assert_eq!(gate.partition_watermark(2), Some(6_000));
    gate.seed_partitions(&[EventTimePartition::numeric(3)]);
    assert_eq!(
        gate.partition_watermark(3),
        Some(i64::MIN),
        "a seeded silent partition is active at the minimum watermark"
    );
}

/// Two chains of one job share a window-group tracker while observing
/// the SAME connector topic/partition (one Kafka input feeding two
/// streams). Without per-chain namespacing the faster chain overwrites
/// the shared tracker entry and the downstream window closes before the
/// slower chain has delivered its events.
#[test]
fn shared_tracker_namespaces_same_topic_partition_per_chain() {
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&time_spec(LateEventPolicy::Drop)).unwrap(),
    ));
    let partition = EventTimePartition::new(Some("orders".into()), 0);
    let mut fast = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        vec![3_000],
        tracker.clone(),
    )
    .unwrap()
    .with_namespace("chain-fast");
    let mut slow = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        vec![3_000],
        tracker.clone(),
    )
    .unwrap()
    .with_namespace("chain-slow");
    fast.seed_partitions(std::slice::from_ref(&partition));
    slow.seed_partitions(std::slice::from_ref(&partition));

    // The fast chain advances its own copy of orders/0 to 4000 while the
    // slow chain is still at the seeded minimum: nothing may be released.
    let decision = fast
        .observe_physical_partitioned_with_ack(vec![(
            partition.clone(),
            batch(vec![4_000]),
            Arc::new(NoopAck),
        )])
        .unwrap();
    assert!(
        decision.ready.is_empty(),
        "the shared frontier must stay at the slow chain's minimum"
    );
    assert!(fast.has_held());

    // The slow chain's older event is held, not emitted as late: the fast
    // chain's progress must not leak into the shared frontier.
    let decision = slow
        .observe_physical_partitioned_with_ack(vec![(
            partition.clone(),
            batch(vec![100]),
            Arc::new(NoopAck),
        )])
        .unwrap();
    assert!(
        decision.ready.is_empty(),
        "event 100 must not be released by another chain's progress"
    );
    assert!(slow.has_held());

    // Advancing the slow chain releases its held event; the shared
    // frontier moves to min(4000, 5000) = 4000.
    let decision = slow
        .observe_physical_partitioned_with_ack(vec![(
            partition.clone(),
            batch(vec![5_000]),
            Arc::new(NoopAck),
        )])
        .unwrap();
    let emitted: Vec<i64> = decision
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(emitted, vec![100]);

    // Checkpoints persist RAW connector keys: each chain reports only its
    // own copy of orders/0, stripped back to the connector shape.
    for gate in [&fast, &slow] {
        let positions = gate.watermark_positions();
        assert_eq!(positions.len(), 1, "one raw partition per chain");
        assert_eq!(positions[0].topic.as_deref(), Some("orders"));
        assert_eq!(positions[0].partition, 0);
        assert_eq!(gate.known_partitions(), vec![partition.clone()]);
    }
    assert_eq!(fast.physical_partition_watermark(&partition), Some(4_000));
    assert_eq!(slow.physical_partition_watermark(&partition), Some(5_000));

    // Restore maps the raw checkpoint key back into the chain's namespace.
    let mut restored = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![3_000])
        .unwrap()
        .with_namespace("chain-slow");
    restored.restore_partition_key(&partition, 4_000);
    assert_eq!(
        restored.physical_partition_watermark(&partition),
        Some(4_000)
    );
    let positions = restored.watermark_positions();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].topic.as_deref(), Some("orders"));
    assert_eq!(positions[0].watermark_ms, 4_000);
}

#[test]
fn ambiguous_namespaced_partitions_report_no_numeric_watermark() {
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&time_spec(LateEventPolicy::Drop)).unwrap(),
    ));
    tracker
        .lock()
        .unwrap()
        .observe_partition(&EventTimePartition::for_source("a", 0), 1_000, 0);
    tracker
        .lock()
        .unwrap()
        .observe_partition(&EventTimePartition::for_source("b", 0), 2_000, 0);
    let gate = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        Vec::<i64>::new(),
        tracker,
    )
    .unwrap();
    assert_eq!(
        gate.partition_watermark(0),
        None,
        "two sources on partition 0 are ambiguous for the numeric accessor"
    );
    // A single namespaced match is still reported.
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&time_spec(LateEventPolicy::Drop)).unwrap(),
    ));
    tracker
        .lock()
        .unwrap()
        .observe_partition(&EventTimePartition::for_source("a", 0), 1_000, 0);
    let gate = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        Vec::<i64>::new(),
        tracker,
    )
    .unwrap();
    assert_eq!(gate.partition_watermark(0), Some(1_000));
}

#[test]
fn refresh_releases_held_rows_when_a_sibling_gate_advances_the_shared_watermark() {
    let tracker = Arc::new(std::sync::Mutex::new(
        WatermarkTracker::from_time_spec(&time_spec(LateEventPolicy::Drop)).unwrap(),
    ));
    let mut slow = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        vec![1_000],
        tracker.clone(),
    )
    .unwrap();
    let mut fast = EventTimeGate::new_with_shared_tracker(
        &time_spec(LateEventPolicy::Drop),
        vec![1_000],
        tracker,
    )
    .unwrap();
    slow.observe(0, batch(vec![100])).unwrap();
    assert!(slow.has_held());
    // A sibling gate on the same partition pushes the shared watermark
    // forward; the idle tick must re-evaluate the stalled gate's rows.
    fast.observe(0, batch(vec![5_000])).unwrap();
    assert!(slow.has_held(), "an observation never touches the sibling");
    let decision = slow.refresh().unwrap();
    let released: Vec<i64> = decision
        .ready
        .iter()
        .flat_map(|(batch, _)| {
            batch
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(released, vec![100]);
    assert!(!slow.has_held());
}

#[test]
fn an_empty_delivery_settles_its_acknowledgement_as_dropped() {
    let mut gate = EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
    let decision = gate.observe(0, batch(Vec::new())).unwrap();
    assert!(decision.ready.is_empty());
    assert_eq!(
        decision.dropped_acks.len(),
        1,
        "an empty batch still settles its source acknowledgement"
    );
    assert!(!gate.has_held());
}

/// Build a two-column batch carrying an extra arbitrary column so the
/// marker helpers can be exercised against pre-marked deliveries.
fn batch_with_extra(
    times: Vec<i64>,
    name: &'static str,
    column: datafusion::arrow::array::ArrayRef,
) -> crate::MessageBatchRef {
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("key", DataType::Utf8, false),
                Field::new(name, column.data_type().clone(), true),
            ])),
            vec![
                Arc::new(Int64Array::from(times.clone())),
                Arc::new(StringArray::from(
                    times.iter().map(|_| "a".to_string()).collect::<Vec<_>>(),
                )),
                column,
            ],
        )
        .unwrap(),
    ))
}

#[test]
fn window_exclusion_marker_appends_merges_and_validates() {
    use datafusion::arrow::array::Array;

    // Fresh batch: the marker column is appended with per-row CSV values.
    let fresh = mark_window_exclusions(batch(vec![1, 2]), &[vec![5, 7], Vec::new()]).unwrap();
    let marker = fresh
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(marker.value(0), "5,7");
    assert!(!marker.is_valid(1), "rows without exclusions stay null");

    // An existing marker is merged: unparseable entries are ignored, a
    // null slot contributes nothing, and the union stays sorted/unique.
    let existing = batch_with_extra(
        vec![1, 2],
        "__arkflow_late_window_ends",
        Arc::new(StringArray::from(vec![Some("garbage,7"), None])),
    );
    let merged = mark_window_exclusions(existing, &[vec![9, 7], Vec::new()]).unwrap();
    let marker = merged
        .record_batch()
        .column_by_name("__arkflow_late_window_ends")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(marker.value(0), "7,9");
    assert!(!marker.is_valid(1));

    // A length mismatch is rejected instead of corrupting the batch.
    let Err(error) = mark_window_exclusions(batch(vec![1]), &[Vec::new(), Vec::new()]) else {
        panic!("a length mismatch must fail");
    };
    assert!(error.to_string().contains("lengths differ"), "{error}");

    // A marker column of the wrong type is an error, not a silent skip.
    let typed = batch_with_extra(
        vec![1],
        "__arkflow_late_window_ends",
        Arc::new(Int64Array::from(vec![5])),
    );
    let Err(error) = mark_window_exclusions(typed, &[vec![5]]) else {
        panic!("an invalid marker type must fail");
    };
    assert!(error.to_string().contains("invalid type"), "{error}");
}

#[test]
fn window_update_marker_appends_merges_and_validates() {
    use datafusion::arrow::array::Array;

    let fresh = mark_window_updates(batch(vec![1, 2]), &[vec![5], Vec::new()]).unwrap();
    let marker = fresh
        .record_batch()
        .column_by_name("__arkflow_late_window_updates")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(marker.value(0), "5");
    assert!(!marker.is_valid(1));

    // Merging into an existing marker column replaces it with the union.
    let existing = batch_with_extra(
        vec![1],
        "__arkflow_late_window_updates",
        Arc::new(StringArray::from(vec![Some("7,garbage")])),
    );
    let merged = mark_window_updates(existing, &[vec![9, 7]]).unwrap();
    let marker = merged
        .record_batch()
        .column_by_name("__arkflow_late_window_updates")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(marker.value(0), "7,9");

    let Err(error) = mark_window_updates(batch(vec![1]), &[Vec::new(), Vec::new()]) else {
        panic!("a length mismatch must fail");
    };
    assert!(error.to_string().contains("lengths differ"), "{error}");

    let typed = batch_with_extra(
        vec![1],
        "__arkflow_late_window_updates",
        Arc::new(Int64Array::from(vec![5])),
    );
    let Err(error) = mark_window_updates(typed, &[vec![5]]) else {
        panic!("an invalid marker type must fail");
    };
    assert!(error.to_string().contains("invalid type"), "{error}");
}

#[test]
fn physical_partition_split_groups_by_topic_partition_and_null_fallback() {
    use datafusion::arrow::array::{MapBuilder, StringBuilder, UInt32Array};

    fn ext_map(topics: Vec<Option<&str>>, rows: usize) -> datafusion::arrow::array::ArrayRef {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for topic in &topics {
            if let Some(topic) = topic {
                builder.keys().append_value("topic");
                builder.values().append_value(topic);
            }
            builder.append(true).unwrap();
        }
        for _ in topics.len()..rows {
            builder.append(true).unwrap();
        }
        Arc::new(builder.finish()) as datafusion::arrow::array::ArrayRef
    }

    // Row 0: topic-a/0; row 1: topic-a/1; row 2: no topic and a NULL
    // partition, so it falls back to the connector-neutral partition 7
    // namespaced by the source id.
    let ext = ext_map(vec![Some("topic-a"), Some("topic-a")], 3);
    let ext_type = ext.data_type().clone();
    let marked = Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("key", DataType::Utf8, false),
                Field::new(crate::meta_columns::PARTITION, DataType::UInt32, true),
                Field::new(crate::meta_columns::EXT, ext_type, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "a", "a"])),
                Arc::new(UInt32Array::from(vec![Some(0), Some(1), None])),
                ext,
            ],
        )
        .unwrap(),
    ));

    let groups = split_by_physical_partition_for_source(&marked, 7, Some("src")).unwrap();
    assert_eq!(groups.len(), 3, "three distinct physical partitions");
    let identities = groups
        .iter()
        .map(|(partition, _)| partition.clone())
        .collect::<Vec<_>>();
    assert!(identities.contains(&EventTimePartition::new(Some("topic-a".into()), 0)));
    assert!(identities.contains(&EventTimePartition::new(Some("topic-a".into()), 1)));
    assert!(
        identities.contains(&EventTimePartition::for_source("src", 7)),
        "a NULL partition falls back to the namespaced source partition"
    );
    for (_, slice) in &groups {
        assert_eq!(
            slice.len(),
            1,
            "each physical partition keeps exactly its row"
        );
    }

    // Without a partition column the whole delivery is one fallback group.
    let plain = batch(vec![1, 2]);
    let groups = split_by_physical_partition_for_source(&plain, 3, None).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].0, EventTimePartition::numeric(3));
    assert_eq!(groups[0].1.len(), 2);

    // With a source id the neutral fallback becomes namespaced.
    let groups = split_by_physical_partition_for_source(&plain, 3, Some("s")).unwrap();
    assert_eq!(groups[0].0.topic.as_deref(), Some("__arkflow_source__:s"));

    // An Int64 partition column is cast to UInt32 instead of rejected.
    let numeric = batch_with_extra(
        vec![1, 2],
        crate::meta_columns::PARTITION,
        Arc::new(Int64Array::from(vec![Some(4), Some(5)])),
    );
    let groups = split_by_physical_partition_for_source(&numeric, 0, None).unwrap();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].0.partition, 4);
    assert_eq!(groups[1].0.partition, 5);

    // An un-castable partition column fails with an actionable error.
    let bad = batch_with_extra(
        vec![1],
        crate::meta_columns::PARTITION,
        Arc::new(datafusion::arrow::array::ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Int32Type,
            _,
            _,
        >(vec![Some(vec![Some(1)])])),
    );
    let Err(error) = split_by_physical_partition_for_source(&bad, 0, None) else {
        panic!("an un-castable partition column must fail");
    };
    assert!(
        error
            .to_string()
            .contains("read physical partition metadata"),
        "{error}"
    );
}

/// A connector topic literally named `__arkflow_source__:{source_id}`
/// constructs the same identity as the connector-neutral fallback. The
/// identity-keyed (pre-single-pass) implementation kept ONE group for
/// that identity with rows in row order; the borrowed-key bucketing
/// must merge the two buckets rather than emitting duplicate groups.
#[test]
fn physical_partition_split_merges_colliding_reserved_topic_identity() {
    let ext = {
        let mut builder = datafusion::arrow::array::MapBuilder::new(
            None,
            datafusion::arrow::array::StringBuilder::new(),
            datafusion::arrow::array::StringBuilder::new(),
        );
        // Row 0 and row 2 carry the colliding topic; rows 1 and 3 are
        // connector-neutral (same partition).
        for topic in [
            Some("__arkflow_source__:s"),
            None,
            Some("__arkflow_source__:s"),
            None,
        ] {
            if let Some(topic) = topic {
                builder.keys().append_value("topic");
                builder.values().append_value(topic);
            }
            builder.append(true).unwrap();
        }
        Arc::new(builder.finish()) as datafusion::arrow::array::ArrayRef
    };
    let ext_type = ext.data_type().clone();
    let marked = Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ts", DataType::Int64, false),
                Field::new("key", DataType::Utf8, false),
                Field::new(crate::meta_columns::PARTITION, DataType::UInt32, true),
                Field::new(crate::meta_columns::EXT, ext_type, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![10, 11, 12, 13])),
                Arc::new(StringArray::from(vec!["a", "a", "a", "a"])),
                Arc::new(UInt32Array::from(vec![Some(0); 4])),
                ext,
            ],
        )
        .unwrap(),
    ));

    let groups = split_by_physical_partition_for_source(&marked, 0, Some("s")).unwrap();
    assert_eq!(
        groups.len(),
        1,
        "colliding identities must merge to one group"
    );
    assert_eq!(
        groups[0].0,
        EventTimePartition::for_source("s", 0),
        "the shared identity is the namespaced source partition"
    );
    let times = groups[0]
        .1
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        times.values(),
        &[10, 11, 12, 13],
        "merged rows keep original row order"
    );
}

/// The abort-failure acknowledgement still acknowledges normally; only
/// its abort path is broken.
#[tokio::test]
async fn always_failing_abort_ack_still_acknowledges() {
    let ack = AlwaysFailingAbortAck {
        attempts: std::sync::atomic::AtomicUsize::new(0),
    };
    crate::input::Ack::ack(&ack).await.unwrap();
    assert_eq!(
        ack.attempts.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "acking never touches the abort counter"
    );
}

/// Ad-hoc release timing (NOT run by CI): the hot-path-audit tail "混合
/// 结果组仍按组拷贝". Uniform held-release Emit rides arrow's all-true
/// zero-copy fast path; a Hold+late-Drop mixed batch pays one gather per
/// group. The raw-filter arms isolate the copy cost itself — they are
/// the decision instrument. Run with:
/// `cargo test --release -p arkflow-core --lib -- --ignored event_time_gate_group_copy_timing --nocapture`
#[test]
#[ignore]
fn event_time_gate_group_copy_timing() {
    let rows = 1_024usize;
    let rounds = 2_000usize;

    // Windows: [0,1000) late against a 3900 watermark, [3000,4000) still
    // open at 3900, [4000,5000) still open at 4900.
    let window_a: Vec<i64> = (0..rows).map(|i| 100 + (i % 800) as i64).collect();
    let window_c: Vec<i64> = (0..rows).map(|i| 3_100 + (i % 800) as i64).collect();
    let mut mixed_times = window_c.clone();
    mixed_times.extend(window_a.iter().copied()); // half Hold, half late-Drop

    let time = |name: &str, rows_per_round: usize, f: &mut dyn FnMut() -> usize| {
        let mut best = std::time::Duration::MAX;
        let mut total = 0;
        for _ in 0..3 {
            let start = std::time::Instant::now();
            total = f();
            best = best.min(start.elapsed());
        }
        println!(
            "{name}: {total} rows in {best:?} ({:.0} rows/s, {:.0}µs/round for {rows_per_round} rows)",
            total as f64 / best.as_secs_f64(),
            best.as_micros() as f64 / rounds as f64,
        );
    };

    // (a) held → uniform Emit: single group, all-true mask (zero-copy).
    // Fresh gate per round keeps the watermark from ratcheting.
    let held_batch = batch(window_a.clone());
    let mut uniform_emit = || {
        let mut emitted = 0usize;
        for _ in 0..rounds {
            let mut gate =
                EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
            gate.observe(0, held_batch.clone()).unwrap();
            let decision = gate.observe(0, batch(vec![4_900])).unwrap();
            emitted += decision.ready.iter().map(|(b, _)| b.len()).sum::<usize>();
        }
        emitted
    };
    time(
        "held → uniform Emit (1 group, all-true)",
        rows,
        &mut uniform_emit,
    );

    // (b) fresh batch, half on-time Hold + half late Drop: two partial
    // groups, both filtered (the Drop group's copy is discarded). The
    // anchor stays at 3900 so the split holds for every round.
    let mixed_batch = batch(mixed_times.clone());
    let mut mixed_hold_drop = || {
        let mut gated = 0usize;
        for _ in 0..rounds {
            let mut gate =
                EventTimeGate::new(&time_spec(LateEventPolicy::Drop), vec![1_000]).unwrap();
            gate.observe(0, batch(vec![3_900])).unwrap();
            let decision = gate.observe(0, mixed_batch.clone()).unwrap();
            gated += decision.ready.iter().map(|(b, _)| b.len()).sum::<usize>();
            gated += decision.dropped_acks.len() * rows;
        }
        gated
    };
    time(
        "fresh Hold+Drop mixed (2 partial groups)",
        2 * rows,
        &mut mixed_hold_drop,
    );

    // (c) raw filter micro-bench: all-true (zero-copy path) vs the actual
    // mixed-split shape — the full 2,048-row mixed source filtered twice,
    // once per outcome group with that group's contiguous half mask. This
    // is the exact work `filter_batch` pays per group in the mixed arm.
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute::filter_record_batch;
    let uniform_source = batch(window_c.clone());
    let mixed_source = batch(mixed_times.clone());
    let all_true = BooleanArray::from(vec![true; rows]);
    let hold_mask = BooleanArray::from((0..2 * rows).map(|i| i >= rows).collect::<Vec<bool>>());
    let drop_mask = BooleanArray::from((0..2 * rows).map(|i| i < rows).collect::<Vec<bool>>());
    let mut filter_all_true = || {
        let mut n = 0usize;
        for _ in 0..rounds {
            let _ = filter_record_batch(uniform_source.record_batch(), &all_true).unwrap();
            n += rows;
        }
        n
    };
    time(
        "raw filter all-true (zero-copy path)",
        rows,
        &mut filter_all_true,
    );
    let mut filter_mixed_split = || {
        let mut n = 0usize;
        for _ in 0..rounds {
            let _ = filter_record_batch(mixed_source.record_batch(), &hold_mask).unwrap();
            let _ = filter_record_batch(mixed_source.record_batch(), &drop_mask).unwrap();
            n += 2 * rows;
        }
        n
    };
    time(
        "raw filter 2×half-mask over 2·rows source (mixed split)",
        2 * rows,
        &mut filter_mixed_split,
    );
}
