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

//! Regression tests for the review-fix round: same-batch session merges
//! must not strand child acknowledgements on deleted windows, the buffer
//! cap must hold against a stalled watermark, in-place session corrections
//! count as late exactly once, and the sliding fan-out bound is ceiling
//! division. Lives outside `tests.rs` because that file is at its size
//! budget; the shared helpers there are `pub(crate)` for this module.

use super::operator::ColumnarWindowOperator;
use super::tests::{batch, eviction_config, CountingAck};
use super::WindowKind;
use crate::job::LateEventPolicy;
use crate::processor::Processor;
use crate::state::InMemoryStateBackend;
use crate::{Error, ProcessResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// A same-batch out-of-order session merge (900ms then 500ms, gap 1000)
/// must leave exactly ONE surviving window whose child acknowledgement
/// releases the parent. Before the fix, the merged-away window kept a
/// child ack forever: the parent never completed and the source position
/// froze, replaying the batch on every restart.
#[tokio::test]
async fn same_batch_session_merge_releases_the_source_acknowledgement() {
    let mut cfg = eviction_config(100);
    cfg.kind = WindowKind::Session { gap_ms: 1_000 };
    let op = ColumnarWindowOperator::new(
        cfg,
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "merge-ack-release",
    );
    let source = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    op.process_with_ack(
        batch(vec![(900, "k", 1), (500, "k", 2)], None),
        source.clone(),
    )
    .await
    .unwrap();
    // Close the session: firing emits the single merged window.
    let ProcessResult::SingleWithAck(out, ack) = op.finish().await.unwrap() else {
        panic!("the merged session must emit exactly one aggregate");
    };
    assert_eq!(out.len(), 1, "the two overlapping sessions merge into one");
    ack.ack().await.unwrap();
    assert_eq!(
        source.acked.load(Ordering::SeqCst),
        1,
        "the source acknowledgement must complete after the merged window fires; leftover child keys: {:?}",
        op.pending_acks.lock().unwrap().keys()
    );
}

/// With the watermark stalled and every earlier batch's key still holding
/// a pending child ack, further new-key batches must be REJECTED (the
/// caller replays them) instead of growing the buffer table without
/// bound: cap 2 stays at 2 even across eight single-row deliveries.
#[tokio::test]
async fn ack_protected_cap_rejects_growth_beyond_the_stalled_cap() {
    let op = ColumnarWindowOperator::new(
        eviction_config(2),
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "cap-reject-growth",
    );
    let mut rejected = 0;
    for key in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        let source = Arc::new(CountingAck {
            acked: AtomicUsize::new(0),
        });
        if op
            .process_with_ack(batch(vec![(10, key, 1)], None), source)
            .await
            .is_err()
        {
            rejected += 1;
        }
    }
    let depth = op.buffers.lock().unwrap().len();
    assert!(
        depth <= 2,
        "the stalled cap must hold: {depth} keys buffered against cap 2"
    );
    assert!(
        rejected >= 1,
        "at least one delivery must have been rejected once the cap filled with pending acknowledgements"
    );
}

/// An in-place session correction (Update policy, aggregate retained) is a
/// late row: it must count in the operator's late metric exactly once even
/// though it stays in the aggregate. Before the fix the metric stayed 0.
#[tokio::test]
async fn session_update_correction_counts_as_late_once() {
    let mut cfg = eviction_config(100);
    cfg.kind = WindowKind::Session { gap_ms: 1_000 };
    cfg.allowed_lateness_ms = 5_000;
    let op = ColumnarWindowOperator::with_late_event_policy(
        cfg,
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "session-late-metric",
        LateEventPolicy::Update,
        false,
    );
    op.process(batch(vec![(100, "k", 1)], None)).await.unwrap();
    let ProcessResult::SingleWithAck(_, ack) = op.on_watermark(1_200).await.unwrap() else {
        panic!("closing the watermark must fire the session");
    };
    ack.ack().await.unwrap();
    // A correction for the retained session arrives after the watermark.
    assert!(matches!(
        op.process(batch(vec![(100, "k", 2)], None)).await.unwrap(),
        ProcessResult::Single(_)
    ));
    assert_eq!(
        op.late_event_row_counter().load(Ordering::SeqCst),
        1,
        "an in-place Update correction counts as late exactly once"
    );
}

/// The sliding fan-out bound is ceiling division: size 20001 / slide 2
/// assigns timestamp 0 to 10001 windows, which must be REJECTED by
/// validation instead of slipping past a 10000 cap through floor division.
#[test]
fn sliding_fanout_bound_rejects_ceiling_overflow() {
    let mut cfg = eviction_config(100);
    cfg.kind = WindowKind::Sliding {
        size_ms: 20_001,
        slide_ms: 2,
    };
    let error = cfg
        .validate()
        .expect_err("ceil(20001/2) = 10001 exceeds the 10000 membership cap");
    assert!(error.to_string().contains("10000 windows"), "{error}");
    // An exact division at the cap still validates.
    let mut exact = eviction_config(100);
    exact.kind = WindowKind::Sliding {
        size_ms: 20_000,
        slide_ms: 2,
    };
    exact
        .validate()
        .expect("exactly 10000 memberships are allowed");
    // A pathological quotient cannot overflow the ceiling add.
    let mut overflow = eviction_config(100);
    overflow.kind = WindowKind::Sliding {
        size_ms: i64::MAX,
        slide_ms: 1,
    };
    let error = overflow
        .validate()
        .expect_err("i64::MAX/1 + 1 overflows and must be rejected, not panic");
    assert!(error.to_string().contains("10000 windows"), "{error}");
}

/// An aggregate-cap rejection rolls the batch back completely: no partial
/// rows survive in the buffers and the source ack is NOT released, so the
/// delivery replays cleanly.
#[tokio::test]
async fn cap_rejection_rolls_back_the_whole_batch() {
    let op = ColumnarWindowOperator::new(
        eviction_config(2),
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "cap-rollback",
    );
    for key in ["a", "b"] {
        let source = Arc::new(CountingAck {
            acked: AtomicUsize::new(0),
        });
        op.process_with_ack(batch(vec![(10, key, 1)], None), source)
            .await
            .unwrap();
    }
    // A batch of brand-new keys hits the stalled cap head-on: the first
    // admission finds every buffered window protected and rejects the
    // WHOLE delivery.
    let mixed = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let error = op
        .process_with_ack(batch(vec![(20, "y", 1), (30, "z", 1)], None), mixed.clone())
        .await
        .expect_err("the stalled cap must reject the batch");
    assert!(matches!(error, Error::WindowCapacity(_)), "{error:?}");
    assert_eq!(
        mixed.acked.load(Ordering::SeqCst),
        0,
        "a rejected batch must not release its source acknowledgement"
    );
    // The retained aggregates are untouched by the rejected delivery.
    let buffers = op.buffers.lock().unwrap();
    assert_eq!(buffers.len(), 2, "no new key survives the rejection");
    assert!(
        buffers
            .keys()
            .all(|key| key.1.as_ref() == "a" || key.1.as_ref() == "b"),
        "the rejected batch's keys must not appear: {:?}",
        buffers.keys().collect::<Vec<_>>()
    );
}

// A data batch can advance the watermark itself. It must not be rejected
// merely because the old windows it is about to fire still hold their acks.
#[tokio::test]
async fn full_cap_accepts_data_batch_that_advances_watermark() {
    let op = ColumnarWindowOperator::new(
        eviction_config(2),
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "cap-watermark-progress",
    );
    let a = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let b = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let c = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    op.process_with_ack(batch(vec![(10, "a", 1)], None), a.clone())
        .await
        .unwrap();
    op.process_with_ack(batch(vec![(10, "b", 2)], None), b.clone())
        .await
        .unwrap();

    let ProcessResult::SingleWithAck(out, ack) = op
        .process_with_ack(batch(vec![(1010, "c", 3)], Some(1000)), c.clone())
        .await
        .expect("the watermark in this batch must unblock admission")
    else {
        panic!("the previous two windows must fire");
    };
    assert_eq!(out.len(), 2);
    assert_eq!(a.acked.load(Ordering::SeqCst), 0);
    assert_eq!(b.acked.load(Ordering::SeqCst), 0);
    assert_eq!(c.acked.load(Ordering::SeqCst), 0);
    ack.ack().await.unwrap();
    assert_eq!(a.acked.load(Ordering::SeqCst), 1);
    assert_eq!(b.acked.load(Ordering::SeqCst), 1);
    assert_eq!(c.acked.load(Ordering::SeqCst), 0);

    let ProcessResult::SingleWithAck(out, ack) = op.on_watermark(2000).await.unwrap() else {
        panic!("the newly admitted window must fire");
    };
    assert_eq!(out.len(), 1);
    ack.ack().await.unwrap();
    assert_eq!(a.acked.load(Ordering::SeqCst), 1);
    assert_eq!(b.acked.load(Ordering::SeqCst), 1);
    assert_eq!(c.acked.load(Ordering::SeqCst), 1);
    assert!(op.pending_acks.lock().unwrap().is_empty());
}

// Updating old keys consumes no new-key allocation; it must not buy
// additional capacity over multiple deliveries with a stalled watermark.
#[tokio::test]
async fn stalled_cap_update_does_not_buy_new_key_capacity() {
    let op = ColumnarWindowOperator::new(
        eviction_config(2),
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "cap-mixed-update",
    );
    for key in ["a", "b"] {
        op.process_with_ack(
            batch(vec![(10, key, 1)], None),
            Arc::new(CountingAck {
                acked: AtomicUsize::new(0),
            }),
        )
        .await
        .unwrap();
    }
    let rejected = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    assert!(op
        .process_with_ack(
            batch(vec![(20, "a", 2), (20, "c", 3)], None),
            rejected.clone(),
        )
        .await
        .is_err());
    let buffers = op.buffers.lock().unwrap();
    assert_eq!(buffers.len(), 2);
    assert_eq!(buffers.get(&(0, "a".into())).unwrap().count, 1);
    assert_eq!(rejected.acked.load(Ordering::SeqCst), 0);
}

/// A rejected admission after a session merge must undo *journal* effects,
/// not just restore the in-memory map. Otherwise the old retained session's
/// committed bytes can be deleted when the restored, earlier session fires.
#[tokio::test]
async fn cap_rejection_after_session_merge_preserves_committed_old_session() {
    use crate::executor::state_journal::StateJournal;
    use crate::state::StateBackend;

    let mut cfg = eviction_config(3);
    cfg.kind = WindowKind::Session { gap_ms: 1_000 };
    let namespace = "cap-merge-journal-rollback";
    let backend = Arc::new(InMemoryStateBackend::new(1).unwrap());
    let journal = Arc::new(StateJournal::new(backend.clone()));
    let op = ColumnarWindowOperator::with_journal(cfg.clone(), backend.clone(), journal, namespace);

    // Establish two separate, durably persisted sessions.
    op.process(batch(vec![(100, "a", 1), (2100, "a", 2)], None))
        .await
        .unwrap();
    let later_key = ColumnarWindowOperator::state_key(2100, "a");
    let committed_later = backend
        .get(namespace, &later_key)
        .unwrap()
        .expect("the later session has committed state");

    // Update both sessions and use one batch's allowed overshoot to open
    // three more windows. All five retain the batch's fanout ACK.
    let held = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    op.process_with_ack(
        batch(
            vec![
                (100, "a", 1),
                (2100, "a", 2),
                (10000, "b", 1),
                (10000, "c", 1),
                (10000, "d", 1),
            ],
            None,
        ),
        held.clone(),
    )
    .await
    .unwrap();
    assert_eq!(op.buffers.lock().unwrap().len(), 5);
    assert_eq!(op.pending_acks.lock().unwrap().len(), 5);
    assert_eq!(held.acked.load(Ordering::SeqCst), 0);

    // Bridge the two "a" sessions, then request a genuinely new key while
    // the previous overshoot remains over cap. The whole delivery rejects.
    let rejected = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let error = op
        .process_with_ack(
            batch(vec![(1100, "a", 99), (10000, "new", 1)], None),
            rejected.clone(),
        )
        .await
        .expect_err("the stalled cap must reject the whole mixed batch");
    assert!(matches!(error, Error::WindowCapacity(_)));
    {
        let buffers = op.buffers.lock().unwrap();
        assert_eq!(buffers.len(), 5);
        assert_eq!(buffers.get(&(100, "a".into())).unwrap().count, 2);
        assert_eq!(buffers.get(&(2100, "a".into())).unwrap().count, 2);
    }
    assert_eq!(op.pending_acks.lock().unwrap().len(), 5);
    assert_eq!(rejected.acked.load(Ordering::SeqCst), 0);
    assert_eq!(
        backend.get(namespace, &later_key).unwrap().as_ref(),
        Some(&committed_later),
        "the rejection itself has not changed committed state",
    );

    // Only the restored EARLIER session is now ready. Its legitimate ACK
    // must not apply a delete of the still-open LATER session that belonged
    // to the rejected bridge.
    let ProcessResult::SingleWithAck(out, ack) = op.on_watermark(1100).await.unwrap() else {
        panic!("only the earlier restored session must fire");
    };
    assert_eq!(out.len(), 1);
    ack.ack().await.unwrap();
    assert_eq!(held.acked.load(Ordering::SeqCst), 0);
    assert_eq!(rejected.acked.load(Ordering::SeqCst), 0);
    assert_eq!(
        backend.get(namespace, &later_key).unwrap().as_ref(),
        Some(&committed_later),
        "committing the restored earlier session must not delete the committed later session",
    );

    // The later session is still durable for a fresh operator to restore.
    let restored = ColumnarWindowOperator::with_journal(
        cfg,
        backend.clone(),
        Arc::new(StateJournal::new(backend)),
        namespace,
    );
    restored.restore_buffers().unwrap();
    assert_eq!(
        restored
            .buffers
            .lock()
            .unwrap()
            .get(&(2100, "a".into()))
            .unwrap()
            .count,
        1,
        "a restart must recover the committed later session before replay",
    );
}

/// Deferring journal re-key staging must not weaken the successful merge:
/// its old committed entry disappears only when the merged output settles.
#[tokio::test]
async fn successful_session_merge_deletes_committed_old_session_on_ack() {
    use crate::executor::state_journal::StateJournal;
    use crate::state::StateBackend;

    let mut cfg = eviction_config(3);
    cfg.kind = WindowKind::Session { gap_ms: 1_000 };
    let namespace = "cap-merge-journal-success";
    let backend = Arc::new(InMemoryStateBackend::new(1).unwrap());
    let op = ColumnarWindowOperator::with_journal(
        cfg,
        backend.clone(),
        Arc::new(StateJournal::new(backend.clone())),
        namespace,
    );
    op.process(batch(vec![(100, "a", 1), (2100, "a", 2)], None))
        .await
        .unwrap();
    let old_key = ColumnarWindowOperator::state_key(2100, "a");
    let committed_old = backend.get(namespace, &old_key).unwrap().unwrap();
    let source = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    op.process_with_ack(batch(vec![(1100, "a", 3)], None), source.clone())
        .await
        .unwrap();
    assert_eq!(
        backend.get(namespace, &old_key).unwrap().as_ref(),
        Some(&committed_old)
    );
    assert_eq!(source.acked.load(Ordering::SeqCst), 0);
    let ProcessResult::SingleWithAck(out, ack) = op.on_watermark(3100).await.unwrap() else {
        panic!("the merged session must emit");
    };
    assert_eq!(out.len(), 1);
    ack.ack().await.unwrap();
    assert!(backend.get(namespace, &old_key).unwrap().is_none());
    assert_eq!(source.acked.load(Ordering::SeqCst), 1);
    let merged = backend
        .get(namespace, &ColumnarWindowOperator::state_key(100, "a"))
        .unwrap()
        .unwrap();
    assert_eq!(super::aggregate::decode_buffer(&merged).unwrap().count, 3);
}

/// Non-legacy processing-time batches can themselves trigger a due flush.
/// A full, ack-protected window must not block the batch that will settle it.
#[tokio::test]
async fn due_processing_time_batch_releases_capacity_without_false_ack() {
    use super::WindowTrigger;
    use datafusion::arrow::array::{Array, StringArray};

    let mut cfg = eviction_config(1);
    cfg.trigger = WindowTrigger::ProcessingTime;
    cfg.trigger_interval_ms = 60_000;
    let op = ColumnarWindowOperator::new(
        cfg,
        Arc::new(InMemoryStateBackend::new(1).unwrap()),
        "processing-capacity",
    );
    let old = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let early = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let due = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let first = op
        .process_with_ack(batch(vec![(10, "a", 1)], None), old.clone())
        .await
        .unwrap();
    assert!(matches!(first, ProcessResult::Deferred));
    assert!(op.last_processing_trigger_ms.lock().unwrap().is_some());

    // Before the interval expires no flush is due; the full protected
    // buffer still rejects a second new key, without settling either ACK.
    *op.last_processing_trigger_ms.lock().unwrap() = Some(crate::state::now_ms() as i64);
    let error = op
        .process_with_ack(batch(vec![(10, "b", 2)], None), early.clone())
        .await
        .expect_err("not-due processing-time window must enforce the capacity");
    assert!(matches!(error, Error::WindowCapacity(_)));
    assert_eq!(op.buffers.lock().unwrap().len(), 1);
    assert_eq!(old.acked.load(Ordering::SeqCst), 0);
    assert_eq!(early.acked.load(Ordering::SeqCst), 0);

    // Deterministically elapse the processing cadence without delivering an
    // on_tick event. This new-key data batch is now responsible for firing.
    *op.last_processing_trigger_ms.lock().unwrap() =
        Some((crate::state::now_ms() as i64).saturating_sub(120_000));
    let ProcessResult::SingleWithAck(out, ack) = op
        .process_with_ack(batch(vec![(10, "b", 2)], None), due.clone())
        .await
        .expect("a due processing-time batch must be admitted before its flush")
    else {
        panic!("the due batch must flush both windows");
    };
    let keys = out
        .record_batch()
        .column_by_name("key")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys.value(0), "a");
    assert_eq!(keys.value(1), "b");
    assert_eq!(old.acked.load(Ordering::SeqCst), 0);
    assert_eq!(early.acked.load(Ordering::SeqCst), 0);
    assert_eq!(due.acked.load(Ordering::SeqCst), 0);
    assert!(op.buffers.lock().unwrap().len() <= 2);
    ack.ack().await.unwrap();
    assert_eq!(old.acked.load(Ordering::SeqCst), 1);
    assert_eq!(early.acked.load(Ordering::SeqCst), 0);
    assert_eq!(due.acked.load(Ordering::SeqCst), 1);
    assert!(op.pending_acks.lock().unwrap().is_empty());

    // Old, settled buffers are now evictable. A subsequent not-due delivery
    // can enter while keeping the steady-state bound and is itself held.
    let next = Arc::new(CountingAck {
        acked: AtomicUsize::new(0),
    });
    let processed = op
        .process_with_ack(batch(vec![(10, "c", 3)], None), next.clone())
        .await
        .unwrap();
    assert!(matches!(processed, ProcessResult::Deferred));
    assert_eq!(op.buffers.lock().unwrap().len(), 1);
    assert_eq!(next.acked.load(Ordering::SeqCst), 0);
}
