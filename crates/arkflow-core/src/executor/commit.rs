//! Acknowledged-cut tracking for consistent checkpoints.
//!
//! A checkpoint may only contain source positions whose downstream output
//! acknowledgement has completed. This module keeps, per source partition, the
//! "next offset" of the contiguous acknowledged run plus a set of acknowledged
//! next-offsets that arrived out of order (a fan-out can complete branches in
//! any order). Only the contiguous frontier is exposed to checkpointing — a
//! maximum observed offset would silently skip unacknowledged records in the
//! gap.
//!
//! [`CheckpointCut`] is the immutable snapshot sealed by a source chain at
//! barrier injection: acknowledged positions, watermark progress, and a
//! monotonic cut generation, captured atomically in the single-threaded source
//! event loop before the barrier flows downstream.

use crate::checkpoint::SourcePosition;
use crate::input::Ack;
use crate::Error;
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

/// Identity of one source partition inside a frontier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PartitionKey {
    pub topic: Option<String>,
    pub partition: u32,
}

impl PartitionKey {
    pub fn from_position(position: &SourcePosition) -> Self {
        Self {
            topic: position.topic.clone(),
            partition: position.partition,
        }
    }
}

/// Outcome of applying one acknowledgement to a partition frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckAdvance {
    /// The contiguous frontier advanced to the carried next offset.
    Advanced { next_offset: u64 },
    /// The acknowledgement landed beyond a gap; the carried offset must be
    /// acknowledged before the frontier can advance past it.
    Pending { gap: u64 },
    /// Already covered by the contiguous frontier — a duplicate delivery or a
    /// retried acknowledgement whose first attempt advanced the frontier but
    /// failed its durable source-side commit.
    AlreadyCovered,
}

/// Per-partition contiguous acknowledgement state.
#[derive(Debug, Default, Clone)]
struct PartitionFrontier {
    /// Whether the partition entered the frontier (seeded or acknowledged).
    /// Seeded partitions expose their restored cursor immediately so a
    /// checkpoint taken before the first new acknowledgement still reports
    /// the restored positions.
    active: bool,
    /// Next offset expected contiguously; every offset below it is
    /// acknowledged.
    next_offset: u64,
    /// Acknowledged next-offsets waiting for the gap before them to close.
    pending: BTreeSet<u64>,
    /// Record offsets that were delivered but not yet acknowledged. An
    /// offset below a later delivery that is absent here was never produced
    /// by the broker (compaction/control batches) and must not wedge the
    /// frontier forever; an offset still present here is in flight.
    delivered: BTreeSet<u64>,
    /// Whether the connector uses [`CommitFrontier::anchor_delivery`]. Only
    /// then can an undelivered offset below a later ack be proven absent;
    /// without delivery observation every integer gap may be in flight.
    track_deliveries: bool,
}

/// Snapshot of one partition frontier used by connectors that must
/// compensate a durable source commit after a sibling acknowledgement fails.
/// The fields stay private so callers can only restore a snapshot produced by
/// this frontier.
#[derive(Debug, Clone)]
pub struct FrontierSnapshot {
    active: bool,
    next_offset: u64,
    pending: BTreeSet<u64>,
    delivered: BTreeSet<u64>,
    track_deliveries: bool,
}

/// An immutable sealed view of the acknowledged frontier at one instant.
///
/// Sealed by the source event loop at barrier injection: positions and the
/// watermark belong to the same instant, and later acknowledgements cannot
/// mutate an already-sealed cut.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointCut {
    /// Monotonic cut generation; successive seals are ordered by this value.
    pub generation: u64,
    /// Contiguous acknowledged positions at seal time.
    pub positions: Vec<SourcePosition>,
    /// Event-time watermark captured with the same seal.
    pub watermark_ms: Option<i64>,
}

/// Execution-local frontier of contiguous source acknowledgements.
///
/// Kafka inputs and the local WAL track their acknowledged cursor through this
/// type; checkpoint barriers seal it into a [`CheckpointCut`]. Interior
/// mutability keeps the ack path (`&self` on `Arc<dyn Ack>`) lock-friendly.
pub struct CommitFrontier {
    partitions: Mutex<BTreeMap<PartitionKey, PartitionFrontier>>,
    /// A failed durable source commit fences later acknowledgements for the
    /// same physical partition.  Without this side channel, a later Kafka
    /// acknowledgement that is waiting on the failed frontier could sleep
    /// forever after the failed caller has already returned.
    failures: Mutex<BTreeMap<PartitionKey, FrontierFailure>>,
    generation: Mutex<u64>,
}

#[derive(Debug, Clone)]
pub struct FrontierFailure {
    /// Exclusive next offset whose durable source commit failed.
    pub next_offset: u64,
    pub error: String,
}

impl Default for CommitFrontier {
    fn default() -> Self {
        Self::new()
    }
}

impl CommitFrontier {
    pub fn new() -> Self {
        Self {
            partitions: Mutex::new(BTreeMap::new()),
            failures: Mutex::new(BTreeMap::new()),
            generation: Mutex::new(0),
        }
    }

    /// Record a durable source failure for one partition.  Later deliveries
    /// must observe this fence and fail/retry rather than waiting for a
    /// frontier that cannot advance on its own.
    pub fn record_failure(
        &self,
        topic: Option<&str>,
        partition: u32,
        next_offset: u64,
        error: impl Into<String>,
    ) {
        self.failures.lock().unwrap().insert(
            PartitionKey {
                topic: topic.map(str::to_owned),
                partition,
            },
            FrontierFailure {
                next_offset,
                error: error.into(),
            },
        );
    }

    /// Return the durable failure currently fencing one partition, if any.
    pub fn failure(&self, topic: Option<&str>, partition: u32) -> Option<FrontierFailure> {
        self.failures
            .lock()
            .unwrap()
            .get(&PartitionKey {
                topic: topic.map(str::to_owned),
                partition,
            })
            .cloned()
    }

    /// Clear a failure only for the retrying next offset.  A retry for a
    /// different/later offset must not accidentally remove the fence.
    pub fn clear_failure_if(&self, topic: Option<&str>, partition: u32, next_offset: u64) -> bool {
        let mut failures = self.failures.lock().unwrap();
        let key = PartitionKey {
            topic: topic.map(str::to_owned),
            partition,
        };
        if failures
            .get(&key)
            .is_some_and(|failure| failure.next_offset == next_offset)
        {
            failures.remove(&key);
            true
        } else {
            false
        }
    }

    /// Install restored checkpoint positions as the starting frontier. The
    /// restored cursor stays exposed until new acknowledgements advance past
    /// it, so a checkpoint immediately after restore reports the restored
    /// positions instead of an empty cursor.
    pub fn seed(&self, positions: &[SourcePosition]) {
        let mut partitions = self.partitions.lock().unwrap();
        let mut failures = self.failures.lock().unwrap();
        for position in positions {
            let frontier = partitions
                .entry(PartitionKey::from_position(position))
                .or_default();
            frontier.active = true;
            // Restore is all-or-nothing per partition: the checkpoint carried
            // a contiguous frontier, so the restored offset replaces any
            // stale seed rather than merging with it.
            frontier.next_offset = position.offset;
            frontier.pending.clear();
            frontier.delivered.clear();
            frontier.track_deliveries = false;
            failures.remove(&PartitionKey::from_position(position));
        }
    }

    /// Record one successful acknowledgement. `position.offset` is the next
    /// offset after the last acknowledged record (exclusive next-offset
    /// semantics, matching `SourcePosition`). The first acknowledgement of a
    /// never-seeded partition anchors its frontier — connectors that can
    /// observe deliveries should prefer [`CommitFrontier::anchor_delivery`].
    pub fn acknowledge(&self, position: &SourcePosition) -> AckAdvance {
        let mut partitions = self.partitions.lock().unwrap();
        let frontier = partitions
            .entry(PartitionKey::from_position(position))
            .or_default();
        // The record this acknowledgement covers is no longer in flight.
        // Only a record that was actually observed as delivered proves that
        // the offsets below it were absent; an unanchored ack keeps the
        // strict contiguous contract.
        let acked_record = position.offset.saturating_sub(1);
        let acked_was_delivered = frontier.delivered.remove(&acked_record);
        if !frontier.active {
            frontier.active = true;
            frontier.next_offset = position.offset;
            return AckAdvance::Advanced {
                next_offset: position.offset,
            };
        }
        if position.offset <= frontier.next_offset {
            return AckAdvance::AlreadyCovered;
        }
        // Skip offsets that a later delivery/ack proves the broker never
        // produced. Kafka offsets are not necessarily contiguous (compaction,
        // transaction control batches); treating every integer gap as an
        // in-flight record wedged the frontier forever for a record that
        // would never be delivered. Stop at a delivered offset: that record
        // is still in flight and must be acknowledged first.
        if frontier.track_deliveries
            && acked_was_delivered
            && !frontier.delivered.contains(&frontier.next_offset)
        {
            let proven = position.offset.saturating_sub(1);
            let mut next = frontier.next_offset;
            while next < proven {
                let candidate = next + 1;
                if frontier.pending.remove(&candidate) {
                    next = candidate;
                    continue;
                }
                if frontier.delivered.contains(&candidate) {
                    break;
                }
                next = candidate;
            }
            frontier.next_offset = next;
            if position.offset <= frontier.next_offset {
                return AckAdvance::AlreadyCovered;
            }
        }
        frontier.pending.insert(position.offset);
        if position.offset == frontier.next_offset + 1 {
            // Contiguous: drain every consecutive next-offset that followed.
            // The u64::MAX guard keeps `next + 1` representable — a frontier
            // that reaches the last representable offset must stop cleanly
            // instead of wrapping (debug builds would panic on the overflow).
            let mut next = frontier.next_offset;
            while next != u64::MAX && frontier.pending.remove(&(next + 1)) {
                next += 1;
            }
            frontier.next_offset = next;
            return AckAdvance::Advanced { next_offset: next };
        }
        // The ack is not settled yet: restore the delivery anchor removed at
        // the top so a retry can still tell that this record was delivered
        // and may skip the sparse offsets below it (Kafka anchors only each
        // segment's first offset).
        if acked_was_delivered {
            frontier.delivered.insert(acked_record);
        }
        AckAdvance::Pending {
            gap: frontier.next_offset + 1,
        }
    }

    /// Anchor the frontier at the delivery of the record at `position.offset`
    /// for a partition with no frontier yet. A connector that can observe
    /// deliveries uses this so an out-of-order *first* acknowledgement cannot
    /// skip the earlier records of the same delivery burst: the contiguous
    /// run starts at the first delivered record, not the first acked one.
    /// No-op for a partition that already has a frontier.
    pub fn anchor_delivery(&self, position: &SourcePosition) {
        let mut partitions = self.partitions.lock().unwrap();
        let frontier = partitions
            .entry(PartitionKey::from_position(position))
            .or_default();
        // Remember the in-flight record even for an active partition: the
        // gap scan below must stop at it instead of skipping it as absent.
        frontier.delivered.insert(position.offset);
        frontier.track_deliveries = true;
        if frontier.active {
            return;
        }
        frontier.active = true;
        frontier.next_offset = position.offset;
    }

    /// Can a single, ordered delivery join the current frontier in a broker
    /// transaction? This is a read-only check, *not* an acknowledgement.
    /// As in acknowledge(), a sparse log may skip undelivered offsets, but
    /// never another in-flight delivery, failed commit or an earlier anchor.
    pub fn is_next_delivery(&self, first: &SourcePosition, last: u64) -> bool {
        let partitions = self.partitions.lock().unwrap();
        let key = PartitionKey::from_position(first);
        let Some(frontier) = partitions.get(&key) else {
            return false;
        };
        frontier.active
            && frontier.track_deliveries
            && frontier.next_offset <= first.offset
            && first.offset <= last
            && frontier
                .delivered
                .range(..=last)
                .copied()
                .eq([first.offset])
            && !self.failures.lock().unwrap().contains_key(&key)
    }

    /// The contiguous acknowledged frontier, one position per partition.
    pub fn contiguous_positions(&self) -> Vec<SourcePosition> {
        let partitions = self.partitions.lock().unwrap();
        partitions
            .iter()
            .filter(|(_, frontier)| frontier.active)
            .map(|(key, frontier)| SourcePosition {
                topic: key.topic.clone(),
                partition: key.partition,
                offset: frontier.next_offset,
            })
            .collect()
    }

    /// The contiguous next offset of one partition, if it has a frontier.
    /// Retry paths use this to re-attempt a durable source-side commit for
    /// an acknowledgement that already advanced the frontier.
    pub fn next_offset_of(&self, topic: Option<&str>, partition: u32) -> Option<u64> {
        let partitions = self.partitions.lock().unwrap();
        partitions
            .get(&PartitionKey {
                topic: topic.map(str::to_owned),
                partition,
            })
            .filter(|frontier| frontier.active)
            .map(|frontier| frontier.next_offset)
    }

    /// Capture one partition before a tentative acknowledgement advances it.
    pub fn snapshot_partition(&self, topic: Option<&str>, partition: u32) -> FrontierSnapshot {
        let partitions = self.partitions.lock().unwrap();
        partitions
            .get(&PartitionKey {
                topic: topic.map(str::to_owned),
                partition,
            })
            .map(|frontier| FrontierSnapshot {
                active: frontier.active,
                next_offset: frontier.next_offset,
                pending: frontier.pending.clone(),
                delivered: frontier.delivered.clone(),
                track_deliveries: frontier.track_deliveries,
            })
            .unwrap_or_else(|| FrontierSnapshot {
                active: false,
                next_offset: 0,
                pending: BTreeSet::new(),
                delivered: BTreeSet::new(),
                track_deliveries: false,
            })
    }

    /// Restore a previously captured partition snapshot. Returns `false` if
    /// another acknowledgement has already changed the partition, so a
    /// caller never silently clobbers a later commit.
    pub fn restore_partition_if_current(
        &self,
        topic: Option<&str>,
        partition: u32,
        expected_next_offset: u64,
        snapshot: FrontierSnapshot,
    ) -> bool {
        let mut partitions = self.partitions.lock().unwrap();
        let key = PartitionKey {
            topic: topic.map(str::to_owned),
            partition,
        };
        if !snapshot.active {
            let removable = partitions
                .get(&key)
                .is_some_and(|frontier| frontier.next_offset == expected_next_offset);
            if removable {
                partitions.remove(&key);
            }
            return removable;
        }
        let Some(frontier) = partitions.get_mut(&key) else {
            return false;
        };
        if !frontier.active || frontier.next_offset != expected_next_offset {
            return false;
        }
        frontier.active = snapshot.active;
        frontier.next_offset = snapshot.next_offset;
        frontier.pending = snapshot.pending;
        frontier.delivered = snapshot.delivered;
        frontier.track_deliveries = snapshot.track_deliveries;
        true
    }

    /// Rewind a single contiguous position by one next-offset. This is used
    /// only after the corresponding durable source acknowledgement has been
    /// compensated and is guarded by the expected current value.
    pub fn rewind_position(
        &self,
        topic: Option<&str>,
        partition: u32,
        expected_next_offset: u64,
    ) -> bool {
        let mut partitions = self.partitions.lock().unwrap();
        let Some(frontier) = partitions.get_mut(&PartitionKey {
            topic: topic.map(str::to_owned),
            partition,
        }) else {
            return false;
        };
        if !frontier.active || frontier.next_offset != expected_next_offset {
            return false;
        }
        frontier.next_offset = expected_next_offset.saturating_sub(1);
        // The rewound record must be delivered and acknowledged again: mark
        // it in flight so a later delivery's sparse gap scan stops here
        // instead of treating the rewound offsets as broker gaps that can be
        // skipped (which committed past the compensated segment).
        if frontier.track_deliveries {
            frontier
                .delivered
                .insert(expected_next_offset.saturating_sub(1));
        }
        frontier
            .pending
            .retain(|offset| *offset <= frontier.next_offset);
        self.failures.lock().unwrap().remove(&PartitionKey {
            topic: topic.map(str::to_owned),
            partition,
        });
        true
    }

    /// Seal the current acknowledged state into an immutable cut. Each seal
    /// bumps the generation; a cut sealed after this one observes a strictly
    /// larger generation even when the frontier did not move.
    pub fn seal(&self, watermark_ms: Option<i64>) -> CheckpointCut {
        let mut generation = self.generation.lock().unwrap();
        *generation = generation.saturating_add(1);
        CheckpointCut {
            generation: *generation,
            positions: self.contiguous_positions(),
            watermark_ms,
        }
    }
}

/// Counts the source chain's dispatched acknowledgements that are still in
/// flight. Barrier draining waits for this count (excluding held
/// acknowledgements) to reach zero before sealing a cut, so the sealed
/// positions and the committed state describe the same acknowledged set: an
/// acknowledgement completes only after its state apply, WAL-cursor advance,
/// and source-side commit have all finished.
#[derive(Debug, Default)]
pub(crate) struct AckTracker {
    dispatched: AtomicUsize,
    completed: AtomicUsize,
    held: AtomicUsize,
}

impl AckTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Acknowledgements that still block a barrier seal: dispatched, not yet
    /// completed, and not held by a buffering operator.
    pub fn blocking(&self) -> usize {
        self.dispatched
            .load(Ordering::Acquire)
            .saturating_sub(self.completed.load(Ordering::Acquire))
            .saturating_sub(self.held.load(Ordering::Acquire))
    }
}

/// Source-side acknowledgement wrapper feeding an [`AckTracker`].
pub(crate) struct TrackingAck {
    // A compensation may outlive its awaiting caller. Use a weak self
    // reference to transfer the settlement slot without a second heap
    // allocation on the ordinary acknowledgement path.
    owner: Weak<Self>,
    tracker: Arc<AckTracker>,
    inner: Arc<dyn Ack>,
    /// Outstanding hold claims on this delivery. A fan-out branch (or a
    /// nested buffering operator on one branch) each contribute one claim;
    /// the tracker only counts the delivery as held while the claim count
    /// transitions between zero and non-zero.
    held: std::sync::atomic::AtomicUsize,
    completed: std::sync::atomic::AtomicBool,
    /// An unsuccessful compensation may have changed the source's local
    /// state. Re-enter the inner ack instead of returning a cached success.
    compensation_failed: std::sync::atomic::AtomicBool,
    /// Terminal marker set by a successful `abort`. A buffering operator's
    /// compensation chain can reach its `undo` one step late — after the
    /// error path already settled this delivery terminally — and that late
    /// `undo` must not resurrect the barrier blocking count (mirrors the
    /// terminal guard of `FanoutAckChild::undo` in `crate::input`).
    aborted: std::sync::atomic::AtomicBool,
    /// Settlement slot: true while one caller's inner `ack`/`undo`/`abort`
    /// is in flight. This replaces the old `tokio::sync::Mutex<()>` (one
    /// allocation per source batch): the inner calls still never overlap —
    /// contenders park on `settle_notify` until the holder's guard drops,
    /// ordinary ack cancellation releases its borrowed [`SettleGuard`].
    /// Compensation transfers that guard to an owned task so its outcome
    /// and tracker update cannot be separated by caller cancellation.
    /// Because every transition of `completed`/`aborted` happens while the slot is held,
    /// no further mutex is needed for the flag transitions; plain
    /// `Acquire`/`Release` ordering suffices.
    settling: std::sync::atomic::AtomicBool,
    /// Wakes settlement contenders parked in `settlement_slot` when the
    /// slot is released.
    settle_notify: tokio::sync::Notify,
}

/// Releases the [`TrackingAck::settling`] slot on drop, so a settlement
/// future cancelled mid-await cannot wedge the delivery.
struct SettleGuard<'a> {
    slot: &'a std::sync::atomic::AtomicBool,
    notify: &'a tokio::sync::Notify,
    armed: bool,
}

impl SettleGuard<'_> {
    fn into_owned(mut self, ack: Arc<TrackingAck>) -> OwnedSettleGuard {
        // Transfer the same already-held slot without unlocking it.
        self.armed = false;
        OwnedSettleGuard { ack }
    }
}

impl Drop for SettleGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.slot.store(false, Ordering::Release);
            self.notify.notify_waiters();
        }
    }
}

struct OwnedSettleGuard {
    ack: Arc<TrackingAck>,
}

impl Drop for OwnedSettleGuard {
    fn drop(&mut self) {
        self.ack.settling.store(false, Ordering::Release);
        self.ack.settle_notify.notify_waiters();
    }
}

#[derive(Clone, Copy)]
enum Compensation {
    Undo,
    Abort,
}

impl TrackingAck {
    pub fn new(tracker: Arc<AckTracker>, inner: Arc<dyn Ack>) -> Arc<Self> {
        tracker.dispatched.fetch_add(1, Ordering::AcqRel);
        Arc::new_cyclic(|owner| Self {
            owner: owner.clone(),
            tracker,
            inner,
            held: std::sync::atomic::AtomicUsize::new(0),
            completed: std::sync::atomic::AtomicBool::new(false),
            compensation_failed: std::sync::atomic::AtomicBool::new(false),
            aborted: std::sync::atomic::AtomicBool::new(false),
            settling: std::sync::atomic::AtomicBool::new(false),
            settle_notify: tokio::sync::Notify::new(),
        })
    }

    /// Acquire the settlement slot: exactly one of this delivery's
    /// `ack`/`undo`/`abort` inner calls runs at a time. Contenders park on
    /// the notification — blocking a worker on a synchronous lock here
    /// could deadlock a current-thread runtime, and spinning on the flag
    /// would burn the worker for as long as the holder parks inside
    /// `inner.ack()`/friends.
    async fn settlement_slot(&self) -> SettleGuard<'_> {
        loop {
            // Register for the release notification BEFORE checking the
            // slot: a release between the check and the wait must not be
            // lost.
            let mut notified = std::pin::pin!(self.settle_notify.notified());
            notified.as_mut().enable();
            if !self.settling.swap(true, Ordering::AcqRel) {
                return SettleGuard {
                    slot: &self.settling,
                    notify: &self.settle_notify,
                    armed: true,
                };
            }
            notified.await;
        }
    }

    /// Once compensation begins, finish its inner operation and bookkeeping
    /// together even if the original awaiting future is cancelled. Unlike
    /// ordinary ack, the inner compensation may run on a blocking worker
    /// that cannot be cancelled once started (Kafka's broker offset rewind).
    async fn compensate(&self, operation: Compensation) -> Result<(), Error> {
        let slot = self.settlement_slot().await;
        if matches!(operation, Compensation::Undo) && self.aborted.load(Ordering::Acquire) {
            // Abort is terminal: a late undo cannot resurrect this delivery.
            return Ok(());
        }
        let ack = self
            .owner
            .upgrade()
            .expect("live TrackingAck owns its slot");
        let slot = slot.into_owned(ack);
        crate::executor::state_journal::spawn_with_finalize_scope(async move {
            let ack = &slot.ack;
            let result = match operation {
                Compensation::Undo => ack.inner.undo().await,
                Compensation::Abort => ack.inner.abort().await,
            };
            if result.is_ok() {
                ack.compensation_failed.store(false, Ordering::Release);
                match operation {
                    Compensation::Undo => ack.settle_tracker_after_undo(),
                    Compensation::Abort => {
                        ack.aborted.store(true, Ordering::Release);
                        ack.settle_tracker_after_abort();
                    }
                }
            } else if !ack.aborted.load(Ordering::Acquire) {
                // Do not change the counters on a failed rollback; its next
                // ack must nevertheless check the connector's real state.
                ack.compensation_failed.store(true, Ordering::Release);
            }
            // Prevent precise closure capture from dropping the owned slot
            // before the operation and all tracking transitions finish.
            drop(slot);
            result
        })
        .await
        .map_err(|error| {
            Error::Process(format!("acknowledgement compensation task failed: {error}"))
        })?
    }

    /// Make a compensated acknowledgement retryable.  A successful `ack`
    /// increments `completed`; undoing that success removes the completion so
    /// the source remains part of the next checkpoint cut until the caller
    /// retries it.  An acknowledgement that never completed stays blocking
    /// after a successful undo for the same reason.
    fn settle_tracker_after_undo(&self) {
        if self.completed.swap(false, Ordering::AcqRel) {
            self.tracker.completed.fetch_sub(1, Ordering::AcqRel);
        }
        let claims = self.held.swap(0, Ordering::AcqRel);
        if claims > 0 {
            self.tracker.held.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// An aborted delivery will not be retried by this chain.  Count it as
    /// terminally settled even when its inner acknowledgement failed before
    /// ever reaching `ack()`, otherwise `dispatched - completed - held` keeps
    /// the barrier blocked forever after an error path aborts the delivery.
    fn settle_tracker_after_abort(&self) {
        if self.completed.swap(true, Ordering::AcqRel) {
            return;
        }
        // Same ordering discipline as `ack`: release the held claim before
        // counting the completion so the in-flight estimate never
        // undercounts inside the transition window.
        let claims = self.held.swap(0, Ordering::AcqRel);
        if claims > 0 {
            self.tracker.held.fetch_sub(1, Ordering::AcqRel);
        }
        self.tracker.completed.fetch_add(1, Ordering::AcqRel);
    }
}

#[async_trait]
impl Ack for TrackingAck {
    fn direct_context(&self) -> Option<&(dyn std::any::Any + Send + Sync)> {
        self.inner.direct_context()
    }

    async fn ack(&self) -> Result<(), Error> {
        let _slot = self.settlement_slot().await;
        if self.completed.load(Ordering::Acquire)
            && !self.compensation_failed.load(Ordering::Acquire)
        {
            return Ok(());
        }
        let result = self.inner.ack().await;
        if result.is_ok() {
            self.compensation_failed.store(false, Ordering::Release);
        }
        if result.is_ok() && !self.completed.load(Ordering::Acquire) {
            // Release the held claim BEFORE counting the completion: in the
            // window between the two counters, `dispatched - completed -
            // held` must never UNDERCOUNT (a barrier-drain sample in that
            // window would hide one unrelated outstanding delivery and exit
            // early). The reverse order merely overcounts for an instant,
            // which only makes the drain wait longer.
            let claims = self.held.swap(0, Ordering::AcqRel);
            if claims > 0 {
                self.tracker.held.fetch_sub(1, Ordering::AcqRel);
            }
            self.completed.store(true, Ordering::Release);
            self.tracker.completed.fetch_add(1, Ordering::AcqRel);
        }
        result
    }

    async fn undo(&self) -> Result<(), Error> {
        self.compensate(Compensation::Undo).await
    }

    async fn abort(&self) -> Result<(), Error> {
        self.compensate(Compensation::Abort).await
    }

    fn mark_held(&self) {
        // Multiple fan-out branches (and nested buffering operators) can hold
        // this delivery at once; the tracker excludes the delivery exactly
        // once while any claim is outstanding.
        let previous = self.held.fetch_add(1, Ordering::AcqRel);
        if previous == 0 {
            self.tracker.held.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn release_held(&self) {
        let mut current = self.held.load(Ordering::Acquire);
        loop {
            if current == 0 {
                return;
            }
            match self.held.compare_exchange_weak(
                current,
                current - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if current == 1 {
                        self.tracker.held.fetch_sub(1, Ordering::AcqRel);
                    }
                    return;
                }
                Err(observed) => current = observed,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn position(topic: &str, partition: u32, next_offset: u64) -> SourcePosition {
        SourcePosition {
            topic: Some(topic.to_string()),
            partition,
            offset: next_offset,
        }
    }

    #[test]
    fn direct_delivery_must_be_next_and_never_mutates_the_frontier() {
        let f = CommitFrontier::new();
        let position = |offset| SourcePosition {
            topic: Some("orders".to_string()),
            partition: 0,
            offset,
        };
        assert!(!f.is_next_delivery(&position(5), 6));
        f.anchor_delivery(&position(5));
        f.anchor_delivery(&position(9));
        assert!(f.is_next_delivery(&position(5), 6));
        assert!(!f.is_next_delivery(&position(5), 9)); // overlaps a sibling
        assert!(!f.is_next_delivery(&position(9), 9)); // earlier delivery outstanding
        assert_eq!(f.next_offset_of(Some("orders"), 0), Some(5));
        f.record_failure(Some("orders"), 0, 6, "earlier commit failed");
        assert!(!f.is_next_delivery(&position(5), 6));
        f.clear_failure_if(Some("orders"), 0, 6);
        f.acknowledge(&position(6));
        assert!(f.is_next_delivery(&position(9), 10)); // sparse log
        assert!(!f.is_next_delivery(&position(5), 5)); // stale
    }

    #[test]
    fn in_order_acknowledgements_advance_contiguously() {
        let frontier = CommitFrontier::new();
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 10)),
            AckAdvance::Advanced { next_offset: 10 }
        );
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 11)),
            AckAdvance::Advanced { next_offset: 11 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 11)]
        );
    }

    /// A frontier that drains to the LAST representable offset must stop
    /// cleanly: evaluating `next + 1` at u64::MAX wrapped past the
    /// representable range (panicking in debug builds) instead of ending the
    /// contiguous run.
    #[test]
    fn contiguous_drain_stops_at_the_last_representable_offset() {
        let frontier = CommitFrontier::new();
        frontier.anchor_delivery(&position("orders", 0, u64::MAX - 1));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, u64::MAX)),
            AckAdvance::Advanced {
                next_offset: u64::MAX
            }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, u64::MAX)]
        );
        // A further acknowledgement at the same offset stays covered.
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, u64::MAX)),
            AckAdvance::AlreadyCovered
        );
    }

    #[test]
    fn out_of_order_acknowledgements_wait_for_the_gap() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 10));
        // A fan-out completes the later branch first.
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 12)),
            AckAdvance::Pending { gap: 11 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 10)]
        );
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 13)),
            AckAdvance::Pending { gap: 11 }
        );
        // Closing the gap drains the whole contiguous run at once.
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 11)),
            AckAdvance::Advanced { next_offset: 13 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 13)]
        );
    }

    #[test]
    fn duplicate_acknowledgements_are_idempotent() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 5));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 5)),
            AckAdvance::AlreadyCovered
        );
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 3)),
            AckAdvance::AlreadyCovered
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 5)]
        );
    }

    #[test]
    fn failed_acknowledgement_retry_advances_exactly_once() {
        // The durable source-side commit (e.g. Kafka store_offset) can fail
        // after the in-memory frontier advanced. Retrying the acknowledgement
        // must not advance the frontier a second time: the retry observes
        // AlreadyCovered and only the fallible store is retried by the caller.
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 7));
        // First attempt's store failed; the retry re-acks the same delivery.
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 7)),
            AckAdvance::AlreadyCovered
        );
        // A genuinely failed acknowledgement (output failed, nothing acked)
        // never reaches the frontier: the next delivery lands beyond a gap and
        // waits for the failed record to replay instead of skipping it.
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 9)),
            AckAdvance::Pending { gap: 8 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 7)]
        );
    }

    #[test]
    fn partitions_track_independent_frontiers() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 4));
        frontier.acknowledge(&position("orders", 1, 9));
        frontier.acknowledge(&position("payments", 2, 1));
        assert_eq!(
            frontier.contiguous_positions(),
            vec![
                position("orders", 0, 4),
                position("orders", 1, 9),
                position("payments", 2, 1),
            ]
        );
    }

    #[test]
    fn seed_exposes_restored_positions_before_any_new_ack() {
        let frontier = CommitFrontier::new();
        frontier.seed(&[position("orders", 3, 42)]);
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 3, 42)]
        );
        // A re-seed replaces the cursor; restore is all-or-nothing.
        frontier.seed(&[position("orders", 3, 40)]);
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 3, 40)]
        );
        // New acknowledgements continue from the restored cursor: a gap
        // before them holds the frontier until the failed record replays.
        assert_eq!(
            frontier.acknowledge(&position("orders", 3, 44)),
            AckAdvance::Pending { gap: 41 }
        );
        assert_eq!(
            frontier.acknowledge(&position("orders", 3, 41)),
            AckAdvance::Advanced { next_offset: 41 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 3, 41)]
        );
    }

    #[test]
    fn seal_captures_positions_watermark_and_monotonic_generation() {
        let frontier = CommitFrontier::new();
        frontier.seed(&[position("orders", 0, 10)]);
        let first = frontier.seal(Some(1_000));
        assert_eq!(first.generation, 1);
        assert_eq!(first.positions, vec![position("orders", 0, 10)]);
        assert_eq!(first.watermark_ms, Some(1_000));

        // Acknowledgements after the seal do not mutate it.
        frontier.acknowledge(&position("orders", 0, 12));
        assert_eq!(first.positions, vec![position("orders", 0, 10)]);

        // The out-of-order acknowledgement stays pending until its gap
        // closes; only then does a later seal observe the advanced frontier.
        frontier.acknowledge(&position("orders", 0, 11));
        let second = frontier.seal(Some(1_500));
        assert_eq!(second.generation, 2);
        assert_eq!(second.positions, vec![position("orders", 0, 12)]);
        assert_eq!(second.watermark_ms, Some(1_500));
    }

    #[test]
    fn sparse_offsets_do_not_wedge_the_frontier() {
        let frontier = CommitFrontier::new();
        frontier.anchor_delivery(&position("orders", 0, 5));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 6)),
            AckAdvance::Advanced { next_offset: 6 }
        );
        // Offset 6 is never delivered (compaction/control batch); the next
        // segment starts at 7 and must still advance.
        frontier.anchor_delivery(&position("orders", 0, 7));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 8)),
            AckAdvance::Advanced { next_offset: 8 }
        );
    }

    #[test]
    fn an_in_flight_offset_still_blocks_a_later_ack() {
        let frontier = CommitFrontier::new();
        // Record 5 is delivered but not yet acknowledged; record 7 is
        // acknowledged first. The frontier must not skip 5 as absent.
        frontier.anchor_delivery(&position("orders", 0, 5));
        frontier.anchor_delivery(&position("orders", 0, 7));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 8)),
            AckAdvance::Pending { gap: 6 }
        );
    }

    #[test]
    fn delivery_anchor_prevents_first_ack_from_skipping_a_burst() {
        // A fan-out can complete the later branch first; without a delivery
        // anchor the first acknowledgement would claim the earlier records of
        // the same delivery burst were acknowledged.
        let frontier = CommitFrontier::new();
        // Records 5, 6, 7 delivered; the anchor marks record 5 as next.
        frontier.anchor_delivery(&position("orders", 0, 5));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 8)),
            AckAdvance::Pending { gap: 6 }
        );
        assert_eq!(
            frontier.contiguous_positions(),
            vec![position("orders", 0, 5)]
        );
        // An anchor for an active partition is a no-op.
        frontier.anchor_delivery(&position("orders", 0, 99));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 6)),
            AckAdvance::Advanced { next_offset: 6 }
        );
    }

    #[tokio::test]
    async fn released_held_ack_blocks_checkpoint_until_completion() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        ack.mark_held();
        assert_eq!(tracker.blocking(), 0);

        // Once a buffered row is handed to the downstream state/output path,
        // it must count toward the checkpoint cut again until its final ack.
        ack.release_held();
        assert_eq!(tracker.blocking(), 1);
        ack.ack().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
    }

    #[tokio::test]
    async fn aborted_ack_no_longer_blocks_checkpoint() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        assert_eq!(tracker.blocking(), 1);
        ack.abort().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        // Abort is terminal and idempotent from the tracker perspective.
        ack.abort().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
    }

    /// Records which settlement calls reached the wrapped acknowledgement so
    /// a test can prove a guarded `undo` never disturbs the inner chain.
    struct RecordingInner {
        undone: std::sync::atomic::AtomicBool,
        aborted: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl Ack for RecordingInner {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.undone.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn abort(&self) -> Result<(), Error> {
            self.aborted.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn undo_after_abort_is_a_terminal_noop() {
        let tracker = Arc::new(AckTracker::new());
        let inner = Arc::new(RecordingInner {
            undone: std::sync::atomic::AtomicBool::new(false),
            aborted: std::sync::atomic::AtomicBool::new(false),
        });
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), inner.clone());
        assert_eq!(tracker.blocking(), 1);

        // The error path settles the delivery terminally.
        ack.abort().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        assert!(inner.aborted.load(Ordering::SeqCst));

        // A buffering operator's compensation chain can arrive one step
        // late. The undo must be an idempotent no-op: the barrier blocking
        // count stays at zero and the inner acknowledgement — whose
        // settlement was already given up — is not disturbed again.
        ack.undo().await.unwrap();
        assert_eq!(
            tracker.blocking(),
            0,
            "a late undo after abort must not resurrect the barrier blocking count"
        );
        assert!(
            !inner.undone.load(Ordering::SeqCst),
            "a late undo after abort must not call through to the inner acknowledgement"
        );
    }

    #[test]
    fn default_frontier_behaves_like_new() {
        let frontier = CommitFrontier::default();
        assert!(frontier.contiguous_positions().is_empty());
        assert!(frontier.next_offset_of(None, 0).is_none());
    }

    /// A gated inner acknowledgement parks inside its calls, so a test can
    /// race settlements against each other for real: the settlement slot
    /// must keep the inner calls serialized and settle the tracker exactly
    /// once no matter how the interleaving lands.
    struct GatedSettlementInner {
        entered: std::sync::atomic::AtomicBool,
        released: std::sync::atomic::AtomicBool,
        ack_calls: std::sync::atomic::AtomicUsize,
        undo_calls: std::sync::atomic::AtomicUsize,
        abort_calls: std::sync::atomic::AtomicUsize,
    }

    impl Default for GatedSettlementInner {
        fn default() -> Self {
            Self {
                entered: std::sync::atomic::AtomicBool::new(false),
                released: std::sync::atomic::AtomicBool::new(false),
                ack_calls: std::sync::atomic::AtomicUsize::new(0),
                undo_calls: std::sync::atomic::AtomicUsize::new(0),
                abort_calls: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    impl GatedSettlementInner {
        async fn park_until_released(&self) {
            self.entered.store(true, Ordering::SeqCst);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !self.released.load(Ordering::SeqCst) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "gated settlement was never released"
                );
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }

        async fn wait_entered(&self) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !self.entered.load(Ordering::SeqCst) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "settlement never entered the gate"
                );
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
    }

    #[async_trait]
    impl Ack for GatedSettlementInner {
        async fn ack(&self) -> Result<(), Error> {
            self.ack_calls.fetch_add(1, Ordering::SeqCst);
            self.park_until_released().await;
            Ok(())
        }

        async fn undo(&self) -> Result<(), Error> {
            self.undo_calls.fetch_add(1, Ordering::SeqCst);
            self.park_until_released().await;
            Ok(())
        }

        async fn abort(&self) -> Result<(), Error> {
            self.abort_calls.fetch_add(1, Ordering::SeqCst);
            self.park_until_released().await;
            Ok(())
        }
    }

    /// `join!` an in-flight acknowledgement against an abort: the inner ack
    /// runs once, the abort still reaches the inner chain (mirroring the
    /// serialized ack-then-abort order of the async-mutex implementation),
    /// and the tracker settles exactly once.
    #[tokio::test]
    async fn concurrent_ack_and_abort_settle_the_delivery_exactly_once() {
        let tracker = Arc::new(AckTracker::new());
        let inner = Arc::new(GatedSettlementInner::default());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), inner.clone() as Arc<dyn Ack>);

        // Park the acknowledgement inside its inner call.
        let mut pending_ack = std::pin::pin!(ack.ack());
        let early = tokio::select! {
            outcome = &mut pending_ack => Some(outcome),
            _ = inner.wait_entered() => None,
        };
        assert!(
            early.is_none(),
            "the gated inner acknowledgement must park, not complete"
        );
        inner.released.store(true, Ordering::SeqCst);

        // Race the abort against the parked acknowledgement's completion.
        let (ack_result, abort_result) = futures::future::join(pending_ack, ack.abort()).await;
        ack_result.expect("the released acknowledgement completes");
        abort_result.expect("abort after a settled ack still succeeds");

        assert_eq!(inner.ack_calls.load(Ordering::SeqCst), 1);
        assert_eq!(inner.abort_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            tracker.blocking(),
            0,
            "the delivery must be counted as settled exactly once"
        );

        // A duplicate acknowledgement after the terminal abort adds nothing.
        ack.ack().await.unwrap();
        assert_eq!(inner.ack_calls.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.blocking(), 0);
    }

    /// An acknowledgement racing an in-flight abort must wait for the
    /// terminal settlement and then succeed vacuously without ever reaching
    /// the inner acknowledgement.
    #[tokio::test]
    async fn ack_racing_an_in_flight_abort_never_reaches_the_inner_ack() {
        let tracker = Arc::new(AckTracker::new());
        let inner = Arc::new(GatedSettlementInner::default());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), inner.clone() as Arc<dyn Ack>);

        // Park the abort inside its inner call.
        let mut pending_abort = std::pin::pin!(ack.abort());
        let early = tokio::select! {
            outcome = &mut pending_abort => Some(outcome),
            _ = inner.wait_entered() => None,
        };
        assert!(early.is_none(), "the gated inner abort must park");
        inner.released.store(true, Ordering::SeqCst);

        let (abort_result, ack_result) = futures::future::join(pending_abort, ack.ack()).await;
        abort_result.expect("the released abort completes");
        ack_result.expect("an ack after a terminal abort succeeds vacuously");
        assert_eq!(inner.abort_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            inner.ack_calls.load(Ordering::SeqCst),
            0,
            "an acknowledgement settled by the abort must not call the inner ack"
        );
        assert_eq!(tracker.blocking(), 0);
    }

    /// A settlement future cancelled mid-await (the engine's select! drops
    /// pending futures) must release the slot — a later acknowledgement
    /// cannot wedge forever behind a cancelled one.
    #[tokio::test]
    async fn cancelled_settlement_releases_the_slot() {
        let tracker = Arc::new(AckTracker::new());
        let inner = Arc::new(GatedSettlementInner::default());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), inner.clone() as Arc<dyn Ack>);

        // Start an acknowledgement, park it inside the inner call, then drop
        // the future exactly like a lost select! branch.
        {
            let mut pending_ack = std::pin::pin!(ack.ack());
            tokio::select! {
                _ = &mut pending_ack => panic!("the gated inner acknowledgement must park"),
                _ = inner.wait_entered() => {}
            }
        }
        // The slot must already be free even before the gate opens.
        inner.released.store(true, Ordering::SeqCst);

        let settled = tokio::time::timeout(std::time::Duration::from_secs(5), ack.ack()).await;
        settled
            .expect("a fresh acknowledgement must not wait on the cancelled one")
            .expect("the fresh acknowledgement succeeds");
        assert_eq!(inner.ack_calls.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.blocking(), 0);
    }

    // Simulate a non-cancellable broker rewind with an actual blocking
    // worker. Its gate is independent of TrackingAck's settlement slot.
    #[derive(Default)]
    struct RewindState {
        offset: AtomicUsize,
        ack_calls: AtomicUsize,
        last_ack_start: AtomicUsize,
        rewinds: AtomicUsize,
        fail_next: std::sync::atomic::AtomicBool,
        fenced: std::sync::atomic::AtomicBool,
        entered: tokio::sync::Notify,
        permits: Mutex<usize>,
        release: std::sync::Condvar,
    }

    impl RewindState {
        fn release_one(&self) {
            *self.permits.lock().unwrap() += 1;
            self.release.notify_one();
        }

        async fn wait_entered(&self) {
            tokio::time::timeout(std::time::Duration::from_secs(3), self.entered.notified())
                .await
                .expect("rewind worker entered");
        }
    }

    struct DetachedRewindInner(Arc<RewindState>);

    #[async_trait]
    impl Ack for DetachedRewindInner {
        async fn ack(&self) -> Result<(), Error> {
            self.0.ack_calls.fetch_add(1, Ordering::SeqCst);
            if self.0.fenced.load(Ordering::SeqCst) {
                return Err(Error::Process("synthetic broker rewind pending".into()));
            }
            self.0
                .last_ack_start
                .store(self.0.offset.swap(1, Ordering::SeqCst), Ordering::SeqCst);
            Ok(())
        }

        async fn undo(&self) -> Result<(), Error> {
            let state = self.0.clone();
            tokio::task::spawn_blocking(move || {
                state.entered.notify_one();
                let (mut permits, _) = state
                    .release
                    .wait_timeout_while(
                        state.permits.lock().unwrap(),
                        std::time::Duration::from_secs(5),
                        |permits| *permits == 0,
                    )
                    .unwrap();
                assert!(*permits > 0, "test must release rewind worker");
                *permits -= 1;
                if state.fail_next.swap(false, Ordering::SeqCst) {
                    state.fenced.store(true, Ordering::SeqCst);
                    return Err(Error::Process("injected commit failure".into()));
                }
                state.offset.store(0, Ordering::SeqCst);
                state.rewinds.fetch_add(1, Ordering::SeqCst);
                state.fenced.store(false, Ordering::SeqCst);
                Ok(())
            })
            .await
            .expect("rewind worker")
        }
    }

    #[tokio::test]
    async fn cancelled_tracked_undo_finishes_before_reacknowledgement() {
        let tracker = Arc::new(AckTracker::new());
        let state = Arc::new(RewindState::default());
        let ack = TrackingAck::new(
            tracker.clone(),
            Arc::new(DetachedRewindInner(state.clone())),
        );
        ack.ack().await.unwrap();
        let undo = tokio::spawn({
            let ack = ack.clone();
            async move { ack.undo().await }
        });
        state.wait_entered().await;
        undo.abort();
        assert!(undo.await.unwrap_err().is_cancelled());

        let mut retry = tokio::spawn({
            let ack = ack.clone();
            async move { ack.ack().await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut retry)
                .await
                .is_err()
        );
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 1);
        state.release_one();
        retry.await.unwrap().unwrap();

        assert_eq!(state.rewinds.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.last_ack_start.load(Ordering::SeqCst),
            0,
            "retry reached rewound source"
        );
        assert_eq!(state.offset.load(Ordering::SeqCst), 1);
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.blocking(), 0);
    }

    #[tokio::test]
    async fn failed_cancelled_tracked_undo_checks_connector_without_double_counting() {
        let tracker = Arc::new(AckTracker::new());
        let state = Arc::new(RewindState::default());
        let ack = TrackingAck::new(
            tracker.clone(),
            Arc::new(DetachedRewindInner(state.clone())),
        );
        ack.ack().await.unwrap();
        state.fail_next.store(true, Ordering::SeqCst);
        let undo = tokio::spawn({
            let ack = ack.clone();
            async move { ack.undo().await }
        });
        state.wait_entered().await;
        undo.abort();
        assert!(undo.await.unwrap_err().is_cancelled());
        let mut retry = tokio::spawn({
            let ack = ack.clone();
            async move { ack.ack().await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut retry)
                .await
                .is_err()
        );
        state.release_one();
        assert!(
            retry.await.unwrap().is_err(),
            "cannot return cached success while source is fenced"
        );
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            tracker.completed.load(Ordering::SeqCst),
            1,
            "failed rewind does not change count"
        );

        let undo = tokio::spawn({
            let ack = ack.clone();
            async move { ack.undo().await }
        });
        state.wait_entered().await;
        state.release_one();
        undo.await.unwrap().unwrap();
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 0);
        assert_eq!(tracker.blocking(), 1);
        assert_eq!(state.offset.load(Ordering::SeqCst), 0);
        ack.ack().await.unwrap();
        ack.ack().await.unwrap();
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 3);
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.blocking(), 0);
    }

    #[tokio::test]
    async fn cancelled_tracked_abort_remains_terminal_after_worker_finishes() {
        let tracker = Arc::new(AckTracker::new());
        let state = Arc::new(RewindState::default());
        let ack = TrackingAck::new(
            tracker.clone(),
            Arc::new(DetachedRewindInner(state.clone())),
        );
        ack.ack().await.unwrap();
        let abort = tokio::spawn({
            let ack = ack.clone();
            async move { ack.abort().await }
        });
        state.wait_entered().await;
        abort.abort();
        assert!(abort.await.unwrap_err().is_cancelled());
        let mut retry = tokio::spawn({
            let ack = ack.clone();
            async move { ack.ack().await }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut retry)
                .await
                .is_err()
        );
        state.release_one();
        retry.await.unwrap().unwrap();
        ack.undo().await.unwrap();
        assert_eq!(state.rewinds.load(Ordering::SeqCst), 1);
        assert_eq!(state.offset.load(Ordering::SeqCst), 0);
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
        assert_eq!(tracker.blocking(), 0);
    }

    // Exercise the whole child -> TrackingAck -> blocking rewind chain. Once
    // the broker worker starts, cancelling the child waiter must not separate
    // the parent's settlement from resetting/poisoning the child slots.
    async fn check_cancelled_fanout_compensation(abort: bool) {
        let tracker = Arc::new(AckTracker::new());
        let state = Arc::new(RewindState::default());
        let parent = TrackingAck::new(
            tracker.clone(),
            Arc::new(DetachedRewindInner(state.clone())),
        );
        let children = crate::input::fanout_ack(parent, 2);
        children[0].ack().await.unwrap();
        children[1].ack().await.unwrap();
        let waiter = tokio::spawn({
            let child = children[0].clone();
            async move {
                if abort {
                    child.abort().await
                } else {
                    child.undo().await
                }
            }
        });
        state.wait_entered().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        let mut retry = children[0].ack();
        let while_rewinding = futures::poll!(retry.as_mut());
        state.release_one();
        assert!(
            while_rewinding.is_pending(),
            "child must not return cached success"
        );
        let result = tokio::time::timeout(std::time::Duration::from_secs(3), retry)
            .await
            .expect("child settles after rewind");
        assert_eq!(state.rewinds.load(Ordering::SeqCst), 1);
        if abort {
            assert!(result.is_err());
            assert!(children[1].ack().await.is_err());
            children[1].abort().await.unwrap();
            assert_eq!(state.offset.load(Ordering::SeqCst), 0);
            assert_eq!(state.ack_calls.load(Ordering::SeqCst), 1);
        } else {
            result.unwrap();
            children[0].ack().await.unwrap();
            assert_eq!(state.ack_calls.load(Ordering::SeqCst), 1);
            assert_eq!(tracker.blocking(), 1);
            children[1].ack().await.unwrap();
            children[1].ack().await.unwrap();
            assert_eq!(state.last_ack_start.load(Ordering::SeqCst), 0);
            assert_eq!(state.offset.load(Ordering::SeqCst), 1);
            assert_eq!(state.ack_calls.load(Ordering::SeqCst), 2);
            assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
            assert_eq!(tracker.blocking(), 0);
        }
    }

    #[tokio::test]
    async fn cancelled_fanout_undo_reopens_all_children() {
        check_cancelled_fanout_compensation(false).await;
    }

    #[tokio::test]
    async fn cancelled_fanout_abort_rejects_all_children() {
        check_cancelled_fanout_compensation(true).await;
    }

    #[tokio::test]
    async fn failed_fanout_compensation_rejects_cached_success_until_retry() {
        let tracker = Arc::new(AckTracker::new());
        let state = Arc::new(RewindState::default());
        let children = crate::input::fanout_ack(
            TrackingAck::new(
                tracker.clone(),
                Arc::new(DetachedRewindInner(state.clone())),
            ),
            2,
        );
        children[0].ack().await.unwrap();
        children[1].ack().await.unwrap();
        state.fail_next.store(true, Ordering::SeqCst);
        state.release_one();
        assert!(children[0].undo().await.is_err());
        assert!(children[1].ack().await.is_err());
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
        state.release_one();
        children[1].undo().await.unwrap();
        assert_eq!(tracker.blocking(), 1);
        children[0].ack().await.unwrap();
        children[1].ack().await.unwrap();
        assert_eq!(state.ack_calls.load(Ordering::SeqCst), 2);
        assert_eq!(tracker.completed.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn record_failure_fences_one_partition_until_cleared() {
        let frontier = CommitFrontier::new();
        frontier.record_failure(Some("orders"), 0, 12, "store_offset failed");
        let failure = frontier
            .failure(Some("orders"), 0)
            .expect("failure is fenced");
        assert_eq!(failure.next_offset, 12);
        assert_eq!(failure.error, "store_offset failed");
        // Other partitions (and the same partition by another key) are not
        // fenced.
        assert!(frontier.failure(Some("orders"), 1).is_none());
        assert!(frontier.failure(None, 0).is_none());

        // A retry for a different offset must not lift the fence.
        assert!(!frontier.clear_failure_if(Some("orders"), 0, 13));
        assert!(frontier.failure(Some("orders"), 0).is_some());
        // The retrying offset clears it.
        assert!(frontier.clear_failure_if(Some("orders"), 0, 12));
        assert!(frontier.failure(Some("orders"), 0).is_none());
        // Clearing again is a no-op.
        assert!(!frontier.clear_failure_if(Some("orders"), 0, 12));
    }

    #[test]
    fn seed_clears_failures_for_restored_partitions() {
        let frontier = CommitFrontier::new();
        frontier.record_failure(Some("orders"), 0, 12, "store_offset failed");
        frontier.seed(&[position("orders", 0, 12)]);
        assert!(
            frontier.failure(Some("orders"), 0).is_none(),
            "restore must lift the fence for the restored partition"
        );
    }

    #[test]
    fn snapshot_partition_of_an_unknown_partition_is_inactive() {
        let frontier = CommitFrontier::new();
        let snapshot = frontier.snapshot_partition(Some("orders"), 7);
        // Round-tripping an inactive snapshot removes a frontier that has not
        // moved since (used to compensate a first-delivery failure).
        frontier.acknowledge(&position("orders", 7, 3));
        assert!(frontier.restore_partition_if_current(Some("orders"), 7, 3, snapshot));
        assert!(frontier.next_offset_of(Some("orders"), 7).is_none());
    }

    #[test]
    fn restore_partition_is_rejected_when_the_frontier_moved() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 5));
        let snapshot = frontier.snapshot_partition(Some("orders"), 0);
        // The frontier advanced past the value the caller expected.
        frontier.acknowledge(&position("orders", 0, 6));
        assert!(!frontier.restore_partition_if_current(Some("orders"), 0, 5, snapshot));
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(6));
    }

    #[test]
    fn restore_partition_is_rejected_for_an_unknown_partition() {
        let frontier = CommitFrontier::new();
        let snapshot = frontier.snapshot_partition(Some("orders"), 0);
        // An active snapshot can only restore onto an existing frontier.
        assert!(!frontier.restore_partition_if_current(Some("orders"), 0, 0, snapshot));
    }

    #[test]
    fn restore_partition_reverts_pending_sets() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 5));
        let snapshot = frontier.snapshot_partition(Some("orders"), 0);
        // An out-of-order acknowledgement creates a pending gap.
        frontier.acknowledge(&position("orders", 0, 9));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 7)),
            AckAdvance::Pending { gap: 6 }
        );
        // The frontier itself did not move, so the snapshot restores both the
        // pending set and the offset.
        assert!(frontier.restore_partition_if_current(Some("orders"), 0, 5, snapshot));
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(5));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 6)),
            AckAdvance::Advanced { next_offset: 6 },
            "the reverted pending set no longer contains 7 and 9"
        );
    }

    #[test]
    fn rewind_position_requires_the_expected_offset() {
        let frontier = CommitFrontier::new();
        // Unknown partition and inactive frontiers refuse.
        assert!(!frontier.rewind_position(Some("orders"), 0, 4));
        frontier.anchor_delivery(&position("orders", 0, 4));
        frontier.acknowledge(&position("orders", 0, 5));
        frontier.acknowledge(&position("orders", 0, 6));
        frontier.acknowledge(&position("orders", 0, 7));
        // Wrong expected offset (or a different partition) refuses.
        assert!(!frontier.rewind_position(Some("orders"), 0, 6));
        assert!(!frontier.rewind_position(Some("orders"), 1, 7));

        frontier.record_failure(Some("orders"), 0, 7, "compensating");
        assert!(frontier.rewind_position(Some("orders"), 0, 7));
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(6));
        assert!(
            frontier.failure(Some("orders"), 0).is_none(),
            "a compensated rewind clears the partition's fence"
        );

        // A pending acknowledgement beyond the rewound offset is dropped.
        frontier.acknowledge(&position("orders", 0, 9));
        assert!(frontier.rewind_position(Some("orders"), 0, 6));
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 6)),
            AckAdvance::Advanced { next_offset: 6 },
            "6 is contiguous after the rewind to 5"
        );
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 9)),
            AckAdvance::Pending { gap: 7 },
            "9 no longer sits in the pending set after the rewind"
        );
    }

    #[test]
    fn a_rewound_segment_is_not_skipped_by_a_later_partition_ack() {
        let frontier = CommitFrontier::new();
        // Segment A covers 0..=2, anchored (as Kafka does) at its first
        // offset, and is acknowledged.
        frontier.anchor_delivery(&position("orders", 0, 0));
        for offset in 1..=3 {
            frontier.acknowledge(&position("orders", 0, offset));
        }
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(3));
        // Compensation rewinds the whole segment one step at a time.
        for expected in (1..=3).rev() {
            assert!(frontier.rewind_position(Some("orders"), 0, expected));
        }
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(0));

        // Segment B (anchored at 100) is acknowledged while A awaits
        // redelivery: it must not skip the rewound segment.
        frontier.anchor_delivery(&position("orders", 0, 100));
        assert!(
            matches!(
                frontier.acknowledge(&position("orders", 0, 101)),
                AckAdvance::Pending { gap: 1 }
            ),
            "a later ack must wait for the compensated segment"
        );
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(0));

        // A is redelivered and re-acknowledged; B's retry then closes the
        // sparse gap and advances past its own record.
        for offset in 1..=3 {
            frontier.acknowledge(&position("orders", 0, offset));
        }
        assert_eq!(
            frontier.acknowledge(&position("orders", 0, 101)),
            AckAdvance::Advanced { next_offset: 101 }
        );
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(101));
    }

    #[test]
    fn rewind_position_at_zero_saturates() {
        let frontier = CommitFrontier::new();
        frontier.acknowledge(&position("orders", 0, 0));
        assert!(frontier.rewind_position(Some("orders"), 0, 0));
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(0));
    }

    #[tokio::test]
    async fn undo_reopens_a_completed_acknowledgement() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        assert_eq!(tracker.blocking(), 1);
        ack.ack().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        // A compensated durable commit undoes the completion: the delivery
        // blocks the next checkpoint cut again until it is retried.
        ack.undo().await.unwrap();
        assert_eq!(tracker.blocking(), 1);
        // The retry settles it once more.
        ack.ack().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
    }

    #[tokio::test]
    async fn undo_releases_held_claims() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        ack.mark_held();
        assert_eq!(tracker.blocking(), 0);
        ack.undo().await.unwrap();
        // The undo settled the held claim too: an undone delivery is no
        // longer parked inside a buffering operator.
        assert_eq!(tracker.blocking(), 1);
    }

    #[tokio::test]
    async fn abort_settles_held_claims() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        ack.mark_held();
        ack.mark_held();
        // Nested holds count once; the abort clears the whole claim stack.
        assert_eq!(tracker.blocking(), 0);
        ack.abort().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        // After the abort the delivery is terminally settled; releasing
        // stale holds cannot resurrect it.
        ack.release_held();
        assert_eq!(tracker.blocking(), 0);
    }

    #[tokio::test]
    async fn undo_and_ack_are_idempotent() {
        let tracker = Arc::new(AckTracker::new());
        let ack: Arc<dyn Ack> = TrackingAck::new(tracker.clone(), Arc::new(crate::input::NoopAck));
        ack.ack().await.unwrap();
        ack.ack().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        ack.undo().await.unwrap();
        ack.undo().await.unwrap();
        assert_eq!(tracker.blocking(), 1);
    }
}
