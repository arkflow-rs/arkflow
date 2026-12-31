//! Event-time gating for source chains in the unified kernel.
//!
//! Ported from the legacy `job_runner` source runtimes: per-source watermark
//! tracking, per-row window decisions (Hold/Emit/Route/Update/Drop), held
//! events released when the watermark advances or the idle timeout fires, and
//! deferred acks while events are held (so at-least-once recovery replays
//! them). Unlike the legacy implementation this operates on the kernel's
//! source-chain loop and preserves batch boundaries where the policy allows.

use crate::checkpoint::WatermarkPosition;
use crate::event_time::{
    window_action, EventTimePartition, FieldTimestampExtractor, WatermarkTracker, WindowAction,
};
use crate::input::{fanout_ack, Ack, NoopAck};
use crate::job::{LateEventPolicy, TimeSpec};
use crate::Error;
use smallvec::SmallVec;
use std::sync::Arc;

/// Per-row window-end collections: membership cardinalities are 1-3 for the
/// common bounded cases, so this stays on the stack and the per-row decision
/// allocates nothing until a row genuinely spans many windows.
type WindowEnds = SmallVec<[i64; 4]>;

/// The part of a downstream window definition that affects when a source row
/// is safe to release.  Keeping this separate from the window operator's
/// aggregate configuration lets the source gate handle sliding/session
/// windows without pretending every window is tumbling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WindowTiming {
    Tumbling { size_ms: i64 },
    Sliding { size_ms: i64, slide_ms: i64 },
    Session { gap_ms: i64 },
}

impl From<i64> for WindowTiming {
    fn from(size_ms: i64) -> Self {
        Self::Tumbling { size_ms }
    }
}

impl WindowTiming {
    fn window_ends_for(self, event_time_ms: i64) -> Vec<i64> {
        match self {
            Self::Tumbling { size_ms } if size_ms > 0 => event_time_ms
                .div_euclid(size_ms)
                .checked_mul(size_ms)
                .and_then(|start| start.checked_add(size_ms))
                .into_iter()
                .collect(),
            Self::Sliding { size_ms, slide_ms } if size_ms > 0 && slide_ms > 0 => {
                let Some(mut start) = event_time_ms.div_euclid(slide_ms).checked_mul(slide_ms)
                else {
                    return Vec::new();
                };
                let mut ends = Vec::new();
                while let Some(end) = start.checked_add(size_ms) {
                    if end <= event_time_ms {
                        break;
                    }
                    ends.push(end);
                    let Some(previous) = start.checked_sub(slide_ms) else {
                        break;
                    };
                    start = previous;
                }
                ends
            }
            // Session boundaries are dynamic and key-dependent. The source
            // gate cannot know whether a later row will extend or bridge a
            // session, so session timing is deliberately owned by the window
            // operator rather than converted into a stale event+gap deadline.
            Self::Session { .. } => Vec::new(),
            _ => Vec::new(),
        }
    }
}

/// Per-source event-time state.
pub struct EventTimeGate {
    extractor: Option<FieldTimestampExtractor>,
    tracker: Option<Arc<std::sync::Mutex<WatermarkTracker>>>,
    /// Source-chain namespace applied to every tracker key when this gate
    /// SHARES its tracker with other chains (see `with_namespace`). Two
    /// chains observing the same connector topic/partition would otherwise
    /// collapse onto one tracker entry and the faster one would close
    /// windows the slower one still has events for. Persisted checkpoint
    /// partitions stay RAW (`watermark_positions`/`known_partitions` strip
    /// the namespace; restore re-applies it).
    namespace: Option<String>,
    late_policy: LateEventPolicy,
    allowed_lateness_ms: u64,
    window_timings: Vec<WindowTiming>,
    /// Batch slices held back until the watermark opens their window. Every
    /// slice carries the source delivery ack that owns it, so releasing an old
    /// batch can commit the correct input delivery rather than a later batch's
    /// ack.
    held: std::collections::VecDeque<HeldBatch>,
    /// Incremental row count of `held`, kept so the overflow check at push
    /// time is O(1) instead of a scan over every held batch.
    held_rows: usize,
    /// Row cap for `held`: a stalled watermark (e.g. one silent multi-input
    /// source) would otherwise grow the hold buffer without limit. Overflow
    /// evicts the oldest rows and aborts their acks — the delivery replays
    /// from the WAL after a restart.
    held_row_cap: usize,
    /// Cumulative rows evicted by the cap, surfaced in the throttled warning.
    evicted_held_rows: usize,
    /// When the eviction warning last fired; a pipeline pinned at the cap
    /// evicts on every push, so the warning is rate-limited to at most one
    /// per 10 seconds (the counters stay exact).
    last_eviction_warn: Option<std::time::Instant>,
    /// Eviction acknowledgements awaiting settlement: pushed when no
    /// runtime is available on the calling thread, and re-pushed by spawned
    /// settlements whose `abort` failed (retry/report surface). Drained by
    /// [`EventTimeGate::abort_held`], [`EventTimeGate::finish`], and
    /// [`EventTimeGate::take_held_acknowledgements`].
    pending_eviction_acks: std::sync::Arc<std::sync::Mutex<Vec<std::sync::Arc<dyn Ack>>>>,
    /// Spawned eviction settlements in flight. Bounded: sustained overflow
    /// with slow settlements must not grow detached tasks and retained
    /// acknowledgements without limit — past the bound the observation
    /// fails closed (the eviction path already accepts task-failure
    /// semantics).
    outstanding_eviction_aborts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Test override for the outstanding-abort bound.
    max_outstanding_eviction_aborts: usize,
}

/// Default row cap for a gate's held batches (see `EventTimeGate::held_row_cap`).
pub(crate) const DEFAULT_HELD_ROW_CAP: usize = 1 << 20;

/// Minimum spacing between eviction warnings.
/// Upper bound on in-flight spawned eviction settlements before the gate
/// fails the observation closed (see `outstanding_eviction_aborts`).
const MAX_OUTSTANDING_EVICTION_ABORTS: usize = 1024;

const WARN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

struct HeldBatch {
    batch: crate::MessageBatchRef,
    event_times_ms: Vec<Option<i64>>,
    /// Window ends that already passed while this row was held behind a later
    /// containing sliding window. They must not be reintroduced when the row
    /// is finally released.
    expired_window_ends: Vec<WindowEnds>,
    ack: std::sync::Arc<dyn Ack>,
}

#[derive(Debug, Clone)]
struct RowDecision {
    action: WindowAction,
    invalid_timestamp: bool,
    excluded_window_ends: WindowEnds,
    /// A held row can have memberships that need a late side-output copy
    /// while its latest membership still belongs on the main path.
    route_late: bool,
    /// Window ends that should be corrected by a late Update. The window
    /// operator uses this row-local marker so other containing memberships can
    /// still be processed normally in the same delivery.
    update_window_ends: WindowEnds,
    expired_window_ends: WindowEnds,
}

struct OutcomeGroup {
    action: WindowAction,
    invalid_timestamp: bool,
    keep: Vec<bool>,
    times: Vec<Option<i64>>,
    exclusions: Vec<WindowEnds>,
    updates: Vec<WindowEnds>,
    expired: Vec<WindowEnds>,
}

#[allow(clippy::too_many_arguments)]
fn add_outcome_group(
    groups: &mut Vec<OutcomeGroup>,
    action: WindowAction,
    invalid_timestamp: bool,
    index: usize,
    event_time_ms: Option<i64>,
    excluded_window_ends: WindowEnds,
    update_window_ends: WindowEnds,
    expired_window_ends: WindowEnds,
    batch_len: usize,
) {
    if let Some(group) = groups
        .iter_mut()
        .find(|group| group.action == action && group.invalid_timestamp == invalid_timestamp)
    {
        group.keep[index] = true;
        group.times.push(event_time_ms);
        group.exclusions.push(excluded_window_ends);
        group.updates.push(update_window_ends);
        group.expired.push(expired_window_ends);
        return;
    }
    let mut keep = vec![false; batch_len];
    keep[index] = true;
    groups.push(OutcomeGroup {
        action,
        invalid_timestamp,
        keep,
        times: vec![event_time_ms],
        exclusions: vec![excluded_window_ends],
        updates: vec![update_window_ends],
        expired: vec![expired_window_ends],
    });
}

/// The decision for one inbound batch plus everything released by this step.
pub struct GateDecision {
    /// (batch slice, action) pairs to dispatch now, in order.
    pub ready: Vec<(crate::MessageBatchRef, WindowAction)>,
    /// One ack per `ready` item, in the same order. The source delivery is
    /// split across ready, held, and dropped outcome groups.
    pub ready_acks: Vec<std::sync::Arc<dyn Ack>>,
    /// Whether each ready slice contains invalid/null timestamps. Kept
    /// parallel to `ready` so routing can attach a distinct marker.
    pub ready_invalid_timestamps: Vec<bool>,
    /// Acks for rows dropped by the late-event policy. The caller invokes
    /// these after the gate has accepted the source delivery.
    pub dropped_acks: Vec<std::sync::Arc<dyn Ack>>,
    /// Number of rows classified as late or invalid in this decision.
    pub late_event_rows: u64,
    /// The watermark after this observation (None before the first event).
    pub watermark_ms: Option<i64>,
    /// Index in `ready` at which slices from the current source observation
    /// begin. Held slices are emitted first so their data reaches a window
    /// before the watermark that released them; current slices may need the
    /// watermark control envelope first for dynamic Session deadlines.
    pub current_ready_start: Option<usize>,
}

impl GateDecision {
    fn new(watermark_ms: Option<i64>) -> Self {
        Self {
            ready: Vec::new(),
            ready_acks: Vec::new(),
            ready_invalid_timestamps: Vec::new(),
            dropped_acks: Vec::new(),
            late_event_rows: 0,
            watermark_ms,
            current_ready_start: None,
        }
    }
}

impl EventTimeGate {
    /// Processing-time sources need no gate (pass-through).
    pub fn processing_time() -> Self {
        Self {
            extractor: None,
            tracker: None,
            namespace: None,
            late_policy: LateEventPolicy::Drop,
            allowed_lateness_ms: 0,
            window_timings: Vec::new(),
            held: std::collections::VecDeque::new(),
            held_rows: 0,
            held_row_cap: DEFAULT_HELD_ROW_CAP,
            evicted_held_rows: 0,
            last_eviction_warn: None,
            pending_eviction_acks: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            outstanding_eviction_aborts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(
                0,
            )),
            max_outstanding_eviction_aborts: MAX_OUTSTANDING_EVICTION_ABORTS,
        }
    }

    /// Build the gate from a source's time spec. The timing list describes
    /// downstream windows; an empty list means plain event-time ordering
    /// without windows, so rows emit immediately. `i64` entries remain
    /// accepted as tumbling windows for compatibility with the original API.
    pub fn new<T: Into<WindowTiming>>(
        time: &TimeSpec,
        window_timings: Vec<T>,
    ) -> Result<Self, Error> {
        let tracker = WatermarkTracker::from_time_spec(time)?;
        Self::with_tracker(
            time,
            window_timings,
            Arc::new(std::sync::Mutex::new(tracker)),
        )
    }

    /// Build a gate sharing an event-time tracker with compatible sibling
    /// source gates. Held batches remain local to this gate; only the
    /// downstream watermark frontier is shared.
    pub fn new_with_shared_tracker<T: Into<WindowTiming>>(
        time: &TimeSpec,
        window_timings: Vec<T>,
        tracker: Arc<std::sync::Mutex<WatermarkTracker>>,
    ) -> Result<Self, Error> {
        Self::with_tracker(time, window_timings, tracker)
    }

    fn with_tracker<T: Into<WindowTiming>>(
        time: &TimeSpec,
        window_timings: Vec<T>,
        tracker: Arc<std::sync::Mutex<WatermarkTracker>>,
    ) -> Result<Self, Error> {
        Ok(Self {
            extractor: Some(FieldTimestampExtractor {
                field: time.timestamp_field.clone().ok_or_else(|| {
                    Error::Config("event-time source requires timestamp_field".into())
                })?,
            }),
            tracker: Some(tracker),
            namespace: None,
            late_policy: time.late_event_policy,
            allowed_lateness_ms: time.allowed_lateness_ms,
            window_timings: window_timings.into_iter().map(Into::into).collect(),
            held: std::collections::VecDeque::new(),
            held_rows: 0,
            held_row_cap: DEFAULT_HELD_ROW_CAP,
            evicted_held_rows: 0,
            last_eviction_warn: None,
            pending_eviction_acks: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            outstanding_eviction_aborts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(
                0,
            )),
            max_outstanding_eviction_aborts: MAX_OUTSTANDING_EVICTION_ABORTS,
        })
    }

    pub fn is_event_time(&self) -> bool {
        self.tracker.is_some()
    }

    /// Namespace this gate's tracker keys under `namespace`. Used only when
    /// the tracker is shared by more than one source chain (see
    /// `job_runner_adapter::event_time_gates`); single-chain gates keep raw
    /// keys so existing behavior and checkpoint content are unchanged.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// Tracker key for one source-side partition (identity when the gate is
    /// not namespaced).
    fn map_partition(&self, partition: &EventTimePartition) -> EventTimePartition {
        match &self.namespace {
            Some(namespace) if !partition.is_in_namespace(namespace) => {
                partition.in_namespace(namespace)
            }
            _ => partition.clone(),
        }
    }

    /// Raw (persisted-shape) partition; `None` when a namespaced gate sees a
    /// key from another chain's namespace.
    fn unmap_partition(&self, partition: &EventTimePartition) -> Option<EventTimePartition> {
        match &self.namespace {
            Some(namespace) => partition.strip_namespace(namespace),
            None => Some(partition.clone()),
        }
    }

    /// Current watermark (restored or observed).
    pub fn watermark(&self) -> Option<i64> {
        self.tracker
            .as_ref()
            .and_then(|tracker| tracker.lock().ok()?.watermark())
    }

    /// The tracked watermark of one physical partition (restore
    /// verification and multi-input minimum-progress checks).
    pub fn partition_watermark(&self, partition: u32) -> Option<i64> {
        let tracker = self.tracker.as_ref()?.lock().ok()?;
        if let Some(progress) = tracker.partition_progress().get(&partition) {
            return Some(progress.watermark_ms);
        }
        // Connector-neutral source identities are namespaced in the
        // canonical physical map so two source edges that both expose
        // partition 0 cannot collide.  Keep this legacy numeric accessor
        // useful when the gate has exactly one matching physical partition;
        // return None for an ambiguous shared tracker instead of exposing a
        // misleading value from another source.
        let matches = tracker
            .physical_partition_progress()
            .iter()
            .filter(|(key, _)| key.partition == partition)
            .map(|(_, progress)| progress.watermark_ms)
            .collect::<Vec<_>>();
        matches.first().copied().filter(|_| matches.len() == 1)
    }

    pub fn physical_partition_watermark(&self, partition: &EventTimePartition) -> Option<i64> {
        let key = self.map_partition(partition);
        self.tracker
            .as_ref()?
            .lock()
            .ok()?
            .partition_progress_for(&key)
            .map(|progress| progress.watermark_ms)
    }

    /// Return every known physical partition watermark for checkpointing.
    pub fn watermark_positions(&self) -> Vec<WatermarkPosition> {
        let Some(tracker) = &self.tracker else {
            return Vec::new();
        };
        let Ok(tracker) = tracker.lock() else {
            return Vec::new();
        };
        tracker
            .physical_partition_progress()
            .iter()
            // Persist RAW keys: namespaced gates report only their OWN
            // chain's entries, stripped back to connector shape, so a
            // restore into a differently-grouped graph still matches.
            .filter_map(|(partition, progress)| {
                let raw = self.unmap_partition(partition)?;
                Some(WatermarkPosition::new(
                    raw.topic.clone(),
                    raw.partition,
                    progress.watermark_ms,
                ))
            })
            .collect()
    }

    /// Return the physical partitions currently known by this gate.  Legacy
    /// task-level checkpoints do not carry partition entries, but recovery
    /// can still seed the complete connector assignment before applying that
    /// one watermark value.  Exposing the tracker keys keeps that fallback
    /// from silently restoring only partition zero.
    pub fn known_partitions(&self) -> Vec<EventTimePartition> {
        let Some(tracker) = &self.tracker else {
            return Vec::new();
        };
        let Ok(tracker) = tracker.lock() else {
            return Vec::new();
        };
        tracker
            .physical_partition_progress()
            .keys()
            .filter_map(|partition| self.unmap_partition(partition))
            .collect()
    }

    pub fn seed_partitions(&mut self, partitions: &[EventTimePartition]) {
        if let Some(tracker) = &self.tracker {
            if let Ok(mut tracker) = tracker.lock() {
                let mapped = partitions
                    .iter()
                    .map(|partition| self.map_partition(partition))
                    .collect::<Vec<_>>();
                tracker.seed_partitions(&mapped);
            }
        }
    }

    /// Restore a checkpointed watermark for one partition.
    pub fn restore_partition(&mut self, partition: u32, watermark_ms: i64) {
        if let Some(tracker) = &mut self.tracker {
            if let Ok(mut tracker) = tracker.lock() {
                tracker.restore_partition(partition, watermark_ms);
            }
        }
    }

    pub fn restore_partition_key(&mut self, partition: &EventTimePartition, watermark_ms: i64) {
        if let Some(tracker) = &self.tracker {
            if let Ok(mut tracker) = tracker.lock() {
                let mapped = self.map_partition(partition);
                tracker.restore_partition_key(&mapped, watermark_ms);
            }
        }
    }

    /// Feed one batch through the gate. For event-time sources this decides
    /// per row (Hold/Emit/Route/Update/Drop), slices the batch accordingly,
    /// and re-evaluates held rows against the advanced watermark. Processing
    /// time passes the batch through untouched.
    pub fn observe(
        &mut self,
        partition: u32,
        batch: crate::MessageBatchRef,
    ) -> Result<GateDecision, Error> {
        self.observe_with_ack(partition, batch, std::sync::Arc::new(NoopAck))
    }

    /// Observe a source delivery while retaining the delivery's ack through
    /// held/released/dropped row groups. The compatibility `observe` method
    /// above remains useful for pure gate tests that do not model source
    /// commits; the kernel source loop always calls this method.
    pub fn observe_with_ack(
        &mut self,
        partition: u32,
        batch: crate::MessageBatchRef,
        ack: std::sync::Arc<dyn Ack>,
    ) -> Result<GateDecision, Error> {
        self.observe_physical_partitioned_with_ack(vec![(
            EventTimePartition::numeric(partition),
            batch,
            ack,
        )])
    }

    /// Observe all physical partition slices of one source delivery as one
    /// watermark step. Kafka may return rows from several physical partitions
    /// in a single read; observing and classifying each slice in sequence
    /// would let the first slice close windows before a slower slice has even
    /// entered the active watermark set.
    pub fn observe_partitioned_with_ack(
        &mut self,
        partitions: Vec<(u32, crate::MessageBatchRef, std::sync::Arc<dyn Ack>)>,
    ) -> Result<GateDecision, Error> {
        self.observe_physical_partitioned_with_ack(
            partitions
                .into_iter()
                .map(|(partition, batch, ack)| (EventTimePartition::numeric(partition), batch, ack))
                .collect(),
        )
    }

    /// Physical-partition variant used by connectors whose task subscribes to
    /// more than one topic or Kafka partition. Topic and partition remain
    /// attached to the watermark observation all the way through the shared
    /// tracker.
    pub fn observe_physical_partitioned_with_ack(
        &mut self,
        partitions: Vec<(
            EventTimePartition,
            crate::MessageBatchRef,
            std::sync::Arc<dyn Ack>,
        )>,
    ) -> Result<GateDecision, Error> {
        if self.tracker.is_none() {
            let mut decision = GateDecision::new(None);
            for (_, batch, ack) in partitions {
                decision.ready.push((batch, WindowAction::Emit));
                decision.ready_acks.push(ack);
                decision.ready_invalid_timestamps.push(false);
            }
            return Ok(decision);
        }
        let (extractor_field, late_policy, allowed_lateness_ms) = (
            self.extractor
                .as_ref()
                .map(|extractor| extractor.field.clone()),
            self.late_policy,
            self.allowed_lateness_ms,
        );
        let extractor = FieldTimestampExtractor {
            field: extractor_field.unwrap_or_default(),
        };
        let mut observed = Vec::with_capacity(partitions.len());
        for (partition, batch, ack) in partitions {
            let event_times_ms = extractor.extract_timestamps_ms(&batch)?;
            observed.push((self.map_partition(&partition), batch, ack, event_times_ms));
        }
        let now_ms = crate::state::now_ms() as i64;
        // Advance the watermark with THIS batch's observations first, then
        // classify the current rows against the advanced watermark: a batch
        // like [2100, 100] makes row 100 late the moment row 2100 is
        // observed, and only genuinely future rows stay held.
        let watermark_after = {
            let tracker = self.tracker.as_ref().unwrap();
            let mut tracker = tracker
                .lock()
                .map_err(|_| Error::Process("event-time tracker lock is poisoned".into()))?;
            tracker.refresh_idle(now_ms);
            for (partition, _, _, event_times_ms) in &observed {
                for event_time_ms in event_times_ms.iter().flatten().copied() {
                    tracker.observe_partition(partition, event_time_ms, now_ms);
                }
            }
            tracker.watermark()
        };

        let mut decision = GateDecision::new(watermark_after);
        // Held rows first (FIFO), re-evaluated against the new watermark.
        self.held_rows = 0;
        let held = std::mem::take(&mut self.held);
        for pending in held {
            let actions = pending
                .event_times_ms
                .iter()
                .zip(pending.expired_window_ends.iter())
                .map(|(event_time_ms, expired)| {
                    self.classify_row(
                        *event_time_ms,
                        watermark_after,
                        true,
                        expired,
                        late_policy,
                        allowed_lateness_ms,
                        false,
                    )
                })
                .collect();
            self.collect_outcomes(
                pending.batch,
                pending.event_times_ms,
                actions,
                pending.ack,
                &mut decision,
            )?;
        }
        // Current batch rows: slice the batch by decision (contiguous runs
        // preserved; columnar layout kept — no per-row batch copies).
        let current_ready_start = decision.ready.len();
        for (_, batch, ack, event_times_ms) in observed {
            let current_actions = event_times_ms
                .iter()
                .map(|event_time_ms| {
                    self.classify_row(
                        *event_time_ms,
                        watermark_after,
                        false,
                        &[],
                        late_policy,
                        allowed_lateness_ms,
                        false,
                    )
                })
                .collect::<Vec<_>>();
            self.collect_outcomes(batch, event_times_ms, current_actions, ack, &mut decision)?;
        }
        decision.current_ready_start = Some(current_ready_start);

        Ok(decision)
    }

    /// Re-evaluate held rows against the wall clock (idle partitions unblock
    /// the watermark). Called from the source loop's idle tick.
    pub fn refresh(&mut self) -> Result<GateDecision, Error> {
        if self.tracker.is_none() {
            return Ok(GateDecision::new(None));
        }
        let (late_policy, allowed_lateness_ms) = (self.late_policy, self.allowed_lateness_ms);
        let now_ms = crate::state::now_ms() as i64;
        let watermark = {
            let tracker = self.tracker.as_ref().unwrap();
            let mut tracker = tracker
                .lock()
                .map_err(|_| Error::Process("event-time tracker lock is poisoned".into()))?;
            tracker.refresh_idle(now_ms);
            tracker.watermark()
        };
        let mut decision = GateDecision::new(watermark);
        self.held_rows = 0;
        let held = std::mem::take(&mut self.held);
        for pending in held {
            let actions = pending
                .event_times_ms
                .iter()
                .zip(pending.expired_window_ends.iter())
                .map(|(event_time_ms, expired)| {
                    self.classify_row(
                        *event_time_ms,
                        watermark,
                        true,
                        expired,
                        late_policy,
                        allowed_lateness_ms,
                        false,
                    )
                })
                .collect();
            self.collect_outcomes(
                pending.batch,
                pending.event_times_ms,
                actions,
                pending.ack,
                &mut decision,
            )?;
        }
        Ok(decision)
    }

    /// Flush held rows when a bounded source reaches EOS. There is no future
    /// watermark after EOS, so rows that were valid but still held are emitted
    /// before the source's EOS control envelope is forwarded.
    pub async fn finish(&mut self) -> Result<GateDecision, Error> {
        let mut decision = GateDecision::new(self.watermark());
        let (late_policy, allowed_lateness_ms) = (self.late_policy, self.allowed_lateness_ms);
        self.held_rows = 0;
        for pending in std::mem::take(&mut self.held) {
            let actions = pending
                .event_times_ms
                .iter()
                .zip(pending.expired_window_ends.iter())
                .map(|(event_time_ms, expired)| {
                    // End-of-stream release against the LAST OBSERVED
                    // watermark: memberships that closed classify by their
                    // real lateness deadline (Update/Route policy still
                    // applies within it), memberships still open stay
                    // on-time. A sentinel watermark here would push every
                    // closed membership past its deadline and permanently
                    // truncate sliding-window updates.
                    self.classify_row(
                        *event_time_ms,
                        self.watermark(),
                        true,
                        expired,
                        late_policy,
                        allowed_lateness_ms,
                        true,
                    )
                })
                .collect::<Vec<_>>();
            // `collect_outcomes` consumes the batch and owns the source ack.
            // Keep a clone so a malformed marker or batch can still abort the
            // delivery after the gate has taken ownership of it.
            let pending_ack = pending.ack.clone();
            if let Err(error) = self.collect_outcomes(
                pending.batch,
                pending.event_times_ms,
                actions,
                pending.ack,
                &mut decision,
            ) {
                let _ = pending_ack.abort().await;
                let _ = self.abort_held().await;
                return Err(error);
            }
        }
        // Deferred eviction acknowledgements (off-runtime embedders, or
        // spawned settlements whose abort failed) settle here too — a
        // successful finish must not leave them pending forever.
        let queued = std::mem::take(
            &mut *self
                .pending_eviction_acks
                .lock()
                .expect("eviction retry queue"),
        );
        for ack in queued {
            ack.abort().await?;
        }
        Ok(decision)
    }

    /// Drop the oldest held batches while the buffer exceeds its row cap.
    /// Evicted acknowledgements are aborted (not acked): the delivery stays
    /// unconfirmed and replays from the WAL after a restart, matching the
    /// engine's cancellation semantics — preferable to growing without
    /// bound while the watermark is stalled.
    ///
    /// The push path is synchronous, so aborts are spawned onto the current
    /// runtime when one exists and queued for [`EventTimeGate::abort_held`]
    /// otherwise (tests, embedders).
    fn evict_overflowed_held(&mut self) -> Result<(), Error> {
        if self.held_rows <= self.held_row_cap {
            return Ok(());
        }
        let mut evicted_now = 0usize;
        while self.held_rows > self.held_row_cap && !self.held.is_empty() {
            let Some(oldest) = self.held.pop_front() else {
                break;
            };
            self.held_rows = self.held_rows.saturating_sub(oldest.batch.len());
            evicted_now += oldest.batch.len();
            oldest.ack.release_held();
            let ack = oldest.ack;
            match tokio::runtime::Handle::try_current() {
                Ok(handle) => {
                    let outstanding = self.outstanding_eviction_aborts.clone();
                    if outstanding.fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                        >= self.max_outstanding_eviction_aborts
                    {
                        outstanding.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                        return Err(Error::Process(format!(
                            "event-time gate eviction settlements exceeded the outstanding \
                             bound ({}); failing the observation closed instead of growing \
                             detached abort work without limit",
                            self.max_outstanding_eviction_aborts
                        )));
                    }
                    let retry_queue = self.pending_eviction_acks.clone();
                    handle.spawn(async move {
                        let outcome = ack.abort().await;
                        outstanding.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                        if let Err(error) = outcome {
                            // Retain the unsettled acknowledgement: the
                            // cleanup paths (abort_held / finish) retry and
                            // surface it instead of dropping the settlement.
                            tracing::warn!(
                                %error,
                                "evicted-held abort failed; retained for retry on the cleanup paths"
                            );
                            retry_queue.lock().expect("eviction retry queue").push(ack);
                        }
                    });
                }
                Err(_) => self
                    .pending_eviction_acks
                    .lock()
                    .expect("eviction retry queue")
                    .push(ack),
            }
        }
        if evicted_now > 0 {
            self.evicted_held_rows += evicted_now;
            let now = std::time::Instant::now();
            let due = self
                .last_eviction_warn
                .is_none_or(|last| now.duration_since(last) >= WARN_INTERVAL);
            if due {
                self.last_eviction_warn = Some(now);
                tracing::warn!(
                    evicted_rows = evicted_now,
                    total_evicted = self.evicted_held_rows,
                    cap = self.held_row_cap,
                    "event-time gate held buffer exceeded its row cap while the watermark is \
                     stalled; the oldest held deliveries were aborted as a last resort against \
                     unbounded growth. Semantics: an abort rolls back the WHOLE fan-out \
                     delivery — a sibling acknowledgement still held downstream may fail when \
                     the stall resolves, failing and restarting the task (at-least-once); rows \
                     replayed after a restart land behind the recovered watermark and follow \
                     the configured late policy (a Drop policy discards them)"
                );
            }
        }
        Ok(())
    }

    /// Abort every delivery still retained by the gate.  This is used when a
    /// refresh/observation or downstream dispatch fails after a row has been
    /// classified as `Hold`: merely dropping the gate would leave a WAL or
    /// source acknowledgement pending forever and would also keep its
    /// checkpoint tracker entry alive.
    pub async fn abort_held(&mut self) -> Result<(), Error> {
        let mut first_error = None;
        // Bind the take before the loop: the mutex guard must not live
        // across the awaited aborts (the gate sits inside chain futures
        // that must stay Send).
        let queued = std::mem::take(
            &mut *self
                .pending_eviction_acks
                .lock()
                .expect("eviction retry queue"),
        );
        for ack in queued {
            if let Err(error) = ack.abort().await {
                first_error.get_or_insert(error);
            }
        }
        for ack in self.take_held_acknowledgements() {
            if let Err(error) = ack.abort().await {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Shrink the outstanding-eviction-abort bound. Test-only.
    #[cfg(test)]
    pub(crate) fn set_max_outstanding_eviction_aborts_for_test(&mut self, bound: usize) {
        self.max_outstanding_eviction_aborts = bound;
    }

    /// Shrink the held-row cap. Test-only: production gates keep
    /// [`DEFAULT_HELD_ROW_CAP`].
    #[cfg(test)]
    pub(crate) fn set_held_row_cap_for_test(&mut self, cap: usize) {
        self.held_row_cap = cap;
    }

    #[cfg(test)]
    pub(crate) fn held_row_totals_for_test(&self) -> (usize, usize, usize) {
        (self.held_rows, self.held.len(), self.evicted_held_rows)
    }

    /// Take ownership of acknowledgements retained by held rows.  Callers
    /// that need to await them should use this synchronous extraction first so
    /// the gate mutex can be released before the futures are polled.
    /// Eviction acks queued off-runtime (no tokio handle to spawn on) are
    /// drained with them, so an embedder driving the gate outside a runtime
    /// cannot strand a pending abort and stall barrier draining forever.
    pub fn take_held_acknowledgements(&mut self) -> Vec<std::sync::Arc<dyn Ack>> {
        self.held_rows = 0;
        let mut acks: Vec<std::sync::Arc<dyn Ack>> = std::mem::take(&mut self.held)
            .into_iter()
            .map(|pending| pending.ack)
            .collect();
        acks.append(
            &mut *self
                .pending_eviction_acks
                .lock()
                .expect("eviction retry queue"),
        );
        acks
    }

    /// Compatibility hook for callers of the pre-kernel gate API. Acks now
    /// travel alongside each `GateDecision::ready` item, so there is no
    /// detached ack queue to drain.
    pub fn take_ready_acks(&mut self) -> Vec<std::sync::Arc<dyn Ack>> {
        Vec::new()
    }

    pub fn has_held(&self) -> bool {
        !self.held.is_empty()
    }

    /// Split a batch by the exact action for each row and distribute the
    /// source ack over every non-empty outcome group. There are at most five
    /// groups (Hold/Emit/Update/Drop/Route), so this remains columnar while
    /// avoiding the old bug that labeled a mixed Route/Update batch with the
    /// action of its first row.
    fn collect_outcomes(
        &mut self,
        batch: crate::MessageBatchRef,
        event_times_ms: Vec<Option<i64>>,
        decisions: Vec<RowDecision>,
        ack: std::sync::Arc<dyn Ack>,
        decision: &mut GateDecision,
    ) -> Result<(), Error> {
        if batch.is_empty() {
            decision.dropped_acks.push(ack);
            return Ok(());
        }
        if decisions.len() != batch.len() || event_times_ms.len() != batch.len() {
            return Err(Error::Process(
                "event-time action and timestamp lengths differ from batch".into(),
            ));
        }

        let late_rows = decisions
            .iter()
            .filter(|row| {
                row.invalid_timestamp
                    || row.route_late
                    || !row.update_window_ends.is_empty()
                    || !row.excluded_window_ends.is_empty()
                    || matches!(
                        row.action,
                        WindowAction::Drop | WindowAction::Route | WindowAction::Update
                    )
            })
            .count() as u64;
        decision.late_event_rows = decision.late_event_rows.saturating_add(late_rows);

        let mut groups = Vec::new();
        for (index, row) in decisions.into_iter().enumerate() {
            add_outcome_group(
                &mut groups,
                row.action,
                row.invalid_timestamp,
                index,
                event_times_ms[index],
                row.excluded_window_ends,
                row.update_window_ends,
                row.expired_window_ends,
                batch.len(),
            );
            // A held row may have one or more containing memberships that are
            // late-routed while its latest membership remains on the main
            // path. Emit a second, row-local copy for that side branch and
            // let fanout_ack keep both outcomes tied to the source delivery.
            if row.route_late && row.action != WindowAction::Route {
                add_outcome_group(
                    &mut groups,
                    WindowAction::Route,
                    row.invalid_timestamp,
                    index,
                    event_times_ms[index],
                    WindowEnds::new(),
                    WindowEnds::new(),
                    WindowEnds::new(),
                    batch.len(),
                );
            }
        }

        let child_acks = fanout_ack(ack, groups.len());
        for (group, child_ack) in groups.into_iter().zip(child_acks) {
            let mut filtered = filter_batch(&batch, &group.keep)?;
            if group.exclusions.iter().any(|ends| !ends.is_empty()) {
                filtered = mark_window_exclusions(filtered, &group.exclusions)?;
            }
            if group.updates.iter().any(|ends| !ends.is_empty()) {
                filtered = mark_window_updates(filtered, &group.updates)?;
            }
            match group.action {
                WindowAction::Hold => {
                    // Held rows keep their acknowledgement pending until the
                    // watermark opens their window; barrier draining must not
                    // wait on them, so mark the child as held.
                    child_ack.mark_held();
                    self.held_rows += filtered.len();
                    self.held.push_back(HeldBatch {
                        batch: filtered,
                        event_times_ms: group.times,
                        expired_window_ends: group.expired,
                        ack: child_ack,
                    });
                    self.evict_overflowed_held()?;
                }
                WindowAction::Drop => {
                    // This child may have been held by an earlier gate pass.
                    // Re-enter the source in-flight set before the drop ack
                    // completes so a checkpoint cannot seal state/source
                    // positions before this outcome is settled.
                    child_ack.release_held();
                    decision.dropped_acks.push(child_ack)
                }
                other => {
                    child_ack.release_held();
                    decision.ready.push((filtered, other));
                    decision.ready_acks.push(child_ack);
                    decision
                        .ready_invalid_timestamps
                        .push(group.invalid_timestamp);
                }
            }
        }
        Ok(())
    }

    fn window_ends_for(&self, event_time_ms: i64) -> WindowEnds {
        self.window_timings
            .iter()
            .flat_map(|timing| timing.window_ends_for(event_time_ms))
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn classify_row(
        &self,
        event_time_ms: Option<i64>,
        watermark_ms: Option<i64>,
        held: bool,
        previously_expired: &[i64],
        late_policy: LateEventPolicy,
        allowed_lateness_ms: u64,
        eos_release: bool,
    ) -> RowDecision {
        let Some(event_time_ms) = event_time_ms else {
            // A null (invalid) timestamp can never compute a window end, so
            // no watermark can ever release it: route to the configured
            // side output when one exists, otherwise drop and acknowledge.
            // Holding it would retain its acknowledgement indefinitely.
            return RowDecision {
                action: match late_policy {
                    LateEventPolicy::Route => WindowAction::Route,
                    LateEventPolicy::Update | LateEventPolicy::Drop => WindowAction::Drop,
                },
                invalid_timestamp: true,
                excluded_window_ends: WindowEnds::new(),
                route_late: false,
                update_window_ends: WindowEnds::new(),
                expired_window_ends: WindowEnds::new(),
            };
        };
        let window_ends = self.window_ends_for(event_time_ms);
        if window_ends.is_empty() {
            return RowDecision {
                action: WindowAction::Emit,
                invalid_timestamp: false,
                excluded_window_ends: WindowEnds::new(),
                route_late: false,
                update_window_ends: WindowEnds::new(),
                expired_window_ends: WindowEnds::new(),
            };
        }
        let watermark = watermark_ms.unwrap_or(i64::MIN);
        let closed = window_ends
            .iter()
            .copied()
            .filter(|end| *end <= watermark)
            .collect::<WindowEnds>();
        if held {
            let mut expired: WindowEnds = previously_expired.iter().copied().collect();
            for end in &closed {
                if !expired.contains(end) {
                    expired.push(*end);
                }
            }
            // End-of-stream release: there is no future watermark, so the
            // row must be released even though some memberships are still
            // open. Closed memberships are classified against their REAL
            // lateness deadlines (the observed watermark), not a sentinel —
            // a membership within its deadline follows the same
            // Update/Route/Drop policy as mid-stream and is never
            // permanently truncated just because the source ended. Open
            // memberships stay on-time in the main copy.
            if eos_release {
                if closed.is_empty() {
                    return RowDecision {
                        action: WindowAction::Emit,
                        invalid_timestamp: false,
                        excluded_window_ends: WindowEnds::new(),
                        route_late: false,
                        update_window_ends: WindowEnds::new(),
                        expired_window_ends: WindowEnds::new(),
                    };
                }
            } else if window_ends.iter().any(|end| *end > watermark) {
                return RowDecision {
                    action: WindowAction::Hold,
                    invalid_timestamp: false,
                    // Some containing sliding windows may already have fired
                    // while a later containing window is still open. Carry
                    // those memberships forward so the eventual release does
                    // not reintroduce the row into an expired window.
                    excluded_window_ends: match late_policy {
                        // A Drop decision is irreversible and can be marked
                        // immediately. Route/Update need to retain the row so
                        // their membership-specific action can be decided at
                        // the final release.
                        LateEventPolicy::Drop => closed.clone(),
                        LateEventPolicy::Route | LateEventPolicy::Update => WindowEnds::new(),
                    },
                    route_late: false,
                    update_window_ends: WindowEnds::new(),
                    expired_window_ends: expired,
                };
            }
            if !closed.is_empty() {
                // Release once the last containing window closes. The latest
                // containing window is still the row's on-time membership;
                // every earlier membership is already behind the watermark
                // when this held delivery is released and must follow the
                // configured late policy. This is deliberately based on the
                // complete set of closed memberships, not only on
                // `previously_expired`: a watermark can jump over several
                // sliding ends in one observation, and all of those ends
                // will be fired before the held row reaches the window.
                let latest_end = window_ends.iter().copied().max();
                let mut excluded_window_ends = WindowEnds::new();
                let mut update_window_ends = WindowEnds::new();
                let mut route_late = false;
                for end in closed.iter().copied() {
                    if Some(end) == latest_end {
                        continue;
                    }
                    match window_action(
                        end,
                        event_time_ms,
                        watermark_ms,
                        allowed_lateness_ms,
                        late_policy,
                    ) {
                        WindowAction::Drop => excluded_window_ends.push(end),
                        WindowAction::Update => update_window_ends.push(end),
                        WindowAction::Route => {
                            route_late = true;
                            // The main copy must not reintroduce a routed
                            // membership; collect_outcomes creates its side
                            // output copy separately.
                            excluded_window_ends.push(end);
                        }
                        WindowAction::Hold | WindowAction::Emit => {}
                    }
                }
                return RowDecision {
                    action: if !update_window_ends.is_empty() {
                        WindowAction::Update
                    } else {
                        WindowAction::Emit
                    },
                    invalid_timestamp: false,
                    excluded_window_ends,
                    route_late,
                    update_window_ends,
                    expired_window_ends: WindowEnds::new(),
                };
            }
        }

        let actions = window_ends
            .iter()
            .map(|window_end| {
                window_action(
                    *window_end,
                    event_time_ms,
                    watermark_ms,
                    allowed_lateness_ms,
                    late_policy,
                )
            })
            .collect::<SmallVec<[WindowAction; 4]>>();
        if actions.contains(&WindowAction::Hold) {
            return RowDecision {
                action: WindowAction::Hold,
                invalid_timestamp: false,
                excluded_window_ends: match late_policy {
                    LateEventPolicy::Drop => closed.clone(),
                    LateEventPolicy::Route | LateEventPolicy::Update => WindowEnds::new(),
                },
                route_late: false,
                update_window_ends: WindowEnds::new(),
                expired_window_ends: closed,
            };
        }
        let excluded_window_ends = actions
            .iter()
            .zip(window_ends.iter())
            .filter_map(|(action, end)| (*action == WindowAction::Drop).then_some(*end))
            .collect();
        let action = if actions.contains(&WindowAction::Update) {
            WindowAction::Update
        } else if actions.contains(&WindowAction::Route) {
            WindowAction::Route
        } else if actions.contains(&WindowAction::Drop) {
            WindowAction::Drop
        } else {
            WindowAction::Emit
        };
        RowDecision {
            action,
            invalid_timestamp: false,
            excluded_window_ends,
            route_late: false,
            update_window_ends: actions
                .iter()
                .zip(window_ends.iter())
                .filter_map(|(action, end)| (*action == WindowAction::Update).then_some(*end))
                .collect(),
            expired_window_ends: WindowEnds::new(),
        }
    }
}

fn filter_batch(
    batch: &crate::MessageBatchRef,
    keep: &[bool],
) -> Result<crate::MessageBatchRef, Error> {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute::filter_record_batch;

    let filtered = filter_record_batch(batch.record_batch(), &BooleanArray::from(keep.to_vec()))
        .map_err(|error| Error::Process(format!("slice event-time batch: {error}")))?;
    let mut filtered_batch = crate::MessageBatch::new_arrow(filtered);
    filtered_batch.set_input_name(batch.get_input_name());
    Ok(std::sync::Arc::new(filtered_batch))
}

/// Attach the per-row sliding-window memberships that must not be reintroduced
/// after those windows already fired while the delivery was held for a later
/// containing window. A compact CSV marker keeps the metadata Arrow-native and
/// is consumed only by the window operator.
fn mark_window_exclusions(
    batch: crate::MessageBatchRef,
    exclusions: &[impl AsRef<[i64]>],
) -> Result<crate::MessageBatchRef, Error> {
    use datafusion::arrow::array::{Array, ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    if exclusions.len() != batch.len() {
        return Err(Error::Process(
            "event-time window exclusion lengths differ from batch".into(),
        ));
    }
    let marker = "__arkflow_late_window_ends";
    let mut values = exclusions
        .iter()
        .map(|ends| {
            let ends = ends.as_ref();
            (!ends.is_empty()).then(|| {
                ends.iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|end| end.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            })
        })
        .collect::<Vec<_>>();
    if let Some(existing) = batch.record_batch().column_by_name(marker) {
        let existing = existing
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Error::Process("event-time window exclusion marker has an invalid type".into())
            })?;
        for (row, slot) in values.iter_mut().enumerate().take(batch.len()) {
            let mut merged = std::collections::BTreeSet::new();
            if existing.is_valid(row) {
                for end in existing.value(row).split(',') {
                    if let Ok(end) = end.parse::<i64>() {
                        merged.insert(end);
                    }
                }
            }
            if let Some(new_values) = exclusions.get(row) {
                merged.extend(new_values.as_ref().iter().copied());
            }
            *slot = (!merged.is_empty()).then(|| {
                merged
                    .into_iter()
                    .map(|end| end.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            });
        }
    }
    let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
    let mut columns = batch.columns().to_vec();
    if let Ok(index) = batch.schema().index_of(marker) {
        columns[index] = Arc::new(StringArray::from(values)) as ArrayRef;
    } else {
        fields.push(Arc::new(Field::new(marker, DataType::Utf8, true)));
        columns.push(Arc::new(StringArray::from(values)) as ArrayRef);
    }
    let schema = Schema::new_with_metadata(fields, batch.schema_ref().metadata().clone());
    let marked = RecordBatch::try_new(Arc::new(schema), columns)
        .map_err(|error| Error::Process(format!("mark late window memberships: {error}")))?;
    let mut marked = crate::MessageBatch::new_arrow(marked);
    marked.set_input_name(batch.get_input_name());
    Ok(Arc::new(marked))
}

/// Attach the per-row sliding-window memberships that a late Update should
/// correct. Keeping this separate from `__arkflow_late_window_ends` lets the
/// window operator update closed memberships while still admitting the
/// latest containing window as a normal contribution.
fn mark_window_updates(
    batch: crate::MessageBatchRef,
    updates: &[impl AsRef<[i64]>],
) -> Result<crate::MessageBatchRef, Error> {
    use datafusion::arrow::array::{Array, ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    if updates.len() != batch.len() {
        return Err(Error::Process(
            "event-time window update lengths differ from batch".into(),
        ));
    }
    let marker = "__arkflow_late_window_updates";
    let mut values = updates
        .iter()
        .map(|ends| {
            let ends = ends.as_ref();
            (!ends.is_empty()).then(|| {
                ends.iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|end| end.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            })
        })
        .collect::<Vec<_>>();
    if let Some(existing) = batch.record_batch().column_by_name(marker) {
        let existing = existing
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Error::Process("event-time window update marker has an invalid type".into())
            })?;
        for (row, slot) in values.iter_mut().enumerate().take(batch.len()) {
            let mut merged = std::collections::BTreeSet::new();
            if existing.is_valid(row) {
                for end in existing.value(row).split(',') {
                    if let Ok(end) = end.parse::<i64>() {
                        merged.insert(end);
                    }
                }
            }
            if let Some(new_values) = updates.get(row) {
                merged.extend(new_values.as_ref().iter().copied());
            }
            *slot = (!merged.is_empty()).then(|| {
                merged
                    .into_iter()
                    .map(|end| end.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            });
        }
    }
    let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
    let mut columns = batch.columns().to_vec();
    if let Ok(index) = batch.schema().index_of(marker) {
        columns[index] = Arc::new(StringArray::from(values)) as ArrayRef;
    } else {
        fields.push(Arc::new(Field::new(marker, DataType::Utf8, true)));
        columns.push(Arc::new(StringArray::from(values)) as ArrayRef);
    }
    let schema = Schema::new_with_metadata(fields, batch.schema_ref().metadata().clone());
    let marked = RecordBatch::try_new(Arc::new(schema), columns)
        .map_err(|error| Error::Process(format!("mark late window updates: {error}")))?;
    let mut marked = crate::MessageBatch::new_arrow(marked);
    marked.set_input_name(batch.get_input_name());
    Ok(Arc::new(marked))
}

fn topic_for_row(batch: &crate::MessageBatchRef, row: usize) -> Option<&str> {
    use datafusion::arrow::array::{Array, MapArray, StringArray};

    let column = batch
        .record_batch()
        .column_by_name(crate::meta_columns::EXT)?;
    let map = column.as_any().downcast_ref::<MapArray>()?;
    // A null Map row may still occupy an underlying entry range; reading it
    // would attribute the row to an unrelated topic.
    if map.is_null(row) {
        return None;
    }
    let entries = map.entries();
    let keys = entries.column(0).as_any().downcast_ref::<StringArray>()?;
    let values = entries.column(1).as_any().downcast_ref::<StringArray>()?;
    let offsets = map.offsets();
    let start = offsets.get(row).copied()? as usize;
    let end = offsets.get(row + 1).copied()? as usize;
    (start..end).find_map(|index| (keys.value(index) == "topic").then(|| values.value(index)))
}

/// Split one source delivery while preserving a stable identity for
/// connector-neutral partitions. Multiple source edges feeding one window
/// share a watermark tracker, so their fallback partition 0 values must not
/// collide merely because neither connector exposes a topic in row metadata.
pub(crate) fn split_by_physical_partition_for_source(
    batch: &crate::MessageBatchRef,
    fallback_partition: u32,
    source_id: Option<&str>,
) -> Result<Vec<(EventTimePartition, crate::MessageBatchRef)>, Error> {
    use datafusion::arrow::array::{Array, UInt32Array};
    use datafusion::arrow::compute::{cast, take_record_batch};
    use datafusion::arrow::datatypes::DataType;
    use std::collections::HashMap;

    let fallback = |partition: u32| {
        source_id.map_or_else(
            || EventTimePartition::numeric(partition),
            |source_id| EventTimePartition::for_source(source_id, partition),
        )
    };

    let record = batch.record_batch();
    let column = record.column_by_name(crate::meta_columns::PARTITION);
    if column.is_none() && record.column_by_name(crate::meta_columns::EXT).is_none() {
        return Ok(vec![(fallback(fallback_partition), batch.clone())]);
    }
    // A missing partition column does not mean the batch has no partition
    // identity: `__meta_ext` may still carry a topic. Group per topic (using
    // the fallback partition) instead of merging every topic's progress.
    let casted = match column {
        Some(column) if column.data_type() == &DataType::UInt32 => None,
        Some(column) => Some(cast(column, &DataType::UInt32).map_err(|error| {
            Error::Process(format!("read physical partition metadata: {error}"))
        })?),
        None => None,
    };
    let values = casted
        .as_ref()
        .and_then(|array| array.as_any().downcast_ref::<UInt32Array>())
        .or_else(|| column.and_then(|column| column.as_any().downcast_ref::<UInt32Array>()));

    // Single pass over borrowed (topic, partition) keys: each distinct
    // partition constructs its identity exactly once (the source-derived
    // identity formatting included — it used to run per row), and row
    // indices bucket in row order.
    let mut slot_of: HashMap<(Option<&str>, u32), usize> = HashMap::new();
    let mut groups: Vec<(EventTimePartition, Vec<u32>)> = Vec::new();
    for row in 0..batch.len() {
        let partition = values
            .filter(|values| !values.is_null(row))
            .map(|values| values.value(row))
            .unwrap_or(fallback_partition);
        let borrowed = (topic_for_row(batch, row), partition);
        let slot = *slot_of.entry(borrowed).or_insert_with(|| {
            let identity = match borrowed.0 {
                // `with_source_identity` semantics: a connector-provided
                // topic wins; connector-neutral partitions get the stable
                // source namespace.
                Some(topic) => EventTimePartition::new(Some(topic.to_string()), partition),
                None => fallback(partition),
            };
            groups.push((identity, Vec::new()));
            groups.len() - 1
        });
        groups[slot].1.push(row as u32);
    }
    // The previous BTreeMap keyed the groups by their final identity, so the
    // output order is the identity-sorted order; sorting the (now tiny) list
    // of distinct partitions preserves it exactly.
    groups.sort_by(|a, b| a.0.cmp(&b.0));
    // Two borrowed keys can construct the SAME identity: a connector topic
    // literally named `__arkflow_source__:{source_id}` equals the
    // connector-neutral fallback identity. The identity-keyed BTreeMap kept
    // one group per identity, so merge such groups and restore in-group row
    // order (each bucket's indices are row-ordered, their concatenation is
    // not). Zero cost on the common no-collision path.
    let mut merged: Vec<(EventTimePartition, Vec<u32>)> = Vec::with_capacity(groups.len());
    for (identity, mut indices) in groups {
        if let Some(last) = merged.last_mut() {
            if last.0 == identity {
                last.1.append(&mut indices);
                last.1.sort_unstable();
                continue;
            }
        }
        merged.push((identity, indices));
    }
    groups = merged;
    groups
        .into_iter()
        .map(|(partition, indices)| {
            take_record_batch(batch.record_batch(), &UInt32Array::from(indices))
                .map_err(|error| Error::Process(format!("split event-time partition: {error}")))
                .map(|gathered| {
                    let mut gathered_batch = crate::MessageBatch::new_arrow(gathered);
                    gathered_batch.set_input_name(batch.get_input_name());
                    (partition, Arc::new(gathered_batch))
                })
        })
        .collect()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cut_consistency_tests;
