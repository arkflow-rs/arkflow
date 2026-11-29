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

//! Object-store (S3-compatible) WAL backend.
//!
//! See `openspec/changes/add-wal-s3-backend/design.md` for the full design.
//! See `docs/performance/s3-wal-backend.md` for performance characteristics.
//!
//! # Performance Overview
//!
//! | Operation | Latency | Notes |
//! |-----------|---------|-------|
//! | `append_batch` | ~1-50μs | In-memory, returns immediately |
//! | Segment PUT | 10-200ms | Depends on size, network, region |
//! | Recovery LIST | 100-500ms | Depends on segment count |
//!
//! Throughput: 50-150 MB/s practical limit per stream.
//!
//! # Key Design Decisions
//!
//! - Per-node + per-stream namespace isolation (D2). All keys live under
//!   `{prefix}/{node_id}/{stream_id}/`.
//! - Segment objects (`{prefix}/{node_id}/{stream_id}/segments/NNNNNNNN.wal`)
//!   are immutable; new entries are appended in-memory and sealed on
//!   size/entries/time triggers, then PUT (D4).
//! - A small `manifest.json` records the watermark, the index of sealed
//!   segments, and the active-segment filename (D4 + D6).
//! - On open, recovery reads `manifest.json` *and* lists `segments/` and
//!   unions the two; segments present on the store but absent from the
//!   manifest are still replayed (D5).
//! - Per-entry CRC32 detects a torn tail on the active segment (D5); the
//!   trailing truncated entry is silently dropped.
//! - Sealed segments whose last seq is `<= cursor` are deleted on the next
//!   manifest rewrite (D7). Deletion is best-effort and never blocks
//!   ingestion.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use arkflow_core::wal::config::{
    CursorFlushConfig, ObjectStoreS3Config, RetentionConfig, SegmentConfig,
};
use arkflow_core::wal::{
    store::{WalStore, WalStoreBuilder},
    WalConfig,
};
use arkflow_core::{Error, MessageBatchRef};
use bytes::Bytes;
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{
    ObjectStore as _, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
};
use tokio::runtime::Runtime;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::manifest::{Manifest, SegmentMeta};
use super::segment;

/// Upper bound on S3 DELETE calls issued per background reclaim sweep so large
/// backlogs drain smoothly without monopolizing object-store request budgets.
const MAX_DELETES_PER_SWEEP: usize = 64;

/// A segment ready for upload. Holds the encoded bytes and metadata.
pub(crate) struct PendingSegment {
    pub segment_index: u64,
    pub first_seq: u64,
    pub last_seq: u64,
    pub bytes: Vec<u8>,
}

/// Channel sender for a single PUT worker.
struct PutWorker {
    sender: flume::Sender<PendingSegment>,
    _handle: std::thread::JoinHandle<()>,
}

impl PutWorker {
    fn new<F>(
        id: usize,
        client: Arc<dyn object_store::ObjectStore>,
        ns: String,
        on_complete: F,
    ) -> Self
    where
        F: Fn(u64) + Send + 'static,
    {
        let (sender, receiver) = flume::bounded::<PendingSegment>(16);
        let handle = std::thread::spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    tracing::error!("PUT worker {} runtime init failed: {}", id, e);
                    return;
                }
            };
            rt.block_on(async move {
                while let Ok(seg) = receiver.recv_async().await {
                    let key = format!("{}/segments/{:08}.wal", ns, seg.segment_index);
                    let payload = PutPayload::from(Bytes::from(seg.bytes));
                    match client.put(&ObjectPath::from(key.as_str()), payload).await {
                        Ok(_) => {
                            tracing::debug!(
                                "PUT worker {} uploaded segment {}",
                                id,
                                seg.segment_index
                            );
                            on_complete(seg.segment_index);
                        }
                        Err(e) => {
                            tracing::error!(
                                "PUT worker {} segment {} failed: {}",
                                id,
                                seg.segment_index,
                                e
                            );
                        }
                    }
                }
            });
        });
        Self {
            sender,
            _handle: handle,
        }
    }

    /// Returns a sender that can be used to submit segments to this worker.
    fn sender(&self) -> flume::Sender<PendingSegment> {
        self.sender.clone()
    }
}

/// Manages a pool of PUT workers for parallel segment uploads.
pub(crate) struct ParallelPutWorkers {
    workers: Vec<PutWorker>,
    /// Next worker index to assign (round-robin).
    next_worker: AtomicU64,
}

impl ParallelPutWorkers {
    /// Spawn `count` PUT workers (capped at 8).
    pub fn spawn<F>(
        count: usize,
        client: Arc<dyn object_store::ObjectStore>,
        ns: String,
        on_complete: F,
    ) -> Self
    where
        F: Fn(u64) + Send + Sync + 'static,
    {
        let capped = count.clamp(1, 8);
        if count > 8 {
            tracing::warn!("parallel_put.workers capped at 8 (requested: {})", count);
        }
        let on_complete = Arc::new(on_complete);
        let mut workers = Vec::with_capacity(capped);
        for i in 0..capped {
            let oc = on_complete.clone();
            workers.push(PutWorker::new(i, client.clone(), ns.clone(), move |seq| {
                oc(seq)
            }));
        }
        Self {
            workers,
            next_worker: AtomicU64::new(0),
        }
    }

    /// Returns true if this is a single-worker setup (default behavior).
    pub fn is_single(&self) -> bool {
        self.workers.len() == 1
    }

    /// Submit a segment to a worker (round-robin assignment).
    pub fn submit(&self, seg: PendingSegment) -> Result<(), Error> {
        if self.workers.is_empty() {
            return Err(Error::Process("no PUT workers available".into()));
        }
        let idx = (self.next_worker.fetch_add(1, Ordering::Relaxed) as usize) % self.workers.len();
        self.workers[idx]
            .sender()
            .send(seg)
            .map_err(|e| Error::Process(format!("PUT worker channel send: {}", e)))?;
        Ok(())
    }

    /// Returns the per-worker channel sender for direct submission.
    pub fn worker_sender(&self, idx: usize) -> Option<flume::Sender<PendingSegment>> {
        self.workers.get(idx).map(|w| w.sender())
    }

    /// Number of workers.
    pub fn len(&self) -> usize {
        self.workers.len()
    }

    /// Wait for all workers to drain their current queues (best-effort).
    pub fn shutdown(&self) {
        for _w in &self.workers {
            // Drop the sender to signal the worker to stop after draining.
            // We don't have the original sender here; rely on the worker
            // exit when all senders are dropped.
        }
    }
}

/// A background-thread handle for the segment flusher and reclaim loops.
/// Owned by `S3Store` while running; cancelled and joined on `close`.
struct FlusherHandle {
    stop: CancellationToken,
    join: std::thread::JoinHandle<()>,
}

/// Object-store WAL backend. One instance per stream's WAL.
///
/// Holds a dedicated tokio runtime so its sync `WalStore` methods can drive
/// the async `object_store` client without forcing the trait to be async.
pub(crate) struct S3Store {
    runtime: Option<Runtime>,
    client: Arc<dyn object_store::ObjectStore>,
    /// Root namespace — `{prefix}/{node_id}/{stream_id}`.
    ns: String,
    segments_prefix: String,
    manifest_key: String,
    segment_cfg: SegmentConfig,
    cursor_cfg: CursorFlushConfig,
    retention_cfg: RetentionConfig,
    /// Cached first/last sequence of each sealed segment object (its
    /// `{:08}.wal` index → range). `recover` fills it once; paged reads use
    /// it to skip segments wholly below the page cursor instead of
    /// re-downloading the whole backlog on every page.
    segment_ranges: StdMutex<BTreeMap<u64, (u64, u64)>>,
    /// Decoded metadata for legacy manifest segments and LIST-fallback segments
    /// collected read-only during `recover()`. Lazily merged and adopted into
    /// `manifest.json` during the next reclaim sweep so startup recovery stays
    /// strictly read-only.
    backfilled_meta: StdMutex<BTreeMap<String, SegmentMeta>>,
    /// Parallel PUT workers pool (task 3.3).
    put_workers: Option<ParallelPutWorkers>,
    /// Segment compression selected by configuration. Applied on every
    /// append; a per-segment magic tag lets recovery decode files written
    /// under a different setting (including legacy untagged segments).
    compression_kind: &'static str,
    compression_level: i32,

    /// In-memory active segment (bytes + parsed entry records so the cursor
    /// can flush without re-reading).
    active: StdMutex<ActiveSegment>,
    /// Number of cursor advances since the last manifest flush; flushed
    /// when it reaches `cursor_cfg.max_entries` or `cursor_cfg.interval`.
    cursor_pending: AtomicU64,
    /// Timestamp of the last manifest PUT (for the interval trigger).
    cursor_last_flush_ms: AtomicU64,
    /// Highest acknowledged sequence observed via `advance_cursor` (D1/D4).
    /// Purely in-memory; folded into the manifest `cursor` at flush time,
    /// clamped to `max_sealed_seq` so the cursor never passes unsealed data.
    acked_hwm: AtomicU64,
    /// Highest sequence safe to reclaim without violating rewind/undo safety.
    /// Seeded from `manifest.cursor` at startup; advanced in `mark_committed(seq)`
    /// to `seq.saturating_sub(1)` (matching `LocalStore` so `Wal::undo(seq)` can
    /// still replay `seq`), and clamped in `rewind_cursor`.
    reclaimable_hwm: AtomicU64,
    /// Highest sequence ever written (sealed or in the active segment).
    /// Seeded by `recover` from `max_seq_seen` and kept current in
    /// `append_batch`; `next_seq_hint` returns this + 1 so a restart never
    /// reuses a sequence already on the store.
    max_written_seq: AtomicU64,
    /// Rewind floor: the lowest poisoned sequence. The manifest cursor must
    /// stay strictly below it until a later `advance_cursor` re-commits
    /// through it (the source re-acknowledges after replay). `u64::MAX`
    /// means no poison. Without this, a manifest flush racing a cursor
    /// compensation would seal the failed sequence and break the replay
    /// guarantee ("Both WAL backends keep the replay guarantee").
    rewind_floor: AtomicU64,
    /// Set when `rewind_cursor` lowers `cursor_mirror` so a retry after a
    /// failed `flush_manifest` still flushes the lowered cursor to S3.
    rewind_flush_pending: std::sync::atomic::AtomicBool,
    /// In-memory mirror of the committed cursor, seeded by recovery and
    /// maintained by advance/rewind/flush. `cursor()` runs on every WAL
    /// acknowledgement, so it must not perform a manifest GET per call.
    cursor_mirror: AtomicU64,
    /// Highest sequence contained in a sealed segment object (seal gating,
    /// `fix-object-store-wal-loss-window` D2). Seeded from recovery — every
    /// segment object recovery discovers is already durable — and advanced
    /// by `seal_active_segment` only after the segment PUT *and* the
    /// manifest update both succeed. A source acknowledgement completes
    /// only once the acknowledged sequence is covered (replay window, not
    /// a loss window).
    sealed_seq: AtomicU64,
    /// Fired after each `sealed_seq` advance; wakes acknowledgements parked
    /// in the engine's `Wal::wait_for_sealed`.
    seal_notify: Notify,
    flusher: StdMutex<Option<FlusherHandle>>,
    /// Serializes segment seals: concurrent seals (append-threshold trigger,
    /// background flusher, close) must publish in sequence order — a later
    /// segment finishing first would let `sealed_seq` advance the ack
    /// frontier past an earlier, not-yet-durable segment.
    seal_lock: tokio::sync::Mutex<()>,
    /// Serializes background segment reclamation sweeps without blocking
    /// `seal_lock`, `append_batch`, or `mark_committed`.
    reclaim_lock: tokio::sync::Mutex<()>,
    /// Segments whose PUT failed, in seal order. The next seal re-uploads
    /// them (in order) BEFORE sealing the active segment, so a newer
    /// segment's publication never implies an earlier one's durability.
    /// Keeping the failed batch out of `active` avoids clobbering entries
    /// appended while the failed PUT was in flight.
    pending_seal: StdMutex<std::collections::VecDeque<SealedBatch>>,
}

struct ActiveSegment {
    /// Sequence number of the first entry (0 when empty).
    first_seq: u64,
    /// Sequence number of the last entry (0 when empty).
    last_seq: u64,
    /// Number of entries currently buffered.
    entries: usize,
    /// Raw segment bytes (encoded via `segment::encode`).
    bytes: Vec<u8>,
    /// Filename of the next segment to be sealed (D4: 8-digit zero-padded).
    next_index: u64,
}

/// A rotated-out segment awaiting (re-)upload after its segment PUT failed.
struct SealedBatch {
    bytes: Vec<u8>,
    first_seq: u64,
    last_seq: u64,
    next_index: u64,
    entries: usize,
}

/// Run one construction-path future on the private runtime, off the
/// calling thread. `Runtime::block_on` panics when the caller is already
/// inside a runtime context (sync builders are invoked from async
/// `connect()`s), so initialization parks on a short-lived OS thread where
/// `block_on` is always legal.
/// Dispose of a private runtime that never made it into a store: dropping
/// a multi-thread runtime inside an async context panics, and construction
/// error paths (`?`) return exactly there.
fn dispose_runtime(runtime: Runtime) {
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::spawn(move || runtime.shutdown_timeout(std::time::Duration::from_secs(10)));
    } else {
        runtime.shutdown_timeout(std::time::Duration::from_secs(10));
    }
}

fn block_on_init<F>(runtime: &Runtime, fut: F) -> Result<F::Output, Error>
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    std::thread::scope(|scope| {
        scope
            .spawn(|| runtime.block_on(fut))
            .join()
            .map_err(|_| Error::Process("WAL object-store init task panicked".into()))
    })
}

/// Numeric index of a segment object filename (`00000007.wal` → 7).
fn segment_index_of(name: &str) -> Option<u64> {
    name.strip_suffix(".wal")?.parse::<u64>().ok()
}

impl S3Store {
    /// GET and decode the manifest; a missing manifest is a fresh WAL.
    fn read_manifest(&self) -> Result<Manifest, Error> {
        self.try_read_manifest().map(|opt| {
            opt.unwrap_or_else(|| Manifest::fresh(store_ns_node_id(self), store_ns_stream_id(self)))
        })
    }

    /// GET and decode the manifest, returning `Ok(None)` when `manifest.json`
    /// does not exist (`NotFound`).
    fn try_read_manifest(&self) -> Result<Option<Manifest>, Error> {
        match self.rt().block_on(
            self.client
                .get(&ObjectPath::from(self.manifest_key.as_str())),
        ) {
            Ok(r) => {
                let bytes = self
                    .rt()
                    .block_on(r.bytes())
                    .map_err(|e| Error::Process(format!("S3 GET manifest body: {}", e)))?;
                Manifest::from_json(&bytes)
                    .map(Some)
                    .map_err(|e| Error::Process(format!("manifest JSON: {}", e)))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::Process(format!("S3 GET manifest: {}", e))),
        }
    }

    /// Every segment object name: the manifest's index unioned with a LIST
    /// of the prefix, excluding segments in `manifest.pending_deletes`,
    /// ordered by segment index (the serialized seal order, which is also
    /// sequence order). Unparseable names sort last.
    fn all_segment_names(&self, manifest: &Manifest) -> Result<Vec<String>, Error> {
        let pending_deletes: HashSet<&str> = manifest
            .pending_deletes
            .iter()
            .map(|s| s.as_str())
            .collect();
        let mut segs: HashSet<String> = manifest
            .sealed_segments
            .iter()
            .filter(|s| !pending_deletes.contains(s.as_str()))
            .cloned()
            .collect();
        if let Some(active) = &manifest.active_segment {
            if !pending_deletes.contains(active.as_str()) {
                segs.insert(active.clone());
            }
        }
        let prefix = ObjectPath::from(self.segments_prefix.as_str());
        let listed = self.rt().block_on(async {
            let mut out = Vec::new();
            let mut stream = std::pin::pin!(self.client.list(Some(&prefix)));
            while let Some(item) = stream.next().await {
                out.push(item);
            }
            out
        });
        for item in listed {
            let meta = item.map_err(|e| Error::Process(format!("S3 list: {}", e)))?;
            let name = meta.location.filename().unwrap_or("").to_string();
            if name.ends_with(".wal") && !pending_deletes.contains(name.as_str()) {
                segs.insert(name);
            }
        }
        let mut names: Vec<String> = segs.into_iter().collect();
        names.sort_by_key(|name| segment_index_of(name).unwrap_or(u64::MAX));
        Ok(names)
    }

    /// Remember a segment's sequence bounds for later read/page skips.
    fn remember_segment_bounds(&self, name: &str, first: u64, last: u64) {
        let Some(index) = segment_index_of(name) else {
            return;
        };
        if first > 0 || last > 0 {
            self.segment_ranges
                .lock()
                .expect("segment range cache")
                .insert(index, (first, last));
        }
    }

    /// Remember a decoded segment's sequence range for later page skips.
    fn remember_segment_range(&self, name: &str, entries: &[(u64, MessageBatchRef)]) {
        if let (Some((first, _)), Some((last, _))) = (entries.first(), entries.last()) {
            self.remember_segment_bounds(name, *first, *last);
        }
    }

    /// Whether `seg_name` is known (via manifest metadata or cached decode
    /// range) to contain no sequence strictly greater than `watermark`.
    fn segment_covered_by(&self, manifest: &Manifest, seg_name: &str, watermark: u64) -> bool {
        if let Some(meta) = manifest.segment_meta.get(seg_name) {
            if meta.last_seq <= watermark {
                return true;
            }
        }
        if let Some(index) = segment_index_of(seg_name) {
            if let Some(&(_, last)) = self
                .segment_ranges
                .lock()
                .expect("segment range cache")
                .get(&index)
            {
                if last <= watermark {
                    return true;
                }
            }
        }
        false
    }

    /// Check whether a segment that returned `NotFound` during replay is still
    /// required by the latest persisted manifest. A concurrent reclaim sweep
    /// may have legitimately advanced the cursor and deleted the segment after
    /// the reader loaded its initial manifest snapshot; only warn when the
    /// latest manifest still needs this segment for replay (or cannot be read),
    /// or when the segment was a LIST-only untracked segment that vanished.
    fn segment_still_required_for_replay(
        &self,
        original_manifest: &Manifest,
        seg_name: &str,
        watermark: u64,
    ) -> bool {
        let Ok(Some(latest)) = self.try_read_manifest() else {
            return true;
        };
        if latest.pending_deletes.iter().any(|s| s == seg_name) {
            return false;
        }
        let was_tracked = original_manifest.active_segment.as_deref() == Some(seg_name)
            || original_manifest
                .sealed_segments
                .iter()
                .any(|s| s == seg_name);
        let tracked = latest.active_segment.as_deref() == Some(seg_name)
            || latest.sealed_segments.iter().any(|s| s == seg_name);
        if !tracked {
            // Suppress only when the segment was tracked in the reader's initial
            // manifest (reclaimed concurrently). A LIST-only untracked segment
            // absent from both snapshots was not deregistered via the manifest
            // and must still log a missing-segment warning.
            return !was_tracked;
        }
        !self.segment_covered_by(&latest, seg_name, watermark.max(latest.cursor))
    }

    fn warn_if_still_missing(&self, original_manifest: &Manifest, seg_name: &str, watermark: u64) {
        if self.segment_still_required_for_replay(original_manifest, seg_name, watermark) {
            warn_missing_segment(seg_name);
        } else {
            tracing::debug!(
                segment = %seg_name,
                "segment returned NotFound during read but is already reclaimed in the latest manifest"
            );
        }
    }

    /// The private runtime (present until Drop shuts it down).
    fn rt(&self) -> &Runtime {
        self.runtime.as_ref().expect("S3 store runtime alive")
    }

    /// Build the store from a config. Validates that `sync` is not
    /// `PerEntry` (D8) and constructs an S3 client from the config's
    /// `s3:` block.
    fn build(cfg: &WalConfig) -> Result<Arc<Self>, Error> {
        let osc = match &cfg.backend {
            Some(arkflow_core::wal::WalBackend::ObjectStore(o)) => o.clone(),
            _ => {
                return Err(Error::Config(
                    "S3Store requires `backend: object_store`".into(),
                ))
            }
        };
        let runtime =
            Runtime::new().map_err(|e| Error::Process(format!("S3 store runtime init: {}", e)))?;
        let client: Arc<dyn object_store::ObjectStore> =
            block_on_init(&runtime, build_s3_client(&osc.s3))
                .map_err(|e| Error::Config(format!("S3 client init: {}", e)))?
                .map_err(|e| Error::Config(format!("S3 client init: {}", e)))?;
        Self::build_with_client(cfg, osc, runtime, client)
    }

    /// Build with a caller-provided object-store client. Exposed for
    /// tests and for callers who already have a client (e.g. shared
    /// across multiple WAL instances). Performs the same validation +
    /// recovery + flusher spawn as `build`.
    fn build_with_client(
        cfg: &WalConfig,
        osc: arkflow_core::wal::config::ObjectStoreWalConfig,
        runtime: Runtime,
        client: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Arc<Self>, Error> {
        // Any construction error must dispose of the private runtime OFF
        // the caller's context: a plain `?` would drop it inline and panic
        // inside an async caller ("cannot drop a runtime ...").
        let mut runtime_slot = Some(runtime);
        let result = Self::build_with_client_inner(cfg, osc, &mut runtime_slot, client);
        if result.is_err() {
            if let Some(rt) = runtime_slot.take() {
                dispose_runtime(rt);
            }
        }
        result
    }

    fn build_with_client_inner(
        _cfg: &WalConfig,
        osc: arkflow_core::wal::config::ObjectStoreWalConfig,
        runtime_slot: &mut Option<Runtime>,
        client: Arc<dyn object_store::ObjectStore>,
    ) -> Result<Arc<Self>, Error> {
        // D8: reject PerEntry on remote backends. `WalConfig::validate` is
        // the canonical entry point; this guard makes a direct
        // `S3Store::build` call defensive too.
        if matches!(osc.sync, arkflow_core::wal::SyncPolicy::PerEntry) {
            return Err(Error::Config(
                "sync: per_entry is not supported with backend: object_store \
                 (one PUT per message is not viable; use group_commit or periodic)"
                    .into(),
            ));
        }

        // Resolve effective segment config: segment_tuning overrides segment
        // when present (task 2.3).
        let resolved_segment = if osc.segment_tuning.strategy
            != arkflow_core::wal::config::SegmentStrategy::Balanced
            || osc.segment_tuning.max_entries.is_some()
            || osc.segment_tuning.max_bytes.is_some()
            || osc.segment_tuning.flush_interval.is_some()
        {
            osc.segment_tuning.resolve()
        } else {
            osc.segment
        };

        // Validate resolved segment config (task 2.4).
        if resolved_segment.max_entries == 0 {
            return Err(Error::Config("segment.max_entries must be positive".into()));
        }
        if resolved_segment.max_bytes == 0 {
            return Err(Error::Config("segment.max_bytes must be positive".into()));
        }
        if resolved_segment.flush_interval.is_zero() {
            return Err(Error::Config(
                "segment.flush_interval must be greater than zero".into(),
            ));
        }
        if resolved_segment
            .flush_interval
            .checked_mul(4)
            .and_then(|d| d.checked_add(std::time::Duration::from_secs(5)))
            .is_none()
        {
            return Err(Error::Config(
                "segment.flush_interval is too large and overflows the seal-wait deadline \
                 calculation (4 * interval + 5s)"
                    .into(),
            ));
        }

        // Validate parallel PUT workers (task 3.12).
        if osc.parallel_put.workers == 0 {
            return Err(Error::Config(
                "parallel_put.workers must be positive (1-8)".into(),
            ));
        }

        // Validate compression level ranges (task 5.4).
        match &osc.compression {
            arkflow_core::wal::config::CompressionConfig::Zstd { level } => {
                if !(0..=22).contains(level) {
                    return Err(Error::Config(format!(
                        "compression.zstd.level {} is out of range (0-22)",
                        level
                    )));
                }
            }
            arkflow_core::wal::config::CompressionConfig::Lz4 { level } => {
                if !(1..=16).contains(level) {
                    return Err(Error::Config(format!(
                        "compression.lz4.level {} is out of range (1-16)",
                        level
                    )));
                }
            }
            arkflow_core::wal::config::CompressionConfig::None => {}
        }

        if let Some(max_age) = osc.retention.max_age {
            if max_age.is_zero() {
                return Err(Error::Config(
                    "retention.max_age must be greater than zero (use max_segments: 0 for immediate reclaim)".into(),
                ));
            }
        }

        let ns = format!(
            "{}/{}/{}",
            osc.prefix.trim_end_matches('/'),
            osc.node_id,
            osc.stream_id
        );
        let segments_prefix = format!("{}/segments", ns);
        let manifest_key = format!("{}/manifest.json", ns);
        let (compression_kind, compression_level) =
            crate::wal::compression::kind_from_config(&osc.compression);

        let runtime = runtime_slot.as_ref().expect("construction runtime present");
        let first_index = block_on_init(runtime, async {
            probe_next_segment_index(&*client, &segments_prefix).await
        })??;

        let store = Arc::new(Self {
            runtime: runtime_slot.take(),
            client: client.clone(),
            ns: ns.clone(),
            segments_prefix,
            manifest_key,
            segment_cfg: resolved_segment,
            cursor_cfg: osc.cursor,
            retention_cfg: osc.retention,
            segment_ranges: StdMutex::new(BTreeMap::new()),
            backfilled_meta: StdMutex::new(BTreeMap::new()),
            // Honest status of the knob: seals are SERIALIZED (seal_lock) so
            // the acknowledged frontier can never advance past an earlier
            // unsealed segment, and each seal uploads exactly one object —
            // the worker pool therefore has no production call site.
            put_workers: {
                if osc.parallel_put.workers > 1 {
                    tracing::warn!(
                        workers = osc.parallel_put.workers,
                        "S3 WAL: segment seals are serialized for acknowledgement ordering; \
                         parallel_put.workers has no effect"
                    );
                }
                Some(ParallelPutWorkers::spawn(
                    osc.parallel_put.workers,
                    client.clone(),
                    ns.clone(),
                    |_seq| {
                        // Completion callback: in single-worker mode, the
                        // completion is handled by the flusher. Multi-worker
                        // mode updates are tracked separately. Placeholder.
                    },
                ))
            },
            compression_kind,
            compression_level,
            active: StdMutex::new(ActiveSegment {
                first_seq: 0,
                last_seq: 0,
                entries: 0,
                bytes: Vec::new(),
                next_index: first_index,
            }),
            cursor_pending: AtomicU64::new(0),
            cursor_last_flush_ms: AtomicU64::new(now_ms()),
            acked_hwm: AtomicU64::new(0),
            reclaimable_hwm: AtomicU64::new(0),
            max_written_seq: AtomicU64::new(0),
            rewind_floor: AtomicU64::new(u64::MAX),
            rewind_flush_pending: std::sync::atomic::AtomicBool::new(false),
            cursor_mirror: AtomicU64::new(0),
            sealed_seq: AtomicU64::new(0),
            seal_notify: Notify::new(),
            flusher: StdMutex::new(None),
            seal_lock: tokio::sync::Mutex::new(()),
            reclaim_lock: tokio::sync::Mutex::new(()),
            pending_seal: StdMutex::new(std::collections::VecDeque::new()),
        });

        let manifest_cursor = block_on_init(store.rt(), recover(&store))??;
        // Seed the cursor mirror from the manifest recovery just read — no
        // second GET, so a transient second-read failure cannot exist.
        store
            .cursor_mirror
            .store(manifest_cursor, Ordering::Release);
        // Seed the sealed frontier from the recovery tail: every segment
        // object recovery discovered (and checksum-verified) is durable on
        // the store, so acknowledgements replaying those entries pass the
        // seal gate immediately instead of waiting for — and timing out on —
        // a seal that already happened in a prior process lifetime.
        store.sealed_seq.store(
            store.max_written_seq.load(Ordering::Acquire),
            Ordering::Release,
        );

        let handle = spawn_flusher(store.clone());
        *store.flusher.lock().unwrap() = Some(handle);

        Ok(store)
    }

    /// Whether a cursor advance should trigger a manifest flush now.
    fn cursor_should_flush(&self) -> bool {
        let n = self.cursor_pending.load(Ordering::Acquire);
        if n >= self.cursor_cfg.max_entries as u64 {
            return true;
        }
        let elapsed = now_ms().saturating_sub(self.cursor_last_flush_ms.load(Ordering::Acquire));
        elapsed >= self.cursor_cfg.interval.as_millis() as u64
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Build an `object_store::aws::AmazonS3Builder` from our YAML config.
async fn build_s3_client(
    cfg: &ObjectStoreS3Config,
) -> Result<Arc<dyn object_store::ObjectStore>, String> {
    let mut b = AmazonS3Builder::new()
        .with_bucket_name(&cfg.bucket)
        .with_allow_http(cfg.allow_http);
    if let Some(ep) = cfg.endpoint.as_deref() {
        b = b.with_endpoint(ep);
    }
    if let Some(r) = cfg.region.as_deref() {
        b = b.with_region(r);
    }
    if let Some(k) = cfg.access_key_id.as_deref() {
        b = b.with_access_key_id(k);
    }
    if let Some(k) = cfg.secret_access_key.as_deref() {
        b = b.with_secret_access_key(k);
    }
    let client = b.build().map_err(|e| e.to_string())?;
    Ok(Arc::new(client))
}

/// Probe the store for the highest existing segment index, returning
/// `max_seen + 1` (or 1 if none). Used at startup so the next sealed segment
/// gets a fresh name.
async fn probe_next_segment_index(
    client: &dyn object_store::ObjectStore,
    segments_prefix: &str,
) -> Result<u64, Error> {
    let prefix = ObjectPath::from(segments_prefix);
    let mut max_idx = 0u64;
    let mut stream = client.list(Some(&prefix));
    while let Some(item) = stream.next().await {
        let meta = item.map_err(|e| Error::Process(format!("S3 list: {}", e)))?;
        if let Some(stem) = meta.location.filename() {
            // filenames are 8-digit zero-padded, e.g. "00000012.wal".
            if let Some(num_str) = stem.strip_suffix(".wal") {
                if let Ok(n) = num_str.parse::<u64>() {
                    if n > max_idx {
                        max_idx = n;
                    }
                }
            }
        }
    }
    Ok(max_idx + 1)
}

/// Run recovery: GET manifest → union with LIST → decode all segments →
/// seal any sealed segments whose tail is past the cursor so subsequent
/// truncations are correct.
/// Returns the recovered manifest cursor (the in-memory mirror seed — no
/// second GET after recovery).
async fn recover(store: &Arc<S3Store>) -> Result<u64, Error> {
    // Step 1: GET manifest (optional — absent on a fresh bucket).
    let manifest = match store
        .client
        .get(&ObjectPath::from(store.manifest_key.as_str()))
        .await
    {
        Ok(r) => {
            let bytes = r
                .bytes()
                .await
                .map_err(|e| Error::Process(format!("S3 GET manifest body: {}", e)))?;
            Manifest::from_json(&bytes)
                .map_err(|e| Error::Process(format!("S3 manifest JSON: {}", e)))?
        }
        Err(object_store::Error::NotFound { .. }) => {
            Manifest::fresh(store_ns_node_id(store), store_ns_stream_id(store))
        }
        Err(e) => return Err(Error::Process(format!("S3 GET manifest: {}", e))),
    };

    // Step 2: LIST segments, union with manifest's index, while accounting
    // for every known segment index (including `pending_deletes`) so future
    // segment filenames never collide with reclaimed ones.
    let pending_deletes: HashSet<String> = manifest.pending_deletes.iter().cloned().collect();
    let mut max_idx_seen = 0u64;
    let mut observe_idx = |name: &str| {
        if let Some(n) = segment_index_of(name) {
            if n > max_idx_seen {
                max_idx_seen = n;
            }
        }
    };
    for s in &manifest.pending_deletes {
        observe_idx(s);
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut listed_segs: HashSet<String> = HashSet::new();
    let mut all_segs: Vec<String> = Vec::new();
    for s in manifest.sealed_segments.iter() {
        observe_idx(s);
        if !pending_deletes.contains(s) && seen.insert(s.clone()) {
            all_segs.push(s.clone());
        }
    }
    if let Some(active) = &manifest.active_segment {
        observe_idx(active);
        if !pending_deletes.contains(active) && seen.insert(active.clone()) {
            all_segs.push(active.clone());
        }
    }
    let prefix = ObjectPath::from(store.segments_prefix.as_str());
    let mut stream = store.client.list(Some(&prefix));
    while let Some(item) = stream.next().await {
        let meta = item.map_err(|e| Error::Process(format!("S3 list: {}", e)))?;
        let name = meta.location.filename().unwrap_or("").to_string();
        if !name.ends_with(".wal") {
            continue;
        }
        listed_segs.insert(name.clone());
        observe_idx(&name);
        if !pending_deletes.contains(&name) && seen.insert(name.clone()) {
            all_segs.push(name);
        }
    }
    all_segs.sort_by_key(|name| segment_index_of(name).unwrap_or(u64::MAX));

    // Step 3: inspect only necessary segments (strictly read-only: never PUT
    // the manifest during recovery).
    // - Seed `max_seq_seen` from `manifest.cursor` (not `manifest.max_sealed_seq`):
    //   all deleted/skipped segments satisfy `last_seq <= manifest.cursor`, so
    //   `manifest.cursor` prevents sequence regression after reclaim, while
    //   updating `max_seq_seen` past `manifest.cursor` only after `GET` + decode
    //   succeeds prevents a missing unacked tail segment from creating an
    //   unrecoverable ack gap.
    // - Seed `reclaimable_hwm` from `manifest.cursor`: no in-flight ack/undo
    //   handles survive a process restart, so everything <= `manifest.cursor`
    //   from a prior lifetime is past any possible rewind.
    // - Skip GET for segments whose `manifest.segment_meta.last_seq <= cursor`
    //   (issuing only a metadata HEAD check if the registered segment was absent
    //   from LIST so unexpected missing registered segments still emit a warning).
    // - For legacy manifest segments or LIST-fallback segments lacking
    //   `segment_meta`, decode once and record metadata in `backfilled_meta`
    //   so the next reclaim sweep adopts them into `manifest.json`.
    let mut max_seq_seen = manifest.cursor;
    store
        .reclaimable_hwm
        .store(manifest.cursor, Ordering::Release);

    for seg_name in &all_segs {
        if let Some(meta) = manifest.segment_meta.get(seg_name) {
            if meta.last_seq <= manifest.cursor {
                if !listed_segs.contains(seg_name) {
                    let key = ObjectPath::from(
                        format!("{}/{}", store.segments_prefix, seg_name).as_str(),
                    );
                    match store.client.head(&key).await {
                        Ok(_) => {}
                        Err(object_store::Error::NotFound { .. }) => {
                            warn_missing_segment(seg_name);
                        }
                        Err(e) => {
                            tracing::warn!(
                                segment = %seg_name,
                                error = %e,
                                "diagnostic S3 HEAD failed for covered sealed WAL segment; \
                                 continuing recovery"
                            );
                        }
                    }
                }
                store.remember_segment_bounds(seg_name, meta.first_seq, meta.last_seq);
                continue;
            }
        }
        let key = ObjectPath::from(format!("{}/{}", store.segments_prefix, seg_name).as_str());
        match store.client.get(&key).await {
            Ok(r) => {
                let last_modified_ms = r.meta.last_modified.timestamp_millis().max(0) as u64;
                let bytes = r
                    .bytes()
                    .await
                    .map_err(|e| Error::Process(format!("S3 GET segment body: {}", e)))?;
                let decoded = decode_segment_object(&bytes)?;
                warn_segment_truncation(seg_name, &decoded);
                store.remember_segment_range(seg_name, &decoded.entries);
                if let (Some((first, _)), Some((last, _))) =
                    (decoded.entries.first(), decoded.entries.last())
                {
                    if *last > max_seq_seen {
                        max_seq_seen = *last;
                    }
                    if !manifest.segment_meta.contains_key(seg_name) {
                        store
                            .backfilled_meta
                            .lock()
                            .expect("backfilled_meta lock")
                            .insert(
                                seg_name.clone(),
                                SegmentMeta {
                                    first_seq: *first,
                                    last_seq: *last,
                                    size_bytes: bytes.len() as u64,
                                    sealed_at_ms: last_modified_ms,
                                },
                            );
                    }
                }
            }
            Err(object_store::Error::NotFound { .. }) => {
                // Manifest referenced a segment that was truncated between
                // write and recovery (D7). Skip, but observably: the missing
                // range may include acknowledged entries at or below the
                // cursor; only entries above it are replay data.
                warn_missing_segment(seg_name);
            }
            Err(e) => {
                return Err(Error::Process(format!(
                    "S3 GET segment {}: {}",
                    seg_name, e
                )))
            }
        }
    }

    // Cache the highest written sequence so `next_seq_hint` can return
    // `max_seq + 1` (matching redb) instead of `cursor() + 1`, which would
    // reuse sequence numbers whenever sealed-but-unacked entries exist.
    store.max_written_seq.store(max_seq_seen, Ordering::Release);

    let mut active = store.active.lock().unwrap();
    active.next_index = max_idx_seen + 1;

    // If the manifest recorded an active segment, prime the in-memory
    // active state with the high-water mark so `append_batch` keeps the
    // sequence monotonic. We don't actually need the bytes — the next
    // append will start a fresh segment if the active one is sealed.
    if manifest.active_segment.is_some() {
        active.first_seq = max_seq_seen.saturating_add(1).max(1);
        active.last_seq = max_seq_seen;
        active.entries = 0;
        active.bytes.clear();
    }

    Ok(manifest.cursor)
}

fn store_ns_node_id(store: &S3Store) -> String {
    // ns = "{prefix}/{node_id}/{stream_id}"; recover just splits it.
    let mut parts = store.ns.splitn(3, '/').collect::<Vec<_>>();
    parts.reverse();
    parts.get(1).copied().unwrap_or("").to_string()
}

fn store_ns_stream_id(store: &S3Store) -> String {
    let mut parts = store.ns.splitn(3, '/').collect::<Vec<_>>();
    parts.reverse();
    parts.first().copied().unwrap_or("").to_string()
}

impl WalStore for S3Store {
    fn kind(&self) -> &'static str {
        "object_store"
    }

    fn retained_bytes(&self) -> u64 {
        let active = self
            .active
            .lock()
            .map(|active| active.bytes.len() as u64)
            .unwrap_or(0);
        let parked = self
            .pending_seal
            .lock()
            .map(|pending| pending.iter().map(|batch| batch.bytes.len() as u64).sum())
            .unwrap_or(0);
        active.saturating_add(parked)
    }

    fn append_batch(&self, entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        if entries.is_empty() {
            return Ok(());
        }
        // 1. Append into the active segment.
        let mut seal_now = false;
        {
            let mut active = self.active.lock().unwrap();
            segment::encode(&entries, &mut active.bytes)?;
            active.entries += entries.len();
            if active.first_seq == 0 {
                active.first_seq = entries.first().unwrap().0;
            }
            active.last_seq = entries.last().unwrap().0;
            // Keep the cached high-water mark current so `next_seq_hint`
            // stays accurate across appends (defence in depth; the hint is
            // only consulted once at open, where `recover` already set it).
            self.max_written_seq
                .fetch_max(active.last_seq, Ordering::AcqRel);

            // Check seal triggers.
            if active.entries >= self.segment_cfg.max_entries
                || active.bytes.len() >= self.segment_cfg.max_bytes
            {
                seal_now = true;
            }
        }

        // 2. If a trigger fired (or the size threshold crossed), seal and
        //    PUT synchronously inside `block_on`. This is the only place a
        //    segment is *committed*; per-entry writes are not allowed on
        //    remote backends (D8).
        if seal_now {
            // A failed seal parks the batch in `pending_seal` for the next
            // seal attempt; it must NOT surface as an append error here or
            // the core WAL would restore its retry batch and append the
            // same sequences again. The flusher retries every
            // `flush_interval`.
            if let Err(e) = self.rt().block_on(seal_active_segment(self)) {
                tracing::warn!("S3 WAL seal failed (retry on the next flush tick): {e}");
            }
        }
        Ok(())
    }

    fn advance_cursor(&self, seq: u64) -> Result<(), Error> {
        // Record the acknowledged sequence (D1). The previous implementation
        // discarded `seq` (`let _ = seq;`), which decoupled the cursor from
        // acks entirely. `fetch_max` keeps the watermark monotonic without
        // touching the `active` lock. Flushing the manifest is async/batched
        // (D6): triggered by the configured cursor threshold or interval.
        self.acked_hwm.fetch_max(seq, Ordering::AcqRel);
        self.cursor_mirror.fetch_max(seq, Ordering::AcqRel);
        // A re-commit through the poisoned sequence means the source has
        // re-acknowledged past the rewind: normal advancement resumes.
        if seq.saturating_add(1) >= self.rewind_floor.load(Ordering::Acquire) {
            self.rewind_floor.store(u64::MAX, Ordering::Release);
        }
        let n = self.cursor_pending.fetch_add(1, Ordering::AcqRel);
        if n + 1 >= self.cursor_cfg.max_entries as u64 || self.cursor_should_flush() {
            self.rt().block_on(flush_manifest(self))?;
        }
        Ok(())
    }

    /// Compensate a failed wrapped source commit: the failed sequence
    /// (`seq + 1`) stays replayable. Poisons the manifest floor so a racing
    /// flush cannot seal past it, rewinds the in-memory watermarks, and —
    /// when the manifest was already persisted past the rewound position —
    /// performs a corrective flush. A corrective-write failure is reported
    /// explicitly (the replay guarantee fails closed, never silently).
    fn rewind_cursor(&self, seq: u64) -> Result<(), Error> {
        self.rewind_floor
            .fetch_min(seq.saturating_add(1), Ordering::AcqRel);
        self.acked_hwm.fetch_min(seq, Ordering::AcqRel);
        self.reclaimable_hwm.fetch_min(seq, Ordering::AcqRel);
        let previous = self.cursor_mirror.fetch_min(seq, Ordering::AcqRel);
        if previous > seq {
            self.rewind_flush_pending.store(true, Ordering::Release);
        }
        if previous > seq || self.rewind_flush_pending.load(Ordering::Acquire) {
            block_on_init(self.rt(), flush_manifest(self))
                .map_err(|e| Error::Process(format!("rewind corrective flush failed: {e}")))??;
            self.rewind_flush_pending.store(false, Ordering::Release);
        }
        Ok(())
    }

    fn mark_committed(&self, seq: u64) -> Result<(), Error> {
        // Match `LocalStore::mark_committed`: only entries strictly below `seq`
        // (`<= seq - 1`) are safe to reclaim, because `Wal::undo(seq)` can
        // still rewind the latest committed sequence back to `seq - 1`.
        self.reclaimable_hwm
            .fetch_max(seq.saturating_sub(1), Ordering::AcqRel);
        Ok(())
    }

    fn read_after_cursor(&self) -> Result<Vec<(u64, MessageBatchRef)>, Error> {
        let manifest = self.read_manifest()?;
        let mut out: Vec<(u64, MessageBatchRef)> = Vec::new();
        for seg_name in self.all_segment_names(&manifest)? {
            if self.segment_covered_by(&manifest, &seg_name, manifest.cursor) {
                continue;
            }
            let key = ObjectPath::from(format!("{}/{}", self.segments_prefix, seg_name).as_str());
            let bytes = match self.rt().block_on(self.client.get(&key)) {
                Ok(r) => match self.rt().block_on(r.bytes()) {
                    Ok(b) => b,
                    Err(e) => return Err(Error::Process(format!("S3 GET segment body: {}", e))),
                },
                Err(object_store::Error::NotFound { .. }) => {
                    self.warn_if_still_missing(&manifest, &seg_name, manifest.cursor);
                    continue;
                }
                Err(e) => return Err(Error::Process(format!("S3 GET segment: {}", e))),
            };
            let decoded = decode_segment_object(&bytes)?;
            warn_segment_truncation(&seg_name, &decoded);
            self.remember_segment_range(&seg_name, &decoded.entries);
            for (seq, mb) in decoded.entries {
                if seq > manifest.cursor {
                    out.push((seq, mb));
                }
            }
        }
        out.sort_by_key(|(s, _)| *s);
        Ok(out)
    }

    fn read_after(&self, after: u64, limit: usize) -> Result<Vec<(u64, MessageBatchRef)>, Error> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let manifest = self.read_manifest()?;
        let after = after.max(manifest.cursor);
        let mut out: Vec<(u64, MessageBatchRef)> = Vec::new();
        for seg_name in self.all_segment_names(&manifest)? {
            // A segment whose manifest metadata or cached range ends at or
            // below the watermark cannot contain a page entry: skip its GET.
            if self.segment_covered_by(&manifest, &seg_name, after) {
                continue;
            }
            let key = ObjectPath::from(format!("{}/{}", self.segments_prefix, seg_name).as_str());
            let bytes = match self.rt().block_on(self.client.get(&key)) {
                Ok(r) => match self.rt().block_on(r.bytes()) {
                    Ok(b) => b,
                    Err(e) => return Err(Error::Process(format!("S3 GET segment body: {}", e))),
                },
                Err(object_store::Error::NotFound { .. }) => {
                    self.warn_if_still_missing(&manifest, &seg_name, after);
                    continue;
                }
                Err(e) => return Err(Error::Process(format!("S3 GET segment: {}", e))),
            };
            let decoded = decode_segment_object(&bytes)?;
            warn_segment_truncation(&seg_name, &decoded);
            self.remember_segment_range(&seg_name, &decoded.entries);
            for (seq, mb) in decoded.entries {
                if seq > after {
                    out.push((seq, mb));
                }
            }
            // Seals are serialized and segment indices increase with the
            // sequence order, so once the page is full no later segment can
            // hold an entry that sorts before the collected ones.
            if out.len() >= limit {
                break;
            }
        }
        out.sort_by_key(|(s, _)| *s);
        out.truncate(limit);
        Ok(out)
    }

    fn cursor(&self) -> u64 {
        // In-memory mirror (seeded by recovery, maintained by
        // advance/rewind/flush). `cursor()` runs on every WAL
        // acknowledgement — a manifest GET per call is neither affordable
        // nor legal on an async worker thread.
        //
        // Two views by design: this mirror is the LIVE view (includes
        // acknowledged-but-not-yet-flushed sequences); `read_after_cursor`
        // filters on the PERSISTED manifest cursor, because replay must
        // restart from durable truth. Between flushes the live cursor can
        // run ahead of replay — callers must not mix the two (replay runs
        // once at recovery; the live cursor drives ack parking).
        self.cursor_mirror.load(Ordering::Acquire)
    }

    fn next_seq_hint(&self) -> u64 {
        // Return `max_written_seq + 1` (matching redb's `max_seq() + 1`),
        // NOT `cursor() + 1`. When sealed-but-unacked entries exist
        // (`cursor < max_written_seq`), `cursor() + 1` would reuse a
        // sequence number already on the store. `recover` seeds
        // `max_written_seq` from `max_seq_seen`; `append_batch` keeps it
        // current, so this is O(1) with no object-store LIST.
        self.max_written_seq
            .load(Ordering::Acquire)
            .saturating_add(1)
            .max(1)
    }

    fn next_seq_hint_is_exact(&self) -> bool {
        true
    }

    fn sealed_seq(&self) -> Option<u64> {
        Some(self.sealed_seq.load(Ordering::Acquire))
    }

    fn seal_notifier(&self) -> Option<&Notify> {
        Some(&self.seal_notify)
    }

    fn seal_interval(&self) -> Option<std::time::Duration> {
        Some(self.segment_cfg.flush_interval)
    }

    fn close(&self) -> Result<(), Error> {
        // Cancel and join the background flusher + reclaim loops (any in-flight
        // reclaim DELETE is cancelled immediately so shutdown never stalls).
        if let Some(handle) = self.flusher.lock().unwrap().take() {
            handle.stop.cancel();
            let _ = handle.join.join();
        }
        // Final seal + manifest flush so anything buffered is durable.
        self.rt().block_on(seal_active_segment(self))?;
        self.rt().block_on(flush_manifest(self))?;
        Ok(())
    }
}

impl Drop for S3Store {
    fn drop(&mut self) {
        // Shut the private runtime down off any async context: dropping a
        // multi-thread runtime inside one panics ("cannot drop a runtime in
        // a context where blocking is not allowed"). The store is usually
        // released through `close()` on a blocking thread, but the last Arc
        // can also die inside an async task (e.g. a test scope).
        if let Some(runtime) = self.runtime.take() {
            if tokio::runtime::Handle::try_current().is_ok() {
                std::thread::spawn(move || {
                    runtime.shutdown_timeout(std::time::Duration::from_secs(10))
                });
            } else {
                runtime.shutdown_timeout(std::time::Duration::from_secs(10));
            }
        }
    }
}

/// Record a sealed segment in the manifest, keeping the chronologically-newest
/// segment as the active one. Ordering is by the numeric segment index parsed
/// from the `NNNNNNNN.wal` name (not lexical order), so it stays correct past
/// the 8-digit zero-padding boundary. An out-of-order seal — a worker whose
/// manifest write lost the ETag race and retries after a *newer* segment has
/// already landed — must not regress the active pointer; it records its older
/// segment in `sealed_segments` instead. A segment that is already active is
/// left untouched (a segment is either active or sealed, never both).
/// Idempotent on `sealed_segments`.
fn apply_seal(m: &mut Manifest, sealed_name: &str) {
    // Already the active segment — nothing to do. In particular, do NOT add it
    // to sealed_segments: a segment is either active or sealed, never both.
    // This covers the retry path (read base → apply_seal → PUT re-run after a
    // precondition failure), where the freshly-read base already reflects this
    // segment as active.
    if m.active_segment.as_deref() == Some(sealed_name) {
        return;
    }
    let install_as_active = match &m.active_segment {
        Some(current) => segment_index(sealed_name) > segment_index(current),
        None => true,
    };
    if install_as_active {
        if let Some(prev) = m.active_segment.take() {
            if !m.sealed_segments.contains(&prev) {
                m.sealed_segments.push(prev);
            }
        }
        m.active_segment = Some(sealed_name.to_string());
    } else if !m.sealed_segments.iter().any(|s| s.as_str() == sealed_name) {
        m.sealed_segments.push(sealed_name.to_string());
    }
}

/// Parse the numeric index out of a `NNNNNNNN.wal` segment name for
/// chronological comparison. Returns 0 for names that don't match the scheme
/// (treated as chronologically oldest — a safe default).
fn segment_index(name: &str) -> u64 {
    name.strip_suffix(".wal")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Seal the current active segment: write it to a fresh `NNNNNNNN.wal`
/// filename, rotate the in-memory state, and update the manifest.
///
/// Seals are serialized (`seal_lock`) and a failed segment PUT parks the
/// batch in `pending_seal` instead of writing it back into `active`:
///
/// - a concurrent seal finishing out of order must never let `sealed_seq`
///   (the acknowledgement gate) advance past an earlier segment that is not
///   durable yet;
/// - `active` may have accumulated newer entries while the failed PUT was in
///   flight — overwriting them would lose data, and returning the entries to
///   the caller as an error would make the core WAL re-append the same
///   sequences (duplicates).
///
/// The parked batch is re-uploaded by the next seal attempt (the flusher
/// runs every `flush_interval`) before the active segment is sealed, so
/// publication order keeps matching sequence order. Entries lost on a crash
/// while parked were never acknowledged (the gate never advanced past them),
/// so the source replays them.
/// Magic prefix identifying a segment object written by this build. Legacy
/// objects start directly with the entry header (a sequence number), so an
/// object without the prefix stays decodable as uncompressed.
const SEGMENT_OBJECT_MAGIC: &[u8; 6] = b"AKWAL1";

fn compression_tag(kind: &str) -> Option<u8> {
    match kind {
        "none" => Some(0),
        "zstd" => Some(1),
        "lz4" => Some(2),
        _ => None,
    }
}

fn compression_kind_from_tag(tag: u8) -> Option<&'static str> {
    match tag {
        0 => Some("none"),
        1 => Some("zstd"),
        2 => Some("lz4"),
        _ => None,
    }
}

fn segment_compression_for(kind: &str) -> crate::wal::manifest::SegmentCompression {
    match kind {
        "zstd" => crate::wal::manifest::SegmentCompression::Zstd,
        "lz4" => crate::wal::manifest::SegmentCompression::Lz4,
        _ => crate::wal::manifest::SegmentCompression::None,
    }
}

/// Compress one complete raw segment and add the magic+algorithm tag.
fn encode_segment_object(store: &S3Store, raw: &[u8]) -> Result<Vec<u8>, Error> {
    let tag = compression_tag(store.compression_kind).ok_or_else(|| {
        Error::Config(format!(
            "unknown WAL compression kind '{}'",
            store.compression_kind
        ))
    })?;
    let compressed =
        crate::wal::compression::compress(store.compression_kind, store.compression_level, raw)?;
    let mut out = Vec::with_capacity(SEGMENT_OBJECT_MAGIC.len() + 1 + compressed.len());
    out.extend_from_slice(SEGMENT_OBJECT_MAGIC);
    out.push(tag);
    out.extend_from_slice(&compressed);
    Ok(out)
}

fn decode_segment_object(bytes: &[u8]) -> Result<segment::DecodedSegment, Error> {
    let Some(rest) = bytes.strip_prefix(SEGMENT_OBJECT_MAGIC) else {
        // Pre-tag objects were written uncompressed.
        return segment::decode(bytes);
    };
    let Some((&tag, payload)) = rest.split_first() else {
        return Err(Error::Process(
            "WAL segment object has a magic prefix but no compression tag".into(),
        ));
    };
    let kind = compression_kind_from_tag(tag).ok_or_else(|| {
        Error::Process(format!(
            "WAL segment object has unknown compression tag {tag}"
        ))
    })?;
    segment::decode_with_kind(payload, kind)
}

/// Log a segment decode's truncation, if any. A sealed segment can hold
/// acknowledged entries at or below the cursor alongside unacked replay
/// data, so the dropped range may cover both; only the entries above the
/// cursor are replay data. The loss must be observable, not silent (spec:
/// fix-silent-data-loss).
fn warn_segment_truncation(segment: &str, decoded: &segment::DecodedSegment) {
    if let Some(t) = &decoded.truncation {
        tracing::warn!(
            segment,
            truncated_at = t.truncated_at,
            dropped_bytes = t.dropped_bytes,
            kind = ?t.kind,
            "sealed WAL segment decoded with dropped bytes; the dropped range may include acknowledged entries at or below the cursor, and only entries above the cursor are replay data that is now skipped"
        );
    }
}

/// A manifest-referenced sealed segment is gone from the object store. Same
/// scope as `warn_segment_truncation` — the segment may include acknowledged
/// entries alongside unacked replay data — but nothing at all of it could be
/// read.
fn warn_missing_segment(segment: &str) {
    tracing::warn!(
        segment,
        "manifest-referenced sealed WAL segment is missing from the object store; \
         the segment may include acknowledged entries, and only its entries above the \
         cursor are replay data that is now skipped"
    );
}

/// Move the active segment's bytes into a sealed batch, resetting the active
/// buffer. `None` when the segment holds no entries.
///
/// The normal seal path rotates this way before the PUT; the failed-retry
/// path also rotates, so the active buffer keeps its configured threshold
/// instead of growing for as long as the backend stays unavailable.
fn take_active_segment(active: &mut ActiveSegment) -> Option<SealedBatch> {
    if active.entries == 0 {
        return None;
    }
    let batch = SealedBatch {
        bytes: std::mem::take(&mut active.bytes),
        first_seq: active.first_seq,
        last_seq: active.last_seq,
        next_index: active.next_index,
        entries: active.entries,
    };
    active.first_seq = 0;
    active.last_seq = 0;
    active.entries = 0;
    active.next_index += 1;
    Some(batch)
}

async fn seal_active_segment(store: &S3Store) -> Result<(), Error> {
    // One seal at a time: the order of publication must match sequence
    // order for the acknowledgement gate to stay sound.
    let _seal_guard = store.seal_lock.lock().await;

    // Retry parked (failed-PUT) segments first: a newer active segment may
    // only be sealed once everything before it is durable.
    loop {
        let Some(batch) = store.pending_seal.lock().unwrap().pop_front() else {
            break;
        };
        if let Err(e) = publish_sealed_segment(store, &batch).await {
            store.pending_seal.lock().unwrap().push_front(batch);
            // This attempt returns before the normal rotation. Park the
            // active bytes behind the failed segment (push_back preserves
            // publication order) so `append_batch` cannot grow the active
            // buffer past the configured thresholds while the PUT keeps
            // failing.
            let rotated = {
                let mut active = store.active.lock().unwrap();
                take_active_segment(&mut active)
            };
            if let Some(rotated) = rotated {
                store.pending_seal.lock().unwrap().push_back(rotated);
            }
            return Err(e);
        }
    }

    // Move the bytes out of the active lock so the encode + PUT doesn't
    // hold the lock across the network call.
    let batch = {
        let mut active = store.active.lock().unwrap();
        let Some(batch) = take_active_segment(&mut active) else {
            return Ok(());
        };
        batch
    };
    if let Err(e) = publish_sealed_segment(store, &batch).await {
        // Park for the next seal attempt (see the function doc). Appends
        // that landed in `active` while the PUT was in flight stay untouched.
        store.pending_seal.lock().unwrap().push_back(batch);
        return Err(e);
    }
    Ok(())
}

/// Upload one sealed segment and publish it: PUT the object, record the seal
/// in the manifest under ETag coordination, then advance the sealed frontier
/// (`sealed_seq`) and wake acknowledgement waiters. The frontier moves only
/// after BOTH the segment object and the manifest hold the range (D2).
async fn publish_sealed_segment(store: &S3Store, batch: &SealedBatch) -> Result<(), Error> {
    let name = format!("{:08}.wal", batch.next_index);
    let key = ObjectPath::from(format!("{}/{}", store.segments_prefix, name).as_str());
    // Compress at publication, not append: the active buffer accumulates
    // raw entry bytes across many appends, so only the complete segment can
    // be compressed as one block. The magic+tag prefix lets recovery decode
    // this object even if the configured algorithm changed since (and keeps
    // legacy untagged objects readable).
    let object_bytes = encode_segment_object(store, &batch.bytes)?;
    let object_size = object_bytes.len() as u64;
    // Clone for the PUT so the original bytes survive a failed upload in the
    // caller's parked batch.
    store
        .client
        .put(&key, PutPayload::from(Bytes::from(object_bytes)))
        .await
        .map_err(|e| {
            Error::Process(format!(
                "S3 PUT segment {} (seq {}..={}, {} entries): {}",
                name, batch.first_seq, batch.last_seq, batch.entries, e
            ))
        })?;

    // Bump the manifest's `max_sealed_seq`, record per-segment metadata, and
    // add the new segment to `sealed_segments`. If we had an active segment
    // before, demote it. Use the ETag-coordinated writer so concurrent seal
    // callbacks from parallel PUT workers don't lose each other's updates
    // (`apply_seal` guards against out-of-order seals regressing the active
    // pointer).
    let name_for_mutator = name.clone();
    let first_seq = batch.first_seq;
    let last_seq = batch.last_seq;
    let sealed_at_ms = now_ms();
    let active_compression = segment_compression_for(store.compression_kind);
    write_manifest_with_etag(store, move |m| {
        apply_seal(m, &name_for_mutator);
        if last_seq > m.max_sealed_seq {
            m.max_sealed_seq = last_seq;
        }
        m.active_segment_compression = Some(active_compression);
        m.segment_meta.insert(
            name_for_mutator.clone(),
            SegmentMeta {
                first_seq,
                last_seq,
                size_bytes: object_size,
                sealed_at_ms,
            },
        );
    })
    .await?;

    store.remember_segment_bounds(&name, first_seq, last_seq);

    // D2: the segment object and the manifest both hold this range now —
    // publish the sealed frontier and wake acknowledgements gated on it.
    // The publish point is deliberately AFTER the manifest write: an
    // acknowledgement that completes here implies the manifest already
    // knows the segment, which tightens recovery determinism (the LIST
    // fallback of `s3-wal-pipeline` D5 remains for a manifest write that
    // crashed between the PUT and this point). `fetch_max` keeps the
    // frontier monotonic across concurrent/out-of-order seals.
    store.sealed_seq.fetch_max(last_seq, Ordering::AcqRel);
    store.seal_notify.notify_waiters();
    Ok(())
}

/// Flush the in-memory cursor watermark to the manifest (D6).
///
/// Sealed-segment reclamation runs asynchronously in `reclaim_segments` on a
/// decoupled, cancellable background task so S3 `DELETE` calls never delay
/// cursor flushes or segment sealing.
async fn flush_manifest(store: &S3Store) -> Result<(), Error> {
    // The cursor tracks the highest acknowledged sequence, clamped to
    // `max_sealed_seq`: it never passes data not yet sealed to object
    // storage, so an acked-but-unsealed entry stays replayable
    // (at-least-once, never loss). The rewind floor clamps the target
    // strictly below a poisoned sequence until the source re-acknowledges
    // through it — and, while poisoned, may LOWER an already-persisted
    // cursor: a flush that raced ahead of the rewind must be corrected or
    // the failed entry would be sealed past.
    //
    // The watermarks are read INSIDE the mutator so every ETag retry uses
    // the current values — the mutator re-runs per attempt, and a retry
    // reusing a ceiling captured before a concurrent rewind would seal the
    // poisoned sequence right back.
    write_manifest_with_etag(store, |m| {
        let acked_hwm = store.acked_hwm.load(Ordering::Acquire);
        let floor = store.rewind_floor.load(Ordering::Acquire);
        let poisoned = floor != u64::MAX;
        let ceiling = if poisoned {
            acked_hwm.min(floor.saturating_sub(1))
        } else {
            acked_hwm
        };
        let target = ceiling.min(m.max_sealed_seq);
        // Unpoisoned: monotonic (acked_hwm only shrinks via a rewind, which
        // poisons). Poisoned: clamp down to the floor.
        m.cursor = if poisoned {
            m.cursor.min(target)
        } else {
            m.cursor.max(target)
        };
    })
    .await?;

    // Reset the in-memory flush counters. This happens after the manifest write
    // so a crash between the write and the reset would replay the same entries
    // on restart — safe.
    store.cursor_pending.store(0, Ordering::Release);
    store
        .cursor_last_flush_ms
        .store(now_ms(), Ordering::Release);

    Ok(())
}

/// Maximum number of attempts the ETag-coordinated manifest writer makes
/// before surfacing the contention as an error. This covers the worst case
/// of `parallel_put.workers` (up to 8) sealing concurrently: in the fully
/// contended regime each round lets exactly one writer win, so N concurrent
/// writers need up to N attempts to all converge. Exceeding 8 almost
/// certainly indicates cross-process contention or an object-store
/// misconfiguration that retries cannot paper over.
const MANIFEST_WRITE_MAX_RETRIES: usize = 8;

/// Read the manifest object and return it together with the current ETag.
///
/// `NotFound` is treated as a fresh manifest and returns `None` for the
/// ETag — a fresh manifest has no version to match, so the first write
/// proceeds with `PutMode::Create` (if-none-exists).
async fn read_manifest_with_etag(store: &S3Store) -> Result<(Manifest, Option<String>), Error> {
    match store
        .client
        .get(&ObjectPath::from(store.manifest_key.as_str()))
        .await
    {
        Ok(r) => {
            // `GetResult::meta.e_tag` carries the object's ETag (HTTP `ETag`
            // header). Stores are inconsistent about whether the value
            // includes the surrounding quotes — AWS SDK keeps them and
            // most others don't. `object_store`'s PUT path normalizes this
            // for `If-Match` matching.
            let etag = r.meta.e_tag.clone();
            let bytes = r
                .bytes()
                .await
                .map_err(|e| Error::Process(format!("S3 GET manifest body: {}", e)))?;
            let m = Manifest::from_json(&bytes)
                .map_err(|e| Error::Process(format!("manifest JSON: {}", e)))?;
            Ok((m, etag))
        }
        Err(object_store::Error::NotFound { .. }) => Ok((
            Manifest::fresh(store_ns_node_id(store), store_ns_stream_id(store)),
            None,
        )),
        Err(e) => Err(Error::Process(format!("S3 GET manifest: {}", e))),
    }
}

/// Apply a mutator closure to the manifest under ETag-coordinated PUT
/// coordination. Each attempt re-reads the manifest, runs the mutator
/// against the freshly-read base, and PUTs the result with an `If-Match`
/// precondition. `Precondition` / `NotModified` failures (HTTP 412/304)
/// trigger a retry with a re-read base. After `MANIFEST_WRITE_MAX_RETRIES`
/// attempts the failure is surfaced as an error.
///
/// The mutator pattern is essential: it prevents the caller from composing
/// a mutated `Manifest` outside the coordination window (which would
/// silently overwrite a concurrent writer's later update). The mutator
/// receives the latest base on every attempt.
/// How `write_manifest_with_etag_if_changed_with_policy` handles object-store
/// backends that return `Error::NotImplemented` for conditional PUT (`If-Match`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum ConditionalPolicy {
    /// Fall back to unconditional `Overwrite` with a warning (preserves
    /// compatibility for seal and cursor-flush writes on local-FS backends).
    FallbackOverwrite,
    /// Refuse unconditional overwrite: segment reclamation requires conditional
    /// PUTs to reject stale writers so a concurrent seal cannot re-introduce a
    /// deleted segment into `sealed_segments`.
    RequireConditional,
}

async fn write_manifest_with_etag<F>(store: &S3Store, mut mutate: F) -> Result<(), Error>
where
    F: FnMut(&mut Manifest),
{
    write_manifest_with_etag_if_changed_with_policy(
        store,
        ConditionalPolicy::FallbackOverwrite,
        |m| {
            mutate(m);
            true
        },
    )
    .await
    .map(|_| ())
}

/// Apply a conditional mutator closure to the manifest under ETag-coordinated
/// PUT coordination. Returns `(manifest, mutated)`: if `mutate(&mut m)` returns
/// `false`, no manifest PUT is issued and the freshly-read manifest is returned
/// directly. Otherwise the serialized manifest is PUT with `If-Match` / `Create`
/// and retried on contention up to `MANIFEST_WRITE_MAX_RETRIES`.
async fn write_manifest_with_etag_if_changed_with_policy<F>(
    store: &S3Store,
    policy: ConditionalPolicy,
    mut mutate: F,
) -> Result<(Manifest, bool), Error>
where
    F: FnMut(&mut Manifest) -> bool,
{
    for attempt in 0..MANIFEST_WRITE_MAX_RETRIES {
        let (mut m, etag) = read_manifest_with_etag(store).await?;
        if !mutate(&mut m) {
            return Ok((m, false));
        }
        let bytes = m
            .to_json()
            .map_err(|e| Error::Process(format!("manifest serialize: {}", e)))?;

        // When the manifest already exists, condition the PUT on its ETag so a
        // concurrent writer's intervening update forces this one to retry. When
        // it does not yet exist (fresh bucket / first run), use `Create`
        // (if-none-exists): concurrent first-writers race, exactly one wins,
        // and the rest get `AlreadyExists` and retry against the now-existing
        // object. This closes the fresh-manifest window that `Overwrite` would
        // leave open, where N concurrent first-writers each silently clobber
        // the others' manifests.
        let mode = match etag {
            Some(e) => PutMode::Update(UpdateVersion {
                e_tag: Some(e),
                version: None,
            }),
            None => PutMode::Create,
        };
        let opts = PutOptions {
            mode,
            ..PutOptions::default()
        };

        let path = ObjectPath::from(store.manifest_key.as_str());
        let payload = PutPayload::from(Bytes::from(bytes));

        match store.client.put_opts(&path, payload.clone(), opts).await {
            Ok(_) => {
                if attempt >= 2 {
                    tracing::warn!(
                        attempt = attempt + 1,
                        "manifest write recovered after contention"
                    );
                }
                return Ok((m, true));
            }
            // `Precondition` = ETag mismatch on `Update`; `AlreadyExists` =
            // lost the first-write race on `Create`. Both mean "the manifest
            // moved underneath us; re-read and retry".
            Err(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => {
                tracing::debug!(
                    attempt = attempt + 1,
                    "manifest ETag precondition failed, re-reading base and retrying"
                );
                if attempt + 1 >= 3 {
                    tracing::warn!(
                        attempt = attempt + 1,
                        "manifest write experiencing sustained contention (>= 3 retries)"
                    );
                }
                continue;
            }
            // The backend does not implement conditional PUT (`PutMode::Update`),
            // e.g. `LocalFileSystem` or an S3-compatible store with conditional
            // writes disabled. Non-reclaim writers fall back to `Overwrite` so
            // local-FS tests and legacy setups keep working; reclamation refuses
            // unconditional overwrite so a stale seal cannot re-register a
            // deleted segment.
            Err(object_store::Error::NotImplemented { .. }) => match policy {
                ConditionalPolicy::RequireConditional => {
                    tracing::warn!(
                        "S3 WAL segment reclamation requires conditional PUT (If-Match), \
                         which this object-store backend does not implement; leaving \
                         segments intact"
                    );
                    return Err(Error::Process(
                        "manifest backend does not support conditional PUT required for safe segment reclamation"
                            .into(),
                    ));
                }
                ConditionalPolicy::FallbackOverwrite => {
                    tracing::warn!(
                        "manifest backend does not support conditional PUT; falling \
                         back to unconditional Overwrite — coordination disabled, \
                         concurrent writers may lose updates"
                    );
                    store
                        .client
                        .put_opts(&path, payload, PutOptions::default())
                        .await
                        .map_err(|e| Error::Process(format!("S3 PUT manifest: {}", e)))?;
                    return Ok((m, true));
                }
            },
            Err(e) => {
                return Err(Error::Process(format!("S3 PUT manifest: {}", e)));
            }
        }
    }
    Err(Error::Process(format!(
        "manifest write failed after {} retries (concurrent writers contending?)",
        MANIFEST_WRITE_MAX_RETRIES
    )))
}

/// Select which eligible sealed segments should be reclaimed under `cfg`.
///
/// `eligible` MUST contain only segments from `manifest.sealed_segments`
/// (never `active_segment`) whose `last_seq <= reclaim_floor`.
///
/// When `enabled` is `true` and all three caps are `None`, every eligible
/// segment is selected for immediate reclamation. When one or more caps are
/// configured, scanning newest-to-oldest stops at the first violation so the
/// retained set is always a contiguous newest suffix (no gaps).
///
/// Returns segment filenames to reclaim, ordered oldest-first.
fn select_reclaimable_segments(
    cfg: &RetentionConfig,
    eligible: &[(String, SegmentMeta)],
    now_ms: u64,
) -> Vec<String> {
    if !cfg.enabled || eligible.is_empty() {
        return Vec::new();
    }
    let mut ordered: Vec<&(String, SegmentMeta)> = eligible.iter().collect();
    ordered.sort_by_key(|(name, _)| segment_index(name));

    if cfg.max_segments.is_none() && cfg.max_age.is_none() && cfg.max_bytes.is_none() {
        return ordered.into_iter().map(|(name, _)| name.clone()).collect();
    }

    let mut kept_bytes: u64 = 0;
    let mut keep_from_idx = ordered.len();
    for (kept_count, (idx, (_, meta))) in ordered.iter().enumerate().rev().enumerate() {
        if let Some(age_cap) = cfg.max_age {
            if std::time::Duration::from_millis(now_ms.saturating_sub(meta.sealed_at_ms)) > age_cap
            {
                break;
            }
        }
        if let Some(seg_cap) = cfg.max_segments {
            if kept_count >= seg_cap {
                break;
            }
        }
        if let Some(byte_cap) = cfg.max_bytes {
            if kept_bytes.saturating_add(meta.size_bytes) > byte_cap {
                break;
            }
        }
        kept_bytes = kept_bytes.saturating_add(meta.size_bytes);
        keep_from_idx = idx;
    }

    ordered[..keep_from_idx]
        .iter()
        .map(|(name, _)| name.clone())
        .collect()
}

/// Crash-safe, best-effort, bounded two-phase segment reclamation:
///
/// 1. ETag-coordinated manifest update adopts any backfilled legacy /
///    LIST-fallback metadata and moves eligible sealed segments
///    (`last_seq <= min(manifest.cursor, reclaimable_hwm)`, never
///    `active_segment`) from `sealed_segments` into `pending_deletes`.
///    Performs zero manifest PUTs when idle.
/// 2. Best-effort cancellable object-store `DELETE` removes up to
///    `MAX_DELETES_PER_SWEEP` segments from `pending_deletes` (`NotFound` is
///    treated as idempotent success).
/// 3. ETag-coordinated manifest cleanup removes confirmed-deleted names from
///    `pending_deletes`.
async fn reclaim_segments(
    store: &S3Store,
    cancel: Option<&CancellationToken>,
) -> Result<usize, Error> {
    reclaim_segments_at(store, now_ms(), cancel).await
}

async fn reclaim_segments_at(
    store: &S3Store,
    now: u64,
    cancel: Option<&CancellationToken>,
) -> Result<usize, Error> {
    if !store.retention_cfg.enabled {
        return Ok(0);
    }
    if store.rewind_floor.load(Ordering::Acquire) != u64::MAX {
        return Ok(0);
    }
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Ok(0);
    }

    let _reclaim_guard = if let Some(stop) = cancel {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(0),
            guard = store.reclaim_lock.lock() => guard,
        }
    } else {
        store.reclaim_lock.lock().await
    };

    if store.rewind_floor.load(Ordering::Acquire) != u64::MAX {
        return Ok(0);
    }

    let backfill_snapshot = store
        .backfilled_meta
        .lock()
        .expect("backfilled_meta lock")
        .clone();

    // Phase 1: lazily adopt backfilled metadata & move eligible sealed
    // segments into `pending_deletes` before touching S3 objects. Requires
    // conditional PUT so a stale seal cannot re-register a deleted segment,
    // and races `cancel.cancelled()` so shutdown never stalls on manifest I/O.
    let phase1 = write_manifest_with_etag_if_changed_with_policy(
        store,
        ConditionalPolicy::RequireConditional,
        |m| {
            if store.rewind_floor.load(Ordering::Acquire) != u64::MAX {
                return false;
            }
            let mut changed = false;

            if !backfill_snapshot.is_empty() {
                let pending_set: HashSet<String> = m.pending_deletes.iter().cloned().collect();
                let mut sealed_set: HashSet<String> = m.sealed_segments.iter().cloned().collect();

                for (name, meta) in &backfill_snapshot {
                    if pending_set.contains(name) {
                        continue;
                    }
                    if m.active_segment.as_deref() != Some(name.as_str())
                        && !sealed_set.contains(name)
                    {
                        let install_as_active = match &m.active_segment {
                            Some(current) => segment_index(name) > segment_index(current),
                            None => true,
                        };
                        if install_as_active {
                            if let Some(prev) = m.active_segment.take() {
                                if sealed_set.insert(prev.clone()) {
                                    m.sealed_segments.push(prev);
                                }
                            }
                            m.active_segment = Some(name.clone());
                        } else if sealed_set.insert(name.clone()) {
                            m.sealed_segments.push(name.clone());
                        }
                        changed = true;
                    }
                    if !m.segment_meta.contains_key(name) {
                        m.segment_meta.insert(name.clone(), meta.clone());
                        changed = true;
                    }
                    if meta.last_seq > m.max_sealed_seq {
                        m.max_sealed_seq = meta.last_seq;
                        changed = true;
                    }
                }
            }

            let reclaim_floor = m.cursor.min(store.reclaimable_hwm.load(Ordering::Acquire));
            let eligible: Vec<(String, SegmentMeta)> = m
                .sealed_segments
                .iter()
                .filter(|name| m.active_segment.as_deref() != Some(name.as_str()))
                .filter_map(|name| {
                    let meta = m.segment_meta.get(name)?;
                    if meta.last_seq <= reclaim_floor {
                        Some((name.clone(), meta.clone()))
                    } else {
                        None
                    }
                })
                .collect();

            let to_reclaim = select_reclaimable_segments(&store.retention_cfg, &eligible, now);
            if !to_reclaim.is_empty() {
                let reclaim_set: HashSet<&str> = to_reclaim.iter().map(|s| s.as_str()).collect();
                m.sealed_segments
                    .retain(|s| !reclaim_set.contains(s.as_str()));
                let mut pending_set: HashSet<String> = m.pending_deletes.iter().cloned().collect();
                for name in &to_reclaim {
                    m.segment_meta.remove(name);
                    if pending_set.insert(name.clone()) {
                        m.pending_deletes.push(name.clone());
                    }
                }
                changed = true;
            }
            changed
        },
    );
    let (manifest, mutated) = if let Some(stop) = cancel {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(0),
            res = phase1 => res?,
        }
    } else {
        phase1.await?
    };

    if !backfill_snapshot.is_empty() {
        let pending_set: HashSet<&str> = manifest
            .pending_deletes
            .iter()
            .map(String::as_str)
            .collect();
        let mut backfilled = store.backfilled_meta.lock().expect("backfilled_meta lock");
        for key in backfill_snapshot.keys() {
            if mutated
                || pending_set.contains(key.as_str())
                || manifest.segment_meta.contains_key(key)
            {
                backfilled.remove(key);
            }
        }
    }

    if manifest.pending_deletes.is_empty() {
        return Ok(0);
    }

    // Phase 2: best-effort, bounded, cancellable S3 object deletions.
    let candidates: Vec<String> = manifest
        .pending_deletes
        .iter()
        .take(MAX_DELETES_PER_SWEEP)
        .cloned()
        .collect();
    let mut confirmed_deleted: Vec<String> = Vec::new();
    let mut failed_deleted: Vec<String> = Vec::new();
    let mut cancelled = false;

    for seg_name in candidates {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            cancelled = true;
            break;
        }
        if store.rewind_floor.load(Ordering::Acquire) != u64::MAX {
            break;
        }
        let key = ObjectPath::from(format!("{}/{}", store.segments_prefix, seg_name).as_str());
        let delete_res = if let Some(stop) = cancel {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    cancelled = true;
                    break;
                }
                res = store.client.delete(&key) => res,
            }
        } else {
            store.client.delete(&key).await
        };

        match delete_res {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                if let Some(index) = segment_index_of(&seg_name) {
                    store
                        .segment_ranges
                        .lock()
                        .expect("segment range cache")
                        .remove(&index);
                }
                confirmed_deleted.push(seg_name);
            }
            Err(e) => {
                tracing::warn!(
                    segment = %seg_name,
                    error = %e,
                    "S3 WAL segment delete failed; rotating to tail of pending_deletes for retry"
                );
                failed_deleted.push(seg_name);
            }
        }
    }

    // Phase 3: clear confirmed deletions from `pending_deletes` and rotate
    // failed names to the tail so a failing prefix of 64 objects cannot starve
    // healthy objects queued behind them.
    if (!confirmed_deleted.is_empty() || !failed_deleted.is_empty()) && !cancelled {
        let confirmed_set: HashSet<String> = confirmed_deleted.iter().cloned().collect();
        let failed_set: HashSet<String> = failed_deleted.iter().cloned().collect();
        let phase3 = write_manifest_with_etag_if_changed_with_policy(
            store,
            ConditionalPolicy::RequireConditional,
            |m| {
                let original = m.pending_deletes.clone();
                let mut rotated_tail = Vec::new();
                m.pending_deletes.retain(|s| {
                    if confirmed_set.contains(s) {
                        return false;
                    }
                    if failed_set.contains(s) {
                        rotated_tail.push(s.clone());
                        return false;
                    }
                    true
                });
                m.pending_deletes.extend(rotated_tail);
                m.pending_deletes != original
            },
        );
        if let Some(stop) = cancel {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(confirmed_deleted.len()),
                res = phase3 => { let _ = res?; }
            }
        } else {
            let _ = phase3.await?;
        }
        if !confirmed_deleted.is_empty() {
            tracing::debug!(
                reclaimed = confirmed_deleted.len(),
                "S3 WAL reclaimed sealed segments"
            );
        }
    }

    Ok(confirmed_deleted.len())
}

fn spawn_flusher(store: Arc<S3Store>) -> FlusherHandle {
    let stop = CancellationToken::new();
    let stop_seal = stop.clone();
    let stop_reclaim = stop.clone();
    let join = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("flusher runtime");
        rt.block_on(async move {
            let seal_interval = store.segment_cfg.flush_interval;
            let reclaim_interval = seal_interval.max(std::time::Duration::from_secs(1));

            let seal_store = store.clone();
            let seal_loop = async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_seal.cancelled() => break,
                        _ = tokio::time::sleep(seal_interval) => {
                            let _ = seal_active_segment(&seal_store).await;
                            let _ = flush_manifest(&seal_store).await;
                        }
                    }
                }
            };

            let reclaim_store = store;
            let reclaim_loop = async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_reclaim.cancelled() => break,
                        _ = tokio::time::sleep(reclaim_interval) => {
                            tokio::select! {
                                biased;
                                _ = stop_reclaim.cancelled() => break,
                                res = reclaim_segments(&reclaim_store, Some(&stop_reclaim)) => {
                                    if let Err(e) = res {
                                        tracing::warn!(error = %e, "S3 WAL segment reclaim sweep failed");
                                    }
                                }
                            }
                        }
                    }
                }
            };

            tokio::join!(seal_loop, reclaim_loop);
        });
    });
    FlusherHandle { stop, join }
}

/// Builder for the `object_store` WAL backend.
pub(crate) struct S3WalStoreBuilder;

impl WalStoreBuilder for S3WalStoreBuilder {
    fn build(&self, cfg: &WalConfig) -> Result<Arc<dyn WalStore>, Error> {
        S3Store::build(cfg).map(|s| s as Arc<dyn WalStore>)
    }

    fn kind(&self) -> &'static str {
        "object_store"
    }
}

/// Public init: register the `object_store` builder. Idempotent — repeated
/// calls hit the duplicate check in `register_wal_store_builder`.
pub(crate) fn register() -> Result<(), Error> {
    arkflow_core::wal::register_wal_store_builder("object_store", Arc::new(S3WalStoreBuilder))
}

#[cfg(test)]
mod tests;
