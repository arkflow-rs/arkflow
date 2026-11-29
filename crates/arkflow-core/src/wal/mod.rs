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

//! Write-ahead log (WAL) for durable input ingestion.
//!
//! Each message read from an input is persisted (`append`) and assigned a
//! monotonically increasing sequence number before it enters the pipeline.
//! The committed cursor is advanced (`advance`) only after the downstream
//! output confirms the write, so a crash between `append` and `advance` leaves
//! the entry in the WAL and it is replayed on recovery (`read_after_cursor`).
//!
//! `Wal` owns the batching layer (`pending`, flusher task, cursor atomic,
//! per-entry / group-commit / periodic policy). Storage is delegated to a
//! pluggable [`WalStore`] backend. The default backend (registered in this
//! crate) is an embedded `redb` database. The `s3` backend is provided by
//! `arkflow-plugin` and is opt-in via `backend: s3`. Per-entry writes commit
//! (and fsync) a transaction per append. `group-commit` and `periodic` policies
//! coalesce concurrent appends into shared transactions to amortize the
//! fsync / PUT cost. Callers that hand an appended record to the pipeline
//! flush it before returning the record; the background flusher remains useful
//! for callers that explicitly stage writes.

pub mod config;
pub mod store;

pub use config::WalBackend;
pub use store::{build_wal_store, register_wal_store_builder, WalStore, WalStoreBuilder};

use crate::wal::store::serialize;
use crate::{Error, MessageBatchRef};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Sync (fsync) policy for appends.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum SyncPolicy {
    /// Commit (fsync) a transaction on every append. Fully durable; slowest.
    /// Not supported on remote backends (one PUT per message is not viable).
    PerEntry,
    /// Coalesce concurrent appends into shared transactions flushed as soon as
    /// pending data is available.
    #[default]
    GroupCommit,
    /// Flush pending appends on a fixed interval.
    Periodic(Duration),
}

fn default_enabled() -> bool {
    true
}

fn default_path() -> String {
    String::new()
}

/// Configuration for a durable ingest WAL.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalConfig {
    /// Whether durability is active for the stream. Defaults to `true` so that
    /// adding a `durability:` section enables it; set `false` to disable
    /// without removing the section. A stream with no `durability:` section at
    /// all is not durable (today's in-memory behavior).
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Directory in which to store the WAL database file. Used by the local
    /// (`redb`) backend only; ignored when `backend` is set to a non-local
    /// kind.
    #[serde(default = "default_path")]
    pub path: String,
    #[serde(default)]
    pub sync: SyncPolicy,
    /// Storage backend selection. `None` (legacy default) is treated as
    /// `Some(Local { path, sync })` so old configs keep working unchanged.
    #[serde(default)]
    pub backend: Option<WalBackend>,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            path: String::new(),
            sync: SyncPolicy::default(),
            backend: None,
        }
    }
}

impl WalConfig {
    /// Build a local-backed `WalConfig` (used by tests and by stream
    /// construction code that doesn't go through YAML).
    pub fn local(enabled: bool, path: String, sync: SyncPolicy) -> Self {
        Self {
            enabled,
            path,
            sync,
            backend: None,
        }
    }

    /// Validate this config at load time. Returns `Err` when a backend-
    /// specific combination is forbidden (D8: `sync: per_entry` is not
    /// viable on the object-store backend because it would mean one PUT
    /// per message) or when required fields are missing (D2: `node_id`
    /// and `stream_id` are non-empty).
    ///
    /// Called from `Wal::open` before the builder is invoked, so a bad
    /// config surfaces as a `Config` error rather than a runtime panic.
    pub fn validate(&self) -> Result<(), Error> {
        match &self.backend {
            None | Some(WalBackend::Local { .. }) => Ok(()),
            Some(WalBackend::ObjectStore(o)) => {
                if o.node_id.trim().is_empty() {
                    return Err(Error::Config(
                        "durability.backend.object_store: node_id is required \
                         and must be non-empty (D2: the id names the WAL \
                         namespace inside the bucket and must survive \
                         restarts)"
                            .into(),
                    ));
                }
                if o.stream_id.trim().is_empty() {
                    return Err(Error::Config(
                        "durability.backend.object_store: stream_id is required \
                         and must be non-empty"
                            .into(),
                    ));
                }
                if o.s3.bucket.trim().is_empty() {
                    return Err(Error::Config(
                        "durability.backend.object_store.s3.bucket is required".into(),
                    ));
                }
                if matches!(o.sync, SyncPolicy::PerEntry) {
                    return Err(Error::Config(
                        "durability.backend.object_store: sync: per_entry is \
                         not supported (one PUT per message is not viable; \
                         use group_commit or periodic; see D8)"
                            .into(),
                    ));
                }
                // Parallel PUT workers validation (task 3.12)
                if o.parallel_put.workers == 0 {
                    return Err(Error::Config(
                        "durability.backend.object_store.parallel_put.workers \
                         must be positive (1-8)"
                            .into(),
                    ));
                }
                if o.parallel_put.workers > 8 {
                    return Err(Error::Config(format!(
                        "durability.backend.object_store.parallel_put.workers \
                         {} is out of range (1-8)",
                        o.parallel_put.workers
                    )));
                }
                // Compression level validation (task 5.4)
                match &o.compression {
                    crate::wal::config::CompressionConfig::Zstd { level } => {
                        if !(0..=22).contains(level) {
                            return Err(Error::Config(format!(
                                "durability.backend.object_store.compression.zstd.level \
                                 {} is out of range (0-22)",
                                level
                            )));
                        }
                    }
                    crate::wal::config::CompressionConfig::Lz4 { level } => {
                        if !(1..=16).contains(level) {
                            return Err(Error::Config(format!(
                                "durability.backend.object_store.compression.lz4.level \
                                 {} is out of range (1-16)",
                                level
                            )));
                        }
                    }
                    crate::wal::config::CompressionConfig::None => {}
                }
                if let Some(max_age) = o.retention.max_age {
                    if max_age.is_zero() {
                        return Err(Error::Config(
                            "durability.backend.object_store.retention.max_age \
                             must be greater than zero (use max_segments: 0 for immediate reclaim)"
                                .into(),
                        ));
                    }
                }
                let effective_flush = if o.segment_tuning.strategy
                    != crate::wal::config::SegmentStrategy::Balanced
                    || o.segment_tuning.max_entries.is_some()
                    || o.segment_tuning.max_bytes.is_some()
                    || o.segment_tuning.flush_interval.is_some()
                {
                    o.segment_tuning.resolve().flush_interval
                } else {
                    o.segment.flush_interval
                };
                for interval in [effective_flush, o.segment.flush_interval] {
                    if interval
                        .checked_mul(4)
                        .and_then(|d| d.checked_add(Duration::from_secs(5)))
                        .is_none()
                    {
                        return Err(Error::Config(
                            "durability.backend.object_store segment flush_interval is too large \
                             and overflows the seal-wait deadline calculation (4 * interval + 5s)"
                                .into(),
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    /// The local-path when this config resolves to the local backend.
    /// Returns `None` if the selected backend is not `local`.
    pub fn local_path(&self) -> Option<&str> {
        match &self.backend {
            None => Some(&self.path),
            Some(WalBackend::Local { path, .. }) => Some(path),
            Some(_) => None,
        }
    }

    /// The sync policy that applies to this config. The `Local` variant
    /// carries its own; for `ObjectStore` the policy lives on the variant
    /// itself; for the legacy flat shape it's the top-level `sync` field.
    pub fn effective_sync(&self) -> &SyncPolicy {
        match &self.backend {
            None => &self.sync,
            Some(WalBackend::Local { sync, .. }) => sync,
            Some(WalBackend::ObjectStore(o)) => &o.sync,
        }
    }

    /// Backend kind name. Defaults to `"local"` so legacy configs (no
    /// `backend:`) dispatch through the local builder.
    pub fn backend_kind(&self) -> &'static str {
        match &self.backend {
            None => "local",
            Some(b) => b.kind(),
        }
    }
}

/// A durable write-ahead log for input messages.
///
/// `Wal` is a coordinator: it stages appends into `pending`, drains them as a
/// `Vec<(u64, Vec<u8>)>` to `store.append_batch`, and delegates cursor
/// advancement and recovery reads to the store. Storage is owned by the
/// pluggable [`WalStore`].
pub struct Wal {
    /// Pluggable storage backend. `RedbStore` for local; `S3Store` (or
    /// equivalent) for S3-compatible object storage.
    store: Arc<dyn WalStore>,
    /// Contiguous source-delivery acknowledgement frontier. WAL sequence N
    /// maps to the exclusive next offset N+1 in this topic-less partition.
    frontier: Arc<crate::executor::commit::CommitFrontier>,
    /// Keeps the underlying source acknowledgements for out-of-order WAL
    /// completions until every earlier sequence has completed too.  An entry
    /// is processed only by the caller that owns that sequence; a gap-closing
    /// acknowledgement must never drain a later entry on its behalf.
    acknowledgements: Mutex<BTreeMap<u64, PendingWalAck>>,
    /// Active or failed committed-sequence compensations (`Wal::undo_ack`).
    /// Kept separate from `acknowledgements` so an in-flight undo blocks both
    /// concurrent `ack(seq)` and `ack(seq + 1)` without causing `ack(seq)` to
    /// mistake undo's removal for a completed acknowledgement, and stays intact
    /// even if the `undo` future is dropped mid-compensation.
    undo_reservations: Arc<std::sync::Mutex<BTreeMap<u64, UndoReservationState>>>,
    /// Next sequence number to assign. Append is single-threaded (the input
    /// worker), but an atomic keeps it race-free regardless.
    next_seq: AtomicU64,
    /// Sequences returned by failed per-entry appends, handed out again
    /// before the counter advances. A plain `fetch_sub` on `next_seq` would
    /// re-issue a sequence already assigned to a concurrent reserver; the
    /// free list keeps every sequence assigned at most once. Failure is a
    /// rare path, so the list stays bounded by the in-flight append count.
    returned_seqs: std::sync::Mutex<Vec<u64>>,
    /// Close drain window in milliseconds; kept mutable so tests can shrink
    /// it without waiting the production window.
    ack_drain_window_ms: AtomicU64,
    /// Park lease in milliseconds for acknowledgements parked behind a
    /// lower sequence while the WAL is open
    /// ([`WAL_ACK_PARK_TIMEOUT`]); kept mutable so tests can shrink it
    /// without waiting the production lease.
    ack_park_timeout_ms: AtomicU64,
    policy: SyncPolicy,
    // --- staging for group-commit / periodic ---
    pending: Mutex<Vec<(u64, Vec<u8>)>>,
    pending_notify: Notify,
    /// Serialize background and explicit flushes.  Without this guard an
    /// explicit read-side flush could observe an empty pending queue while a
    /// background flusher had already taken the batch but was still writing
    /// it, violating the durable-before-read boundary.
    flush_lock: tokio::sync::Mutex<()>,
    /// Wakes acknowledgements that are waiting for an earlier WAL sequence
    /// to finish its source-side commit and cursor advance.
    ack_notify: Arc<Notify>,
    close: CancellationToken,
    flusher: Mutex<Option<JoinHandle<()>>>,
    // --- flusher failure visibility (D3 of fix-object-store-wal-loss-window) ---
    /// Total flush failures counted on the background flusher's wake path;
    /// exposed through [`Wal::flush_failures`] for status reporting.
    ///
    /// Shared by handle with the metrics snapshot: the counter outlives the
    /// WAL on purpose, so a Stream that stopped after failing does not make
    /// its still-exported series drop back to zero. Sharing the counter (not
    /// the `Wal`) keeps the store's exclusive lock bound to the WAL lifetime.
    flush_failures: Arc<AtomicU64>,
    /// Consecutive wake-path flush failures; any success resets them.
    /// Reaching [`WAL_FLUSH_ESCALATION_THRESHOLD`] escalates the log level.
    flush_failures_consecutive: AtomicU64,
    /// Timestamp (ms since the UNIX epoch) of the last flush-failure log
    /// line; rate-limits warn/error output to one line per
    /// [`WAL_FLUSH_LOG_INTERVAL`].
    flush_failure_last_log_ms: AtomicU64,
    /// Test override for the seal-wait timeout (0 = derive from the sync
    /// policy), so the timeout and close paths are exercisable without
    /// waiting the production bound.
    seal_wait_timeout_ms: AtomicU64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UndoStage {
    /// Run `inner.undo()`, then `rewind_cursor`, then `frontier.rewind_position`.
    SourceAndStore,
    /// `inner.undo()` already succeeded; resume with `rewind_cursor` and `frontier.rewind_position`.
    StoreAndFrontier,
    /// `inner.undo()` and `rewind_cursor` already succeeded; resume with `frontier.rewind_position`.
    FrontierOnly,
}

#[derive(Clone)]
enum UndoReservationState {
    InFlight,
    Failed { stage: UndoStage, error: String },
}

struct PendingWalAck {
    ack: Arc<dyn crate::input::Ack>,
    in_flight: bool,
    /// The source-side commit failed after this sequence became the cursor
    /// frontier. Keep the failed sequence registered as a fence so later
    /// acknowledgements fail promptly instead of waiting forever for a
    /// sequence that will not advance until its caller retries.
    last_error: Option<String>,
}

/// How long a parked WAL acknowledgement keeps waiting for an earlier
/// in-flight delivery to settle after a close request fires, before the
/// pending-error path takes over (recovery replays unsettled entries).
const WAL_ACK_DRAIN_WINDOW: Duration = Duration::from_secs(30);

/// Upper bound for a parked WAL acknowledgement waiting for a lower
/// sequence to settle while the WAL is still open (fix-ack-stall-modes).
/// Without this lease, a gap owner that died silently — its caller dropped
/// after an upstream swallowed error, no `last_error` fence written — left
/// parked callers waiting forever: a stream with no errors, no progress,
/// and one unbounded `acknowledgements` entry per parked sequence. The
/// lease turns that silent stall into an explicit periodic error handed to
/// the parked caller; it deliberately writes NO `last_error` fence, so a
/// merely-slow gap owner is never fenced and a settle inside the lease
/// proceeds with zero added latency.
///
/// Must stay above the stall-free bound of [`Wal::seal_wait_timeout`]
/// (`seal_interval()` → `4·interval + 5s`; the 10s aggressive preset →
/// 45s): 60s > 45s keeps the lease from firing while the store is merely
/// sealing slowly. Also far above normal source commits (ms–s) and far
/// below the checkpoint round timeout (10 minutes). Tests override it
/// through [`Wal::override_ack_park_timeout_for_tests`].
const WAL_ACK_PARK_TIMEOUT: Duration = Duration::from_secs(60);

/// Rate limit for background-flush failure logs (warn and the escalated
/// error): one line per interval, mirroring the `WARN_INTERVAL` convention
/// of `executor::event_time_gate`.
const WAL_FLUSH_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Pause after a failed group-commit flush before retrying the restored
/// batch, so a persistently failing backend cannot spin the flusher.
const WAL_FLUSH_RETRY_BACKOFF_MS: u64 = 100;

/// Consecutive wake-path flush failures before the log escalates to error
/// level. Roughly one `flush_interval`'s worth of failed cycles separates
/// "retrying after a transient error" from "the flusher is not making
/// progress" (object-store defaults: 1s balanced, 10s throughput).
const WAL_FLUSH_ESCALATION_THRESHOLD: u64 = 8;

/// Poll fallback for the seal wait when a backend reports a sealed frontier
/// without a seal notifier. None of the built-in backends do this; the
/// fallback keeps a third-party store from turning the bounded wait into a
/// busy loop.
const WAL_SEAL_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Fallback bound for the seal wait when the store reports no sealing
/// cadence of its own (third-party backends): three "aggressive"
/// object-store flush intervals (10s each) plus headroom for one PUT
/// retry. The wait is progress-based, so this only trips on a store that
/// stops sealing entirely.
const WAL_SEAL_WAIT_FALLBACK_BOUND: Duration = Duration::from_secs(30);

async fn call_wal_store<T, F>(store: &Arc<dyn WalStore>, f: F) -> Result<T, Error>
where
    T: Send + 'static,
    F: FnOnce(&Arc<dyn WalStore>) -> Result<T, Error> + Send + 'static,
{
    if store.kind() != "object_store" {
        return f(store);
    }
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || f(&store))
        .await
        .map_err(|e| Error::Process(format!("WAL store task failed: {e}")))?
}

impl Wal {
    /// Open (or create) a WAL.
    ///
    /// Dispatches to the registered `WalStoreBuilder` for `config.backend_kind()`.
    /// For legacy configs with `backend == None`, the local `redb` builder is
    /// used. To use a plugin-provided backend (e.g. S3), register the builder
    /// before calling this function.
    ///
    /// Synchronous: the registry and the local builder are synchronous. The
    /// S3 builder (plugin) constructs a client synchronously inside its
    /// `build()` and only defers network I/O to `append_batch`/`close`.
    pub fn open(config: &WalConfig) -> Result<Arc<Self>, Error> {
        config.validate()?;
        let store = build_wal_store(config)?;
        // Derive next_seq from the store. The default `next_seq_hint()` uses
        // `cursor() + 1`, which under-counts for local redb after a restart
        // where the cursor advanced past the tail of the table; `RedbStore`
        // overrides it to use `max_seq() + 1`. S3 (and any future remote
        // backend) keeps the default, since the segment index already covers
        // every written entry and the recovery `LIST` fallback re-discovers
        // them on startup.
        let mut next_seq = store.next_seq_hint().max(1);
        // Backends whose default hint is only `cursor + 1` may hold persisted
        // but unacknowledged entries above it. Scan the backlog once at open
        // and raise the allocator so a reused sequence cannot collide.
        if !store.next_seq_hint_is_exact() {
            if let Ok(entries) = store.read_after_cursor() {
                if let Some(max) = entries.iter().map(|(seq, _)| *seq).max() {
                    next_seq = next_seq.max(max.saturating_add(1));
                }
            }
        }
        Self::open_with_store(config, store, next_seq)
    }

    /// Open a WAL backed by a caller-provided [`WalStore`] with an explicit
    /// `next_seq`. Used by plugins when their store has a more precise
    /// "next sequence" derivation than `cursor() + 1`.
    pub fn open_with_store(
        config: &WalConfig,
        store: Arc<dyn WalStore>,
        next_seq: u64,
    ) -> Result<Arc<Self>, Error> {
        let sync_policy = config.effective_sync().clone();

        let frontier = Arc::new(crate::executor::commit::CommitFrontier::new());
        frontier.seed(&[crate::checkpoint::SourcePosition::for_partition(
            0,
            store.cursor().saturating_add(1),
        )]);
        let wal = Arc::new(Self {
            store,
            frontier,
            acknowledgements: Mutex::new(BTreeMap::new()),
            undo_reservations: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            next_seq: AtomicU64::new(next_seq),
            returned_seqs: std::sync::Mutex::new(Vec::new()),
            ack_drain_window_ms: AtomicU64::new(WAL_ACK_DRAIN_WINDOW.as_millis() as u64),
            ack_park_timeout_ms: AtomicU64::new(WAL_ACK_PARK_TIMEOUT.as_millis() as u64),
            policy: sync_policy,
            pending: Mutex::new(Vec::new()),
            pending_notify: Notify::new(),
            flush_lock: tokio::sync::Mutex::new(()),
            ack_notify: Arc::new(Notify::new()),
            close: CancellationToken::new(),
            flusher: Mutex::new(None),
            flush_failures: Arc::new(AtomicU64::new(0)),
            flush_failures_consecutive: AtomicU64::new(0),
            flush_failure_last_log_ms: AtomicU64::new(0),
            seal_wait_timeout_ms: AtomicU64::new(0),
        });

        match &wal.policy {
            SyncPolicy::PerEntry => {}
            SyncPolicy::GroupCommit | SyncPolicy::Periodic(_) => {
                let handle = Self::spawn_flusher(wal.clone());
                *wal.flusher.try_lock().unwrap() = Some(handle);
            }
        }

        Ok(wal)
    }

    fn spawn_flusher(wal: Arc<Wal>) -> JoinHandle<()> {
        tokio::spawn(async move {
            let interval = match &wal.policy {
                SyncPolicy::Periodic(d) => Some(*d),
                _ => None,
            };
            loop {
                let wait = async {
                    if let Some(d) = interval {
                        tokio::time::sleep(d).await;
                    } else {
                        wal.pending_notify.notified().await;
                    }
                };
                tokio::select! {
                    biased;
                    _ = wal.close.cancelled() => {
                        // Shutdown branch: `close()` re-surfaces this final
                        // flush's result, so no counting or logging here.
                        let _ = wal.flush_pending().await;
                        break;
                    }
                    _ = wait => {
                        // Wake branch: a failure here is not silently
                        // swallowed — it is counted (and rate-limit logged,
                        // escalating on sustained failure) so "retrying"
                        // stays distinguishable from "broken" (D3). The
                        // batch itself was restored by `flush_locked` and
                        // remains retryable.
                        match wal.flush_pending().await {
                            Ok(()) => wal.note_flush_success(),
                            Err(error) => {
                                wal.note_flush_failure(&error);
                                // The restored batch is re-notified immediately;
                                // without a pause a persistently failing
                                // backend spins this loop at full CPU.
                                tokio::time::sleep(std::time::Duration::from_millis(
                                    WAL_FLUSH_RETRY_BACKOFF_MS,
                                ))
                                .await;
                            }
                        }
                    }
                }
            }
        })
    }

    /// Drive one blocking store call safely for the active backend.
    ///
    /// The object-store backend executes real network I/O (S3 PUT/GET) and
    /// parks on its private runtime via `block_on`; running that on an async
    /// worker thread blocks the executor and panics with "cannot start a
    /// runtime from within a runtime". The blocking pool has neither
    /// problem. The local embedded backend stays on the caller's thread:
    /// redb's fcntl flock can deadlock against the blocking pool when the
    /// close path contends on the database file (see `append`), and its
    /// commit latency is µs–ms.
    async fn call_store<T, F>(&self, f: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&Arc<dyn WalStore>) -> Result<T, Error> + Send + 'static,
    {
        call_wal_store(&self.store, f).await
    }

    /// Persist a message and return its assigned sequence number.
    ///
    /// `per-entry` commits (fsyncs) before returning — fully durable. `group-
    /// commit` and `periodic` stage the entry; callers that need a durable
    /// hand-off should call [`Wal::flush`] before publishing the record to the
    /// pipeline. The background flusher still batches explicitly staged
    /// appends.
    ///
    /// The store's blocking calls (redb `commit`, S3 `PUT`) are wrapped in
    /// [`Wal::call_store`]: the local backend stays inline on the caller's
    /// thread (redb's flock must not contend with the blocking pool), while
    /// the object-store backend is driven on the blocking pool.
    pub async fn append(&self, msg: &MessageBatchRef) -> Result<u64, Error> {
        // Serialize BEFORE reserving a sequence: a serialization error must
        // not consume one (the gap would park every later acknowledgement).
        let bytes = serialize(msg)?;

        match &self.policy {
            SyncPolicy::PerEntry => {
                // Local backend's `commit` is briefly blocking (~µs–ms) and
                // stays inline (see `call_store` for why redb must not touch
                // the blocking pool); the object-store backend is driven on
                // the blocking pool by `call_store`.
                // A returned sequence is re-issued before the counter
                // advances: a failed append must not leave a permanently
                // missing sequence — the gap would park every later
                // acknowledgement in the retry loop.
                let seq = self
                    .returned_seqs
                    .lock()
                    .expect("returned-sequence free list")
                    .pop()
                    .unwrap_or_else(|| self.next_seq.fetch_add(1, Ordering::AcqRel));
                self.call_store(move |store| store.append_batch(vec![(seq, bytes)]))
                    .await
                    .inspect_err(|_| {
                        self.returned_seqs
                            .lock()
                            .expect("returned-sequence free list")
                            .push(seq);
                    })?;
                Ok(seq)
            }
            SyncPolicy::GroupCommit | SyncPolicy::Periodic(_) => {
                // Reserve the sequence only AFTER the staging lock is held:
                // a read cancelled while waiting here would otherwise leave
                // a reserved sequence that is never staged (a permanent ack
                // gap). Past the lock there is no await before the push.
                let mut pending = self.pending.lock().await;
                let seq = self.next_seq.fetch_add(1, Ordering::AcqRel);
                pending.push((seq, bytes));
                drop(pending);
                self.pending_notify.notify_one();
                Ok(seq)
            }
        }
    }

    /// Bytes this WAL is buffering but cannot yet confirm durable. Admission
    /// control uses it to apply backpressure (wait for the flusher) instead
    /// of buffering without bound while a backend keeps failing to seal.
    pub async fn retained_bytes(&self) -> Result<u64, Error> {
        self.call_store(|store| Ok(store.retained_bytes())).await
    }

    /// Advance the committed cursor to `seq` (monotonic). Called by the ack
    /// path only after the downstream output confirms the write. Direct users
    /// of this compatibility method also get the same contiguous frontier
    /// semantics; source-side ack objects use [`Wal::acknowledge`].
    pub async fn advance(&self, seq: u64) -> Result<(), Error> {
        let _guard = self.acknowledgements.lock().await;
        self.frontier
            .acknowledge(&crate::checkpoint::SourcePosition::for_partition(
                0,
                seq.saturating_add(1),
            ));
        let target = self
            .frontier
            .next_offset_of(None, 0)
            .unwrap_or_default()
            .saturating_sub(1);
        let current = self.call_store(|store| Ok(store.cursor())).await?;
        if target > current {
            // Cursor advancement only. Reclaiming here would delete entries
            // this path has no wrapped source commit for, and the trait's
            // contract keeps every entry above the reclaim floor replayable for
            // a cursor compensation — so only `acknowledge`, after the wrapped
            // source commit succeeds, marks a sequence committed.
            self.call_store(move |store| store.advance_cursor(target))
                .await?;
            self.ack_notify.notify_waiters();
        }
        Ok(())
    }

    /// Complete one WAL delivery. Every sequence is processed by its own
    /// caller, strictly after all earlier registered sequences have finished.
    /// The WAL cursor is advanced before the wrapped source acknowledgement so
    /// the two durable cursors follow the documented commit ordering. If the
    /// source-side commit fails, the cursor is compensated, the entry stays
    /// retryable, and nothing is reclaimed — entries below the committed floor
    /// are removed only once their source commit has succeeded. No later
    /// sequence is allowed to run while this one is in-flight.
    async fn acknowledge(&self, seq: u64, inner: Arc<dyn crate::input::Ack>) -> Result<(), Error> {
        {
            let mut acknowledgements = self.acknowledgements.lock().await;
            acknowledgements.entry(seq).or_insert(PendingWalAck {
                ack: inner,
                in_flight: false,
                last_error: None,
            });
        }

        // Seal gating (D1 of fix-object-store-wal-loss-window): backends
        // that seal asynchronously (the object-store backend PUTs segment
        // objects from a background flusher) do NOT make an appended entry
        // durable when `flush` returns — only when it is sealed. The
        // source-side commit is the point of no return for redelivery, so
        // it may run only after this entry is contained in a sealed
        // segment: "acknowledged" always implies "sealed", which turns the
        // former crash-loss window into a bounded replay window (entries
        // are redelivered by their source on restart, never lost).
        // Backends whose `sealed_seq()` is `None` (local redb: the flush
        // IS the durable commit) skip the gate with zero behavior change.
        // A timeout or close during the wait fails through the same fence
        // as a source-commit failure below: the entry stays registered and
        // retryable, and recovery replays it.
        if self.store.sealed_seq().is_some() {
            if let Err(error) = self.wait_for_sealed(seq).await {
                if let Some(entry) = self.acknowledgements.lock().await.get_mut(&seq) {
                    entry.last_error = Some(error.to_string());
                }
                self.ack_notify.notify_waiters();
                return Err(error);
            }
        }

        loop {
            // Pinned once per iteration so the parked branch can keep polling
            // the same future across both stages of the close drain window.
            // Enabled before the lock acquisition below: a settle that runs
            // `notify_waiters` between the pin and the first poll must not be
            // missed (the same lost-wakeup window `wait_for_sealed` guards
            // against); a spurious wake only re-runs the state check.
            let mut notified = std::pin::pin!(self.ack_notify.notified());
            let _ = notified.as_mut().enable();
            let work = {
                let mut acknowledgements = self.acknowledgements.lock().await;
                let first_seq = acknowledgements.keys().next().copied();
                let blocked_error = if first_seq != Some(seq) {
                    acknowledgements
                        .values()
                        .next()
                        .and_then(|entry| entry.last_error.clone())
                } else {
                    None
                };
                let Some(entry) = acknowledgements.get_mut(&seq) else {
                    // Another concurrent caller for the same sequence may
                    // have completed it. Its success is shared.
                    return Ok(());
                };

                // A later delivery must not inherit the result of an earlier
                // delivery's source failure. Return a retryable error to the
                // later caller while preserving both entries so the earlier
                // caller can retry and the later caller can retry afterwards.
                if let Some(error) = blocked_error {
                    return Err(Error::Process(format!(
                        "WAL acknowledgement is blocked by an earlier source failure: {error}"
                    )));
                }

                // Do not let an acknowledgement of `seq` or any later sequence
                // proceed while an undo compensation at `<= seq` is in-flight
                // or left an unresolved failure.
                let blocking_undo = {
                    let undos = self
                        .undo_reservations
                        .lock()
                        .expect("undo_reservations lock");
                    undos
                        .iter()
                        .find(|(&u_seq, _)| u_seq <= seq)
                        .map(|(&u_seq, state)| (u_seq, state.clone()))
                };
                if let Some((u_seq, UndoReservationState::Failed { error, .. })) = blocking_undo {
                    if u_seq < seq {
                        return Err(Error::Process(format!(
                            "WAL acknowledgement is blocked by an earlier source undo failure: {error}"
                        )));
                    } else {
                        return Err(Error::Process(format!(
                            "WAL sequence {seq} has an unresolved undo failure: {error}"
                        )));
                    }
                }

                // Only the lowest outstanding sequence may run. This remains
                // true even after the WAL cursor has been advanced before
                // its source-side acknowledgement: later callers must not
                // overtake an in-flight earlier source commit or an in-flight
                // undo at `<= seq`.
                let cursor = self.call_store(|store| Ok(store.cursor())).await?;
                if blocking_undo.is_some()
                    || first_seq != Some(seq)
                    || entry.in_flight
                    // A caller may acknowledge a later WAL sequence before
                    // the earlier delivery has even reached its sink. Keep
                    // that acknowledgement parked until the missing
                    // sequence is registered and committed; otherwise the
                    // source cursor would skip the gap.
                    || (cursor < seq && cursor.saturating_add(1) != seq)
                {
                    None
                } else {
                    // This is a retry of the lowest failed sequence. Clear
                    // the fence only for the attempt that is about to run;
                    // another caller for a later sequence remains parked.
                    entry.last_error = None;
                    let cursor_advanced = if cursor < seq {
                        self.call_store(move |store| store.advance_cursor(seq))
                            .await?;
                        true
                    } else {
                        false
                    };
                    entry.in_flight = true;
                    Some((entry.ack.clone(), cursor_advanced))
                }
            };

            match work {
                Some((ack, cursor_advanced)) => {
                    if let Err(error) = ack.ack().await {
                        let compensation = if cursor_advanced {
                            let rewind_to = seq.saturating_sub(1);
                            self.call_store(move |store| store.rewind_cursor(rewind_to))
                                .await
                                .err()
                        } else {
                            None
                        };
                        if let Some(entry) = self.acknowledgements.lock().await.get_mut(&seq) {
                            entry.in_flight = false;
                            entry.last_error = Some(error.to_string());
                        }
                        self.ack_notify.notify_waiters();
                        return match compensation {
                            Some(compensation) => Err(Error::Process(format!(
                                "WAL source acknowledgement failed: {error}; cursor compensation failed: {compensation}"
                            ))),
                            None => Err(error),
                        };
                    }
                    self.acknowledgements.lock().await.remove(&seq);
                    // The wrapped source commit succeeded, so every entry below
                    // this sequence is past both acknowledgement watermarks and
                    // can be reclaimed. A reclamation failure costs disk space,
                    // not correctness — the acknowledgement itself stands — so
                    // it is reported and not propagated.
                    if let Err(error) = self
                        .call_store(move |store| store.mark_committed(seq))
                        .await
                    {
                        tracing::warn!(
                            seq,
                            %error,
                            "WAL entry reclamation failed; entries remain until the next commit"
                        );
                    }
                    self.frontier
                        .acknowledge(&crate::checkpoint::SourcePosition::for_partition(
                            0,
                            seq.saturating_add(1),
                        ));
                    self.ack_notify.notify_waiters();
                    return Ok(());
                }
                None => {
                    // A close request does not immediately fail a parked
                    // acknowledgement: the earlier in-flight delivery gets a
                    // bounded drain window to settle, and the parked waiter
                    // completes normally when it does. Once the window
                    // expires, the pending-error path takes over and recovery
                    // replays the unsettled delivery (at-least-once holds).
                    //
                    // Park lease (fix-ack-stall-modes): while the WAL is
                    // open, a parked acknowledgement also carries a bounded
                    // lease. A gap owner that died silently (its caller
                    // dropped after an upstream swallowed error, no
                    // `last_error` fence written) must leave the parked
                    // caller with an explicit retryable error instead of an
                    // unbounded wait with no errors and no progress. The
                    // lease deliberately writes no `last_error` fence — the
                    // owner may be merely slow, and once it settles a retry
                    // of the parked sequence proceeds normally. The sleep is
                    // created per loop iteration and re-created after every
                    // wakeup, so each observed progress notification
                    // legitimately re-arms the lease; only a gap owner that
                    // stops making any progress trips it.
                    let park_timeout =
                        Duration::from_millis(self.ack_park_timeout_ms.load(Ordering::Acquire));
                    tokio::select! {
                        biased;
                        _ = notified.as_mut() => {}
                        _ = tokio::time::sleep(park_timeout) => {
                            let stuck = self
                                .acknowledgements
                                .lock()
                                .await
                                .keys()
                                .next()
                                .copied();
                            // Everything (including this sequence) settled
                            // concurrently with the lease expiry: re-evaluate
                            // instead of failing a completed delivery.
                            let Some(stuck) = stuck else {
                                continue;
                            };
                            tracing::warn!(
                                seq,
                                stuck,
                                park_timeout = ?park_timeout,
                                "WAL acknowledgement park lease expired; the gap owner appears stalled"
                            );
                            return Err(Error::Process(format!(
                                "WAL acknowledgement parked for >{}s waiting for sequence {stuck}; \
                                 the gap owner appears stalled",
                                park_timeout.as_secs_f64()
                            )));
                        }
                        _ = self.close.cancelled() => {
                            let window = Duration::from_millis(
                                self.ack_drain_window_ms.load(Ordering::Acquire),
                            );
                            tokio::select! {
                                _ = notified.as_mut() => {}
                                _ = tokio::time::sleep(window) => {
                                    return Err(Error::Process(
                                        "WAL closed while acknowledgement was pending".into(),
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Whether the backend reports `seq` as contained in a sealed segment.
    fn seal_covers(&self, seq: u64) -> bool {
        self.store.sealed_seq().is_some_and(|sealed| sealed >= seq)
    }

    /// Bound for one stall-free interval of [`Wal::wait_for_sealed`].
    /// Derived from the store's own sealing cadence when it reports one
    /// ([`WalStore::seal_interval`] → `4·interval + 5s`: one missed seal
    /// tick plus retry headroom for the segment PUT); a store without a
    /// reported cadence falls back to a fixed bound. The wait additionally
    /// resets its deadline on every advance of the sealed frontier (see
    /// [`Wal::wait_for_sealed`]), so the bound only trips when the store
    /// stops sealing entirely — a long `flush_interval` alone cannot cause
    /// spurious timeouts. Tests override this through
    /// [`Wal::override_seal_wait_timeout_for_tests`].
    fn seal_wait_timeout(&self) -> Duration {
        let override_ms = self.seal_wait_timeout_ms.load(Ordering::Acquire);
        if override_ms > 0 {
            return Duration::from_millis(override_ms);
        }
        match self.store.seal_interval() {
            Some(interval) => interval
                .saturating_mul(4)
                .saturating_add(Duration::from_secs(5)),
            None => WAL_SEAL_WAIT_FALLBACK_BOUND,
        }
    }

    /// Wait until the backend reports `seq` as contained in a sealed segment
    /// object (object-store backends only — see [`WalStore::sealed_seq`]).
    ///
    /// The wait is bounded by [`Wal::seal_wait_timeout`] and cancel-safe:
    /// every iteration checks the frontier first and re-registers its
    /// waiter. The waiter is registered (via `Notified::enable`) *before*
    /// the frontier check because `notify_waiters` stores no permit for
    /// waiters registered after the call — a bare check-then-await could
    /// miss a seal that lands in between and stall until the timeout. The
    /// deadline is progress-based: any advance of the sealed frontier
    /// pushes it out, so a store that keeps sealing (even slowly) never
    /// trips the bound — only a store that stops sealing entirely does.
    /// Once the WAL starts closing, the wait fails promptly (with one
    /// best-effort final frontier re-check — the close path cancels before
    /// the final flush/seal, so an entry that is not sealed yet usually
    /// fails here): an unsealed entry must fail its acknowledgement so
    /// recovery replays it, rather than block shutdown.
    async fn wait_for_sealed(&self, seq: u64) -> Result<(), Error> {
        let timeout = self.seal_wait_timeout();
        let mut last_sealed = self.store.sealed_seq();
        let mut deadline = tokio::time::Instant::now() + timeout;
        loop {
            // Any sealed-frontier advance proves the flusher is alive: push
            // the deadline out so only a fully stalled store times out.
            let sealed_now = self.store.sealed_seq();
            if sealed_now != last_sealed {
                last_sealed = sealed_now;
                deadline = tokio::time::Instant::now() + timeout;
            }
            if let Some(notify) = self.store.seal_notifier() {
                let mut notified = std::pin::pin!(notify.notified());
                let _ = notified.as_mut().enable();
                if self.seal_covers(seq) {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    _ = self.close.cancelled() => {
                        if self.seal_covers(seq) {
                            return Ok(());
                        }
                        return Err(Error::Process(format!(
                            "WAL closed while sequence {seq} was still waiting for its \
                             segment seal; recovery will replay the entry"
                        )));
                    }
                    _ = notified.as_mut() => {}
                    _ = tokio::time::sleep_until(deadline) => {
                        return Err(Error::Process(format!(
                            "WAL seal wait for sequence {seq} timed out after {timeout:?} \
                             (background flusher not sealing?)"
                        )));
                    }
                }
            } else {
                // A backend that reports a sealed frontier without a seal
                // notifier (none of the built-ins): poll the frontier.
                if self.seal_covers(seq) {
                    return Ok(());
                }
                tokio::select! {
                    biased;
                    _ = self.close.cancelled() => {
                        if self.seal_covers(seq) {
                            return Ok(());
                        }
                        return Err(Error::Process(format!(
                            "WAL closed while sequence {seq} was still waiting for its \
                             segment seal; recovery will replay the entry"
                        )));
                    }
                    _ = tokio::time::sleep(WAL_SEAL_POLL_INTERVAL) => {}
                    _ = tokio::time::sleep_until(deadline) => {
                        return Err(Error::Process(format!(
                            "WAL seal wait for sequence {seq} timed out after {timeout:?} \
                             (background flusher not sealing?)"
                        )));
                    }
                }
            }
        }
    }

    /// Compensate one already-completed WAL acknowledgement. Compensation is
    /// only safe for the current cursor frontier; callers must undo a
    /// composite acknowledgement in reverse order so a later sequence is
    /// removed before an earlier one.
    async fn undo_ack(&self, seq: u64, inner: Arc<dyn crate::input::Ack>) -> Result<(), Error> {
        enum PendingUndo {
            /// The WAL acknowledgement was registered but its source-side
            /// acknowledgement had not been attempted yet.
            Removed,
            /// The source-side acknowledgement failed and must be
            /// compensated before the WAL delivery can be discarded.
            Retry(Arc<dyn crate::input::Ack>),
            /// Committed-sequence compensation (either fresh `SourceAndStore`
            /// or resuming a failed prior step such as `StoreAndFrontier`).
            Committed(UndoStage),
        }

        // Check `undo_reservations` BEFORE inspecting `acknowledgements`: if
        // `undo(seq)` is currently in flight and a concurrent `ack(seq)` has
        // already parked an entry in `acknowledgements`, a duplicate `undo(seq)`
        // MUST reject as in-flight rather than silently deleting `ack(seq)`'s
        // pending entry, and a failed undo reservation MUST resume its own
        // step-aware retry path without skipping `rewind_cursor` / `frontier`.
        let pending = {
            let mut acknowledgements = self.acknowledgements.lock().await;
            let prior_reservation = {
                let mut undos = self
                    .undo_reservations
                    .lock()
                    .expect("undo_reservations lock");
                match undos.get(&seq).cloned() {
                    Some(UndoReservationState::InFlight) => {
                        return Err(Error::Process(
                            "cannot undo an in-flight WAL acknowledgement".into(),
                        ));
                    }
                    Some(UndoReservationState::Failed { stage, .. }) => {
                        undos.insert(seq, UndoReservationState::InFlight);
                        Some(stage)
                    }
                    None => None,
                }
            };

            if let Some(stage) = prior_reservation {
                Some(PendingUndo::Committed(stage))
            } else if let Some(entry) = acknowledgements.get_mut(&seq) {
                if entry.in_flight {
                    return Err(Error::Process(
                        "cannot undo an in-flight WAL acknowledgement".into(),
                    ));
                }
                let cursor = self.call_store(|store| Ok(store.cursor())).await?;
                if cursor > seq {
                    return Err(Error::Process(
                        "cannot undo a WAL acknowledgement behind a later cursor".into(),
                    ));
                }
                if entry.last_error.is_some() {
                    entry.in_flight = true;
                    Some(PendingUndo::Retry(entry.ack.clone()))
                } else {
                    acknowledgements.remove(&seq);
                    self.ack_notify.notify_waiters();
                    Some(PendingUndo::Removed)
                }
            } else {
                let cursor = self.call_store(|store| Ok(store.cursor())).await?;
                if cursor < seq {
                    return Ok(());
                }
                if cursor > seq {
                    return Err(Error::Process(
                        "cannot undo a WAL acknowledgement behind a later cursor".into(),
                    ));
                }
                self.undo_reservations
                    .lock()
                    .expect("undo_reservations lock")
                    .insert(seq, UndoReservationState::InFlight);
                Some(PendingUndo::Committed(UndoStage::SourceAndStore))
            }
        };

        match pending {
            Some(PendingUndo::Removed) => Ok(()),
            Some(PendingUndo::Retry(source_ack)) => {
                if let Err(error) = source_ack.abort().await {
                    if let Some(entry) = self.acknowledgements.lock().await.get_mut(&seq) {
                        entry.in_flight = false;
                        entry.last_error = Some(error.to_string());
                    }
                    self.ack_notify.notify_waiters();
                    return Err(error);
                }
                let cursor = self.call_store(|store| Ok(store.cursor())).await?;
                if cursor == seq {
                    let rewind_to = seq.saturating_sub(1);
                    self.call_store(move |store| store.rewind_cursor(rewind_to))
                        .await?;
                } else if cursor > seq {
                    if let Some(entry) = self.acknowledgements.lock().await.get_mut(&seq) {
                        entry.in_flight = false;
                    }
                    self.ack_notify.notify_waiters();
                    return Err(Error::Process(
                        "cannot undo a WAL acknowledgement behind a later cursor".into(),
                    ));
                }
                self.acknowledgements.lock().await.remove(&seq);
                self.ack_notify.notify_waiters();
                Ok(())
            }
            Some(PendingUndo::Committed(start_stage)) => {
                // Drive compensation in a detached task so cancelling the caller
                // future never leaks `InFlight` or unblocks successors before
                // source compensation finishes. An RAII guard preserves the
                // current stage even on panic and wakes parked waiters.
                struct UndoReservationGuard {
                    seq: u64,
                    stage: UndoStage,
                    settled: bool,
                    reservations: Arc<std::sync::Mutex<BTreeMap<u64, UndoReservationState>>>,
                    notify: Arc<Notify>,
                }
                impl UndoReservationGuard {
                    fn settle(mut self, outcome: &Result<(), Error>) {
                        self.settled = true;
                        {
                            let mut undos =
                                self.reservations.lock().expect("undo_reservations lock");
                            match outcome {
                                Ok(()) => {
                                    undos.remove(&self.seq);
                                }
                                Err(err) => {
                                    undos.insert(
                                        self.seq,
                                        UndoReservationState::Failed {
                                            stage: self.stage,
                                            error: err.to_string(),
                                        },
                                    );
                                }
                            }
                        }
                        self.notify.notify_waiters();
                    }
                }
                impl Drop for UndoReservationGuard {
                    fn drop(&mut self) {
                        if !self.settled {
                            self.reservations
                                .lock()
                                .expect("undo_reservations lock")
                                .insert(
                                    self.seq,
                                    UndoReservationState::Failed {
                                        stage: self.stage,
                                        error: "WAL undo task panicked before completing".into(),
                                    },
                                );
                            self.notify.notify_waiters();
                        }
                    }
                }

                let store = Arc::clone(&self.store);
                let frontier = Arc::clone(&self.frontier);
                let reservations = Arc::clone(&self.undo_reservations);
                let notify = Arc::clone(&self.ack_notify);
                let handle = tokio::spawn(async move {
                    let mut guard = UndoReservationGuard {
                        seq,
                        stage: start_stage,
                        settled: false,
                        reservations,
                        notify,
                    };
                    let res: Result<(), Error> = async {
                        // The source-side commit is undone before the WAL
                        // cursor is rewound; otherwise a crash in this window
                        // could replay a record whose connector offset had
                        // already been restored.
                        if guard.stage == UndoStage::SourceAndStore {
                            inner.undo().await?;
                            guard.stage = UndoStage::StoreAndFrontier;
                        }
                        if guard.stage == UndoStage::StoreAndFrontier {
                            let rewind_to = seq.saturating_sub(1);
                            call_wal_store(&store, move |s| s.rewind_cursor(rewind_to)).await?;
                            guard.stage = UndoStage::FrontierOnly;
                        }
                        if !frontier.rewind_position(None, 0, seq.saturating_add(1)) {
                            return Err(Error::Process(
                                "WAL acknowledgement frontier changed before compensation".into(),
                            ));
                        }
                        Ok(())
                    }
                    .await;
                    guard.settle(&res);
                    res
                });
                handle
                    .await
                    .map_err(|e| Error::Process(format!("WAL undo task failed: {e}")))?
            }
            None => Ok(()),
        }
    }

    /// Read all entries with sequence strictly greater than the committed
    /// cursor, in ascending order. Used by recovery replay.
    pub async fn read_after_cursor(&self) -> Result<Vec<(u64, MessageBatchRef)>, Error> {
        self.call_store(|store| store.read_after_cursor()).await
    }

    /// Read at most `limit` entries with sequence strictly greater than
    /// `after`. Recovery pages through the backlog so a large on-disk
    /// backlog does not have to be decoded into memory before the first
    /// delivery.
    pub async fn read_after(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, MessageBatchRef)>, Error> {
        self.call_store(move |store| store.read_after(after, limit))
            .await
    }

    /// Flush staged appends before a record is exposed to downstream
    /// processing. This is the durability boundary for group-commit and
    /// periodic policies: a process crash after `read()` returns must leave
    /// the record replayable from the WAL.
    pub async fn flush(self: &Arc<Self>) -> Result<(), Error> {
        self.flush_pending().await
    }

    /// Reconcile WAL entries already covered by a restored connector
    /// checkpoint. Such entries must advance the local cursor as well as being
    /// removed from the replay queue; otherwise the next newly-read sequence
    /// waits forever for acknowledgements for the skipped prefix.
    pub async fn reconcile_covered(&self, sequences: &[u64]) -> Result<(), Error> {
        let mut covered = sequences.to_vec();
        covered.sort_unstable();
        covered.dedup();

        let _guard = self.acknowledgements.lock().await;
        let cursor = self.call_store(|store| Ok(store.cursor())).await?;
        let mut target = cursor;
        for sequence in covered {
            if sequence == target.saturating_add(1) {
                target = sequence;
            } else if sequence > target.saturating_add(1) {
                break;
            }
        }
        if target > cursor {
            self.call_store(move |store| store.advance_cursor(target))
                .await?;
            self.frontier
                .seed(&[crate::checkpoint::SourcePosition::for_partition(
                    0,
                    target.saturating_add(1),
                )]);
            self.ack_notify.notify_waiters();
        }
        Ok(())
    }

    /// Current committed watermark (highest acked sequence, 0 if none).
    pub async fn cursor(&self) -> Result<u64, Error> {
        self.call_store(|store| Ok(store.cursor())).await
    }

    /// One serialized flush pass: take the staged batch, hand it to the
    /// store, and on failure restore the batch ahead of anything appended
    /// while the write was in flight (so an explicit read-side flush, or
    /// the final close, retries instead of observing an empty queue and
    /// treating the record as durable).
    async fn flush_locked(self: &Arc<Self>) -> Result<(), Error> {
        let _flush_guard = self.flush_lock.lock().await;
        let batch: Vec<(u64, Vec<u8>)> = {
            let mut p = self.pending.lock().await;
            if p.is_empty() {
                return Ok(());
            }
            std::mem::take(p.as_mut())
        };
        // The clone keeps the batch retryable when the store write fails —
        // the store call consumes its copy.
        let retry_batch = batch.clone();
        let result = self
            .call_store(move |store| store.append_batch(batch))
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(error) => {
                let mut pending = self.pending.lock().await;
                let mut retry = retry_batch;
                retry.extend(std::mem::take(&mut *pending));
                *pending = retry;
                self.pending_notify.notify_one();
                Err(error)
            }
        }
    }

    async fn flush_pending(self: &Arc<Self>) -> Result<(), Error> {
        // Cancellation ownership depends on the backend:
        //
        // - Local (inline store calls): a dropped flush future is atomic
        //   per poll — the append and its failure restoration execute in
        //   the same poll, so nothing is lost. Keep the inline shape.
        // - Object store (spawn_blocking): the store task keeps running
        //   after its JoinHandle is dropped, so a caller cancelled at the
        //   await would lose the restoration (the batch is already out of
        //   `pending`). Run the whole flush — lock, append, restore — in a
        //   task that survives cancellation.
        if self.store.kind() != "object_store" {
            self.flush_locked().await
        } else {
            let wal = Arc::clone(self);
            let task = tokio::spawn(async move { wal.flush_locked().await });
            match task.await {
                Ok(result) => result,
                Err(e) => Err(Error::Process(format!("WAL flush task failed: {e}"))),
            }
        }
    }

    /// Record one successful wake-path flush: consecutive failures reset
    /// (the total keeps the lifetime count for status reporting).
    fn note_flush_success(&self) {
        self.flush_failures_consecutive.store(0, Ordering::Relaxed);
    }

    /// Record one failed wake-path flush (D3): bump the total and
    /// consecutive counters, and log at a rate of one line per
    /// [`WAL_FLUSH_LOG_INTERVAL`] — warn while the failures look transient,
    /// error once they are sustained (carrying the triggering error). The
    /// staged batch itself was restored by `flush_locked` and stays
    /// retryable; this only makes the retry loop observable.
    fn note_flush_failure(&self, error: &Error) {
        let total = self.flush_failures.fetch_add(1, Ordering::Relaxed) + 1;
        let consecutive = self
            .flush_failures_consecutive
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let last = self.flush_failure_last_log_ms.load(Ordering::Acquire);
        if now.saturating_sub(last) < WAL_FLUSH_LOG_INTERVAL.as_millis() as u64 {
            return;
        }
        self.flush_failure_last_log_ms.store(now, Ordering::Release);
        if consecutive >= WAL_FLUSH_ESCALATION_THRESHOLD {
            tracing::error!(
                total,
                consecutive,
                %error,
                "WAL background flush is failing persistently; staged entries are NOT \
                 durable and will be lost on a crash — the store is not making progress"
            );
        } else {
            tracing::warn!(
                total,
                consecutive,
                %error,
                "WAL background flush failed; the staged batch stays queued and will retry"
            );
        }
    }

    /// Total flush failures counted on the background flusher's wake path
    /// (observability: distinguishes a transient retry from a broken
    /// store; sustained failure also escalates to error-level logging).
    /// The metrics snapshot reads the shared handle
    /// ([`Self::flush_failures_handle`]) instead; this accessor stays
    /// test-only so the production build has no unreferenced helper.
    #[cfg(test)]
    pub(crate) fn flush_failures(&self) -> u64 {
        self.flush_failures.load(Ordering::Relaxed)
    }

    /// Shared handle to the lifetime flush-failure counter. The metrics
    /// snapshot holds this (not the `Wal`) so the reported total survives a
    /// stopped Stream without keeping the store's exclusive lock alive.
    pub(crate) fn flush_failures_handle(&self) -> Arc<AtomicU64> {
        self.flush_failures.clone()
    }

    /// Current consecutive wake-path flush failures; reset by any
    /// successful flush. Test-only: the lifetime total is the exported
    /// signal, and keeping this ungated would trip the zero-reference
    /// dead-code rule.
    #[cfg(test)]
    pub(crate) fn flush_consecutive_failures(&self) -> u64 {
        self.flush_failures_consecutive.load(Ordering::Relaxed)
    }

    /// Flush any staged appends and stop the background flusher. After this
    /// returns the flusher task has exited, so dropping the last `Arc<Wal>`
    /// closes the underlying store.
    ///
    /// The final flush result is returned so callers can surface a flush
    /// failure rather than silently dropping it. The flusher task's join is
    /// best-effort: a panic inside the flusher is logged and `Ok` is returned
    /// so shutdown still proceeds.
    pub async fn close(self: &Arc<Self>) -> Result<(), Error> {
        self.close.cancel();
        if let Some(handle) = self.flusher.lock().await.take() {
            if let Err(e) = handle.await {
                if e.is_panic() {
                    tracing::error!("WAL flusher task panicked during shutdown");
                }
            }
        }
        // Best-effort final flush (no-op for per-entry; pending already drained
        // by the flusher's shutdown branch otherwise). Surface the result so
        // a torn-write / disk failure is not silently lost on graceful shutdown.
        self.flush_pending().await?;
        self.call_store(|store| store.close()).await
    }

    /// Shrinks the close drain window so tests can exercise window expiry
    /// without waiting the production 30s.
    #[cfg(test)]
    pub(crate) fn override_ack_drain_window_for_tests(&self, window: Duration) {
        self.ack_drain_window_ms
            .store(window.as_millis() as u64, Ordering::Release);
    }

    /// Shrinks the parked-acknowledgement lease so tests can exercise lease
    /// expiry without waiting the production 60s.
    #[cfg(test)]
    pub(crate) fn override_ack_park_timeout_for_tests(&self, lease: Duration) {
        self.ack_park_timeout_ms
            .store(lease.as_millis() as u64, Ordering::Release);
    }

    /// Overrides the seal-wait timeout so tests can exercise the timeout
    /// and close paths without waiting the production bound.
    #[cfg(test)]
    pub(crate) fn override_seal_wait_timeout_for_tests(&self, timeout: Duration) {
        self.seal_wait_timeout_ms
            .store(timeout.as_millis() as u64, Ordering::Release);
    }
}

/// Acknowledgement decorator that advances the WAL cursor before committing
/// the wrapped source acknowledgement. Wired into the stream so WAL ordering
/// remains deterministic while transient source commit failures stay retryable
/// in the in-memory acknowledgement frontier.
pub(crate) struct WalAck {
    wal: Arc<Wal>,
    seq: u64,
    inner: Arc<dyn crate::input::Ack>,
}

impl WalAck {
    pub fn new(wal: Arc<Wal>, seq: u64, inner: Arc<dyn crate::input::Ack>) -> Self {
        Self { wal, seq, inner }
    }
}

#[async_trait::async_trait]
impl crate::input::Ack for WalAck {
    async fn ack(&self) -> Result<(), Error> {
        self.wal.acknowledge(self.seq, self.inner.clone()).await
    }

    async fn undo(&self) -> Result<(), Error> {
        self.wal.undo_ack(self.seq, self.inner.clone()).await
    }

    fn mark_held(&self) {
        self.inner.mark_held();
    }

    fn release_held(&self) {
        self.inner.release_held();
    }
}

#[cfg(test)]
mod tests;
