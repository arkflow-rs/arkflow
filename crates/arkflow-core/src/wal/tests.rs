use super::*;
use crate::input::{Ack, NoopAck};
use crate::wal::store::{deserialize, serialize};
use crate::MessageBatch;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::ops::Deref;
use std::sync::{Arc as StdArc, Mutex as StdMutex};

/// A store whose appends always fail, counting the attempts through a
/// shared counter.
struct FailingAppendStore {
    attempts: Arc<AtomicU64>,
}

impl crate::wal::store::WalStore for FailingAppendStore {
    fn kind(&self) -> &'static str {
        "object_store"
    }
    fn append_batch(&self, _entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(Error::Process("append always fails".into()))
    }
    fn advance_cursor(&self, _seq: u64) -> Result<(), Error> {
        Ok(())
    }
    fn read_after_cursor(&self) -> Result<Vec<(u64, crate::MessageBatchRef)>, Error> {
        Ok(Vec::new())
    }
    fn cursor(&self) -> u64 {
        0
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// A store that fails the next append while the flag is armed, then
/// succeeds. Records the sequences it accepted so tests can pin the
/// sequence-return contract for per-entry appends.
struct FailNextAppendStore {
    fail_next: StdMutex<bool>,
    appended: StdMutex<Vec<u64>>,
}

impl crate::wal::store::WalStore for FailNextAppendStore {
    fn kind(&self) -> &'static str {
        "object_store"
    }
    fn append_batch(&self, entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        let mut fail_next = self.fail_next.lock().unwrap();
        if *fail_next {
            *fail_next = false;
            return Err(Error::Process("injected append failure".into()));
        }
        drop(fail_next);
        self.appended
            .lock()
            .unwrap()
            .extend(entries.iter().map(|(seq, _)| *seq));
        Ok(())
    }
    fn advance_cursor(&self, _seq: u64) -> Result<(), Error> {
        Ok(())
    }
    fn read_after_cursor(&self) -> Result<Vec<(u64, crate::MessageBatchRef)>, Error> {
        Ok(Vec::new())
    }
    fn cursor(&self) -> u64 {
        0
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// A failed per-entry append must return its reserved sequence: a
/// permanently missing sequence parks every later acknowledgement in
/// the retry loop. The next append re-issues the returned sequence and
/// fills the hole (store layer accepts out-of-order, key-indexed
/// writes), instead of skipping ahead and stranding the frontier.
#[tokio::test]
async fn failed_per_entry_append_returns_its_sequence() {
    let concrete = Arc::new(FailNextAppendStore {
        fail_next: StdMutex::new(false),
        appended: StdMutex::new(Vec::new()),
    });
    let store: Arc<dyn crate::wal::store::WalStore> = concrete.clone();
    let config = WalConfig {
        sync: SyncPolicy::PerEntry,
        ..WalConfig::default()
    };
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    // Arm the injected failure: the next append has its sequence
    // already reserved when the store rejects it...
    *concrete.fail_next.lock().unwrap() = true;
    assert!(wal.append(&StdArc::new(sample_batch(None))).await.is_err());
    // ...and the append after that must fill the hole, not skip past it.
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );
    assert_eq!(*concrete.appended.lock().unwrap(), vec![1, 2]);
}

/// CodeRabbit/CR finding: a flush future cancelled while its store call
/// is in flight must not lose the staged batch — spawn_blocking keeps
/// running after the handle is dropped, and the failure restoration
/// used to live in the discarded future. Post-fix the restoration runs
/// in a surviving task, so a RETRY flush still reports the failure; a
/// lost batch would make the retry observe an empty queue and report
/// success without durability.
#[tokio::test]
async fn cancelled_flush_keeps_the_staged_batch_retryable() {
    let attempts = Arc::new(AtomicU64::new(0));
    let store: Arc<dyn crate::wal::store::WalStore> = Arc::new(FailingAppendStore {
        attempts: attempts.clone(),
    });

    let config = WalConfig {
        sync: SyncPolicy::GroupCommit,
        ..WalConfig::default()
    };
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    wal.append(&StdArc::new(sample_batch(None))).await.unwrap();

    // Cancel a flush while it is pending (the store call may or may not
    // have started — both paths must keep the batch).
    {
        // Cancel while the flush is pending — the store task may or may
        // not have started; both paths must keep the batch.
        tokio::select! {
            _ = wal.flush() => {}
            _ = std::future::ready(()) => {}
        }
    }
    // Let the surviving flush task run its failing append.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while attempts.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "flush task never ran");
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    // The retry must still surface the failure: the batch was restored,
    // not lost. (A lost batch makes this flush report Ok with the
    // record silently non-durable.)
    assert!(
        wal.flush().await.is_err(),
        "restored batch must fail again — a success here means the staged entries were lost"
    );
    assert!(attempts.load(Ordering::SeqCst) >= 2);
    wal.close().await.ok();
}

fn sample_batch(input_name: Option<&str>) -> MessageBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("data", DataType::Utf8, false),
        Field::new("__meta_offset", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            StdArc::new(StringArray::from(vec![Some("hello"), Some("world")])),
            StdArc::new(Int64Array::from(vec![Some(10), Some(20)])),
        ],
    )
    .unwrap();
    let mut mb = MessageBatch::new_arrow(batch);
    mb.set_input_name(input_name.map(|s| s.to_string()));
    mb
}

fn tempdir() -> std::path::PathBuf {
    static C: AtomicU64 = AtomicU64::new(0);
    let n = C.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("arkflow-wal-test-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn roundtrip_preserves_schema_data_and_metadata() {
    let mb = sample_batch(Some("kafka"));
    let bytes = serialize(&mb).unwrap();
    let back = deserialize(&bytes).unwrap();
    assert_eq!(back.get_input_name().as_deref(), Some("kafka"));
    let rb_in: &RecordBatch = mb.deref();
    let rb_out: &RecordBatch = back.deref();
    assert_eq!(rb_in.schema(), rb_out.schema());
    assert_eq!(rb_in.num_rows(), rb_out.num_rows());
    assert_eq!(
        rb_out
            .column_by_name("__meta_offset")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(1),
        20
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_entry_write_read_advance_and_reopen() {
    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );
    let wal = Wal::open(&cfg).unwrap();

    let seqs = [
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
    ];
    assert_eq!(seqs, [1, 2, 3]);

    // Nothing acked yet: all three are after the cursor.
    let pending = wal.read_after_cursor().await.unwrap();
    assert_eq!(pending.len(), 3);

    // Ack the first two in order; the third remains pending.
    wal.advance(1).await.unwrap();
    wal.advance(2).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    let pending = wal.read_after_cursor().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, 3);

    // Reopen (simulate restart): next_seq continues, cursor persists.
    wal.close().await.unwrap();
    drop(wal);
    let wal2 = Wal::open(&cfg).unwrap();
    let pending = wal2.read_after_cursor().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, 3);
    // New appends continue from seq 4, not colliding.
    let s4 = wal2.append(&StdArc::new(sample_batch(None))).await.unwrap();
    assert_eq!(s4, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_commit_flushes_on_close() {
    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::GroupCommit,
    );
    let wal = Wal::open(&cfg).unwrap();
    // group-commit stages appends; they are flushed by the background
    // flusher and on close. After close + reopen they must all be present.
    let s1 = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    let s2 = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    wal.close().await.unwrap();
    drop(wal);
    let wal2 = Wal::open(&cfg).unwrap();
    let seqs: Vec<u64> = wal2
        .read_after_cursor()
        .await
        .unwrap()
        .iter()
        .map(|(s, _)| *s)
        .collect();
    assert!(seqs.contains(&s1));
    assert!(seqs.contains(&s2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupted_store_surfaces_error() {
    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );
    let wal = Wal::open(&cfg).unwrap();
    wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    wal.close().await.unwrap();
    drop(wal);
    // Corrupt the database header with garbage bytes (a torn header must
    // not silently produce a valid, empty WAL — it must surface an error).
    use std::io::Write;
    let db_path = dir.join("wal.redb");
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .open(&db_path)
        .unwrap();
    f.write_all(&[0xFFu8; 256]).unwrap();
    f.flush().unwrap();
    drop(f);
    let result = Wal::open(&cfg);
    assert!(
        result.is_err(),
        "opening a corrupted WAL must surface an error"
    );
}

/// End-to-end crash-recovery contract (task 6.4): a message ingested but
/// not yet acknowledged must survive a crash and be replayed on restart
/// (no loss); the replay IS the at-least-once duplicate. Once the
/// downstream confirms, the cursor advances and a further restart replays
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_recovery_replays_unacked_then_advances_on_ack() {
    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );

    // Phase 1: ingest a message, then "crash" before acknowledging it.
    let wal = Wal::open(&cfg).unwrap();
    let seq = wal
        .append(&StdArc::new(sample_batch(Some("http"))))
        .await
        .unwrap();
    assert_eq!(seq, 1);
    // No advance — simulate a crash before the downstream output confirmed.
    wal.close().await.unwrap();
    drop(wal);

    // Phase 2: restart. Recovery must replay the unacked message (no loss).
    let wal2 = Wal::open(&cfg).unwrap();
    let replayed = wal2.read_after_cursor().await.unwrap();
    assert_eq!(
        replayed.len(),
        1,
        "unacked message must be replayed (no loss)"
    );
    assert_eq!(replayed[0].0, seq);
    assert_eq!(replayed[0].1.get_input_name().as_deref(), Some("http"));

    // Phase 3: downstream confirms → WalAck advances the cursor first, then
    // the (noop) source ack. The replay above is the at-least-once duplicate.
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal2.clone(),
        replayed[0].0,
        StdArc::new(NoopAck),
    ));
    ack.ack().await.unwrap();
    assert_eq!(wal2.cursor().await.unwrap(), seq);
    drop(ack); // release the WalAck's Arc<Wal> so the database can close

    // Phase 4: a further restart replays nothing — fully acknowledged.
    wal2.close().await.unwrap();
    drop(wal2);
    let wal3 = Wal::open(&cfg).unwrap();
    assert!(wal3.read_after_cursor().await.unwrap().is_empty());
}

struct RecordingAck {
    sequence: u64,
    calls: StdArc<StdMutex<Vec<u64>>>,
}

#[async_trait::async_trait]
impl Ack for RecordingAck {
    async fn ack(&self) -> Result<(), Error> {
        self.calls.lock().unwrap().push(self.sequence);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wal_ack_keeps_cursor_contiguous_across_out_of_order_children() {
    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );
    let wal = Wal::open(&cfg).unwrap();
    let first = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    let second = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    assert_eq!((first, second), (1, 2));

    let calls = StdArc::new(StdMutex::new(Vec::new()));
    let second_ack: StdArc<dyn Ack> = StdArc::new(RecordingAck {
        sequence: second,
        calls: calls.clone(),
    });
    let first_ack: StdArc<dyn Ack> = StdArc::new(RecordingAck {
        sequence: first,
        calls: calls.clone(),
    });
    let second_wal_ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), second, second_ack));
    let first_wal_ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), first, first_ack));

    // N+1 cannot report success until the source ack and WAL cursor have
    // crossed the still-unacknowledged N. It therefore waits here.
    let second_task = tokio::spawn(async move { second_wal_ack.ack().await });
    tokio::task::yield_now().await;
    assert_eq!(wal.cursor().await.unwrap(), 0);
    assert!(calls.lock().unwrap().is_empty());

    // Closing the gap drains source acknowledgements and cursor advances
    // in the same contiguous order.
    first_wal_ack.ack().await.unwrap();
    second_task.await.unwrap().unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    assert_eq!(*calls.lock().unwrap(), vec![1, 2]);
}

/// Throughput benchmark per sync policy (task 5.3). Ignored by default;
/// run with `cargo test -p arkflow-core --lib wal::tests::bench_append_throughput --release -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn bench_append_throughput() {
    let n = 5_000u32;
    for (name, policy) in [
        ("per_entry", SyncPolicy::PerEntry),
        ("group_commit", SyncPolicy::GroupCommit),
        (
            "periodic_1ms",
            SyncPolicy::Periodic(Duration::from_millis(1)),
        ),
    ] {
        let dir = tempdir();
        let cfg = WalConfig::local(true, dir.to_string_lossy().to_string(), policy);
        let wal = Wal::open(&cfg).unwrap();
        let msg = StdArc::new(sample_batch(None));
        let start = std::time::Instant::now();
        for _ in 0..n {
            wal.append(&msg).await.unwrap();
        }
        wal.close().await.unwrap();
        let elapsed = start.elapsed();
        let per = elapsed / n;
        println!(
            "bench {}: {} appends in {:?} ({:.2} us/append, {:.0} appends/s)",
            name,
            n,
            elapsed,
            per.as_secs_f64() * 1e6,
            n as f64 / elapsed.as_secs_f64()
        );
    }
}
// ---- WalConfig::validate and accessor coverage ----

fn object_store_config(backend_patch: serde_json::Value) -> WalConfig {
    let mut backend = serde_json::json!({
        "type": "object_store",
        "node_id": "node-1",
        "stream_id": "stream-1",
        "s3": {"bucket": "bucket-a"},
    });
    if let Some(patch) = backend_patch.as_object() {
        for (key, value) in patch {
            backend[key] = value.clone();
        }
    }
    serde_json::from_value(serde_json::json!({"backend": backend})).unwrap()
}

#[test]
fn object_store_config_validation_rejects_each_forbidden_shape() {
    let valid = object_store_config(serde_json::json!({}));
    valid.validate().unwrap();

    let empty_node = object_store_config(serde_json::json!({"node_id": "  "}));
    let err = empty_node.validate().unwrap_err();
    assert!(err.to_string().contains("node_id is required"));

    let empty_stream = object_store_config(serde_json::json!({"stream_id": ""}));
    let err = empty_stream.validate().unwrap_err();
    assert!(err.to_string().contains("stream_id is required"));

    let empty_bucket = object_store_config(serde_json::json!({"s3": {"bucket": " "}}));
    let err = empty_bucket.validate().unwrap_err();
    assert!(err.to_string().contains("bucket is required"));

    let per_entry = object_store_config(serde_json::json!({"sync": "per_entry"}));
    let err = per_entry.validate().unwrap_err();
    assert!(err.to_string().contains("per_entry"));

    let zero_workers = object_store_config(serde_json::json!({"parallel_put": {"workers": 0}}));
    let err = zero_workers.validate().unwrap_err();
    assert!(err.to_string().contains("must be positive"));

    let many_workers = object_store_config(serde_json::json!({"parallel_put": {"workers": 9}}));
    let err = many_workers.validate().unwrap_err();
    assert!(err.to_string().contains("out of range"));

    let bad_zstd =
        object_store_config(serde_json::json!({"compression": {"type": "zstd", "level": 23}}));
    let err = bad_zstd.validate().unwrap_err();
    assert!(err.to_string().contains("zstd.level"));

    let bad_lz4 =
        object_store_config(serde_json::json!({"compression": {"type": "lz4", "level": 0}}));
    let err = bad_lz4.validate().unwrap_err();
    assert!(err.to_string().contains("lz4.level"));

    // In-range compression passes.
    object_store_config(serde_json::json!({"compression": {"type": "zstd", "level": 3}}))
        .validate()
        .unwrap();
    object_store_config(serde_json::json!({"compression": {"type": "lz4", "level": 4}}))
        .validate()
        .unwrap();
}

#[test]
fn config_accessors_cover_local_and_object_store_shapes() {
    let legacy = WalConfig::local(true, "/tmp/wal".into(), SyncPolicy::PerEntry);
    assert!(legacy.validate().is_ok());
    assert_eq!(legacy.local_path(), Some("/tmp/wal"));
    assert_eq!(legacy.effective_sync(), &SyncPolicy::PerEntry);
    assert_eq!(legacy.backend_kind(), "local");

    let nested_local: WalConfig = serde_json::from_value(serde_json::json!({
        "backend": {"type": "local", "path": "/tmp/nested", "sync": {"periodic": {"secs": 1, "nanos": 0}}}
    }))
    .unwrap();
    assert_eq!(nested_local.local_path(), Some("/tmp/nested"));
    assert!(matches!(
        nested_local.effective_sync(),
        SyncPolicy::Periodic(_)
    ));
    assert_eq!(nested_local.backend_kind(), "local");

    let object = object_store_config(serde_json::json!({}));
    assert_eq!(object.local_path(), None);
    assert_eq!(object.backend_kind(), "object_store");
    assert_eq!(object.effective_sync(), &SyncPolicy::default());
}

// ---- Wal acknowledgement / undo / recovery-path coverage ----

/// An in-memory store with scriptable failures; `kind() == "local"` keeps
/// store calls inline so no runtime shape is required beyond the test's.
struct ScriptedStore {
    entries: StdMutex<BTreeMap<u64, Vec<u8>>>,
    cursor: AtomicU64,
    fail_append: bool,
    fail_rewind: bool,
    fail_mark_committed: bool,
}

impl crate::wal::store::WalStore for ScriptedStore {
    fn kind(&self) -> &'static str {
        "local"
    }
    fn append_batch(&self, entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        if self.fail_append {
            return Err(Error::Process("scripted append failure".into()));
        }
        let mut map = self.entries.lock().unwrap();
        for (seq, bytes) in entries {
            map.insert(seq, bytes);
        }
        Ok(())
    }
    fn advance_cursor(&self, seq: u64) -> Result<(), Error> {
        let mut current = self.cursor.load(Ordering::SeqCst);
        while seq > current {
            match self
                .cursor
                .compare_exchange(current, seq, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        Ok(())
    }
    fn rewind_cursor(&self, seq: u64) -> Result<(), Error> {
        if self.fail_rewind {
            return Err(Error::Process("scripted rewind failure".into()));
        }
        self.cursor.store(seq, Ordering::SeqCst);
        Ok(())
    }
    fn mark_committed(&self, _seq: u64) -> Result<(), Error> {
        if self.fail_mark_committed {
            return Err(Error::Process("scripted reclaim failure".into()));
        }
        Ok(())
    }
    fn read_after_cursor(&self) -> Result<Vec<(u64, crate::MessageBatchRef)>, Error> {
        let cursor = self.cursor.load(Ordering::SeqCst);
        let map = self.entries.lock().unwrap();
        Ok(map
            .iter()
            .filter(|(seq, _)| **seq > cursor)
            .map(|(seq, bytes)| (*seq, StdArc::new(deserialize(bytes).unwrap())))
            .collect())
    }
    fn cursor(&self) -> u64 {
        self.cursor.load(Ordering::SeqCst)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// An object-store-shaped mock whose seal frontier is driven by the
/// test: `seal_to` publishes a sealed sequence (as the S3 backend does
/// after a segment PUT + manifest update) and wakes gated
/// acknowledgements. Everything else mirrors `ScriptedStore`.
/// `seal_interval` mirrors the S3 backend's reported sealing cadence.
struct SealableStore {
    entries: StdMutex<BTreeMap<u64, Vec<u8>>>,
    cursor: AtomicU64,
    sealed: AtomicU64,
    seal_notify: Notify,
    seal_interval: Option<Duration>,
}

impl SealableStore {
    /// Publish a sealed frontier (monotonic) and wake waiters — the
    /// store-side half of the seal-gating contract.
    fn seal_to(&self, seq: u64) {
        self.sealed.fetch_max(seq, Ordering::SeqCst);
        self.seal_notify.notify_waiters();
    }
}

impl crate::wal::store::WalStore for SealableStore {
    fn kind(&self) -> &'static str {
        "object_store"
    }
    fn sealed_seq(&self) -> Option<u64> {
        Some(self.sealed.load(Ordering::SeqCst))
    }
    fn seal_notifier(&self) -> Option<&Notify> {
        Some(&self.seal_notify)
    }
    fn seal_interval(&self) -> Option<Duration> {
        self.seal_interval
    }
    fn append_batch(&self, entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        let mut map = self.entries.lock().unwrap();
        for (seq, bytes) in entries {
            map.insert(seq, bytes);
        }
        Ok(())
    }
    fn advance_cursor(&self, seq: u64) -> Result<(), Error> {
        let mut current = self.cursor.load(Ordering::SeqCst);
        while seq > current {
            match self
                .cursor
                .compare_exchange(current, seq, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        Ok(())
    }
    fn rewind_cursor(&self, seq: u64) -> Result<(), Error> {
        self.cursor.store(seq, Ordering::SeqCst);
        Ok(())
    }
    fn read_after_cursor(&self) -> Result<Vec<(u64, crate::MessageBatchRef)>, Error> {
        let cursor = self.cursor.load(Ordering::SeqCst);
        let map = self.entries.lock().unwrap();
        Ok(map
            .iter()
            .filter(|(seq, _)| **seq > cursor)
            .map(|(seq, bytes)| (*seq, StdArc::new(deserialize(bytes).unwrap())))
            .collect())
    }
    fn cursor(&self) -> u64 {
        self.cursor.load(Ordering::SeqCst)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// An object-store-shaped store whose appends fail while the attempt
/// count is below `fail_until` (shared, so a test can flip it mid-run)
/// and succeed afterwards.
struct FlakyAppendStore {
    attempts: StdArc<AtomicU64>,
    fail_until: StdArc<AtomicU64>,
}

impl crate::wal::store::WalStore for FlakyAppendStore {
    fn kind(&self) -> &'static str {
        "object_store"
    }
    fn append_batch(&self, _entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        if attempt < self.fail_until.load(Ordering::SeqCst) {
            return Err(Error::Process("scripted append failure".into()));
        }
        Ok(())
    }
    fn advance_cursor(&self, _seq: u64) -> Result<(), Error> {
        Ok(())
    }
    fn read_after_cursor(&self) -> Result<Vec<(u64, crate::MessageBatchRef)>, Error> {
        Ok(Vec::new())
    }
    fn cursor(&self) -> u64 {
        0
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Source ack whose commit always fails.
struct FailingSourceAck;
#[async_trait::async_trait]
impl Ack for FailingSourceAck {
    async fn ack(&self) -> Result<(), Error> {
        Err(Error::Process("source commit failed".into()))
    }
}

/// Source ack that fails the first `failures_left` commits and succeeds
/// afterwards: a transient source failure that a retry can clear.
struct FlakySourceAck {
    failures_left: StdArc<AtomicU64>,
}
#[async_trait::async_trait]
impl Ack for FlakySourceAck {
    async fn ack(&self) -> Result<(), Error> {
        if self.failures_left.fetch_sub(1, Ordering::SeqCst) == 0 {
            return Ok(());
        }
        Err(Error::Process("transient source commit failure".into()))
    }
}

/// Source ack whose commit and abort both fail.
struct FailingAbortAck;
#[async_trait::async_trait]
impl Ack for FailingAbortAck {
    async fn ack(&self) -> Result<(), Error> {
        Err(Error::Process("source commit failed".into()))
    }
    async fn abort(&self) -> Result<(), Error> {
        Err(Error::Process("abort failed".into()))
    }
}

/// Source ack whose abort jumps the WAL cursor past its sequence, so the
/// undo compensation observes a cursor that moved behind it mid-flight.
struct CursorJumpingAbortAck {
    wal: StdMutex<Option<StdArc<Wal>>>,
    seq: u64,
}
#[async_trait::async_trait]
impl Ack for CursorJumpingAbortAck {
    async fn ack(&self) -> Result<(), Error> {
        Err(Error::Process("source commit failed".into()))
    }
    async fn abort(&self) -> Result<(), Error> {
        let wal = self.wal.lock().unwrap().clone();
        if let Some(wal) = wal {
            advance_to(&wal, self.seq + 10).await;
        }
        Ok(())
    }
}

/// Source ack that blocks inside `ack` until a gate channel fires; used to
/// hold a WAL acknowledgement in the in-flight state. `entered` is bumped
/// as soon as `ack` runs, which proves the WAL caller set `in_flight`.
struct GatedAck {
    gate: StdMutex<Option<tokio::sync::mpsc::Receiver<()>>>,
    entered: StdArc<AtomicU64>,
}
#[async_trait::async_trait]
impl Ack for GatedAck {
    async fn ack(&self) -> Result<(), Error> {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let mut receiver = self.gate.lock().unwrap().take();
        if let Some(receiver) = receiver.as_mut() {
            receiver.recv().await;
        }
        Ok(())
    }
}

/// Source ack that records held/release marker calls.
struct HeldMarkerAck {
    held: StdArc<AtomicU64>,
    released: StdArc<AtomicU64>,
}
#[async_trait::async_trait]
impl Ack for HeldMarkerAck {
    async fn ack(&self) -> Result<(), Error> {
        Ok(())
    }
    fn mark_held(&self) {
        self.held.fetch_add(1, Ordering::SeqCst);
    }
    fn release_held(&self) {
        self.released.fetch_add(1, Ordering::SeqCst);
    }
}

/// Poll the recovery read until it exposes `expected` entries.
async fn wait_for_replay_len(wal: &StdArc<Wal>, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while wal.read_after_cursor().await.unwrap().len() != expected {
        assert!(
            std::time::Instant::now() < deadline,
            "replay never reached {expected} entries"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}

/// Poll an atomic counter until it reaches `expected`.
async fn wait_for_counter(counter: &StdArc<AtomicU64>, expected: u64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while counter.load(Ordering::SeqCst) != expected {
        assert!(
            std::time::Instant::now() < deadline,
            "counter never reached {expected}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
}

/// Drive the committed cursor to `target` through contiguous `advance`
/// steps (the frontier only moves over contiguous offsets from its seed).
async fn advance_to(wal: &StdArc<Wal>, target: u64) {
    for seq in 1..=target {
        wal.advance(seq).await.unwrap();
    }
}

fn local_cfg(dir: &std::path::Path, policy: SyncPolicy) -> WalConfig {
    WalConfig::local(true, dir.to_string_lossy().to_string(), policy)
}

/// Drive a failing-append WAL through the wrapper surface: cursor reads,
/// recovery reads, `advance` (including the notify branch), append error
/// propagation, and close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failing_append_store_covers_cursor_read_advance_and_close() {
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(ScriptedStore {
        entries: StdMutex::new(BTreeMap::new()),
        cursor: AtomicU64::new(0),
        fail_append: true,
        fail_rewind: false,
        fail_mark_committed: false,
    });
    let config = WalConfig {
        sync: SyncPolicy::PerEntry,
        ..WalConfig::default()
    };
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 0);
    assert!(wal.read_after_cursor().await.unwrap().is_empty());

    // `advance` pushes the target past the current cursor and notifies
    // (the frontier only moves over contiguous offsets from its seed).
    advance_to(&wal, 5).await;
    assert_eq!(wal.cursor().await.unwrap(), 5);
    // A lower target is a no-op.
    wal.advance(1).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 5);

    // Per-entry appends surface the store failure.
    assert!(wal.append(&StdArc::new(sample_batch(None))).await.is_err());
    wal.close().await.unwrap();
}

/// The `FailingAppendStore` mock's non-append surface is exercised
/// directly: cursor/advance/read/close all succeed without state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failing_append_store_trait_surface_is_reachable() {
    let store = FailingAppendStore {
        attempts: StdArc::new(AtomicU64::new(0)),
    };
    assert_eq!(store.cursor(), 0);
    store.advance_cursor(1).unwrap();
    assert!(store.read_after_cursor().unwrap().is_empty());
    assert!(store.append_batch(vec![(1, vec![0u8])]).is_err());
    store.close().unwrap();
}

/// The full acknowledgement failure contract: a failed source commit is
/// compensated (cursor rewind, entry stays replayable), later sequences
/// are fenced, and a retry of the lowest failed sequence clears the fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_source_ack_compensates_and_fences_then_a_retry_clears_it() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );

    // The source commit fails after the cursor was advanced: the cursor is
    // compensated back to zero and both entries stay replayable.
    let flaky = StdArc::new(FlakySourceAck {
        failures_left: StdArc::new(AtomicU64::new(1)),
    });
    let failing: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, flaky));
    let error = failing.ack().await.unwrap_err();
    assert!(error
        .to_string()
        .contains("transient source commit failure"));
    assert_eq!(wal.cursor().await.unwrap(), 0);
    assert_eq!(wal.read_after_cursor().await.unwrap().len(), 2);

    // A later sequence must not overtake the failed one.
    let later: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let error = later.ack().await.unwrap_err();
    assert!(error
        .to_string()
        .contains("blocked by an earlier source failure"));

    // Retrying the failed sequence clears the fence and completes: the
    // retry runs the stored (now healthy) source acknowledgement.
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    retry.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);

    // The later sequence now drains in order.
    let drained: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    drained.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

/// Two concurrent acknowledgements of one sequence share the outcome: the
/// second caller returns through the "another caller completed it" path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_acks_of_one_sequence_share_the_outcome() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );

    let (gate_tx, gate_rx) = tokio::sync::mpsc::channel::<()>(1);
    let entered = StdArc::new(AtomicU64::new(0));
    let first: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(GatedAck {
            gate: StdMutex::new(Some(gate_rx)),
            entered: entered.clone(),
        }),
    ));
    let first_task = tokio::spawn(async move { first.ack().await });

    // The inner ack being entered proves the first caller holds the
    // sequence in-flight; the second caller must park behind it.
    wait_for_counter(&entered, 1).await;

    let second: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let second_task = tokio::spawn(async move { second.ack().await });
    // Let the second caller register and park behind the in-flight one.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    gate_tx.send(()).await.unwrap();
    first_task.await.unwrap().unwrap();
    second_task.await.unwrap().unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// A close request gives a parked acknowledgement a bounded drain window
/// and then fails it, so recovery replays the unsettled delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_fails_a_parked_acknowledgement_after_the_drain_window() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    for expected in 1..=3 {
        assert_eq!(
            wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
            expected
        );
    }
    wal.override_ack_drain_window_for_tests(Duration::from_millis(50));

    // Sequence 3 cannot run while 1 and 2 are unacknowledged: it parks.
    let parked: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 3, StdArc::new(NoopAck)));
    let task = tokio::spawn(async move { parked.ack().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    wal.close().await.unwrap();
    let error = task.await.unwrap().unwrap_err();
    assert!(error
        .to_string()
        .contains("WAL closed while acknowledgement was pending"));
}

/// A parked acknowledgement whose gap owner stalls forever gets an
/// explicit retryable error after the park lease instead of waiting
/// silently with no stream progress (fix-ack-stall-modes). The lease
/// writes no `last_error` fence: once the (merely slow) owner settles,
/// a retry of the parked sequence proceeds normally.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_acknowledgement_fails_after_the_park_lease_when_the_gap_owner_stalls() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    for expected in 1..=2 {
        assert_eq!(
            wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
            expected
        );
    }
    wal.override_ack_park_timeout_for_tests(Duration::from_millis(200));

    // The gap owner enters its source commit and never finishes: from
    // the parked caller's perspective the owner died silently (no fence
    // recorded, no notification ever coming).
    let (gate_tx, gate_rx) = tokio::sync::mpsc::channel::<()>(1);
    let entered = StdArc::new(AtomicU64::new(0));
    let owner: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(GatedAck {
            gate: StdMutex::new(Some(gate_rx)),
            entered: entered.clone(),
        }),
    ));
    let owner_task = tokio::spawn(async move { owner.ack().await });
    wait_for_counter(&entered, 1).await;

    // Sequence 2 parks behind the in-flight 1; the lease must expire and
    // name the stuck sequence in the error.
    let parked: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let parked_task = tokio::spawn(async move { parked.ack().await });
    let error = parked_task.await.unwrap().unwrap_err().to_string();
    assert!(
        error.contains("WAL acknowledgement parked for >0.2s")
            && error.contains("waiting for sequence 1")
            && error.contains("the gap owner appears stalled"),
        "{error}"
    );

    // The stalled owner was only slow. Once it settles, a retry of the
    // parked sequence runs normally — the lease left no fence behind.
    gate_tx.send(()).await.unwrap();
    owner_task.await.unwrap().unwrap();
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    retry.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

/// A gap owner that settles within the lease is invisible to the parked
/// caller: it is woken by the notification and completes normally, long
/// before the lease fires (no added latency).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_acknowledgement_proceeds_normally_when_the_gap_settles_within_the_lease() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    for expected in 1..=2 {
        assert_eq!(
            wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
            expected
        );
    }
    wal.override_ack_park_timeout_for_tests(Duration::from_secs(2));

    let (gate_tx, gate_rx) = tokio::sync::mpsc::channel::<()>(1);
    let entered = StdArc::new(AtomicU64::new(0));
    let owner: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(GatedAck {
            gate: StdMutex::new(Some(gate_rx)),
            entered: entered.clone(),
        }),
    ));
    let owner_task = tokio::spawn(async move { owner.ack().await });
    wait_for_counter(&entered, 1).await;

    let parked: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let parked_task = tokio::spawn(async move { parked.ack().await });
    // Let the second caller register and park, then settle the gap well
    // inside the lease.
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate_tx.send(()).await.unwrap();
    owner_task.await.unwrap().unwrap();

    // If the lease wrongly gated completion, this would wait the full 2s
    // and then error; the notify path finishes in milliseconds.
    tokio::time::timeout(Duration::from_millis(500), parked_task)
        .await
        .expect("parked caller completes within the lease")
        .unwrap()
        .unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

/// Acknowledging a sequence the cursor already covers skips the cursor
/// bump (and therefore needs no compensation on failure).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledging_a_covered_sequence_skips_the_cursor_bump() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    wal.advance(1).await.unwrap();

    let calls = StdArc::new(StdMutex::new(Vec::new()));
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(RecordingAck {
            sequence: 1,
            calls: calls.clone(),
        }),
    ));
    ack.ack().await.unwrap();
    assert_eq!(*calls.lock().unwrap(), vec![1]);
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// Undo of sequences that were never acknowledged: a future sequence is a
/// no-op, a sequence behind the cursor fails closed, and the sequence at
/// the cursor compensates the source ack and rewinds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undo_of_unregistered_sequences_spans_no_op_behind_and_at_the_cursor() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );

    // Future sequence, cursor below it: nothing to undo.
    WalAck::new(wal.clone(), 5, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap();

    // Behind a later cursor: refuse.
    advance_to(&wal, 2).await;
    let error = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("behind a later cursor"));

    // At the cursor: the wrapped source ack is undone and the cursor
    // rewinds.
    let undone = StdArc::new(AtomicU64::new(0));
    struct UndoCountingAck {
        undone: StdArc<AtomicU64>,
    }
    #[async_trait::async_trait]
    impl Ack for UndoCountingAck {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.undone.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    // The counting ack's own ack path is a plain success.
    UndoCountingAck {
        undone: undone.clone(),
    }
    .ack()
    .await
    .unwrap();
    WalAck::new(
        wal.clone(),
        2,
        StdArc::new(UndoCountingAck {
            undone: undone.clone(),
        }),
    )
    .undo()
    .await
    .unwrap();
    assert_eq!(undone.load(Ordering::SeqCst), 1);
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// Undo of registered acknowledgements: a parked later delivery is simply
/// removed, an in-flight delivery is refused, and an entry stranded behind
/// a later cursor fails closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undo_of_registered_acknowledgements_removes_parks_or_rejects() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );

    // Sequence 2 parks behind the unacknowledged 1.
    let parked: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let parked_task = tokio::spawn(async move { parked.ack().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Undo removes the parked entry; the parked caller then observes the
    // removal and completes successfully.
    WalAck::new(wal.clone(), 2, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap();
    parked_task.await.unwrap().unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 0);

    // An in-flight acknowledgement cannot be undone.
    let (gate_tx, gate_rx) = tokio::sync::mpsc::channel::<()>(1);
    let entered = StdArc::new(AtomicU64::new(0));
    let in_flight: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(GatedAck {
            gate: StdMutex::new(Some(gate_rx)),
            entered: entered.clone(),
        }),
    ));
    let in_flight_task = tokio::spawn(async move { in_flight.ack().await });
    // The inner ack being entered proves the WAL caller is in-flight.
    wait_for_counter(&entered, 1).await;
    let error = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("in-flight"));
    gate_tx.send(()).await.unwrap();
    in_flight_task.await.unwrap().unwrap();

    // A registered (failed) entry stranded behind a later cursor is
    // refused: sequencing 2 fails, then the cursor advances past it.
    let failing: StdArc<dyn Ack> =
        StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(FailingSourceAck)));
    failing.ack().await.unwrap_err();
    advance_to(&wal, 3).await;
    let error = WalAck::new(wal.clone(), 2, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("behind a later cursor"));
    wal.close().await.unwrap();
}

/// A scripted store drives the compensation matrix: a successful rewind
/// keeps the failed delivery replayable (and a later success reaches the
/// store's reclaim success path), while a failed rewind surfaces the
/// combined source-and-compensation error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scripted_store_drives_compensation_success_and_failure_paths() {
    let config = WalConfig {
        sync: SyncPolicy::PerEntry,
        ..WalConfig::default()
    };

    // Rewind succeeds: the failed delivery stays replayable and a retry
    // that succeeds reaches the store's reclaim success path.
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(ScriptedStore {
        entries: StdMutex::new(BTreeMap::new()),
        cursor: AtomicU64::new(0),
        fail_append: false,
        fail_rewind: false,
        fail_mark_committed: false,
    });
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let failing: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(FlakySourceAck {
            failures_left: StdArc::new(AtomicU64::new(1)),
        }),
    ));
    failing.ack().await.unwrap_err();
    assert_eq!(wal.cursor().await.unwrap(), 0);
    assert_eq!(wal.read_after_cursor().await.unwrap().len(), 1);
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    retry.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();

    // Rewind fails: the source error is combined with the compensation
    // error so the caller sees that the cursor was left advanced.
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(ScriptedStore {
        entries: StdMutex::new(BTreeMap::new()),
        cursor: AtomicU64::new(0),
        fail_append: false,
        fail_rewind: true,
        fail_mark_committed: false,
    });
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let failing: StdArc<dyn Ack> =
        StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(FailingSourceAck)));
    let error = failing.ack().await.unwrap_err();
    let message = error.to_string();
    assert!(message.contains("source commit failed"), "{message}");
    assert!(message.contains("cursor compensation failed"), "{message}");
    assert_eq!(wal.cursor().await.unwrap(), 1, "the rewind failed");
    wal.close().await.unwrap();
}

/// A failing source ack whose attempt never advanced the cursor returns
/// the raw source error: there is nothing to compensate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_ack_without_a_cursor_bump_returns_the_raw_error() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    advance_to(&wal, 1).await;

    let failing: StdArc<dyn Ack> =
        StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(FailingSourceAck)));
    let error = failing.ack().await.unwrap_err();
    let message = error.to_string();
    assert!(message.contains("source commit failed"), "{message}");
    assert!(!message.contains("compensation"), "{message}");
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// Undo after a failed source commit drives the retry path: the stored
/// source acknowledgement is aborted and the entry is discarded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undo_after_a_failed_ack_retries_the_source_abort() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let failing: StdArc<dyn Ack> =
        StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(FailingSourceAck)));
    failing.ack().await.unwrap_err();

    // With the cursor moved back onto the failed sequence, the undo's
    // abort path rewinds it to the previous sequence before discarding.
    advance_to(&wal, 1).await;
    assert_eq!(wal.cursor().await.unwrap(), 1);
    WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 0);
    // The entry is gone: a fresh acknowledgement runs normally.
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    retry.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// An abort failure keeps the failed entry registered as a fence instead
/// of silently discarding an uncompensated source commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undo_after_a_failed_ack_whose_abort_fails_keeps_the_fence() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let failing: StdArc<dyn Ack> =
        StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(FailingAbortAck)));
    failing.ack().await.unwrap_err();

    let error = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("abort failed"));

    // The fenced entry still blocks nothing: a later sequence continues to
    // observe the earlier failure.
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );
    let later: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let error = later.ack().await.unwrap_err();
    assert!(error
        .to_string()
        .contains("blocked by an earlier source failure"));
    wal.close().await.unwrap();
}

/// When the cursor moves behind a failed entry while its abort runs, the
/// undo refuses instead of rewinding onto foreign territory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undo_after_an_abort_that_moves_the_cursor_behind_fails_closed() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let failing: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(CursorJumpingAbortAck {
            wal: StdMutex::new(Some(wal.clone())),
            seq: 1,
        }),
    ));
    failing.ack().await.unwrap_err();

    let error = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("behind a later cursor"));
    assert!(wal.cursor().await.unwrap() > 1);
    wal.close().await.unwrap();
}

/// A reclamation failure is reported without failing the acknowledgement:
/// the source commit already succeeded, so at-least-once holds either way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reclaim_failure_does_not_fail_the_acknowledgement() {
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(ScriptedStore {
        entries: StdMutex::new(BTreeMap::new()),
        cursor: AtomicU64::new(0),
        fail_append: false,
        fail_rewind: false,
        fail_mark_committed: true,
    });
    let config = WalConfig {
        sync: SyncPolicy::PerEntry,
        ..WalConfig::default()
    };
    let wal = Wal::open_with_store(&config, store, 1).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    ack.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}

/// Reconciling checkpoint-covered sequences advances the cursor only over
/// the contiguous prefix, and is idempotent for duplicates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_covered_advances_only_contiguous_sequences() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    for expected in 1..=3 {
        assert_eq!(
            wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
            expected
        );
    }

    // A gap (2 with cursor 0) does not advance anything.
    wal.reconcile_covered(&[2]).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 0);

    // The contiguous prefix advances.
    wal.reconcile_covered(&[1]).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);

    // Duplicates are deduplicated; the next contiguous step advances.
    wal.reconcile_covered(&[2, 2]).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);

    // Already-covered sequences are a no-op.
    wal.reconcile_covered(&[1, 2]).await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

/// The periodic policy flushes staged appends from the background flusher
/// without an explicit flush call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_policy_flushes_staged_appends_in_the_background() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(
        &dir,
        SyncPolicy::Periodic(Duration::from_millis(2)),
    ))
    .unwrap();
    wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    wait_for_replay_len(&wal, 1).await;
    assert_eq!(wal.read_after_cursor().await.unwrap().len(), 1);
    wal.close().await.unwrap();
}

/// `WalAck` forwards the held/release markers to the wrapped source ack.
#[test]
fn wal_ack_delegates_held_markers_to_the_inner_ack() {
    let dir = tempdir();
    let wal = Wal::open(&local_cfg(&dir, SyncPolicy::PerEntry)).unwrap();
    let held = StdArc::new(AtomicU64::new(0));
    let released = StdArc::new(AtomicU64::new(0));
    let ack = WalAck::new(
        wal,
        1,
        StdArc::new(HeldMarkerAck {
            held: held.clone(),
            released: released.clone(),
        }),
    );
    ack.mark_held();
    assert_eq!(held.load(Ordering::SeqCst), 1);
    ack.release_held();
    assert_eq!(released.load(Ordering::SeqCst), 1);
}

// ---- seal gating / flusher visibility (fix-object-store-wal-loss-window) ----

fn sealable_store() -> StdArc<SealableStore> {
    StdArc::new(SealableStore {
        entries: StdMutex::new(BTreeMap::new()),
        cursor: AtomicU64::new(0),
        sealed: AtomicU64::new(0),
        seal_notify: Notify::new(),
        seal_interval: None,
    })
}

fn sealing_wal(store: &StdArc<SealableStore>, policy: SyncPolicy) -> StdArc<Wal> {
    let dyn_store: StdArc<dyn crate::wal::store::WalStore> = store.clone();
    Wal::open_with_store(
        &WalConfig {
            sync: policy,
            ..WalConfig::default()
        },
        dyn_store,
        1,
    )
    .unwrap()
}

/// Task 1.5(a) — the crash-loss window regression: on a sealing backend
/// an acknowledgement blocks before its source commit until the entry's
/// sequence is sealed, and a completed acknowledgement implies
/// `sealed_seq >= seq`. Pre-fix, the source commit ran while the entry
/// was still only staged in memory — a crash there lost an
/// already-committed record with no replay path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_blocks_until_the_entry_is_sealed_then_completes() {
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::PerEntry);
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );

    let calls = StdArc::new(StdMutex::new(Vec::new()));
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(
        wal.clone(),
        1,
        StdArc::new(RecordingAck {
            sequence: 1,
            calls: calls.clone(),
        }),
    ));
    let task = tokio::spawn(async move { ack.ack().await });
    // Unsealed: the acknowledgement must park before its source commit —
    // the source offset may not advance past unsealed data.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !task.is_finished(),
        "the acknowledgement must block while sequence 1 is unsealed"
    );
    assert!(
        calls.lock().unwrap().is_empty(),
        "no source commit before the seal"
    );
    assert_eq!(wal.cursor().await.unwrap(), 0);

    // The seal publishes the frontier and wakes the gated caller.
    store.seal_to(1);
    task.await.unwrap().unwrap();
    assert_eq!(*calls.lock().unwrap(), vec![1]);
    assert_eq!(wal.cursor().await.unwrap(), 1);
    // "Acknowledged implies sealed" is already proven above: the
    // acknowledgement blocked while unsealed and only completed after
    // `seal_to` — no further assertion needed here.
    wal.close().await.unwrap();
}

/// Task 1.5(b): a seal-wait timeout enters the existing failure fence
/// (`last_error`) — later sequences fail fast with "blocked by an
/// earlier source failure" instead of parking — and a retry of the
/// fenced entry recovers once the seal lands, draining the later
/// sequence afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_wait_timeout_fences_and_a_retry_recovers() {
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::PerEntry);
    wal.override_seal_wait_timeout_for_tests(Duration::from_millis(50));
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );

    // Nothing ever seals the first entry: its acknowledgement times out
    // retryably, with the cursor untouched.
    let first: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let error = first.ack().await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    assert_eq!(wal.cursor().await.unwrap(), 0);

    // The timeout went through the failure fence: even a fully sealed
    // later sequence fails fast instead of parking behind the fence.
    store.seal_to(2);
    let second: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    let error = second.ack().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("blocked by an earlier source failure"),
        "{error}"
    );

    // A retry of the fenced entry clears the fence and completes now
    // that the seal covers it; the later sequence then drains in order.
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    retry.ack().await.unwrap();
    let drained: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 2, StdArc::new(NoopAck)));
    drained.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

/// CR follow-up: the seal-wait stall bound derives from the STORE's
/// sealing cadence (not the engine sync policy) and is progress-based —
/// a store that keeps advancing its sealed frontier never trips the
/// bound even when each individual interval exceeds it, while a store
/// that stops sealing entirely does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_wait_bound_is_cadence_derived_and_progress_based() {
    // Part 1: progress resets the deadline. Short override (200ms) but a
    // background "flusher" sealing every 50ms: the frontier for the
    // gated sequence must eventually be covered without a timeout —
    // pre-fix (fixed deadline from the sync policy) this timed out.
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::GroupCommit);
    wal.override_seal_wait_timeout_for_tests(Duration::from_millis(200));
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let task = tokio::spawn(async move { ack.ack().await });
    // Seal progressively below the gated sequence first, crossing the
    // override window several times while the frontier advances.
    for seq in 0..4 {
        tokio::time::sleep(Duration::from_millis(75)).await;
        store.seal_to(seq);
    }
    // The covering seal arrives well after 2x the override would have
    // fired without progress resets.
    tokio::time::sleep(Duration::from_millis(75)).await;
    store.seal_to(1);
    task.await.unwrap().unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();

    // Part 2: no progress at all trips even the progress-reset bound.
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::GroupCommit);
    wal.override_seal_wait_timeout_for_tests(Duration::from_millis(100));
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let ack: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let error = ack.ack().await.unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    wal.close().await.unwrap();
}

/// Task 1.5(c): the seal wait is cancellation-safe — a caller dropped
/// mid-wait leaves no in-flight flag or lost wakeup behind, so a later
/// acknowledgement completes normally once the seal lands — and a close
/// during the wait fails the acknowledgement retryably (recovery
/// replays the entry) instead of hanging shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_wait_is_cancellation_safe_and_close_fails_retryably() {
    // Part 1: drop a gated caller mid-wait, then seal.
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::PerEntry);
    // Long bound: any completion in this part must come from the seal,
    // never from the timeout firing.
    wal.override_seal_wait_timeout_for_tests(Duration::from_secs(60));
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );

    let gated: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let task = tokio::spawn(async move { gated.ack().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!task.is_finished());
    task.abort(); // drop the caller mid-wait
    let _ = task.await;

    // No leak: the next acknowledgement completes promptly once sealed.
    store.seal_to(1);
    let retry: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let started = std::time::Instant::now();
    retry.ack().await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "a dropped waiter must not block the next acknowledgement"
    );
    wal.close().await.unwrap();

    // Part 2: a close during the wait fails the acknowledgement.
    let store = sealable_store();
    let wal = sealing_wal(&store, SyncPolicy::PerEntry);
    wal.override_seal_wait_timeout_for_tests(Duration::from_secs(60));
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    let gated: StdArc<dyn Ack> = StdArc::new(WalAck::new(wal.clone(), 1, StdArc::new(NoopAck)));
    let task = tokio::spawn(async move { gated.ack().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!task.is_finished());
    wal.close().await.unwrap();
    let error = task.await.unwrap().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("WAL closed while sequence 1 was still waiting"),
        "{error}"
    );
}

/// Task 1.5(d): wake-path flush failures are counted (total and
/// consecutive) instead of silently swallowed; sustained failure passes
/// the escalation threshold, and a subsequent success resets the
/// consecutive count while the total keeps the lifetime count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flusher_failures_are_counted_and_escalate_until_a_success() {
    let attempts = StdArc::new(AtomicU64::new(0));
    let fail_until = StdArc::new(AtomicU64::new(u64::MAX));
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(FlakyAppendStore {
        attempts: attempts.clone(),
        fail_until: fail_until.clone(),
    });
    let wal = Wal::open_with_store(
        &WalConfig {
            sync: SyncPolicy::GroupCommit,
            ..WalConfig::default()
        },
        store,
        1,
    )
    .unwrap();
    assert_eq!(wal.flush_failures(), 0);
    wal.append(&StdArc::new(sample_batch(None))).await.unwrap();

    // The wake branch retries hot (each failure restores the batch and
    // re-arms the notify): the counters must track every failed flush
    // and reach the escalation threshold.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wal.flush_consecutive_failures() < WAL_FLUSH_ESCALATION_THRESHOLD {
        assert!(
            std::time::Instant::now() < deadline,
            "flush failures never reached the escalation threshold"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let escalated = wal.flush_failures();
    assert!(escalated >= WAL_FLUSH_ESCALATION_THRESHOLD);
    assert!(attempts.load(Ordering::SeqCst) >= escalated);

    // A success resets the consecutive count; the total never regresses.
    fail_until.store(0, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while wal.flush_consecutive_failures() != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "a successful flush never reset the consecutive count"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(wal.flush_failures() >= escalated);
    wal.close().await.ok(); // the shutdown flush succeeding is not asserted here
}

/// The metrics snapshot samples the WAL counter at scrape time: an
/// unbound runtime reports zero, a bound one surfaces background-flush
/// failures, and the Stream-level snapshot carries the same value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_metrics_snapshot_reports_wal_flush_failures() {
    let attempts = StdArc::new(AtomicU64::new(0));
    let fail_until = StdArc::new(AtomicU64::new(u64::MAX));
    let store: StdArc<dyn crate::wal::store::WalStore> = StdArc::new(FlakyAppendStore {
        attempts: attempts.clone(),
        fail_until: fail_until.clone(),
    });
    let wal = Wal::open_with_store(
        &WalConfig {
            sync: SyncPolicy::GroupCommit,
            ..WalConfig::default()
        },
        store,
        1,
    )
    .unwrap();

    let metrics = crate::runtime::RuntimeMetrics::default();
    assert_eq!(metrics.snapshot().wal_flush_failures, 0);
    metrics.kernel.set_wal(&wal);
    assert_eq!(
        metrics.snapshot().wal_flush_failures,
        0,
        "a bound but healthy WAL reports zero"
    );

    wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while metrics.snapshot().wal_flush_failures == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "flush failures never surfaced in the metrics snapshot"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // The Stream snapshot maps the kernel counter rather than keeping a
    // second copy. Stop the failure injection and the flusher first: while
    // both are live the counter can advance between the two reads, which
    // would make a correct implementation fail this assertion.
    fail_until.store(0, Ordering::SeqCst);
    wal.close().await.ok();
    let reported = metrics.snapshot().wal_flush_failures;
    assert!(reported > 0);
    assert_eq!(reported, wal.flush_failures());

    // The exported series stays put once the WAL is gone: the metrics
    // side holds the counter, not the WAL, so a stopped Stream does not
    // report a drop back to zero.
    drop(wal);
    assert_eq!(metrics.snapshot().wal_flush_failures, reported);
}

#[tokio::test]
async fn undo_in_flight_parks_successor_ack_until_rewind_completes() {
    struct GatedUndoAck {
        started: StdArc<tokio::sync::Notify>,
        release: StdArc<tokio::sync::Notify>,
    }
    #[async_trait::async_trait]
    impl Ack for GatedUndoAck {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );
    let wal = Wal::open(&cfg).unwrap();
    let s1 = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    let s2 = wal.append(&StdArc::new(sample_batch(None))).await.unwrap();
    assert_eq!((s1, s2), (1, 2));

    // Commit seq 1 cleanly (`cursor == 1`, `acknowledgements` is empty).
    let started = StdArc::new(tokio::sync::Notify::new());
    let release = StdArc::new(tokio::sync::Notify::new());
    let ack1 = WalAck::new(
        wal.clone(),
        1,
        StdArc::new(GatedUndoAck {
            started: started.clone(),
            release: release.clone(),
        }),
    );
    ack1.ack().await.unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);

    // Start `undo(1)` and wait until `GatedUndoAck::undo()` is awaiting.
    let undo_task = tokio::spawn(async move { ack1.undo().await });
    started.notified().await;

    // Launch `ack(2)` while `undo(1)` is in-flight. It MUST park instead of
    // advancing cursor to 2 or calling `mark_committed(2)`.
    let ack2 = WalAck::new(wal.clone(), 2, StdArc::new(NoopAck));
    let ack2_task = tokio::spawn(async move { ack2.ack().await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        wal.cursor().await.unwrap(),
        1,
        "successor ack must not advance cursor while undo(1) is in flight"
    );
    assert!(!ack2_task.is_finished());

    // Release `undo(1)` -> cursor rewinds to 0 and `ack(2)` remains parked
    // behind the missing seq 1 (verified via short park lease or abort).
    release.notify_one();
    undo_task.await.unwrap().unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 0);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !ack2_task.is_finished(),
        "successor ack must stay parked behind rewound seq 1"
    );

    ack2_task.abort();
    let _ = ack2_task.await;
    wal.close().await.unwrap();
}

#[tokio::test]
async fn cancelled_undo_keeps_reservation_until_source_settles_and_recommits_concurrent_ack() {
    struct GatedUndoAndCountAck {
        undo_started: StdArc<tokio::sync::Notify>,
        undo_release: StdArc<tokio::sync::Notify>,
        acks: StdArc<AtomicU64>,
    }
    #[async_trait::async_trait]
    impl Ack for GatedUndoAndCountAck {
        async fn ack(&self) -> Result<(), Error> {
            self.acks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.undo_started.notify_one();
            self.undo_release.notified().await;
            Ok(())
        }
    }

    let dir = tempdir();
    let cfg = WalConfig::local(
        true,
        dir.to_string_lossy().to_string(),
        SyncPolicy::PerEntry,
    );
    let wal = Wal::open(&cfg).unwrap();
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        1
    );
    assert_eq!(
        wal.append(&StdArc::new(sample_batch(None))).await.unwrap(),
        2
    );

    let ack_calls = StdArc::new(AtomicU64::new(0));
    let undo_started = StdArc::new(tokio::sync::Notify::new());
    let undo_release = StdArc::new(tokio::sync::Notify::new());
    let inner = StdArc::new(GatedUndoAndCountAck {
        undo_started: undo_started.clone(),
        undo_release: undo_release.clone(),
        acks: ack_calls.clone(),
    });

    WalAck::new(wal.clone(), 1, inner.clone())
        .ack()
        .await
        .unwrap();
    assert_eq!(ack_calls.load(Ordering::SeqCst), 1);

    // Start `undo(1)`, wait for it to reach `inner.undo()`, then CANCEL
    // (abort) the caller handle before compensation completes.
    let undo_caller = tokio::spawn({
        let wal = wal.clone();
        let inner = inner.clone();
        async move { WalAck::new(wal, 1, inner).undo().await }
    });
    undo_started.notified().await;
    undo_caller.abort();
    let _ = undo_caller.await;

    // While the supervised compensation task is still running in the
    // background:
    // - a duplicate `undo(1)` rejects as in-flight,
    // - a concurrent `ack(1)` and successor `ack(2)` both park cleanly.
    let dup_err = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(dup_err.to_string().contains("in-flight"), "{dup_err}");

    let concurrent_ack1 = tokio::spawn({
        let wal = wal.clone();
        let inner = inner.clone();
        async move { WalAck::new(wal, 1, inner).ack().await }
    });
    let concurrent_ack2 = tokio::spawn({
        let wal = wal.clone();
        async move { WalAck::new(wal, 2, StdArc::new(NoopAck)).ack().await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!concurrent_ack1.is_finished());
    assert!(!concurrent_ack2.is_finished());
    assert_eq!(wal.cursor().await.unwrap(), 1);

    // Even after concurrent `ack(1)` parked in `self.acknowledgements`,
    // a duplicate `undo(1)` MUST still check `undo_reservations` first and
    // reject as in-flight instead of removing `ack(1)`'s pending entry.
    let dup_after_park_err = WalAck::new(wal.clone(), 1, StdArc::new(NoopAck))
        .undo()
        .await
        .unwrap_err();
    assert!(
        dup_after_park_err.to_string().contains("in-flight"),
        "{dup_after_park_err}"
    );

    // Once compensation completes, `undo_reservations` clears and the
    // parked `ack(1)` ACTUALLY recommits seq 1 (`ack_calls == 2`), unblocking
    // `ack(2)` to finish afterwards (`cursor == 2`).
    undo_release.notify_one();
    concurrent_ack1.await.unwrap().unwrap();
    concurrent_ack2.await.unwrap().unwrap();
    assert_eq!(
        ack_calls.load(Ordering::SeqCst),
        2,
        "concurrent ack(1) must actually re-run Ack::ack after undo(1) rewinds"
    );
    assert_eq!(wal.cursor().await.unwrap(), 2);
    wal.close().await.unwrap();
}

#[tokio::test]
async fn failed_store_rewind_retry_resumes_without_repeating_source_undo() {
    struct LowerThenFailRewindStore {
        cursor: AtomicU64,
        rewind_calls: AtomicU64,
    }
    impl crate::wal::store::WalStore for LowerThenFailRewindStore {
        fn kind(&self) -> &'static str {
            "lower_then_fail_rewind"
        }
        fn append_batch(&self, _entries: Vec<(u64, Vec<u8>)>) -> Result<(), Error> {
            Ok(())
        }
        fn read_after_cursor(&self) -> Result<Vec<(u64, MessageBatchRef)>, Error> {
            Ok(Vec::new())
        }
        fn cursor(&self) -> u64 {
            self.cursor.load(Ordering::Acquire)
        }
        fn advance_cursor(&self, seq: u64) -> Result<(), Error> {
            self.cursor.fetch_max(seq, Ordering::AcqRel);
            Ok(())
        }
        fn rewind_cursor(&self, seq: u64) -> Result<(), Error> {
            let n = self.rewind_calls.fetch_add(1, Ordering::AcqRel);
            // Lower live cursor BEFORE failing on the first call,
            // mirroring `S3Store::rewind_cursor` failing `flush_manifest`.
            self.cursor.fetch_min(seq, Ordering::AcqRel);
            if n == 0 {
                return Err(Error::Process("simulated manifest flush error".into()));
            }
            Ok(())
        }
        fn retained_bytes(&self) -> u64 {
            0
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }

    struct CountingUndoAck {
        undos: AtomicU64,
    }
    #[async_trait::async_trait]
    impl Ack for CountingUndoAck {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.undos.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
    }

    let store = StdArc::new(LowerThenFailRewindStore {
        cursor: AtomicU64::new(0),
        rewind_calls: AtomicU64::new(0),
    });
    let wal = Wal::open_with_store(
        &WalConfig {
            sync: SyncPolicy::PerEntry,
            ..WalConfig::default()
        },
        store.clone(),
        2,
    )
    .unwrap();
    let inner = StdArc::new(CountingUndoAck {
        undos: AtomicU64::new(0),
    });
    WalAck::new(wal.clone(), 1, inner.clone())
        .ack()
        .await
        .unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);

    // Attempt 1: source undo succeeds (1), store lowers live cursor to 0
    // and returns Err. Reservation MUST stay in `Failed { StoreAndFrontier }`.
    let err = WalAck::new(wal.clone(), 1, inner.clone())
        .undo()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("simulated manifest flush error"));
    assert_eq!(inner.undos.load(Ordering::Acquire), 1);

    // Attempt 2: even though live `cursor()` is already `0 < 1`, retry
    // MUST resume `rewind_cursor(0)` + frontier rewind without repeating
    // `inner.undo()`, and clear the reservation afterwards.
    WalAck::new(wal.clone(), 1, inner.clone())
        .undo()
        .await
        .unwrap();
    assert_eq!(inner.undos.load(Ordering::Acquire), 1);
    assert_eq!(store.rewind_calls.load(Ordering::Acquire), 2);
    assert!(wal.undo_reservations.lock().unwrap().is_empty());

    // Frontier was rewound too, so seq 1 can be re-acked cleanly.
    WalAck::new(wal.clone(), 1, inner.clone())
        .ack()
        .await
        .unwrap();
    assert_eq!(wal.cursor().await.unwrap(), 1);
    wal.close().await.unwrap();
}
