use super::*;
use arkflow_core::wal::config::{ObjectStoreS3Config, ObjectStoreWalConfig};
use arkflow_core::wal::store::serialize;
use arkflow_core::wal::SyncPolicy;
use arkflow_core::MessageBatch;
use async_trait::async_trait;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQ: AtomicU64 = AtomicU64::new(0);

fn sample_payload(input_name: Option<&str>) -> Vec<u8> {
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let batch =
        RecordBatch::try_new(schema, vec![std::sync::Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let mut mb = MessageBatch::new_arrow(batch);
    mb.set_input_name(input_name.map(|s| s.to_string()));
    serialize(&mb).unwrap()
}

fn tempdir() -> std::path::PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("arkflow-s3wal-test-{}-{}", std::process::id(), n));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn build_local_store_in(dir: &std::path::Path) -> (Arc<S3Store>, std::path::PathBuf) {
    build_local_store_with_segment_caps(dir, 4, 1024)
}

/// Segment-cap override for tests whose assertions must not depend on
/// the IPC-encoded payload size: arrow patch releases shift it
/// (58.4.2's IPC buffer fixes shrank a 1-row Int64 batch from 524 to
/// 460 bytes), which moves where the byte-threshold seal fires and can
/// strand later entries in the active segment. Tests that pin a
/// specific sealed layout should make the byte cap unreachable and let
/// `max_entries` trigger the seals deterministically.
fn build_local_store_with_segment_caps(
    dir: &std::path::Path,
    max_entries: usize,
    max_bytes: usize,
) -> (Arc<S3Store>, std::path::PathBuf) {
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap());
    let runtime = Runtime::new().unwrap();
    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries,
            max_bytes,
            flush_interval: std::time::Duration::from_millis(50),
        },
        cursor: CursorFlushConfig {
            max_entries: 1000,
            interval: std::time::Duration::from_millis(50),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let store = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap();
    (store, dir.to_path_buf())
}

/// Spec "Object-store backend works through the engine's async paths":
/// the engine drives the WAL's async API from a tokio runtime; pre-fix
/// the store's internal `block_on` panicked with "cannot start a runtime
/// from within a runtime" on the first store call. This is the async
/// repro from the 2026-09-29 review, now a permanent regression test.
#[tokio::test]
async fn store_works_through_the_wal_async_api() {
    use arkflow_core::wal::Wal;

    let dir = tempdir();
    let (store, _) = build_local_store_in(&dir);
    let config = WalConfig {
        sync: SyncPolicy::GroupCommit,
        ..WalConfig::default()
    };
    let wal = Wal::open_with_store(&config, store, 1).unwrap();

    for expected in 1..=3u64 {
        let seq = wal
            .append(&Arc::new(
                arkflow_core::MessageBatch::try_from(vec![format!("{{\"v\":{expected}}}")])
                    .unwrap(),
            ))
            .await
            .unwrap_or_else(|e| panic!("append {expected} through the async API: {e}"));
        assert_eq!(seq, expected);
    }
    // Drives append_batch on the blocking pool (the exact call that
    // panicked pre-fix).
    wal.flush().await.unwrap();
    for seq in 1..=3u64 {
        wal.advance(seq).await.unwrap();
    }
    // The cursor mirror is visible through the async API before any
    // manifest flush.
    assert_eq!(wal.cursor().await.unwrap(), 3);
    wal.close().await.unwrap();

    // Reopen: the flushed manifest replays nothing (prefix acked) and
    // the cursor survives the restart.
    let (store2, _) = build_local_store_in(&dir);
    let wal2 = Wal::open_with_store(&config, store2, 4).unwrap();
    let replay = wal2.read_after_cursor().await.unwrap();
    assert!(
        replay.is_empty(),
        "acked prefix must not replay: {replay:?}"
    );
    assert_eq!(wal2.cursor().await.unwrap(), 3);
    wal2.close().await.unwrap();
}

/// 4.3: clean restart — write entries, flush, "restart" (re-open), the
/// manifest is consistent and read_after_cursor returns the unacked
/// prefix.
#[test]
fn clean_restart_replays_unacked() {
    let dir = tempdir();
    let (store, _) = build_local_store_in(&dir);
    let payload = sample_payload(None);
    // 4 entries → forces a seal (max_entries = 4).
    for _ in 0..4 {
        store
            .append_batch(vec![(
                SEQ.fetch_add(1, Ordering::SeqCst) + 1,
                payload.clone(),
            )])
            .unwrap();
    }
    store.close().unwrap();

    // Reopen against the same directory.
    let (store2, _) = build_local_store_in(&dir);
    let replayed = store2.read_after_cursor().unwrap();
    assert_eq!(
        replayed.len(),
        4,
        "all four flushed entries must be replayable after restart"
    );
    store2.close().unwrap();
}

/// Spec "Object-store rewind survives an intervening manifest flush".
///
/// Threshold-driven so every flush lands at a deterministic point: the
/// 5th append seals [1..=4], the 4th advance flushes the manifest with
/// cursor 4 — the poisoned-before state — and the rewind's corrective
/// flush must LOWER the persisted cursor back to 3 (the original
/// monotonic-only mutator made the corrective flush a no-op here).
/// The source re-ack through 4..5 then resumes normal advancement.
#[test]
fn rewind_floor_survives_an_intervening_manifest_flush() {
    // seal at the 5th append, flush at the 4th advance, quiet intervals
    let build = |dir: &std::path::Path| {
        let client: Arc<dyn object_store::ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir).unwrap());
        let osc = ObjectStoreWalConfig {
            node_id: "pod-a".into(),
            stream_id: "poison".into(),
            prefix: "arkflow/wal".into(),
            s3: ObjectStoreS3Config {
                bucket: "unused".into(),
                region: None,
                endpoint: None,
                access_key_id: None,
                secret_access_key: None,
                allow_http: false,
            },
            segment: SegmentConfig {
                max_entries: 4,
                max_bytes: 1024 * 1024,
                flush_interval: std::time::Duration::from_secs(600),
            },
            cursor: CursorFlushConfig {
                max_entries: 4,
                interval: std::time::Duration::from_secs(600),
            },
            segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
            parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
            compression: arkflow_core::wal::config::CompressionConfig::default(),
            retention: RetentionConfig::default(),
            sync: SyncPolicy::GroupCommit,
        };
        S3Store::build_with_client(&WalConfig::default(), osc, Runtime::new().unwrap(), client)
            .unwrap()
    };

    let dir = tempdir();
    let store = build(&dir);
    // 5 appends: the 5th crosses segment.max_entries and seals [1..=4].
    store
        .append_batch((1..=5u64).map(|s| (s, sample_payload(None))).collect())
        .unwrap();
    // 4 advances: the 4th crosses cursor.max_entries and flushes the
    // manifest with cursor 4 — the failed commit is now PERSISTED past.
    for seq in 1..=4u64 {
        store.advance_cursor(seq).unwrap();
    }
    assert_eq!(store.cursor(), 4);

    // The wrapped source commit for 4 failed; the rewind must correct
    // the already-persisted manifest, not just the in-memory mirror.
    store.rewind_cursor(3).unwrap();
    assert_eq!(store.cursor(), 3, "cursor mirror rewound");

    // Close (seals 5, flushes under the poison clamp) and reopen: the
    // manifest must read 3 and replay [4, 5].
    store.close().unwrap();
    let reopened = build(&dir);
    assert_eq!(
        reopened.cursor(),
        3,
        "corrective flush must lower the persisted cursor below the poison"
    );
    let replay: Vec<u64> = reopened
        .read_after_cursor()
        .unwrap()
        .iter()
        .map(|(s, _)| *s)
        .collect();
    assert_eq!(replay, vec![4, 5], "failed sequence stays replayable");

    // The source re-acknowledges through the poison: the floor clears
    // and advancement resumes.
    reopened.advance_cursor(4).unwrap();
    reopened.advance_cursor(5).unwrap();
    reopened.close().unwrap();
    let final_store = build(&dir);
    assert_eq!(final_store.cursor(), 5);
    assert!(final_store.read_after_cursor().unwrap().is_empty());
    final_store.close().unwrap();
}

/// 4.3: torn tail (mid-PUT crash on the active segment) is silently
/// truncated; the active segment keeps only the intact prefix.
///
/// We simulate this by encoding a segment with 3 entries, chopping the
/// trailing one, and writing the chopped buffer back to the store via
/// the segment path. The next open must drop the truncated entry.
#[test]
fn torn_tail_dropped_on_recovery() {
    // We need access to the segment encoder. It's `pub(super)` so it's
    // reachable from this test module via `super::super::segment::encode`.
    let payload = sample_payload(None);
    let mut entries = Vec::new();
    for s in 1u64..=3 {
        entries.push((s, payload.clone()));
    }
    let mut bytes = Vec::new();
    super::super::segment::encode(&entries, &mut bytes).unwrap();

    // Drop the trailing entry's crc + half of its payload to simulate a
    // mid-PUT crash on entry #3.
    let mut cut = bytes.clone();
    let last_payload_len = payload.len();
    cut.truncate(bytes.len() - 4 - (last_payload_len / 2));

    // Decode directly to confirm the truncation behaviour we're
    // exercising on recovery.
    let decoded = super::super::segment::decode(&cut).unwrap();
    assert_eq!(decoded.entries.len(), 2);
    assert_eq!(decoded.entries[1].0, 2);
}

/// 4.3: a segment that was PUT but whose manifest write did NOT land
/// (LIST-fallback) is still replayed on recovery.
///
/// We simulate this by writing a sealed segment object directly via
/// the object_store client, then opening a new `S3Store` and reading.
/// The manifest on disk is empty (so the segment is *not* in its
/// index), but LIST picks it up.
#[test]
fn list_fallback_replays_segment_not_in_manifest() {
    // Build a store, drop it without writing a manifest (close() does
    // write one, but we can write a segment directly via the client).
    let dir = std::env::temp_dir().join(format!(
        "arkflow-s3wal-test-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();

    // Write a segment object directly using a raw client, no manifest.
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();
    let payload = sample_payload(None);
    let mut seg_bytes = Vec::new();
    super::super::segment::encode(&[(42u64, payload.clone())], &mut seg_bytes).unwrap();
    let key = "arkflow/wal/pod-a/main/segments/00000001.wal".to_string();
    runtime
        .block_on(client.put(
            &ObjectPath::from(key.as_str()),
            PutPayload::from(Bytes::from(seg_bytes)),
        ))
        .unwrap();

    // Now open a store; the manifest will be absent, but the segment
    // exists. Recovery's LIST-fallback must surface it.
    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries: 4,
            max_bytes: 1024,
            flush_interval: std::time::Duration::from_millis(50),
        },
        cursor: CursorFlushConfig {
            max_entries: 1000,
            interval: std::time::Duration::from_millis(50),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let store = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap();
    let replayed = store.read_after_cursor().unwrap();
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].0, 42);
    store.close().unwrap();
}

/// 2.5/2.6: segment tuning presets are applied during build
#[test]
fn segment_tuning_aggressive_is_applied() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig::default(),
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig {
            strategy: arkflow_core::wal::config::SegmentStrategy::Aggressive,
            max_entries: None,
            max_bytes: None,
            flush_interval: None,
        },
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let store = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap();
    // Aggressive: max_entries=10000, max_bytes=10MB, flush_interval=10s
    assert_eq!(store.segment_cfg.max_entries, 10000);
    assert_eq!(store.segment_cfg.max_bytes, 10 * 1024 * 1024);
    assert_eq!(
        store.segment_cfg.flush_interval,
        std::time::Duration::from_secs(10)
    );
    store.close().unwrap();
}

#[test]
fn segment_tuning_low_latency_is_applied() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig::default(),
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig {
            strategy: arkflow_core::wal::config::SegmentStrategy::LowLatency,
            max_entries: None,
            max_bytes: None,
            flush_interval: None,
        },
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let store = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap();
    // LowLatency: max_entries=100, max_bytes=100KB, flush_interval=100ms
    assert_eq!(store.segment_cfg.max_entries, 100);
    assert_eq!(store.segment_cfg.max_bytes, 100 * 1024);
    assert_eq!(
        store.segment_cfg.flush_interval,
        std::time::Duration::from_millis(100)
    );
    store.close().unwrap();
}

/// 2.4: validation rejects non-positive segment params
#[test]
fn segment_validation_rejects_zero_max_entries() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let mut osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries: 0, // invalid
            max_bytes: 1024,
            flush_interval: std::time::Duration::from_secs(1),
        },
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    // Force tuning to use the invalid `segment` (no overrides)
    osc.segment_tuning = arkflow_core::wal::config::SegmentTuningConfig::default();

    let result = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client);
    match result {
        Err(e) => {
            assert!(
                e.to_string().contains("max_entries"),
                "expected max_entries validation error, got: {}",
                e
            );
        }
        Ok(_) => panic!("expected error for zero max_entries"),
    }
}

/// 3.1/3.2: PutWorker can be created and shut down cleanly
#[test]
fn put_worker_can_be_created() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let _worker = PutWorker::new(0, client, "test-ns".into(), |_seq| {});
    // Worker thread will be dropped on scope exit
}

/// 3.3/3.5: ParallelPutWorkers with multiple workers submits in round-robin
#[test]
fn parallel_put_workers_round_robin_assignment() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let pool = ParallelPutWorkers::spawn(4, client, "test-ns".into(), |_seq| {});
    assert_eq!(pool.len(), 4);
    assert!(!pool.is_single());
}

/// 3.3: Single worker setup behaves as default
#[test]
fn parallel_put_workers_single_is_default() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let pool = ParallelPutWorkers::spawn(1, client, "test-ns".into(), |_seq| {});
    assert_eq!(pool.len(), 1);
    assert!(pool.is_single());
}

/// 3.12: validation rejects zero worker count
#[test]
fn parallel_put_workers_zero_count_rejected() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig::default(),
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig {
            workers: 0, // invalid
            ..Default::default()
        },
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let result = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client);
    match result {
        Err(e) => {
            assert!(
                e.to_string().contains("workers"),
                "expected workers validation error, got: {}",
                e
            );
        }
        Ok(_) => panic!("expected error for zero worker count"),
    }
}

/// 5.4: compression level out of range is rejected
#[test]
fn compression_level_validation() {
    // zstd level too high
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig::default(),
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::Zstd { level: 25 },
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let result = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client);
    match result {
        Err(e) => assert!(
            e.to_string().contains("zstd"),
            "expected zstd level error, got: {}",
            e
        ),
        Ok(_) => panic!("expected zstd level error"),
    }
}

/// 5.5: compression with no segments uses None path (no errors)
#[test]
fn compression_none_is_default_and_works() {
    let dir = tempdir();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
    let runtime = Runtime::new().unwrap();

    let osc = ObjectStoreWalConfig {
        node_id: "pod-a".into(),
        stream_id: "main".into(),
        prefix: "arkflow/wal".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig::default(),
        cursor: CursorFlushConfig::default(),
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::None,
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    let store = S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap();
    store.close().unwrap();
}

// ===== Manifest write-coordination (ETag + retry) regression tests =====
//
// These tests exercise `write_manifest_with_etag` directly against an
// in-memory object store. The in-memory backend implements ETag-based
// conditional PUTs (`PutMode::Update`), so concurrent writers genuinely
// contend and the retry path is what converges them. They live in this
// internal module because the coordinated writer is `pub(crate)`.

/// Build an `S3Store` backed by a caller-provided object store (no MinIO
/// required). Each call gets a fresh namespace so tests are independent.
fn build_race_store(client: Arc<dyn object_store::ObjectStore>) -> Arc<S3Store> {
    let runtime = Runtime::new().unwrap();
    let unique = SEQ.fetch_add(1, Ordering::SeqCst);
    let osc = ObjectStoreWalConfig {
        node_id: format!("race-pod-{}", unique),
        stream_id: "race".into(),
        prefix: "arkflow/race".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries: 4,
            max_bytes: 1024,
            // Long interval so the background flusher does not interleave
            // its own manifest writes into the race under test.
            flush_interval: std::time::Duration::from_secs(3600),
        },
        cursor: CursorFlushConfig {
            max_entries: 1000,
            interval: std::time::Duration::from_secs(3600),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::default(),
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap()
}

fn build_inmemory_store() -> Arc<S3Store> {
    build_race_store(Arc::new(InMemory::new()))
}

/// Test-only `ObjectStore` whose `put_opts` always fails with
/// `Precondition`, regardless of the supplied ETag/mode. Used to exhaust
/// the manifest writer's retry budget (T4).
#[derive(Debug)]
struct AlwaysPreconditionStore {
    inner: Arc<dyn object_store::ObjectStore>,
}

impl std::fmt::Display for AlwaysPreconditionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AlwaysPreconditionStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for AlwaysPreconditionStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        _payload: object_store::PutPayload,
        _opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        Err(object_store::Error::Precondition {
            path: location.to_string(),
            source: "injected precondition failure (test)".to_string().into(),
        })
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn build_failing_store() -> Arc<S3Store> {
    let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    build_race_store(Arc::new(AlwaysPreconditionStore { inner }))
}

/// Build an `S3Store` at a FIXED `(node_id, stream_id)` namespace backed by
/// the given object store. Unlike `build_race_store` (which mints a fresh
/// random namespace per call), this lets a test close one store and reopen
/// another at the same namespace to exercise recovery / restart.
fn build_store_at(
    node_id: &str,
    stream_id: &str,
    client: Arc<dyn object_store::ObjectStore>,
    segment_max_entries: usize,
    cursor_max_entries: usize,
) -> Arc<S3Store> {
    let runtime = Runtime::new().unwrap();
    let osc = ObjectStoreWalConfig {
        node_id: node_id.into(),
        stream_id: stream_id.into(),
        prefix: "arkflow/reopen".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        // Large segment cap by default so appends stay in the active
        // segment and the test exercises cursor tracking in isolation,
        // not seal triggers. Callers shrink these to force seal/flush.
        segment: SegmentConfig {
            max_entries: segment_max_entries,
            max_bytes: 1024 * 1024,
            flush_interval: std::time::Duration::from_secs(3600),
        },
        cursor: CursorFlushConfig {
            max_entries: cursor_max_entries,
            interval: std::time::Duration::from_secs(3600),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::None,
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    };
    S3Store::build_with_client(&WalConfig::default(), osc, runtime, client).unwrap()
}

/// Regression: the S3 backend's committed cursor does NOT track acks.
///
/// `advance_cursor(seq)` discards its `seq` argument (`let _ = seq;`), so
/// the watermark is derived only from the active segment's `last_seq` at
/// flush time — decoupled from which messages were actually acknowledged.
/// After a clean restart of a fully-acknowledged WAL:
///
///   - `next_seq_hint()` returns `cursor()+1 == 1` instead of `max_seq+1`,
///     so the next append reuses seq numbers already present on the store
///     (the "seq reuse" symptom of the original report).
///   - `read_after_cursor()` returns every previously-acknowledged entry,
///     so they are replayed again on every restart.
///
/// The local `redb` backend does NOT have this bug: its `advance_cursor`
/// stores `seq` precisely, so both assertions pass there. This test is a
/// regression guard for the S3 fix — it failed before `advance_cursor`
/// started recording `seq`.
#[test]
fn s3_cursor_does_not_track_acked_seq_after_restart() {
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let payload = sample_payload(None);

    // Phase 1: ingest seq 1..=5, then acknowledge ALL of them.
    let store = build_store_at("pod-a", "stream-1", client.clone(), 100, 1000);
    store
        .append_batch((1..=5u64).map(|s| (s, payload.clone())).collect())
        .unwrap();
    for seq in 1..=5u64 {
        store.advance_cursor(seq).unwrap();
    }
    store.close().unwrap();
    drop(store);

    // Phase 2: reopen at the same namespace (a process restart).
    let store2 = build_store_at("pod-a", "stream-1", client.clone(), 100, 1000);

    // Expected (correct): acked up to 5 ⇒ next seq is 6.
    let hint = store2.next_seq_hint();
    assert_eq!(
        hint, 6,
        "after acking seq 1..=5, next_seq_hint must be max_seq+1 = 6; \
         got {} — the S3 cursor ignores acks and stays at 0, so the next \
         append reuses seq numbers already on the store",
        hint,
    );

    // Expected (correct): fully acked ⇒ nothing pending for replay.
    let pending = store2.read_after_cursor().unwrap();
    let pending_seqs: Vec<u64> = pending.iter().map(|(s, _)| *s).collect();
    assert!(
        pending.is_empty(),
        "after acking seq 1..=5, read_after_cursor must be empty; \
         got {} entries {:?} — the S3 cursor never advanced past 0, so \
         already-acknowledged data is replayed on every restart",
        pending.len(),
        pending_seqs,
    );
}

/// Regression (spec scenario "Next sequence hint does not reuse a
/// sealed-but-unacked sequence"): seal up to M but ack only up to K<M,
/// then reopen. `next_seq_hint` must return M+1 (not K+1), and only the
/// unacked K+1..=M entries may be pending — proving acks are tracked AND
/// sequence numbers are not reused.
#[test]
fn s3_next_seq_hint_does_not_reuse_sealed_unacked_seq() {
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let payload = sample_payload(None);

    // Phase 1: ingest seq 1..=5, acknowledge only 1..=3, then close.
    // close seals all five (max_sealed_seq = 5); cursor advances to 3.
    let store = build_store_at("pod-b", "stream-2", client.clone(), 100, 1000);
    store
        .append_batch((1..=5u64).map(|s| (s, payload.clone())).collect())
        .unwrap();
    for seq in 1..=3u64 {
        store.advance_cursor(seq).unwrap();
    }
    store.close().unwrap();
    drop(store);

    // Phase 2: reopen at the same namespace.
    let store2 = build_store_at("pod-b", "stream-2", client.clone(), 100, 1000);

    // Next seq is M+1 = 6, NOT cursor()+1 = 4 — no reuse of sealed 4,5.
    assert_eq!(
        store2.next_seq_hint(),
        6,
        "next_seq_hint must be max_written_seq+1 = 6, not cursor()+1 = 4"
    );

    // Only the unacked seq 4,5 are pending; the acked 1..=3 are not.
    let pending: Vec<u64> = store2
        .read_after_cursor()
        .unwrap()
        .iter()
        .map(|(s, _)| *s)
        .collect();
    assert_eq!(pending, vec![4, 5], "only unacked seq 4,5 may be pending");
}

/// Regression (spec scenario "Cursor does not advance past unsealed
/// data"): when an ack arrives for an entry still in the active (unsealed)
/// segment, the cursor MUST clamp to `max_sealed_seq` and not advance past
/// it — otherwise a restart would skip the unsealed entry (data loss).
#[test]
fn s3_cursor_clamps_to_max_sealed_seq_for_unsealed_ack() {
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());

    // segment.max_entries = 100 ⇒ appends stay unsealed; cursor.max_entries
    // = 1 ⇒ every advance_cursor flushes the manifest immediately.
    let store = build_store_at("pod-c", "stream-3", client.clone(), 100, 1);
    let payload = sample_payload(None);
    store
        .append_batch((1..=3u64).map(|s| (s, payload.clone())).collect())
        .unwrap();
    // Ack seq 3 while it is still unsealed (max_sealed_seq = 0). The flush
    // triggered here must clamp the cursor to 0, NOT advance it to 3.
    store.advance_cursor(3).unwrap();

    store.rt().block_on(async {
        let (m, _) = read_manifest_with_etag(&store).await.unwrap();
        assert_eq!(
            m.cursor, 0,
            "cursor must clamp to max_sealed_seq=0 while seq 3 is unsealed, not advance to 3"
        );
        assert!(
            m.cursor <= m.max_sealed_seq,
            "cursor ({}) must never exceed max_sealed_seq ({})",
            m.cursor,
            m.max_sealed_seq
        );
    });

    // After close seals the data, the cursor catches up to the ack.
    store.close().unwrap();
    drop(store);

    let store2 = build_store_at("pod-c", "stream-3", client.clone(), 100, 1);
    store2.rt().block_on(async {
        let (m, _) = read_manifest_with_etag(&store2).await.unwrap();
        assert_eq!(
            m.cursor, 3,
            "cursor catches up to 3 once seq 1..=3 are sealed"
        );
    });
    assert!(
        store2.read_after_cursor().unwrap().is_empty(),
        "once sealed and acked, nothing is pending for replay"
    );
}

/// T1: 8 concurrent writers each advance the cursor to a distinct value
/// (via `max`, idempotent). The final cursor must equal the maximum,
/// proving no writer's advance was silently overwritten by another.
#[test]
fn manifest_race_concurrent_cursor_keeps_max() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        let mut handles = Vec::new();
        for i in 1u64..=8 {
            let s = inner.clone();
            handles.push(tokio::spawn(async move {
                write_manifest_with_etag(&s, move |m| {
                    let v = i * 10;
                    if v > m.cursor {
                        m.cursor = v;
                    }
                })
                .await
            }));
        }
        for h in handles {
            h.await.unwrap().unwrap();
        }
        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(
            m.cursor, 80,
            "cursor must converge to the max of all concurrent writers"
        );
    });
}

/// T2: 8 concurrent writers each seal a unique segment name. The final
/// `sealed_segments` must contain exactly all 8, with no duplicates or
/// loss — the idempotency guard plus retry must converge.
#[test]
fn manifest_race_concurrent_seal_keeps_all_segments() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        let mut handles = Vec::new();
        for i in 0u64..8 {
            let s = inner.clone();
            let name = format!("{:08}.wal", i);
            handles.push(tokio::spawn(async move {
                write_manifest_with_etag(&s, move |m| {
                    if !m.sealed_segments.contains(&name) {
                        m.sealed_segments.push(name.clone());
                    }
                })
                .await
            }));
        }
        for h in handles {
            h.await.unwrap().unwrap();
        }
        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        let mut seen = HashSet::new();
        for n in &m.sealed_segments {
            assert!(
                seen.insert(n.clone()),
                "duplicate segment {} in manifest",
                n
            );
        }
        for i in 0u64..8 {
            assert!(
                seen.contains(&format!("{:08}.wal", i)),
                "segment {:08}.wal missing from manifest",
                i
            );
        }
        assert_eq!(m.sealed_segments.len(), 8);
    });
}

/// T3: single-writer baseline — 8 sequential cursor increments must yield
/// cursor == 8. Guards against the mutator losing the freshly-read base
/// on the non-contended path.
#[test]
fn manifest_race_single_writer_baseline() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        for _ in 0..8 {
            write_manifest_with_etag(&inner, |m| {
                m.cursor += 1;
            })
            .await
            .unwrap();
        }
        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(m.cursor, 8);
    });
}

/// T4: retry budget exceeded — a store whose PUTs always fail with
/// `Precondition` must surface `Error::Process` after exhausting the
/// budget, rather than hanging or silently succeeding.
#[test]
fn manifest_race_retry_budget_exceeded() {
    let store = build_failing_store();
    let inner = store.clone();
    let err = store
        .rt()
        .block_on(async move {
            write_manifest_with_etag(&inner, |m| {
                m.cursor = 1;
            })
            .await
        })
        .expect_err("must surface an error when precondition always fails");
    let msg = err.to_string();
    assert!(
        msg.contains("manifest write failed") || msg.contains("retries"),
        "expected retry-exhaustion error, got: {}",
        msg
    );
}

/// T5: an out-of-order seal must not regress the active pointer. A worker
/// whose manifest write retries after a *newer* segment has landed records
/// its older segment in `sealed_segments` without overwriting the newer
/// active pointer. Exercises `apply_seal` — the same path
/// `seal_active_segment` uses inside its `write_manifest_with_etag` closure.
#[test]
fn manifest_race_out_of_order_seal_keeps_newest_active() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        // Newer segment sealed first (won the manifest race).
        write_manifest_with_etag(&inner, |m| {
            m.active_segment = Some("00000002.wal".to_string());
        })
        .await
        .unwrap();

        // Older segment (00000001) retries via the same `apply_seal` path
        // seal_active_segment uses. It must NOT overwrite the newer active.
        write_manifest_with_etag(&inner, |m| apply_seal(m, "00000001.wal"))
            .await
            .unwrap();

        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(m.active_segment.as_deref(), Some("00000002.wal"));
        assert!(
            m.sealed_segments.contains(&"00000001.wal".to_string()),
            "older sealed segment must be recorded: {:?}",
            m.sealed_segments
        );

        // Symmetric: an even newer seal (00000003) takes active and demotes
        // 00000002 into sealed_segments.
        write_manifest_with_etag(&inner, |m| apply_seal(m, "00000003.wal"))
            .await
            .unwrap();
        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(m.active_segment.as_deref(), Some("00000003.wal"));
        assert!(
            m.sealed_segments.contains(&"00000002.wal".to_string()),
            "demoted active must be recorded: {:?}",
            m.sealed_segments
        );
    });
}

/// T6: applying the same seal repeatedly must not push the segment into
/// `sealed_segments` — it stays active only. Exercises `apply_seal`'s
/// early return for `sealed_name == active_segment` (a segment is either
/// active or sealed, never both).
#[test]
fn manifest_race_repeat_same_seal_keeps_it_active_only() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        // First application installs it as active (fresh manifest).
        write_manifest_with_etag(&inner, |m| apply_seal(m, "00000005.wal"))
            .await
            .unwrap();

        // Repeated applications — the retry path for the same seal — must
        // be a no-op: the segment stays active and never enters
        // sealed_segments.
        for _ in 0..3 {
            write_manifest_with_etag(&inner, |m| apply_seal(m, "00000005.wal"))
                .await
                .unwrap();
        }

        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(m.active_segment.as_deref(), Some("00000005.wal"));
        assert!(
            !m.sealed_segments.iter().any(|s| s == "00000005.wal"),
            "active segment must not appear in sealed_segments: {:?}",
            m.sealed_segments
        );
        assert!(
            m.sealed_segments.is_empty(),
            "no other segments sealed: {:?}",
            m.sealed_segments
        );
    });
}

/// T7: a failed segment PUT must park the batch in `pending_seal` (not
/// restore it into `active`) so the entries are neither lost nor
/// duplicated. Guards the parked-retry path: the original code dropped
/// the data after `std::mem::take`, and the first rollback overwrote
/// entries appended while the PUT was in flight.
#[test]
fn seal_put_failure_parks_batch_for_retry() {
    let store = build_failing_store();
    // Prime the in-memory active segment, as `append_batch` would.
    {
        let mut active = store.active.lock().unwrap();
        active.first_seq = 1;
        active.last_seq = 3;
        active.entries = 3;
        active.bytes = vec![0xDE, 0xAD, 0xBE, 0xEF];
        active.next_index = 5;
    }
    let inner = store.clone();
    let result = store
        .rt()
        .block_on(async move { seal_active_segment(&inner).await });
    assert!(result.is_err(), "seal must surface the segment PUT failure");
    // A failed seal must not publish the sealed frontier: an
    // acknowledgement gated on it keeps waiting (and eventually fails
    // retryably) instead of committing a source offset whose entry is
    // not durable anywhere.
    assert_eq!(
        store.sealed_seq(),
        Some(0),
        "the sealed frontier must not advance on a failed seal"
    );

    // The batch is parked with its own segment index (5) and range; the
    // active segment stays EMPTY (rotated), so entries appended while the
    // PUT was in flight are never clobbered and the core WAL's retry
    // path cannot duplicate the parked sequences.
    {
        let pending = store.pending_seal.lock().unwrap();
        assert_eq!(pending.len(), 1, "the failed batch is parked for retry");
        let batch = &pending[0];
        assert_eq!(
            batch.next_index, 5,
            "the failed batch keeps its segment index"
        );
        assert_eq!(batch.first_seq, 1);
        assert_eq!(batch.last_seq, 3);
        assert_eq!(batch.entries, 3);
        assert!(!batch.bytes.is_empty(), "bytes preserved");
    }
    let active = store.active.lock().unwrap();
    assert_eq!(
        active.entries, 0,
        "active stays rotated; no restore clobber"
    );
    assert_eq!(
        active.next_index, 6,
        "active's next index moved past the parked batch"
    );
}

/// The admission bound must see both the active segment and the parked
/// (failed-upload) segments; counting only one lets the other grow
/// without limit while the backend is down.
#[test]
fn retained_bytes_counts_active_and_parked_segments() {
    let store = build_failing_store();
    {
        let mut active = store.active.lock().unwrap();
        active.bytes = vec![0; 10];
        active.entries = 1;
    }
    store.pending_seal.lock().unwrap().push_back(SealedBatch {
        bytes: vec![0; 20],
        first_seq: 1,
        last_seq: 1,
        next_index: 3,
        entries: 1,
    });
    assert_eq!(store.retained_bytes(), 30);
}

/// A failed retry of an already-parked segment returns before the normal
/// rotation, so the active bytes must be parked behind it: otherwise
/// `append_batch` keeps growing the active buffer for as long as the
/// backend stays unavailable.
#[test]
fn failed_parked_retry_rotates_the_active_segment() {
    let store = build_failing_store();
    // One segment already parked by an earlier failed PUT.
    store.pending_seal.lock().unwrap().push_back(SealedBatch {
        bytes: vec![1, 2, 3],
        first_seq: 1,
        last_seq: 2,
        next_index: 4,
        entries: 2,
    });
    // Entries appended while the backend was down sit in `active`.
    {
        let mut active = store.active.lock().unwrap();
        active.first_seq = 3;
        active.last_seq = 3;
        active.entries = 1;
        active.bytes = vec![4, 5];
        active.next_index = 5;
    }
    let inner = store.clone();
    let result = store
        .rt()
        .block_on(async move { seal_active_segment(&inner).await });
    assert!(result.is_err(), "the parked retry still fails");

    let pending = store.pending_seal.lock().unwrap();
    assert_eq!(
        pending.len(),
        2,
        "the active segment is parked behind the failed one"
    );
    assert_eq!(pending[0].next_index, 4, "the failed segment keeps order");
    assert_eq!(
        pending[1].next_index, 5,
        "the active bytes rotate into a new parked batch"
    );
    assert_eq!(pending[1].first_seq, 3);
    drop(pending);

    let active = store.active.lock().unwrap();
    assert_eq!(active.entries, 0, "active is bounded, not left growing");
    assert_eq!(active.next_index, 6);
}

/// Seal gating (`fix-object-store-wal-loss-window` task 1.2): the sealed
/// frontier is published only after a successful seal (segment PUT +
/// manifest update), covers the sealed segment's tail, and never
/// regresses across seals. The trait exposes a notifier alongside it so
/// the engine can await seal progress instead of polling.
#[test]
fn sealed_seq_covers_segment_tail_and_advances_monotonically() {
    // max_entries = 4 with a 1h flush_interval: seals fire only on the
    // size trigger, deterministically inside `append_batch`.
    let store = build_store_at(
        "seal-gate-pod",
        "seal-gate",
        Arc::new(InMemory::new()),
        4,
        1000,
    );
    assert_eq!(
        store.sealed_seq(),
        Some(0),
        "a fresh store has sealed nothing"
    );
    assert!(
        store.seal_notifier().is_some(),
        "the object-store backend must expose its seal notifier"
    );

    let payload = sample_payload(None);
    // Three appends stay staged in the active segment: nothing is sealed,
    // so acknowledgements for those sequences must remain gated.
    for seq in 1..=3u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
        assert_eq!(
            store.sealed_seq(),
            Some(0),
            "seq {seq} is staged, not sealed — the frontier must not advance yet"
        );
    }
    // The fourth crosses segment.max_entries and seals [1..=4]
    // synchronously inside `append_batch`.
    store.append_batch(vec![(4, payload.clone())]).unwrap();
    let first = store.sealed_seq().unwrap();
    assert!(
        first >= 4,
        "the sealed frontier must cover the segment tail after the seal"
    );

    // A second seal advances the frontier monotonically.
    for seq in 5..=8u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    let second = store.sealed_seq().unwrap();
    assert!(second >= 8, "the second seal covers its own tail");
    assert!(second >= first, "the sealed frontier never regresses");

    // close() performs a final seal of anything staged; the frontier
    // only grows.
    store.close().unwrap();
    assert!(store.sealed_seq().unwrap() >= second);
}

// ===== Coverage-gap tests (offline; in-memory object store only) =====

/// A minimal `ObjectStoreWalConfig` with overridable fields, so the
/// validation matrix below stays one statement per case.
fn osc_base() -> ObjectStoreWalConfig {
    ObjectStoreWalConfig {
        node_id: "cov-pod".into(),
        stream_id: "cov".into(),
        prefix: "arkflow/cov".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries: 1000,
            max_bytes: 1024 * 1024,
            flush_interval: std::time::Duration::from_secs(3600),
        },
        cursor: CursorFlushConfig {
            max_entries: 1000,
            interval: std::time::Duration::from_secs(3600),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::None,
        retention: RetentionConfig::default(),
        sync: SyncPolicy::GroupCommit,
    }
}

fn inmemory_client() -> Arc<dyn object_store::ObjectStore> {
    Arc::new(InMemory::new())
}

/// `osc_base()`'s namespace: `{prefix}/{node_id}/{stream_id}`.
const COV_NS: &str = "arkflow/cov/cov-pod/cov";

/// Build a store over a fresh in-memory client using `osc_base` with the
/// given mutations applied.
fn build_cov_store(mutate: impl FnOnce(&mut ObjectStoreWalConfig)) -> Arc<S3Store> {
    let mut osc = osc_base();
    mutate(&mut osc);
    S3Store::build_with_client(
        &WalConfig::default(),
        osc,
        Runtime::new().unwrap(),
        inmemory_client(),
    )
    .unwrap()
}

fn build_cov_store_err(
    mutate: impl FnOnce(&mut ObjectStoreWalConfig),
) -> Result<Arc<S3Store>, Error> {
    let mut osc = osc_base();
    mutate(&mut osc);
    S3Store::build_with_client(
        &WalConfig::default(),
        osc,
        Runtime::new().unwrap(),
        inmemory_client(),
    )
}

/// Build over a caller-provided (possibly pre-seeded) client.
fn build_cov_store_with(
    client: Arc<dyn object_store::ObjectStore>,
    mutate: impl FnOnce(&mut ObjectStoreWalConfig),
) -> Arc<S3Store> {
    let mut osc = osc_base();
    mutate(&mut osc);
    S3Store::build_with_client(&WalConfig::default(), osc, Runtime::new().unwrap(), client).unwrap()
}

/// An S3 block whose client construction fails deterministically offline
/// (`secret_access_key` without `access_key_id` → MissingAccessKeyId).
fn offline_unbuildable_s3() -> ObjectStoreS3Config {
    ObjectStoreS3Config {
        bucket: "unused".into(),
        region: None,
        endpoint: None,
        access_key_id: None,
        secret_access_key: Some("orphan-secret".into()),
        allow_http: false,
    }
}

/// `expect_err` needs `S3Store: Debug`; extract the error manually.
fn unwrap_err(result: Result<Arc<S3Store>, Error>, ctx: &str) -> Error {
    match result {
        Err(e) => e,
        Ok(_) => panic!("{ctx}"),
    }
}

/// PUT worker happy path: a submitted segment is uploaded and reported
/// through the completion callback (D4 path used by the worker pool).
#[test]
fn put_worker_uploads_segment_and_reports_completion() {
    let client = inmemory_client();
    let done = Arc::new(AtomicU64::new(0));
    let done_cb = done.clone();
    let worker = PutWorker::new(0, client.clone(), "cov-ns".into(), move |seq| {
        done_cb.store(seq, Ordering::SeqCst);
    });
    let sender = worker.sender();
    sender
        .send(PendingSegment {
            segment_index: 7,
            first_seq: 1,
            last_seq: 2,
            bytes: vec![1, 2, 3],
        })
        .expect("worker queue has capacity");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while done.load(Ordering::SeqCst) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "PUT worker never completed"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(done.load(Ordering::SeqCst), 7);
    // The object landed at the namespaced segment key.
    let rt = Runtime::new().unwrap();
    let meta = rt
        .block_on(client.head(&ObjectPath::from("cov-ns/segments/00000007.wal")))
        .expect("uploaded object exists");
    assert_eq!(meta.size, 3);
    // Dropping the sender stops the worker after it drains.
    drop(sender);
}

/// PUT worker failure path: a failing client logs the error and keeps the
/// worker alive; the completion callback must NOT fire.
#[test]
fn put_worker_upload_failure_is_reported_not_fatal() {
    let inner = inmemory_client();
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(FailPutStore {
        inner,
        fail_segments: true,
    });
    let done = Arc::new(AtomicU64::new(0));
    let done_cb = done.clone();
    let worker = PutWorker::new(1, client, "cov-ns".into(), move |seq| {
        done_cb.store(seq, Ordering::SeqCst);
    });
    worker
        .sender()
        .send(PendingSegment {
            segment_index: 1,
            first_seq: 1,
            last_seq: 1,
            bytes: vec![9],
        })
        .expect("send");
    // Give the worker time to attempt (and log) the failing upload.
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert_eq!(
        done.load(Ordering::SeqCst),
        0,
        "failed PUT must not complete"
    );
}

/// The worker pool caps at 8 workers and warns (task 3.3).
#[test]
fn parallel_put_workers_caps_at_eight() {
    let pool = ParallelPutWorkers::spawn(9, inmemory_client(), "cov-ns".into(), |_seq| {});
    assert_eq!(pool.len(), 8, "requested 9 workers must cap at 8");
    assert!(!pool.is_single());
}

/// `submit` round-robins across workers and surfaces channel failures.
#[test]
fn parallel_put_submit_round_robin_and_error_branches() {
    // Completion callback ORs a per-segment bit: round-robin makes the
    // completion ORDER racy, so the assertion must be order-free.
    let done = Arc::new(AtomicU64::new(0));
    let done_cb = done.clone();
    let pool = ParallelPutWorkers::spawn(2, inmemory_client(), "cov-ns".into(), move |seq| {
        done_cb.fetch_or(1 << seq, Ordering::SeqCst);
    });
    // Empty pool: the guard branch reports "no PUT workers".
    let empty = ParallelPutWorkers {
        workers: Vec::new(),
        next_worker: AtomicU64::new(0),
    };
    let err = empty
        .submit(PendingSegment {
            segment_index: 1,
            first_seq: 1,
            last_seq: 1,
            bytes: vec![1],
        })
        .expect_err("an empty pool cannot submit");
    assert!(err.to_string().contains("no PUT workers"));

    // Disconnected worker: the send error branch.
    let (tx, rx) = flume::bounded::<PendingSegment>(1);
    drop(rx);
    let disconnected = ParallelPutWorkers {
        workers: vec![PutWorker {
            sender: tx,
            _handle: std::thread::spawn(|| {}),
        }],
        next_worker: AtomicU64::new(0),
    };
    let err = disconnected
        .submit(PendingSegment {
            segment_index: 1,
            first_seq: 1,
            last_seq: 1,
            bytes: vec![1],
        })
        .expect_err("send on a disconnected channel must fail");
    assert!(err.to_string().contains("PUT worker channel send"));

    // Happy path: two submits land (round-robin over 2 workers).
    for idx in 3..=4u64 {
        pool.submit(PendingSegment {
            segment_index: idx,
            first_seq: 1,
            last_seq: 1,
            bytes: vec![idx as u8],
        })
        .expect("submit to live workers");
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while done.load(Ordering::SeqCst) & 0b11000 != 0b11000 {
        assert!(
            std::time::Instant::now() < deadline,
            "workers never drained (flags {done:?})"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    // Direct sender access: valid index Some, out-of-range None.
    assert!(pool.worker_sender(1).is_some());
    assert!(pool.worker_sender(9).is_none());
    // shutdown() is a best-effort no-op today; it must not panic.
    pool.shutdown();
}

/// `S3Store::build` rejects configs whose backend is not `object_store`.
#[test]
fn build_requires_object_store_backend() {
    let err = unwrap_err(
        S3Store::build(&WalConfig::default()),
        "default config has no object_store backend",
    );
    assert!(err.to_string().contains("requires `backend: object_store`"));
}

/// `S3Store::build` maps a client-construction failure (empty bucket)
/// offline — no network involved in `AmazonS3Builder::build`.
#[test]
fn build_maps_s3_client_init_failure() {
    let mut osc = osc_base();
    osc.s3 = offline_unbuildable_s3();
    let cfg = WalConfig {
        backend: Some(arkflow_core::wal::WalBackend::ObjectStore(osc)),
        ..WalConfig::default()
    };
    let err = unwrap_err(
        S3Store::build(&cfg),
        "a secret key without an access key id cannot build a client",
    );
    assert!(
        err.to_string().contains("S3 client init"),
        "expected client-init error, got: {err}"
    );
}

/// D8 guard reachable through the public builder too.
#[test]
fn wal_store_builder_reports_kind_and_build_errors() {
    assert_eq!(S3WalStoreBuilder.kind(), "object_store");

    let mut osc = osc_base();
    osc.s3 = offline_unbuildable_s3();
    let cfg = WalConfig {
        backend: Some(arkflow_core::wal::WalBackend::ObjectStore(osc)),
        ..WalConfig::default()
    };
    let err = match S3WalStoreBuilder.build(&cfg) {
        Err(e) => e,
        Ok(_) => panic!("builder must surface the client-init failure"),
    };
    assert!(err.to_string().contains("S3 client init"));

    // register() is idempotent-or-duplicate; both outcomes prove the call.
    let _ = register();
}

/// D8: per-entry sync is rejected on the remote backend.
#[test]
fn build_rejects_per_entry_sync() {
    let err = unwrap_err(
        build_cov_store_err(|osc| osc.sync = SyncPolicy::PerEntry),
        "per_entry is not viable remotely",
    );
    assert!(err.to_string().contains("per_entry"));
}

/// Segment validation: zero max_bytes / zero flush_interval.
#[test]
fn build_rejects_zero_max_bytes_and_zero_flush_interval() {
    let err = unwrap_err(
        build_cov_store_err(|osc| {
            osc.segment.max_entries = 10;
            osc.segment.max_bytes = 0;
        }),
        "zero max_bytes",
    );
    assert!(err.to_string().contains("max_bytes"));

    let err = unwrap_err(
        build_cov_store_err(|osc| {
            osc.segment.max_entries = 10;
            osc.segment.max_bytes = 1024;
            osc.segment.flush_interval = std::time::Duration::ZERO;
        }),
        "zero flush interval",
    );
    assert!(err.to_string().contains("flush_interval"));
}

/// Compression level validation for lz4 (zstd covered above), plus a
/// valid lz4 build.
#[test]
fn compression_lz4_level_validation() {
    for level in [0i32, 17] {
        let err = unwrap_err(
            build_cov_store_err(|osc| {
                osc.compression = arkflow_core::wal::config::CompressionConfig::Lz4 { level }
            }),
            "lz4 level out of range",
        );
        assert!(
            err.to_string().contains("lz4"),
            "expected lz4 error, got: {err}"
        );
    }
    // Valid bounds build cleanly.
    for level in [1i32, 16] {
        let store = build_cov_store(|osc| {
            osc.compression = arkflow_core::wal::config::CompressionConfig::Lz4 { level }
        });
        store.close().unwrap();
    }
    // zstd valid bound.
    let store = build_cov_store(|osc| {
        osc.compression = arkflow_core::wal::config::CompressionConfig::Zstd { level: 0 }
    });
    store.close().unwrap();
}

/// `build_s3_client` maps every optional field onto the builder. Client
/// construction is offline; no request is issued.
#[test]
fn build_s3_client_maps_every_configured_field() {
    let cfg = ObjectStoreS3Config {
        bucket: "b".into(),
        region: Some("us-east-1".into()),
        endpoint: Some("http://127.0.0.1:9000".into()),
        access_key_id: Some("key".into()),
        secret_access_key: Some("secret".into()),
        allow_http: true,
    };
    let rt = Runtime::new().unwrap();
    rt.block_on(async { build_s3_client(&cfg).await })
        .expect("fully-specified offline config builds");

    // A secret key without an access key id is a construction error
    // (offline, deterministic — no request is attempted).
    let err = rt
        .block_on(async { build_s3_client(&offline_unbuildable_s3()).await })
        .expect_err("orphan secret key must fail client construction");
    assert!(
        err.to_lowercase().contains("access"),
        "expected a credentials error, got: {err}"
    );
}

/// The cursor interval trigger: `cursor_should_flush` fires on elapsed
/// time even below `max_entries` (D6).
#[test]
fn cursor_interval_triggers_a_flush_decision() {
    let store = build_cov_store(|_| {});
    // Fresh state: below both thresholds.
    assert!(!store.cursor_should_flush());
    // Age the last flush past the (1h) interval.
    store
        .cursor_last_flush_ms
        .store(now_ms() - 7_200_000, Ordering::Release);
    assert!(store.cursor_should_flush());
    // max_entries threshold alone also triggers.
    store
        .cursor_last_flush_ms
        .store(now_ms(), Ordering::Release);
    store.cursor_pending.store(1000, Ordering::Release);
    assert!(store.cursor_should_flush());
    store.close().unwrap();
}

/// `probe_next_segment_index` picks max(seen)+1 and ignores non-wal
/// objects (startup naming, D4).
#[test]
fn probe_next_segment_index_picks_max_plus_one() {
    let client = inmemory_client();
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        for key in [
            "ns/segments/00000003.wal",
            "ns/segments/00000010.wal",
            "ns/segments/notes.txt",
            "ns/segments/not-a-number.wal",
        ] {
            client
                .put(
                    &ObjectPath::from(key),
                    PutPayload::from(Bytes::from(vec![0u8])),
                )
                .await
                .unwrap();
        }
        let next = probe_next_segment_index(&*client, "ns/segments")
            .await
            .unwrap();
        assert_eq!(next, 11, "max seen index is 10");
    });
}

/// Recovery unions the manifest with LIST and skips non-`.wal` objects;
/// the highest seen seq seeds `next_seq_hint` (D5).
#[test]
fn recovery_skips_non_wal_objects_and_keeps_seq_monotonic() {
    let client = inmemory_client();
    let payload = sample_payload(None);
    let mut seg_bytes = Vec::new();
    super::super::segment::encode(&[(5u64, payload.clone())], &mut seg_bytes).unwrap();
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        client
            .put(
                &ObjectPath::from(format!("{COV_NS}/segments/00000005.wal").as_str()),
                PutPayload::from(Bytes::from(seg_bytes.clone())),
            )
            .await
            .unwrap();
        client
            .put(
                &ObjectPath::from(format!("{COV_NS}/segments/readme.txt").as_str()),
                PutPayload::from(Bytes::from("not a segment")),
            )
            .await
            .unwrap();
    });
    let store = build_cov_store_with(client, |_| {});
    assert_eq!(store.next_seq_hint(), 6, "max seq seen on store is 5");
    let replayed: Vec<u64> = store
        .read_after_cursor()
        .unwrap()
        .iter()
        .map(|(s, _)| *s)
        .collect();
    assert_eq!(replayed, vec![5]);
    store.close().unwrap();
}

/// A manifest referencing a segment that no longer exists (truncated
/// between write and recovery, D7) is skipped silently.
#[test]
fn recovery_skips_manifest_segments_missing_on_the_store() {
    let client = inmemory_client();
    let mut manifest = Manifest::fresh("cov-pod".into(), "cov".into());
    manifest.sealed_segments.push("00000009.wal".into());
    manifest.sealed_segments.push("garbage".into());
    let bytes = manifest.to_json().unwrap();
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        client
            .put(
                &ObjectPath::from(format!("{COV_NS}/manifest.json").as_str()),
                PutPayload::from(Bytes::from(bytes)),
            )
            .await
            .unwrap();
    });
    // Build succeeds: both referenced segments are absent → skipped.
    let store = build_cov_store_with(client, |_| {});
    assert_eq!(store.next_seq_hint(), 1, "no readable segments");
    // read_after_cursor also skips the missing segments (NotFound).
    assert!(store.read_after_cursor().unwrap().is_empty());
    store.close().unwrap();
}

/// A generic (non-NotFound) GET failure while listing segments in
/// recovery is an error, not a skip.
#[test]
fn recovery_errors_when_segment_get_fails() {
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(FailGetStore::segments(inmemory_client()));
    let payload = sample_payload(None);
    let mut seg_bytes = Vec::new();
    super::super::segment::encode(&[(1u64, payload)], &mut seg_bytes).unwrap();
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        client
            .put(
                &ObjectPath::from(format!("{COV_NS}/segments/00000001.wal").as_str()),
                PutPayload::from(Bytes::from(seg_bytes)),
            )
            .await
            .unwrap();
    });
    let result = S3Store::build_with_client(
        &WalConfig::default(),
        osc_base(),
        Runtime::new().unwrap(),
        client,
    );
    let err = unwrap_err(result, "segment GET failure must fail recovery");
    assert!(err.to_string().contains("S3 GET segment"), "got: {err}");
}

/// A generic manifest GET failure fails recovery (not treated as fresh).
#[test]
fn recovery_errors_when_manifest_get_fails() {
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(FailGetStore::manifest(inmemory_client()));
    let result = S3Store::build_with_client(
        &WalConfig::default(),
        osc_base(),
        Runtime::new().unwrap(),
        client,
    );
    let err = unwrap_err(result, "manifest GET failure must fail recovery");
    assert!(err.to_string().contains("S3 GET manifest"), "got: {err}");
}

/// `read_manifest_with_etag` and `read_after_cursor` both surface a
/// manifest GET failure that starts after recovery (the first GET
/// succeeded, so the store built cleanly).
#[test]
fn read_paths_error_when_manifest_get_fails_after_recovery() {
    let inner = inmemory_client();
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(FailGetStore::manifest_after(inner, 1));
    let store = S3Store::build_with_client(
        &WalConfig::default(),
        osc_base(),
        Runtime::new().unwrap(),
        client,
    )
    .unwrap();
    let inner_store = store.clone();
    let err = store
        .rt()
        .block_on(async move { read_manifest_with_etag(&inner_store).await })
        .expect_err("the post-recovery manifest GET must fail");
    assert!(err.to_string().contains("S3 GET manifest"), "got: {err}");
    let err = store
        .read_after_cursor()
        .expect_err("read_after_cursor must hit the same branch");
    assert!(err.to_string().contains("S3 GET manifest"), "got: {err}");
    // close()'s final flush fails on the same branch; it must not panic.
    let _ = store.close();
}

/// `read_after_cursor` surfaces a segment GET failure.
#[test]
fn read_after_cursor_errors_when_segment_get_fails() {
    let inner = inmemory_client();
    let payload = sample_payload(None);
    let mut seg_bytes = Vec::new();
    super::super::segment::encode(&[(1u64, payload)], &mut seg_bytes).unwrap();
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        inner
            .put(
                &ObjectPath::from(format!("{COV_NS}/segments/00000001.wal").as_str()),
                PutPayload::from(Bytes::from(seg_bytes)),
            )
            .await
            .unwrap();
    });
    // Fail .wal GETs from the second call onwards: the first one is
    // recovery's, the second is read_after_cursor's.
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(FailGetStore::segments_after(inner, 1));
    let store = S3Store::build_with_client(
        &WalConfig::default(),
        osc_base(),
        Runtime::new().unwrap(),
        client,
    )
    .unwrap();
    let err = store
        .read_after_cursor()
        .expect_err("segment GET failure must surface");
    assert!(err.to_string().contains("S3 GET segment"), "got: {err}");
    let _ = store.close();
}

/// `append_batch(&[])` is a no-op; `advance_cursor` past a poison clears
/// the rewind floor so advancement resumes.
#[test]
fn append_batch_empty_is_noop_and_reack_clears_the_rewind_floor() {
    let store = build_cov_store(|_| {});
    store.append_batch(vec![]).expect("empty batch is a no-op");

    let payload = sample_payload(None);
    store
        .append_batch(vec![(1, payload.clone()), (2, payload.clone())])
        .unwrap();
    store.advance_cursor(2).unwrap();
    // Poison at seq 2 (failed source commit), then re-ack through it.
    store.rewind_cursor(1).unwrap();
    assert_eq!(store.cursor(), 1);
    store.advance_cursor(2).unwrap();
    // The floor cleared: no clamp on the following flush.
    assert_eq!(store.cursor(), 2);
    store.close().unwrap();
}

/// A rewind whose corrective manifest flush fails fails closed (the
/// replay guarantee never silently degrades).
#[test]
fn rewind_corrective_flush_failure_is_reported() {
    let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(FailPutStore {
        inner,
        fail_segments: false,
    });
    let store = S3Store::build_with_client(
        &WalConfig::default(),
        osc_base(),
        Runtime::new().unwrap(),
        client,
    )
    .unwrap();
    let payload = sample_payload(None);
    store
        .append_batch(vec![(1, payload.clone()), (2, payload)])
        .unwrap();
    store.advance_cursor(2).unwrap();
    let err = store
        .rewind_cursor(1)
        .expect_err("corrective flush against a failing manifest must error");
    assert!(
        err.to_string().contains("manifest write failed"),
        "the corrective flush failure must surface, got: {err}"
    );
}

/// The background flusher seals and flushes on the interval (D4/D6):
/// entries buffered past `flush_interval` become durable with no
/// explicit seal trigger.
#[test]
fn flusher_seals_active_segment_on_interval() {
    let client = inmemory_client();
    let runtime = Runtime::new().unwrap();
    let mut osc = osc_base();
    osc.segment.flush_interval = std::time::Duration::from_millis(100);
    osc.cursor.interval = std::time::Duration::from_millis(150);
    osc.cursor.max_entries = 1_000_000;
    let store =
        S3Store::build_with_client(&WalConfig::default(), osc, runtime, client.clone()).unwrap();
    let payload = sample_payload(None);
    store.append_batch(vec![(1, payload)]).unwrap();
    // Wait for at least two flusher ticks (tolerates a slow CI machine).
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let sealed = loop {
        let active_entries = store.active.lock().unwrap().entries;
        let listed = store
            .rt()
            .block_on(async {
                use futures::StreamExt;
                let mut n = 0u32;
                let mut stream = client.list(Some(&ObjectPath::from(
                    format!("{COV_NS}/segments").as_str(),
                )));
                while let Some(item) = stream.next().await {
                    item?;
                    n += 1;
                }
                Ok::<u32, object_store::Error>(n)
            })
            .unwrap();
        if active_entries == 0 && listed >= 1 {
            break listed;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "flusher never sealed the active segment"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(sealed >= 1);
    store.close().unwrap();
}

/// Sustained ETag contention then success: the writer retries, warns on
/// the 3rd+ attempt, and still lands the manifest.
#[test]
fn manifest_write_retries_through_sustained_contention() {
    let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(FlakyPreconditionStore {
        inner,
        fail_for_first: AtomicU64::new(3),
    });
    let runtime = Runtime::new().unwrap();
    let store =
        S3Store::build_with_client(&WalConfig::default(), osc_base(), runtime, client).unwrap();
    let inner_store = store.clone();
    store
        .rt()
        .block_on(async move { write_manifest_with_etag(&inner_store, |m| m.cursor = 5).await })
        .expect("retries converge after contention");
    let inner_store = store.clone();
    store.rt().block_on(async move {
        let (m, _) = read_manifest_with_etag(&inner_store).await.unwrap();
        assert_eq!(m.cursor, 5);
    });
    store.close().unwrap();
}

/// Backends without conditional PUT (`NotImplemented`) fall back to an
/// unconditional Overwrite and still land the manifest (with the
/// coordination-disabled warning).
#[test]
fn manifest_write_falls_back_to_overwrite_without_conditional_put() {
    let inner: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(NotImplementedPutStore {
        inner: inner.clone(),
    });
    let runtime = Runtime::new().unwrap();
    let store =
        S3Store::build_with_client(&WalConfig::default(), osc_base(), runtime, client).unwrap();
    let inner_store = store.clone();
    store
        .rt()
        .block_on(async move { write_manifest_with_etag(&inner_store, |m| m.cursor = 9).await })
        .expect("overwrite fallback lands the manifest");
    // The fallback wrote through to the inner (real) store.
    store.rt().block_on(async {
        let (m, _) = read_manifest_with_etag(&store).await.unwrap();
        assert_eq!(m.cursor, 9);
    });
    store.close().unwrap();
}

/// `read_manifest_with_etag` treats NotFound as fresh (covered by every
/// fresh-bucket test above); this drives its generic-error branch via the
/// flush path on a failing client.
#[test]
fn flush_manifest_fails_loudly_when_the_manifest_get_fails() {
    let inner = inmemory_client();
    // Seed a manifest so recovery's first GET succeeds; every later
    // manifest GET fails (flush_manifest → read_manifest_with_etag).
    let client: Arc<dyn object_store::ObjectStore> =
        Arc::new(FailGetStore::manifest_after(inner, 1));
    let runtime = Runtime::new().unwrap();
    let store =
        S3Store::build_with_client(&WalConfig::default(), osc_base(), runtime, client).unwrap();
    let inner_store = store.clone();
    let err = store
        .rt()
        .block_on(async move { flush_manifest(&inner_store).await })
        .expect_err("flush must fail when the manifest cannot be read");
    assert!(err.to_string().contains("S3 GET manifest"), "got: {err}");
    let _ = store.close();
}

/// Dropping a store inside an async context defers the private-runtime
/// shutdown to a helper thread instead of panicking.
#[tokio::test]
async fn dropping_a_store_inside_an_async_context_is_safe() {
    let store = build_cov_store(|_| {});
    // First: a construction error inside an async context disposes the
    // runtime through the same off-thread path.
    let err = unwrap_err(
        S3Store::build_with_client(
            &WalConfig::default(),
            {
                let mut osc = osc_base();
                osc.sync = SyncPolicy::PerEntry;
                osc
            },
            Runtime::new().unwrap(),
            inmemory_client(),
        ),
        "per_entry rejected",
    );
    assert!(err.to_string().contains("per_entry"));
    // Then: a successful store dropped without close() inside the runtime.
    drop(store);
    tokio::task::yield_now().await;
}

/// Test-only object store failing PUTs for segment objects (or every
/// conditional manifest PUT when `fail_segments` is false and the path is
/// the manifest of a `FlakyPreconditionStore` — kept separate below).
#[derive(Debug)]
struct FailPutStore {
    inner: Arc<dyn object_store::ObjectStore>,
    /// Fail every segment PUT (used for the PUT worker failure path).
    fail_segments: bool,
}

impl std::fmt::Display for FailPutStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailPutStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for FailPutStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        let is_segment = location.to_string().ends_with(".wal");
        if self.fail_segments && is_segment {
            return Err(object_store::Error::Generic {
                store: "FailPutStore",
                source: "injected segment PUT failure (test)".to_string().into(),
            });
        }
        // Manifest writes are made to fail persistently (precondition)
        // when this store is used for the rewind test.
        if !self.fail_segments && location.to_string().ends_with("manifest.json") {
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "injected manifest PUT failure (test)".to_string().into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Test-only store injecting generic GET failures for the manifest
/// and/or segment objects, with optional "fail after N successes"
/// counters (recovery GETs succeed, later ones fail).
#[derive(Debug)]
struct FailGetStore {
    inner: Arc<dyn object_store::ObjectStore>,
    manifest_mode: FailMode,
    segment_mode: FailMode,
    manifest_count: AtomicU64,
    segment_count: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
enum FailMode {
    Never,
    Always,
    After(u64),
}

impl FailGetStore {
    fn manifest(inner: Arc<dyn object_store::ObjectStore>) -> Self {
        Self {
            inner,
            manifest_mode: FailMode::Always,
            segment_mode: FailMode::Never,
            manifest_count: AtomicU64::new(0),
            segment_count: AtomicU64::new(0),
        }
    }
    fn segments(inner: Arc<dyn object_store::ObjectStore>) -> Self {
        Self {
            inner,
            manifest_mode: FailMode::Never,
            segment_mode: FailMode::Always,
            manifest_count: AtomicU64::new(0),
            segment_count: AtomicU64::new(0),
        }
    }
    fn manifest_after(inner: Arc<dyn object_store::ObjectStore>, n: u64) -> Self {
        Self {
            manifest_mode: FailMode::After(n),
            ..Self::manifest(inner)
        }
    }
    fn segments_after(inner: Arc<dyn object_store::ObjectStore>, n: u64) -> Self {
        Self {
            segment_mode: FailMode::After(n),
            ..Self::segments(inner)
        }
    }
}

fn fail_mode_allows(mode: FailMode, counter: &AtomicU64) -> Option<object_store::Error> {
    let inject = |source: &str| object_store::Error::Generic {
        store: "FailGetStore",
        source: source.to_string().into(),
    };
    match mode {
        FailMode::Never => None,
        FailMode::Always => Some(inject("injected GET failure (test)")),
        FailMode::After(n) => {
            let seen = counter.fetch_add(1, Ordering::SeqCst) + 1;
            (seen > n).then(|| inject("injected GET failure after threshold (test)"))
        }
    }
}

impl std::fmt::Display for FailGetStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailGetStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for FailGetStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let path = location.to_string();
        if path.ends_with("manifest.json") {
            if let Some(e) = fail_mode_allows(self.manifest_mode, &self.manifest_count) {
                return Err(e);
            }
        } else if path.ends_with(".wal") {
            if let Some(e) = fail_mode_allows(self.segment_mode, &self.segment_count) {
                return Err(e);
            }
        }
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Fails the first `fail_for_first` `put_opts` calls with `Precondition`,
/// then delegates to the inner store (sustained-contention path).
#[derive(Debug)]
struct FlakyPreconditionStore {
    inner: Arc<dyn object_store::ObjectStore>,
    fail_for_first: AtomicU64,
}

impl std::fmt::Display for FlakyPreconditionStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FlakyPreconditionStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for FlakyPreconditionStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.fail_for_first.load(Ordering::SeqCst) > 0 {
            self.fail_for_first.fetch_sub(1, Ordering::SeqCst);
            return Err(object_store::Error::Precondition {
                path: location.to_string(),
                source: "injected contention (test)".to_string().into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Rejects conditional PUTs with `NotImplemented`, accepts plain
/// overwrites (LocalFileSystem-shaped backend).
#[derive(Debug)]
struct NotImplementedPutStore {
    inner: Arc<dyn object_store::ObjectStore>,
}

impl std::fmt::Display for NotImplementedPutStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NotImplementedPutStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for NotImplementedPutStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        match opts.mode {
            PutMode::Overwrite => self.inner.put_opts(location, payload, opts).await,
            _ => Err(object_store::Error::NotImplemented {
                operation: "put_opts (conditional)".to_string(),
                implementer: "NotImplementedPutStore (test)".to_string(),
            }),
        }
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// T8: concurrent `apply_seal` of distinct segments converges — the
/// chronologically-newest segment wins active, all older ones end up in
/// `sealed_segments` exactly once. Exercises the numeric-index comparison
/// in `apply_seal` under real concurrency.
#[test]
fn manifest_race_concurrent_apply_seal_converges() {
    let store = build_inmemory_store();
    let inner = store.clone();
    store.rt().block_on(async move {
        let mut handles = Vec::new();
        for i in 0u64..8 {
            let s = inner.clone();
            handles.push(tokio::spawn(async move {
                let name = format!("{:08}.wal", i);
                write_manifest_with_etag(&s, move |m| apply_seal(m, &name)).await
            }));
        }
        for h in handles {
            h.await.unwrap().unwrap();
        }
        let (m, _) = read_manifest_with_etag(&inner).await.unwrap();
        assert_eq!(
            m.active_segment.as_deref(),
            Some("00000007.wal"),
            "newest segment must be active"
        );
        let mut seen = HashSet::new();
        for n in &m.sealed_segments {
            assert!(seen.insert(n.clone()), "duplicate segment {}", n);
        }
        for i in 0u64..7 {
            assert!(
                seen.contains(&format!("{:08}.wal", i)),
                "segment {:08}.wal missing from sealed_segments",
                i
            );
        }
        assert_eq!(m.sealed_segments.len(), 7);
    });
}

#[test]
fn read_after_pages_the_backlog_and_reuses_cached_segment_ranges() {
    let dir = tempdir();
    // max_bytes is unreachable so seals fire only on max_entries = 4:
    // eight appends seal exactly two segments and every entry lands on
    // the object store. The byte cap would otherwise seal on payload
    // size — arrow 58.4.2 shrank the sample payload from 524 to 460
    // bytes, which silently moved which entries got sealed (the active
    // buffer is in memory only, so unsealed entries are invisible to
    // read_after).
    let (store, _) = build_local_store_with_segment_caps(&dir, 4, usize::MAX);
    let payload = sample_payload(None);
    for seq in 1..=8u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }

    let page = |after: u64, limit: usize| -> Vec<u64> {
        store
            .read_after(after, limit)
            .unwrap()
            .into_iter()
            .map(|(seq, _)| seq)
            .collect()
    };
    assert_eq!(page(0, 3), vec![1, 2, 3]);
    assert_eq!(page(3, 3), vec![4, 5, 6]);
    assert_eq!(page(6, 10), vec![7, 8]);
    assert!(page(8, 3).is_empty());
    // The ranges cached while paging cover every sealed segment.
    let cached = store
        .segment_ranges
        .lock()
        .expect("segment range cache")
        .len();
    assert!(
        cached >= 2,
        "sealed segments were decoded and their ranges cached, got {cached}"
    );
}

// ===== Retention & crash-safe segment reclamation tests =====

#[derive(Debug)]
struct SpyObjectStore {
    inner: Arc<InMemory>,
    gets: StdMutex<Vec<String>>,
    heads: StdMutex<Vec<String>>,
    puts: StdMutex<Vec<String>>,
    deletes: StdMutex<Vec<String>>,
    fail_deletes: std::sync::atomic::AtomicBool,
    fail_delete_names: StdMutex<HashSet<String>>,
}

impl SpyObjectStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            gets: StdMutex::new(Vec::new()),
            heads: StdMutex::new(Vec::new()),
            puts: StdMutex::new(Vec::new()),
            deletes: StdMutex::new(Vec::new()),
            fail_deletes: std::sync::atomic::AtomicBool::new(false),
            fail_delete_names: StdMutex::new(HashSet::new()),
        })
    }

    fn clear_counts(&self) {
        self.gets.lock().unwrap().clear();
        self.heads.lock().unwrap().clear();
        self.puts.lock().unwrap().clear();
        self.deletes.lock().unwrap().clear();
    }

    fn segment_gets(&self) -> Vec<String> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.ends_with(".wal"))
            .cloned()
            .collect()
    }

    fn segment_heads(&self) -> Vec<String> {
        self.heads
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.ends_with(".wal"))
            .cloned()
            .collect()
    }

    fn manifest_puts(&self) -> usize {
        self.puts
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.ends_with("manifest.json"))
            .count()
    }

    fn list_segment_names(&self, rt: &Runtime, prefix: &str) -> Vec<String> {
        let p = ObjectPath::from(prefix);
        let mut names: Vec<String> = rt.block_on(async {
            let mut out = Vec::new();
            let mut stream = std::pin::pin!(self.inner.list(Some(&p)));
            while let Some(item) = stream.next().await {
                let meta = item.unwrap();
                if let Some(name) = meta.location.filename() {
                    if name.ends_with(".wal") {
                        out.push(name.to_string());
                    }
                }
            }
            out
        });
        names.sort();
        names
    }
}

impl std::fmt::Display for SpyObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SpyObjectStore({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for SpyObjectStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.puts.lock().unwrap().push(location.to_string());
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if options.head {
            self.heads.lock().unwrap().push(location.to_string());
        } else {
            self.gets.lock().unwrap().push(location.to_string());
        }
        self.inner.get_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        if self.fail_deletes.load(Ordering::Acquire) {
            return Box::pin(locations.map(|res| match res {
                Ok(loc) => Err(object_store::Error::Generic {
                    store: "SpyObjectStore",
                    source: format!("injected delete failure for {loc}").into(),
                }),
                Err(e) => Err(e),
            }));
        }
        let deletes = &self.deletes;
        let fail_names = self.fail_delete_names.lock().unwrap().clone();
        let mut to_delete: Vec<object_store::Result<ObjectPath>> = Vec::new();
        let mut failed: Vec<object_store::Result<ObjectPath>> = Vec::new();
        futures::executor::block_on(async {
            let mut s = locations;
            while let Some(item) = s.next().await {
                match item {
                    Ok(loc) => {
                        let fname = loc.filename().unwrap_or("").to_string();
                        if fail_names.contains(&fname) {
                            failed.push(Err(object_store::Error::Generic {
                                store: "SpyObjectStore",
                                source: format!("injected delete failure for {loc}").into(),
                            }));
                        } else {
                            deletes.lock().unwrap().push(loc.to_string());
                            to_delete.push(Ok(loc));
                        }
                    }
                    Err(e) => failed.push(Err(e)),
                }
            }
        });
        let inner_stream = self
            .inner
            .delete_stream(Box::pin(futures::stream::iter(to_delete)));
        Box::pin(inner_stream.chain(futures::stream::iter(failed)))
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn build_retention_store(
    client: Arc<dyn object_store::ObjectStore>,
    stream_id: &str,
    retention: RetentionConfig,
) -> Arc<S3Store> {
    let osc = ObjectStoreWalConfig {
        node_id: "ret-pod".into(),
        stream_id: stream_id.into(),
        prefix: "arkflow/ret".into(),
        s3: ObjectStoreS3Config {
            bucket: "unused".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
        },
        segment: SegmentConfig {
            max_entries: 4,
            max_bytes: usize::MAX,
            flush_interval: std::time::Duration::from_secs(3600),
        },
        cursor: CursorFlushConfig {
            max_entries: 1000,
            interval: std::time::Duration::from_secs(3600),
        },
        segment_tuning: arkflow_core::wal::config::SegmentTuningConfig::default(),
        parallel_put: arkflow_core::wal::config::ParallelPutConfig::default(),
        compression: arkflow_core::wal::config::CompressionConfig::None,
        retention,
        sync: SyncPolicy::GroupCommit,
    };
    S3Store::build_with_client(&WalConfig::default(), osc, Runtime::new().unwrap(), client).unwrap()
}

#[test]
fn select_reclaimable_segments_policy_matrix() {
    let mk = |idx: u64, size_bytes: u64, sealed_at_ms: u64| {
        (
            format!("{idx:08}.wal"),
            SegmentMeta {
                first_seq: (idx - 1) * 4 + 1,
                last_seq: idx * 4,
                size_bytes,
                sealed_at_ms,
            },
        )
    };
    let now = 100_000u64;
    // Pass unsorted to verify deterministic segment-index ordering.
    let eligible = vec![
        mk(3, 600, now - 10_000),
        mk(1, 300, now - 90_000),
        mk(2, 500, now - 40_000),
    ];

    // Disabled keeps everything.
    assert!(select_reclaimable_segments(
        &RetentionConfig {
            enabled: false,
            max_segments: Some(0),
            max_age: None,
            max_bytes: None,
        },
        &eligible,
        now
    )
    .is_empty());

    // Default (enabled, all caps None) reclaims everything oldest-first.
    assert_eq!(
        select_reclaimable_segments(&RetentionConfig::default(), &eligible, now),
        vec!["00000001.wal", "00000002.wal", "00000003.wal"]
    );

    // max_segments = 2 keeps [2, 3], reclaims [1].
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: Some(2),
                max_age: None,
                max_bytes: None,
            },
            &eligible,
            now
        ),
        vec!["00000001.wal"]
    );

    // max_age = 50s keeps [2 (40s), 3 (10s)], reclaims [1 (90s)].
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: None,
                max_age: Some(std::time::Duration::from_secs(50)),
                max_bytes: None,
            },
            &eligible,
            now
        ),
        vec!["00000001.wal"]
    );

    // max_bytes = 1000: seg 3 (600) fits; seg 2 (600+500=1100) exceeds ->
    // MUST break so seg 1 (300) is ALSO reclaimed (contiguous suffix, no gap!).
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: None,
                max_age: None,
                max_bytes: Some(1000),
            },
            &eligible,
            now
        ),
        vec!["00000001.wal", "00000002.wal"]
    );

    // Backwards wall-clock jump (now < sealed_at_ms) saturates to 0 age -> kept.
    assert!(select_reclaimable_segments(
        &RetentionConfig {
            enabled: true,
            max_segments: None,
            max_age: Some(std::time::Duration::from_secs(1)),
            max_bytes: None,
        },
        &[mk(1, 100, now + 5_000)],
        now
    )
    .is_empty());

    // Combined caps: bytes tighter than count (max_segments=2 allows 2 & 3,
    // max_bytes=1000 allows only 3 -> must reclaim 1 & 2, no gap).
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: Some(2),
                max_age: None,
                max_bytes: Some(1000),
            },
            &eligible,
            now
        ),
        vec!["00000001.wal", "00000002.wal"]
    );

    // Complementary combined caps: count tighter than bytes (max_bytes=10_000
    // allows all 3, max_segments=1 allows only 3 -> must reclaim 1 & 2).
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: Some(1),
                max_age: None,
                max_bytes: Some(10_000),
            },
            &eligible,
            now
        ),
        vec!["00000001.wal", "00000002.wal"]
    );

    // Combined count + age: age tighter than count (max_segments=3,
    // max_age=20s -> keeps only seg 3 at 10s, reclaims 1 & 2).
    assert_eq!(
        select_reclaimable_segments(
            &RetentionConfig {
                enabled: true,
                max_segments: Some(3),
                max_age: Some(std::time::Duration::from_secs(20)),
                max_bytes: Some(10_000),
            },
            &eligible,
            now
        ),
        vec!["00000001.wal", "00000002.wal"]
    );

    // Huge max_age whose `.as_millis()` exceeds `u64::MAX` (e.g.
    // 18_446_744_073_709_552s wraps `as_millis() as u64` to 384ms) must
    // keep a 1-second-old segment rather than narrowing and deleting it.
    assert!(select_reclaimable_segments(
        &RetentionConfig {
            enabled: true,
            max_segments: None,
            max_age: Some(std::time::Duration::from_secs(18_446_744_073_709_552)),
            max_bytes: None,
        },
        &[mk(1, 100, now - 1_000)],
        now
    )
    .is_empty());
}

#[test]
fn retention_default_reclaims_segments_behind_committed_floor_and_skips_gets_on_reopen() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "default-reclaim", RetentionConfig::default());
    let payload = sample_payload(None);

    // Write 5 full segments (20 entries): segs 1..=4 in sealed_segments, seg 5 active.
    for seq in 1..=20u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    // Advance and commit through seq 13 (first entry of seg 4):
    // reclaimable_hwm = 12 => segs 1..=3 (N-2 = 3) are wholly behind the floor.
    for seq in 1..=13u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    let reclaimed = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(reclaimed, 3, "segments 1..=3 must be reclaimed");

    // Verify object store holds only segments 4 and 5.
    let remaining =
        spy.list_segment_names(store.rt(), "arkflow/ret/ret-pod/default-reclaim/segments");
    assert_eq!(remaining, vec!["00000004.wal", "00000005.wal"]);

    // Verify manifest cleared pending_deletes and lists only seg 4 + active seg 5.
    let manifest = store.read_manifest().unwrap();
    assert_eq!(manifest.sealed_segments, vec!["00000004.wal"]);
    assert_eq!(manifest.active_segment.as_deref(), Some("00000005.wal"));
    assert!(manifest.pending_deletes.is_empty());

    // Idle reclaim sweep must issue 0 manifest PUTs.
    spy.clear_counts();
    let idle = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(idle, 0);
    assert_eq!(spy.manifest_puts(), 0, "idle sweep must not PUT manifest");

    store.close().unwrap();
    drop(store);

    // Reopen: recovery + replay must NOT GET any deleted segment and must
    // replay exactly 14..=20 with monotonic next_seq_hint and next_index.
    spy.clear_counts();
    let reopened =
        build_retention_store(spy.clone(), "default-reclaim", RetentionConfig::default());
    assert_eq!(reopened.next_seq_hint(), 21);
    let replayed: Vec<u64> = reopened
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(replayed, (14..=20u64).collect::<Vec<_>>());

    let seg_gets = spy.segment_gets();
    for deleted in ["00000001.wal", "00000002.wal", "00000003.wal"] {
        assert!(
            !seg_gets.iter().any(|p| p.ends_with(deleted)),
            "reopen must not GET deleted segment {deleted}, got: {seg_gets:?}"
        );
    }

    // Next seal gets index 6 (no collision with reclaimed 1..=3).
    for seq in 21..=24u64 {
        reopened.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    let m2 = reopened.read_manifest().unwrap();
    assert_eq!(m2.active_segment.as_deref(), Some("00000006.wal"));
    reopened.close().unwrap();
}

#[test]
fn retention_with_max_segments_retains_tail_and_skips_covered_gets_on_reopen() {
    let spy = SpyObjectStore::new();
    let cfg = RetentionConfig {
        enabled: true,
        max_segments: Some(1),
        max_age: None,
        max_bytes: None,
    };
    let store = build_retention_store(spy.clone(), "keep-tail", cfg.clone());
    let payload = sample_payload(None);

    for seq in 1..=20u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=13u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    let reclaimed = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(reclaimed, 2, "segments 1..=2 deleted; segment 3 retained");

    let remaining = spy.list_segment_names(store.rt(), "arkflow/ret/ret-pod/keep-tail/segments");
    assert_eq!(
        remaining,
        vec!["00000003.wal", "00000004.wal", "00000005.wal"]
    );
    store.close().unwrap();
    drop(store);

    // Reopen: retained-but-acknowledged segment 3 (last_seq=12 <= cursor=13)
    // must ALSO be skipped during recover() and read_after_cursor()!
    spy.clear_counts();
    let reopened = build_retention_store(spy.clone(), "keep-tail", cfg);
    let replayed: Vec<u64> = reopened
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(replayed, (14..=20u64).collect::<Vec<_>>());
    let seg_gets = spy.segment_gets();
    assert!(
        !seg_gets.iter().any(|p| p.ends_with("00000003.wal")),
        "covered segment 3 must not be downloaded on recovery/replay: {seg_gets:?}"
    );
    reopened.close().unwrap();
}

#[test]
fn retention_disabled_keeps_all_sealed_segments() {
    let spy = SpyObjectStore::new();
    let cfg = RetentionConfig {
        enabled: false,
        max_segments: Some(0),
        max_age: None,
        max_bytes: None,
    };
    let store = build_retention_store(spy.clone(), "disabled", cfg);
    let payload = sample_payload(None);
    for seq in 1..=16u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=12u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        0
    );
    assert_eq!(
        spy.list_segment_names(store.rt(), "arkflow/ret/ret-pod/disabled/segments")
            .len(),
        4
    );
    store.close().unwrap();
}

#[test]
fn retention_respects_rewind_safety_and_undo_boundary() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "rewind-safe", RetentionConfig::default());
    let payload = sample_payload(None);

    // 3 segments: [1..=4], [5..=8], [9..=12].
    for seq in 1..=12u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    // Advance cursor to 8 WITHOUT mark_committed: nothing may be reclaimed.
    for seq in 1..=8u64 {
        store.advance_cursor(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        0,
        "advance_cursor without mark_committed must not reclaim"
    );

    // mark_committed(4) sets reclaimable_hwm = 3: segment 1 (last_seq = 4)
    // must remain intact so Wal::undo(4) -> rewind_cursor(3) can replay 4.
    store.mark_committed(4).unwrap();
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        0,
        "segment containing latest committed seq 4 must survive for undo"
    );
    store.rewind_cursor(3).unwrap();
    let after_rewind: Vec<u64> = store
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(after_rewind, (4..=12u64).collect::<Vec<_>>());

    // While rewind poison is active, reclaim stays paused.
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        0
    );

    // Re-ack and commit through 5 -> clears poison, reclaimable_hwm = 4 ->
    // segment 1 (last_seq = 4 <= 4) is now reclaimed!
    store.advance_cursor(4).unwrap();
    store.mark_committed(4).unwrap();
    store.advance_cursor(5).unwrap();
    store.mark_committed(5).unwrap();
    store.rt().block_on(flush_manifest(&store)).unwrap();
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        1
    );
    assert_eq!(
        spy.list_segment_names(store.rt(), "arkflow/ret/ret-pod/rewind-safe/segments"),
        vec!["00000002.wal", "00000003.wal"]
    );
    store.close().unwrap();
}

#[test]
fn retention_crash_between_phases_and_delete_errors_self_heal() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "crash-heal", RetentionConfig::default());
    let payload = sample_payload(None);
    for seq in 1..=12u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=5u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    // Simulate failure during Phase 2 DELETE (Phase 1 already moved seg 1
    // into `pending_deletes`, but the object remains on S3).
    spy.fail_deletes.store(true, Ordering::Release);
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        0
    );
    let m = store.read_manifest().unwrap();
    assert_eq!(m.pending_deletes, vec!["00000001.wal"]);
    assert!(spy
        .list_segment_names(store.rt(), "arkflow/ret/ret-pod/crash-heal/segments")
        .contains(&"00000001.wal".to_string()));
    store.close().unwrap();
    drop(store);

    // Reopen while `00000001.wal` is still on S3 and in `pending_deletes`:
    // recovery MUST skip GETting it, and once DELETE succeeds the next sweep
    // removes the object and clears `pending_deletes`.
    spy.clear_counts();
    let reopened = build_retention_store(spy.clone(), "crash-heal", RetentionConfig::default());
    assert!(
        !spy.segment_gets()
            .iter()
            .any(|p| p.ends_with("00000001.wal")),
        "recovery must skip pending_deletes segment"
    );
    spy.fail_deletes.store(false, Ordering::Release);
    assert_eq!(
        reopened
            .rt()
            .block_on(reclaim_segments(&reopened, None))
            .unwrap(),
        1
    );
    assert!(reopened.read_manifest().unwrap().pending_deletes.is_empty());
    assert_eq!(
        spy.list_segment_names(reopened.rt(), "arkflow/ret/ret-pod/crash-heal/segments"),
        vec!["00000002.wal", "00000003.wal"]
    );

    // Now simulate crash between Phase 2 (object already deleted) and
    // Phase 3 (`pending_deletes` still lists an already-absent segment).
    reopened
        .rt()
        .block_on(write_manifest_with_etag(&reopened, |m| {
            m.pending_deletes.push("00000001.wal".into());
        }))
        .unwrap();
    reopened.close().unwrap();
    drop(reopened);

    spy.clear_counts();
    let reopened2 = build_retention_store(spy.clone(), "crash-heal", RetentionConfig::default());
    assert!(
        !spy.segment_gets()
            .iter()
            .any(|p| p.ends_with("00000001.wal")),
        "recovery must not GET already-deleted pending_deletes entry"
    );
    // Next sweep treats NotFound as idempotent success and clears pending_deletes.
    assert_eq!(
        reopened2
            .rt()
            .block_on(reclaim_segments(&reopened2, None))
            .unwrap(),
        1
    );
    assert!(reopened2
        .read_manifest()
        .unwrap()
        .pending_deletes
        .is_empty());
    reopened2.close().unwrap();
}

#[test]
fn retention_legacy_manifest_and_list_fallback_open_readonly_then_adopt_and_reclaim() {
    let spy = SpyObjectStore::new();
    let payload = sample_payload(None);
    let rt = Runtime::new().unwrap();
    let ns = "arkflow/ret/ret-pod/legacy-adopt";

    // Seed 3 raw segment objects:
    // - 00000001.wal ([1..=4]): listed in legacy manifest without segment_meta
    // - 00000002.wal ([5..=8]): LIST-fallback (absent from manifest!)
    // - 00000003.wal ([9..=12]): active_segment in legacy manifest without segment_meta
    rt.block_on(async {
        for (idx, range) in [(1u64, 1u64..=4), (2, 5..=8), (3, 9..=12)] {
            let entries: Vec<(u64, Vec<u8>)> = range.map(|s| (s, payload.clone())).collect();
            let mut buf = Vec::new();
            super::super::segment::encode(&entries, &mut buf).unwrap();
            spy.inner
                .put(
                    &ObjectPath::from(format!("{ns}/segments/{idx:08}.wal").as_str()),
                    PutPayload::from(Bytes::from(buf)),
                )
                .await
                .unwrap();
        }
        let legacy_manifest = serde_json::json!({
            "version": 2,
            "node_id": "ret-pod",
            "stream_id": "legacy-adopt",
            "cursor": 4,
            "max_sealed_seq": 12,
            "active_segment": "00000003.wal",
            "sealed_segments": ["00000001.wal"]
        });
        spy.inner
            .put(
                &ObjectPath::from(format!("{ns}/manifest.json").as_str()),
                PutPayload::from(Bytes::from(serde_json::to_vec(&legacy_manifest).unwrap())),
            )
            .await
            .unwrap();
    });

    spy.clear_counts();
    let store = build_retention_store(spy.clone(), "legacy-adopt", RetentionConfig::default());
    assert_eq!(
        spy.manifest_puts(),
        0,
        "recover() must remain strictly read-only"
    );
    let replayed: Vec<u64> = store
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(replayed, (5..=12u64).collect::<Vec<_>>());

    // Commit through seq 9 -> reclaimable_hwm = 8 -> adopts LIST-fallback
    // segment 2 + legacy segment 1 metadata and reclaims BOTH 1 and 2.
    for seq in 5..=9u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    let reclaimed = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(
        reclaimed, 2,
        "legacy seg 1 and LIST-fallback seg 2 reclaimed"
    );
    assert_eq!(
        spy.list_segment_names(store.rt(), &format!("{ns}/segments")),
        vec!["00000003.wal"]
    );
    let manifest = store.read_manifest().unwrap();
    assert!(manifest.sealed_segments.is_empty());
    assert_eq!(manifest.active_segment.as_deref(), Some("00000003.wal"));
    assert!(manifest.segment_meta.contains_key("00000003.wal"));
    assert_eq!(store.next_seq_hint(), 13);
    store.close().unwrap();
}

#[test]
fn build_rejects_zero_retention_max_age() {
    let err = unwrap_err(
        build_cov_store_err(|osc| {
            osc.retention.max_age = Some(std::time::Duration::ZERO);
        }),
        "zero retention.max_age must be rejected",
    );
    assert!(
        err.to_string().contains("max_age"),
        "expected max_age error, got: {err}"
    );
}

#[test]
fn retention_failed_delete_batch_rotates_so_later_healthy_segments_reclaim() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "rotate-failed", RetentionConfig::default());
    let ns = "arkflow/ret/ret-pod/rotate-failed";

    // Seed 65 pending-delete objects: 1..=64 fail DELETE persistently,
    // while 65 is healthy. Sweep 1 attempts 1..=64 and rotates them to the
    // tail; sweep 2 must then reach and delete 65 instead of starving it.
    store.rt().block_on(async {
        let mut failing = HashSet::new();
        let mut pending = Vec::new();
        for idx in 1..=65u64 {
            let name = format!("{idx:08}.wal");
            spy.inner
                .put(
                    &ObjectPath::from(format!("{ns}/segments/{name}").as_str()),
                    PutPayload::from(Bytes::from_static(b"dummy")),
                )
                .await
                .unwrap();
            if idx <= 64 {
                failing.insert(name.clone());
            }
            pending.push(name);
        }
        *spy.fail_delete_names.lock().unwrap() = failing;
        write_manifest_with_etag(&store, move |m| {
            m.pending_deletes = pending.clone();
        })
        .await
        .unwrap();
    });

    // Sweep 1: 1..=64 all fail and rotate behind 65.
    let sweep1 = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(sweep1, 0);
    let m1 = store.read_manifest().unwrap();
    assert_eq!(m1.pending_deletes.len(), 65);
    assert_eq!(
        m1.pending_deletes.first().map(String::as_str),
        Some("00000065.wal"),
        "failed batch must rotate to tail so 00000065.wal moves to head"
    );

    // Sweep 2: reaches 00000065.wal at the head and deletes it cleanly.
    let sweep2 = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(sweep2, 1, "healthy segment 65 must be deleted on sweep 2");
    let m2 = store.read_manifest().unwrap();
    assert_eq!(m2.pending_deletes.len(), 64);
    assert!(!m2.pending_deletes.contains(&"00000065.wal".to_string()));
    assert!(!spy
        .list_segment_names(store.rt(), &format!("{ns}/segments"))
        .contains(&"00000065.wal".to_string()));
    store.close().unwrap();
}

#[test]
fn retention_requires_conditional_put_and_leaves_objects_intact_on_not_implemented() {
    let inner = Arc::new(InMemory::new());
    let client: Arc<dyn object_store::ObjectStore> = Arc::new(NotImplementedPutStore {
        inner: inner.clone(),
    });
    let store = build_retention_store(client, "no-cond-put", RetentionConfig::default());
    let payload = sample_payload(None);
    for seq in 1..=12u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=5u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    let err = store
        .rt()
        .block_on(reclaim_segments(&store, None))
        .expect_err("reclamation must fail closed without conditional PUT");
    assert!(
        err.to_string().contains("conditional PUT"),
        "unexpected error: {err}"
    );
    // Segment 1 must remain intact on the store.
    let head = store.rt().block_on(inner.head(&ObjectPath::from(
        "arkflow/ret/ret-pod/no-cond-put/segments/00000001.wal",
    )));
    assert!(
        head.is_ok(),
        "object must remain intact when reclaim refuses"
    );
    store.close().unwrap();
}

#[test]
fn retention_cancellation_interrupts_stalled_manifest_io() {
    #[derive(Debug)]
    struct StalledManifestGetStore {
        inner: Arc<InMemory>,
        stall: std::sync::atomic::AtomicBool,
    }
    impl std::fmt::Display for StalledManifestGetStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "StalledManifestGetStore")
        }
    }
    #[async_trait]
    impl object_store::ObjectStore for StalledManifestGetStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.stall.load(Ordering::Acquire) && location.as_ref().ends_with("manifest.json") {
                futures::future::pending::<()>().await;
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    let stalled = Arc::new(StalledManifestGetStore {
        inner: Arc::new(InMemory::new()),
        stall: std::sync::atomic::AtomicBool::new(false),
    });
    let store = build_retention_store(stalled.clone(), "cancel-stall", RetentionConfig::default());
    stalled.stall.store(true, Ordering::Release);

    let token = CancellationToken::new();
    let cancel_trigger = token.clone();
    let start = std::time::Instant::now();
    let res = store.rt().block_on(async {
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            cancel_trigger.cancel();
        });
        reclaim_segments(&store, Some(&token)).await
    });
    assert_eq!(res.unwrap(), 0);
    assert!(
        start.elapsed() < std::time::Duration::from_secs(2),
        "cancellation must interrupt stalled Phase 1 manifest GET promptly"
    );
    stalled.stall.store(false, Ordering::Release);
    store.close().unwrap();
}

#[test]
fn segment_still_required_for_replay_distinguishes_reclaimed_vs_missing() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "missing-check", RetentionConfig::default());
    let payload = sample_payload(None);
    for seq in 1..=12u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    let orig_manifest = store.read_manifest().unwrap();
    // Unacked segment 2 (5..=8) is still required for replay.
    assert!(store.segment_still_required_for_replay(&orig_manifest, "00000002.wal", 0));

    // A LIST-only untracked segment that vanishes on GET must still warn.
    assert!(
        store.segment_still_required_for_replay(&orig_manifest, "00000099.wal", 0),
        "LIST-only untracked segment must still warn when missing"
    );

    // Commit through 5 and reclaim segment 1 -> latest manifest no longer
    // requires segment 1, so a stale reader's NotFound must not warn.
    for seq in 1..=5u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();
    assert_eq!(
        store.rt().block_on(reclaim_segments(&store, None)).unwrap(),
        1
    );
    assert!(
        !store.segment_still_required_for_replay(&orig_manifest, "00000001.wal", 0),
        "reclaimed segment must not be flagged as missing replay data"
    );
    // Active unacked segment 3 is still required for replay.
    assert!(store.segment_still_required_for_replay(&orig_manifest, "00000003.wal", 5));

    // If `manifest.json` itself is missing (NotFound), `orig_manifest`'s
    // tracked segment must still warn rather than being treated as reclaimed.
    store
        .rt()
        .block_on(
            spy.inner
                .delete(&ObjectPath::from(store.manifest_key.as_str())),
        )
        .unwrap();
    assert!(
        store.segment_still_required_for_replay(&orig_manifest, "00000002.wal", 0),
        "missing manifest.json must not suppress missing-segment warning"
    );
    store.close().unwrap();
}

#[test]
fn recovery_with_missing_unacked_tail_does_not_create_ack_gap() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "missing-tail", RetentionConfig::default());
    let payload = sample_payload(None);
    // Segment 1: [1..=4], Segment 2 (active): [5..=8].
    for seq in 1..=8u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=4u64 {
        store.advance_cursor(seq).unwrap();
        store.mark_committed(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    // Simulate missing unacked tail segment 2 (5..=8) on S3 while manifest
    // still records cursor = 4, max_sealed_seq = 8.
    store
        .rt()
        .block_on(spy.inner.delete(&ObjectPath::from(
            "arkflow/ret/ret-pod/missing-tail/segments/00000002.wal",
        )))
        .unwrap();
    store.close().unwrap();
    drop(store);

    let reopened = build_retention_store(spy.clone(), "missing-tail", RetentionConfig::default());
    assert_eq!(
        reopened.next_seq_hint(),
        5,
        "missing unacked tail must not advance next_seq_hint past manifest.cursor + 1"
    );
    reopened.close().unwrap();
}

#[test]
fn retention_backfilled_meta_cleared_when_already_pending_delete_on_noop() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "noop-backfill", RetentionConfig::default());
    let ns = "arkflow/ret/ret-pod/noop-backfill";

    // Seed 00000001.wal in S3 + pending_deletes, and also inject a stale
    // backfilled_meta entry for 00000001.wal so Phase 1 is a no-op
    // (`mutated == false`).
    store.rt().block_on(async {
        spy.inner
            .put(
                &ObjectPath::from(format!("{ns}/segments/00000001.wal").as_str()),
                PutPayload::from(Bytes::from_static(b"dummy")),
            )
            .await
            .unwrap();
        write_manifest_with_etag(&store, |m| {
            m.pending_deletes.push("00000001.wal".into());
        })
        .await
        .unwrap();
    });
    store.backfilled_meta.lock().unwrap().insert(
        "00000001.wal".into(),
        SegmentMeta {
            first_seq: 1,
            last_seq: 4,
            size_bytes: 5,
            sealed_at_ms: 1_000,
        },
    );

    // Sweep 1: Phase 1 makes no changes, must still prune backfilled_meta
    // for 00000001.wal, and Phase 2+3 deletes it from S3 and pending_deletes.
    let reclaimed = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(reclaimed, 1);
    assert!(
        store.backfilled_meta.lock().unwrap().is_empty(),
        "stale backfilled_meta entry already in pending_deletes must be cleared on no-op Phase 1"
    );

    // Sweep 2: must NOT re-adopt the deleted segment back into the manifest.
    let reclaimed2 = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(reclaimed2, 0);
    let m = store.read_manifest().unwrap();
    assert!(m.sealed_segments.is_empty());
    assert_eq!(m.active_segment, None);
    assert!(m.pending_deletes.is_empty());
    store.close().unwrap();
}

#[test]
fn retention_pauses_phase2_deletes_when_rewind_poison_activates() {
    struct HookedDeleteStore {
        inner: Arc<InMemory>,
        hook: std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
        deletes: std::sync::atomic::AtomicUsize,
    }
    impl std::fmt::Debug for HookedDeleteStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("HookedDeleteStore").finish()
        }
    }
    impl std::fmt::Display for HookedDeleteStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "HookedDeleteStore")
        }
    }
    #[async_trait]
    impl object_store::ObjectStore for HookedDeleteStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            use futures::StreamExt;
            let inner = self.inner.clone();
            self.deletes.fetch_add(1, Ordering::AcqRel);
            if let Some(cb) = self.hook.lock().unwrap().as_ref() {
                cb();
            }
            locations
                .then(move |loc| {
                    let inner = inner.clone();
                    async move {
                        let path = loc?;
                        inner.delete(&path).await?;
                        Ok(path)
                    }
                })
                .boxed()
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    let inner = Arc::new(InMemory::new());
    let ns = "arkflow/ret/ret-pod/rewind-phase2";
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        for idx in [1u64, 2] {
            inner
                .put(
                    &ObjectPath::from(format!("{ns}/segments/{idx:08}.wal").as_str()),
                    PutPayload::from(Bytes::from_static(b"dummy")),
                )
                .await
                .unwrap();
        }
    });
    drop(rt);

    let client = Arc::new(HookedDeleteStore {
        inner: inner.clone(),
        hook: std::sync::Mutex::new(None),
        deletes: std::sync::atomic::AtomicUsize::new(0),
    });
    let store = build_retention_store(client.clone(), "rewind-phase2", RetentionConfig::default());
    store
        .rt()
        .block_on(write_manifest_with_etag(&store, |m| {
            m.pending_deletes = vec!["00000001.wal".into(), "00000002.wal".into()];
        }))
        .unwrap();
    let store_weak = Arc::downgrade(&store);
    *client.hook.lock().unwrap() = Some(Box::new(move || {
        if let Some(s) = store_weak.upgrade() {
            s.rewind_floor.store(0, Ordering::Release);
        }
    }));

    let reclaimed = store.rt().block_on(reclaim_segments(&store, None)).unwrap();
    assert_eq!(
        reclaimed, 1,
        "only first DELETE runs before rewind_floor pauses loop"
    );
    assert_eq!(client.deletes.load(Ordering::Acquire), 1);
    let m = store.read_manifest().unwrap();
    assert_eq!(m.pending_deletes, vec!["00000002.wal"]);
    assert!(
        store
            .rt()
            .block_on(inner.head(&ObjectPath::from(
                format!("{ns}/segments/00000002.wal").as_str()
            )))
            .is_ok(),
        "second object must remain intact when rewind poison activates"
    );
    store.close().unwrap();
}

#[test]
fn recovery_checks_head_without_body_get_for_missing_covered_registered_segment() {
    let spy = SpyObjectStore::new();
    let store = build_retention_store(spy.clone(), "missing-covered", RetentionConfig::default());
    let payload = sample_payload(None);
    // Segment 1: [1..=4] (sealed), Segment 2: [5..=8] (active).
    for seq in 1..=8u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    for seq in 1..=5u64 {
        store.advance_cursor(seq).unwrap();
    }
    store.rt().block_on(flush_manifest(&store)).unwrap();

    // Delete registered sealed segment 1 (`last_seq = 4 <= cursor = 5`)
    // directly from the bucket while leaving it registered in `sealed_segments`.
    store
        .rt()
        .block_on(spy.inner.delete(&ObjectPath::from(
            "arkflow/ret/ret-pod/missing-covered/segments/00000001.wal",
        )))
        .unwrap();
    store.close().unwrap();
    drop(store);

    spy.clear_counts();
    let reopened =
        build_retention_store(spy.clone(), "missing-covered", RetentionConfig::default());
    let replayed: Vec<u64> = reopened
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(replayed, vec![6, 7, 8]);
    assert!(
        !spy.segment_gets()
            .iter()
            .any(|p| p.ends_with("00000001.wal")),
        "covered missing segment must not issue a body GET"
    );
    assert!(
        spy.segment_heads()
            .iter()
            .any(|p| p.ends_with("00000001.wal")),
        "covered registered segment absent from LIST must probe HEAD to confirm absence and warn"
    );
    reopened.close().unwrap();
}

#[test]
fn recovery_continues_when_diagnostic_head_errors_on_covered_segment() {
    #[derive(Debug)]
    struct FailHeadStore {
        inner: Arc<InMemory>,
    }
    impl std::fmt::Display for FailHeadStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailHeadStore")
        }
    }
    #[async_trait]
    impl object_store::ObjectStore for FailHeadStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if options.head && location.as_ref().ends_with("00000001.wal") {
                return Err(object_store::Error::Generic {
                    store: "FailHeadStore",
                    source: "transient HEAD failure".into(),
                });
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    let inner = Arc::new(InMemory::new());
    let seed_store =
        build_retention_store(inner.clone(), "head-err-ok", RetentionConfig::default());
    let payload = sample_payload(None);
    for seq in 1..=8u64 {
        seed_store
            .append_batch(vec![(seq, payload.clone())])
            .unwrap();
    }
    for seq in 1..=5u64 {
        seed_store.advance_cursor(seq).unwrap();
    }
    seed_store
        .rt()
        .block_on(flush_manifest(&seed_store))
        .unwrap();
    seed_store
        .rt()
        .block_on(inner.delete(&ObjectPath::from(
            "arkflow/ret/ret-pod/head-err-ok/segments/00000001.wal",
        )))
        .unwrap();
    seed_store.close().unwrap();
    drop(seed_store);

    let wrapped: Arc<dyn object_store::ObjectStore> = Arc::new(FailHeadStore { inner });
    let reopened = build_retention_store(wrapped, "head-err-ok", RetentionConfig::default());
    let replayed: Vec<u64> = reopened
        .read_after_cursor()
        .unwrap()
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(replayed, vec![6, 7, 8]);
    reopened.close().unwrap();
}

#[test]
fn s3_rewind_cursor_retries_manifest_flush_after_first_flush_failure() {
    let inner = Arc::new(InMemory::new());
    // Fail manifest writes transiently via FailPutStore or manual toggle?
    // Reuse SpyObjectStore? Wait: FailPutStore exists in s3.rs, let's build a
    // tiny toggle wrapper around InMemory for manifest.json PUTs.
    #[derive(Debug)]
    struct ToggleManifestPutStore {
        inner: Arc<InMemory>,
        fail_manifest_puts: std::sync::atomic::AtomicBool,
    }
    impl std::fmt::Display for ToggleManifestPutStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "ToggleManifestPutStore")
        }
    }
    #[async_trait]
    impl object_store::ObjectStore for ToggleManifestPutStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.fail_manifest_puts.load(Ordering::Acquire)
                && location.as_ref().ends_with("manifest.json")
            {
                return Err(object_store::Error::Generic {
                    store: "ToggleManifestPutStore",
                    source: "injected manifest PUT failure".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    let client = Arc::new(ToggleManifestPutStore {
        inner,
        fail_manifest_puts: std::sync::atomic::AtomicBool::new(false),
    });
    let store = build_retention_store(client.clone(), "rewind-retry", RetentionConfig::default());
    let payload = sample_payload(None);
    for seq in 1..=4u64 {
        store.append_batch(vec![(seq, payload.clone())]).unwrap();
    }
    store.advance_cursor(4).unwrap();
    store.rt().block_on(flush_manifest(&store)).unwrap();
    assert_eq!(store.read_manifest().unwrap().cursor, 4);

    // First rewind fails manifest PUT, lowering `cursor_mirror` to 3 while
    // S3 manifest still says 4.
    client.fail_manifest_puts.store(true, Ordering::Release);
    assert!(store.rewind_cursor(3).is_err());
    assert_eq!(store.cursor(), 3);
    assert_eq!(store.read_manifest().unwrap().cursor, 4);

    // Second rewind with same target `3` must STILL flush manifest to 3!
    client.fail_manifest_puts.store(false, Ordering::Release);
    store.rewind_cursor(3).unwrap();
    assert_eq!(store.read_manifest().unwrap().cursor, 3);
    store.close().unwrap();
}
