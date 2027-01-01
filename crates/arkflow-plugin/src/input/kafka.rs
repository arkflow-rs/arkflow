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

//! Kafka input component
//!
//! Receive data from a Kafka topic

use arkflow_core::checkpoint::SourcePosition;
use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::event_time::EventTimePartition;
use arkflow_core::executor::commit::{AckAdvance, CommitFrontier};
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, VecAck};
use arkflow_core::{metadata, Bytes, Error, MessageBatch, MessageBatchRef, Resource};
use async_trait::async_trait;
use futures::{FutureExt, StreamExt};

use crate::kafka_security::KafkaSecurityConfig;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer};

mod direct;
mod tombstones;
pub(crate) use direct::DirectOffsets;
use direct::{ConsumerEpoch, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Headers as KafkaHeaders, Message as KafkaMessage, Timestamp};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{Notify, RwLock};
use tokio_util::sync::CancellationToken;

/// Kafka input configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaInputConfig {
    /// List of Kafka server addresses
    pub brokers: Vec<String>,
    /// Subscribed to a topics
    pub topics: Vec<String>,
    /// Consumer group ID
    pub consumer_group: String,
    /// Client ID (optional)
    pub client_id: Option<String>,
    /// Start with the most news (defaults to `false`)
    #[serde(default)]
    pub start_from_latest: bool,
    /// Fetch min bytes
    pub fetch_min_bytes: Option<u32>,
    /// Fetch max bytes
    pub fetch_max_bytes: Option<u32>,
    /// Fetch max partition bytes
    pub fetch_max_partition_bytes: Option<u32>,
    /// Fetch wait max milliseconds
    pub fetch_wait_max_ms: Option<u64>,
    /// SASL authentication and TLS settings (optional; absent means
    /// plaintext, exactly as before this field existed)
    pub security: Option<KafkaSecurityConfig>,
    /// L3 exactly-once: delegate broker offset commits to a transactional
    /// Kafka output's `send_offsets_to_transaction` (the output declares
    /// `offset_commit_group` naming this consumer group). The input still
    /// advances its in-memory frontier and publishes its consumer-group
    /// metadata for the output's transactions, but suppresses its own
    /// `store_offsets` calls so the broker's committed position only ever
    /// advances inside an output transaction.
    #[serde(default)]
    pub transactional_offsets: bool,
    /// Maximum number of messages aggregated into one `read()` batch.
    /// Values below 1 are clamped to 1 (per-message batches).
    pub batch_max_rows: Option<u32>,
    /// Maximum accumulated payload bytes aggregated into one `read()` batch
    /// (the first message is always included). Values below 1 are clamped
    /// to 1.
    pub batch_max_bytes: Option<u64>,
}

/// Default row bound for one `read()` batch.
const DEFAULT_BATCH_MAX_ROWS: u32 = 1024;
/// Default payload-byte bound for one `read()` batch.
const DEFAULT_BATCH_MAX_BYTES: u64 = 8 * 1024 * 1024;

/// A rewind that has not yet reached the broker and frontier together.
#[derive(Clone, Copy, PartialEq, Eq)]
struct PendingCompensation {
    first: i64,
    last: i64,
}

// Kept under the same lock as offset stores. Unlike a source-commit failure,
// a normal acknowledgement (even for the same segment) cannot clear this.
type PendingCompensations = HashMap<(String, i32), PendingCompensation>;

/// Kafka input component
pub struct KafkaInput {
    input_name: Option<String>,
    config: KafkaInputConfig,
    consumer: Arc<RwLock<Option<StreamConsumer>>>,
    assigned_partition: Arc<RwLock<Option<u32>>>,
    /// Acknowledged-position frontier: per topic-partition contiguous
    /// next-offsets. `current_positions` (and therefore every checkpoint)
    /// exposes only the contiguous acknowledged run — a maximum observed
    /// offset would silently skip unacknowledged records in a gap.
    frontier: Arc<CommitFrontier>,
    /// Serialize frontier advancement, offset stores and compensation,
    /// including failed rewinds which must fence later writes.
    ack_lock: Arc<tokio::sync::Mutex<PendingCompensations>>,
    /// Wakes acknowledgements waiting for an earlier offset to close the
    /// contiguous frontier gap.
    ack_notify: Arc<Notify>,
    /// Cancels frontier waiters before the consumer is torn down.
    close: CancellationToken,
    codec: Option<Arc<dyn Codec>>,
    /// Resolved batch bounds for `read()` aggregation (clamped to >= 1).
    batch_max_rows: usize,
    batch_max_bytes: u64,
    /// Set when a drain hit a retryable receive error: the drained batch is
    /// still returned (at-least-once), and the NEXT `read()` must surface
    /// `Error::Disconnection` at its blocking claim point once the queue has
    /// drained — already-buffered messages come out first.
    pending_reconnect: AtomicBool,
    /// Claimed-but-undecoded records (single-reader handoff): a `read()`
    /// cancelled during the decode await (kernel idle tick, barrier) parks
    /// its claimed records here instead of dropping them; the next read
    /// flushes them first. Without the park, the claimed-but-never-decoded
    /// offsets strand as a permanent frontier gap that blocks every later
    /// acknowledgement of those partitions until a rebalance or restart
    /// replays them.
    pending_decode: tokio::sync::Mutex<Option<PendingDecode>>,
    /// L3 bridge slot: when `transactional_offsets` is enabled, the live
    /// consumer-group metadata lands here for transactional outputs to
    /// commit offsets inside their producer transactions.
    txn_metadata: Option<crate::kafka_txn::SharedMetadata>,
}

/// One Kafka message claimed from the consumer's queue, with everything the
/// batch assembly needs copied to owned storage (the `BorrowedMessage` does
/// not outlive the consumer read guard).
struct ClaimedRecord {
    payload: Bytes,
    topic: String,
    partition: i32,
    offset: i64,
    key: Option<Vec<u8>>,
    timestamp: Option<SystemTime>,
    /// Ordered extended-metadata entries (`topic` plus `header_<key>`).
    ext: Vec<(String, String)>,
}

/// Claimed delivery retained until the read returns successfully. Keep the
/// original generation and tombstone state as well as records so that a
/// cancelled transactional read cannot lose or manufacture its direct proof.
struct PendingDecode {
    records: Vec<ClaimedRecord>,
    segments: Vec<AckSegment>,
    owner: Option<direct::Generation>,
    saw_tombstone: bool,
}

/// A tombstone (null payload) claimed from the queue: it carries no data
/// row, so it is settled out-of-band instead of joining the batch.
struct TombstoneSite {
    topic: String,
    partition: i32,
    offset: i64,
}

/// The outcome of claiming one queue message.
enum Claim {
    Data(ClaimedRecord),
    Tombstone(TombstoneSite),
}

/// Why a drain stopped pulling more messages.
#[derive(Debug, PartialEq, Eq)]
enum DrainStop {
    /// A batch bound (`batch_max_rows`/`batch_max_bytes`) was reached.
    Complete,
    /// No buffered message was available without blocking.
    QueueEmpty,
    /// A retryable receive error surfaced; already-claimed records are kept
    /// and the next `read()` reports the disconnection through `recv()`.
    Reconnect,
}

/// A contiguous per-(topic, partition) run of claimed offsets inside one
/// `read()` batch. A single consumer's queue preserves per-partition offset
/// order, so the claimed offsets of a partition form a contiguous run.
struct AckSegment {
    topic: String,
    partition: i32,
    first: i64,
    last: i64,
}

impl KafkaInput {
    /// Convert a claimed queue message into owned storage. Tombstones (null
    /// payloads) become [`Claim::Tombstone`]; the caller settles them.
    fn claim_message(message: &impl KafkaMessage) -> Claim {
        let topic = message.topic().to_string();
        let partition = message.partition();
        let offset = message.offset();
        let Some(payload) = message.payload() else {
            return Claim::Tombstone(TombstoneSite {
                topic,
                partition,
                offset,
            });
        };
        let timestamp = if let Timestamp::CreateTime(millis_since_epoch) = message.timestamp() {
            Self::convert_kafka_timestamp(millis_since_epoch)
        } else {
            None
        };
        let mut ext = Vec::with_capacity(2);
        ext.push(("topic".to_string(), topic.clone()));
        if let Some(headers) = message.headers() {
            ext.extend(header_metadata(headers));
        }
        Claim::Data(ClaimedRecord {
            payload: payload.to_vec(),
            topic,
            partition,
            offset,
            key: message.key().map(<[u8]>::to_vec),
            timestamp,
            ext,
        })
    }

    /// Before any marker can anchor or acknowledge its own offset, pin
    /// the first earlier data record per partition, in BOTH offset modes.
    /// Otherwise an ordinary consumer starting on a mixed batch may
    /// establish its frontier at the marker and commit past unacked data.
    fn anchor_before_tombstone(
        &self,
        earlier: &[ClaimedRecord],
        pinned: &mut HashSet<(String, i32)>,
    ) {
        for row in earlier {
            if pinned.insert((row.topic.clone(), row.partition)) {
                self.frontier.anchor_delivery(&SourcePosition {
                    topic: Some(row.topic.clone()),
                    partition: row.partition as u32,
                    offset: row.offset as u64,
                });
            }
        }
    }

    /// Settle a tombstone out-of-band: anchor the frontier and hand the
    /// acknowledgement to its own task, exactly as the per-message path
    /// did. A settlement failure surfaces through the frontier failure
    /// fence; blocking `read` here would stall records and control events.
    fn settle_tombstone(&self, site: TombstoneSite, owner: &ConsumerEpoch) {
        let TombstoneSite {
            topic,
            partition,
            offset,
        } = site;
        let ack = self.ack_for_segment(&AckSegment {
            topic: topic.clone(),
            partition,
            first: offset,
            last: offset,
        });
        self.frontier.anchor_delivery(&SourcePosition {
            topic: Some(topic),
            partition: partition as u32,
            offset: offset as u64,
        });
        // Register before spawning: the next read can finish before this
        // worker has ever been polled. No suspension in the claim path.
        let marker = (self.txn_metadata.is_some() && self.config.topics.len() == 1)
            .then(|| owner.tombstones.begin(partition));
        // Settle on the independent worker so a held tombstone never blocks
        // the source from delivering the data that closes its earlier gap.
        tokio::spawn(async move {
            if ack.settle_tombstone_with_retry().await {
                if let Some(marker) = marker {
                    marker.settled();
                }
            }
        });
    }

    /// Aggregate already-claimed `first` with further buffered messages.
    ///
    /// MUST stay a non-async function: the engine's source loop may drop the
    /// pending `read()` future at any select! branch, and the
    /// cancellation-safety contract forbids a suspension point between the
    /// first claim and the batch being returned. `next` returns `None` when
    /// no message is buffered (non-blocking probe) — a `None` probes nothing
    /// out of the queue.
    fn drain_records(
        first: ClaimedRecord,
        max_rows: usize,
        max_bytes: u64,
        mut next: impl FnMut() -> Option<Result<Claim, KafkaError>>,
        mut on_tombstone: impl FnMut(TombstoneSite, &[ClaimedRecord]),
    ) -> Result<(Vec<ClaimedRecord>, DrainStop), KafkaError> {
        let mut since_marker = 0;
        let mut bytes = first.payload.len() as u64;
        let mut records = Vec::with_capacity(1);
        records.push(first);
        loop {
            if records.len() >= max_rows || bytes >= max_bytes {
                return Ok((records, DrainStop::Complete));
            }
            let Some(claimed) = next() else {
                return Ok((records, DrainStop::QueueEmpty));
            };
            match claimed {
                Ok(Claim::Data(record)) => {
                    bytes += record.payload.len() as u64;
                    records.push(record);
                }
                Ok(Claim::Tombstone(site)) => {
                    // Pass each earlier data row to the callback at most once.
                    on_tombstone(site, &records[since_marker..]);
                    since_marker = records.len();
                }
                Err(error) if Self::retryable_receive_error(&error) => {
                    return Ok((records, DrainStop::Reconnect));
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// First claim for a `read()` that follows a drain which saw a retryable
    /// receive error. Gives already-buffered messages one non-blocking chance
    /// (tombstones settle out of band) before the reconnect is surfaced;
    /// `Ok(None)` means nothing is buffered — surface the reconnect.
    fn pending_reconnect_first(
        mut next: impl FnMut() -> Option<Result<Claim, KafkaError>>,
        mut on_tombstone: impl FnMut(TombstoneSite),
    ) -> Result<Option<ClaimedRecord>, KafkaError> {
        loop {
            match next() {
                None => return Ok(None),
                Some(Ok(Claim::Data(record))) => return Ok(Some(record)),
                Some(Ok(Claim::Tombstone(site))) => on_tombstone(site),
                Some(Err(error)) => return Err(error),
            }
        }
    }

    /// Group claimed records into per-(topic, partition) contiguous segments,
    /// in first-seen order. One partition never appears in two segments of
    /// the same batch.
    fn group_ack_segments(records: &[ClaimedRecord]) -> Vec<AckSegment> {
        let mut order: Vec<(String, i32)> = Vec::new();
        let mut bounds: HashMap<(String, i32), (i64, i64)> = HashMap::new();
        for record in records {
            let key = (record.topic.clone(), record.partition);
            match bounds.get_mut(&key) {
                Some((first, last)) => {
                    *first = (*first).min(record.offset);
                    *last = (*last).max(record.offset);
                }
                None => {
                    order.push(key.clone());
                    bounds.insert(key, (record.offset, record.offset));
                }
            }
        }
        order
            .into_iter()
            .map(|(topic, partition)| {
                let (first, last) = bounds
                    .remove(&(topic.clone(), partition))
                    .expect("every ordered key has bounds");
                AckSegment {
                    topic,
                    partition,
                    first,
                    last,
                }
            })
            .collect()
    }

    fn ack_for_segment(&self, segment: &AckSegment) -> KafkaAck {
        KafkaAck {
            consumer: self.consumer.clone(),
            frontier: self.frontier.clone(),
            ack_lock: self.ack_lock.clone(),
            ack_notify: self.ack_notify.clone(),
            close: self.close.clone(),
            topic: segment.topic.clone(),
            partition: segment.partition,
            segment_start: segment.first,
            offset: segment.last,
            transactional_offsets: self.config.transactional_offsets,
        }
    }

    /// Decode the claimed payloads and attach per-row source metadata in one
    /// RecordBatch rebuild.
    ///
    /// Fast path: one codec call for the whole batch, used when it yields
    /// exactly one row per payload — the shape every shipped codec produces
    /// for one Kafka message per payload. Fallback: when the row count
    /// disagrees (a skip-mode codec dropped a payload, or a payload decoded
    /// to multiple rows), each payload is decoded individually so every row
    /// maps back to its own message's metadata.
    async fn decode_and_attach(
        &self,
        records: &[ClaimedRecord],
    ) -> Result<datafusion::arrow::record_batch::RecordBatch, Error> {
        let payloads: Vec<Bytes> = records
            .iter()
            .map(|record| record.payload.clone())
            .collect();
        let decoded =
            crate::input::codec_helper::apply_codec_to_payloads(payloads, &self.codec).await?;
        let decoded_batch: datafusion::arrow::record_batch::RecordBatch = decoded.into();
        // One ingest timestamp for the whole batch (batch granularity).
        let ingest_time = SystemTime::now();

        if decoded_batch.num_rows() == records.len() {
            let row_meta: Vec<metadata::RowSourceMetadata<'_>> = records
                .iter()
                .map(|record| metadata::RowSourceMetadata {
                    partition: record.partition as u32,
                    offset: record.offset as u64,
                    key: record.key.as_deref(),
                    timestamp: record.timestamp,
                    ext: &record.ext,
                })
                .collect();
            return metadata::attach_row_source_metadata(
                decoded_batch,
                "kafka",
                ingest_time,
                &row_meta,
            );
        }

        // Fallback: per-payload decode for an exact row↔payload mapping.
        let mut batches: Vec<datafusion::arrow::record_batch::RecordBatch> = Vec::new();
        let mut row_records: Vec<&ClaimedRecord> = Vec::new();
        let mut first_error = None;
        for record in records {
            match crate::input::codec_helper::apply_codec_to_payload(&record.payload, &self.codec)
                .await
            {
                Ok(batch) => {
                    let rows = batch.len();
                    if rows == 0 {
                        // A skip-mode codec dropped this payload: no row, no
                        // metadata, no acknowledgement entry for it.
                        continue;
                    }
                    row_records.extend(std::iter::repeat_n(record, rows));
                    batches.push(batch.into());
                }
                Err(error) => {
                    // A skip codec reports an error when the WHOLE
                    // one-element batch was bad. One poisoned record must not
                    // discard the good records decoded around it; fail only
                    // when no record survives.
                    tracing::warn!(
                        topic = %record.topic,
                        partition = record.partition,
                        offset = record.offset,
                        %error,
                        "kafka record decode failed; skipping it"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        let merged = if batches.is_empty() {
            if let Some(error) = first_error {
                return Err(error);
            }
            // Every payload was skipped: an empty batch carrying the fast
            // path's schema (there are no rows to align metadata with).
            let schema = decoded_batch.schema();
            datafusion::arrow::record_batch::RecordBatch::new_empty(schema)
        } else {
            crate::component::batch_merge::normalize_and_concat(&batches)?
        };
        let row_meta: Vec<metadata::RowSourceMetadata<'_>> = row_records
            .iter()
            .map(|record| metadata::RowSourceMetadata {
                partition: record.partition as u32,
                offset: record.offset as u64,
                key: record.key.as_deref(),
                timestamp: record.timestamp,
                ext: &record.ext,
            })
            .collect();
        metadata::attach_row_source_metadata(merged, "kafka", ingest_time, &row_meta)
    }

    fn validate_checkpoint_offset(offset: u64, low: i64, high: i64) -> Result<i64, Error> {
        let offset = i64::try_from(offset)
            .map_err(|_| Error::Config("Kafka checkpoint offset exceeds i64".into()))?;
        if offset < low || offset > high {
            return Err(Error::Process(format!(
                "Kafka checkpoint offset {offset} is outside broker range {low}..={high}"
            )));
        }
        Ok(offset)
    }

    /// Create a new Kafka input component
    pub fn new(
        name: Option<&str>,
        config: KafkaInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        let frontier = Arc::new(CommitFrontier::new());
        let txn_metadata = if config.transactional_offsets {
            // The registry entry carries the SAME frontier instance the
            // acknowledgements below advance: the paired transactional
            // output clamps its offset commits to the contiguous
            // acknowledged run it exposes, so unsettled records can never
            // be skipped by a transactional commit.
            Some(crate::kafka_txn::register_group(
                &config.consumer_group,
                config.topics.clone(),
                frontier.clone(),
            ))
        } else {
            None
        };
        let batch_max_rows = config
            .batch_max_rows
            .unwrap_or(DEFAULT_BATCH_MAX_ROWS)
            .max(1) as usize;
        let batch_max_bytes = config
            .batch_max_bytes
            .unwrap_or(DEFAULT_BATCH_MAX_BYTES)
            .max(1);
        if config.batch_max_rows.is_some_and(|rows| rows < 1)
            || config.batch_max_bytes.is_some_and(|bytes| bytes < 1)
        {
            tracing::debug!(
                batch_max_rows,
                batch_max_bytes,
                "Kafka input batch bounds below 1 are clamped to 1"
            );
        }
        Ok(Self {
            input_name: name.map(str::to_string),
            config,
            consumer: Arc::new(RwLock::new(None)),
            assigned_partition: Arc::new(RwLock::new(None)),
            frontier,
            ack_lock: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            ack_notify: Arc::new(Notify::new()),
            close: CancellationToken::new(),
            codec,
            batch_max_rows,
            batch_max_bytes,
            pending_reconnect: AtomicBool::new(false),
            pending_decode: tokio::sync::Mutex::new(None),
            txn_metadata,
        })
    }

    /// Claim one bounded delivery and anchor its offsets. The caller holds
    /// the handoff slot; after the first data claim this future never yields.
    async fn claim_pending(&self) -> Result<PendingDecode, Error> {
        let consumer_arc = self.consumer.clone();
        let consumer_guard = consumer_arc.read().await;
        if consumer_guard.is_none() {
            return Err(Error::Connection("The input is not connected".to_string()));
        }
        let consumer = consumer_guard.as_ref().unwrap();

        // The blocking receive can be cancelled before it claims data.
        // Once a data record is claimed, the remaining drain, anchor and
        // return of the owned delivery run synchronously. The caller already
        // holds the handoff slot, so it can park the result without another
        // suspension point.
        // A deletion marker has its own ack, not the batch's direct proof.
        // Count leading markers too: their asynchronous acks may still be pending.
        let mut saw_tombstone = false;
        let mut settle_marker = |site| {
            saw_tombstone = true;
            self.settle_tombstone(site, consumer.context());
        };
        let first = loop {
            // A previous drain saw a retryable receive error: before blocking
            // on `recv()` (which could wait out a dead connection), give
            // already-buffered messages one non-blocking chance, then surface
            // the reconnect through the existing Disconnection path. The flag
            // stays set while buffered messages flow out, so the reconnect
            // surfaces at the first claim that would otherwise block — the
            // "queue drained" point the batching contract specifies. Relaxed
            // ordering suffices: only the single source-loop task calling
            // `read()` touches the flag — no cross-thread ordering to protect.
            if self.pending_reconnect.load(Ordering::Relaxed) {
                match Self::pending_reconnect_first(
                    || {
                        let mut stream = consumer.stream();
                        match stream.next().now_or_never() {
                            // Pending (or stream end): nothing buffered.
                            None | Some(None) => None,
                            Some(Some(outcome)) => {
                                Some(outcome.map(|message| Self::claim_message(&message)))
                            }
                        }
                    },
                    &mut settle_marker,
                ) {
                    Ok(Some(record)) => break record,
                    // Nothing buffered: the queue has drained — surface it.
                    Ok(None) => {
                        self.pending_reconnect.store(false, Ordering::Relaxed);
                        return Err(Error::Disconnection);
                    }
                    Err(e) => {
                        self.pending_reconnect.store(false, Ordering::Relaxed);
                        if Self::retryable_receive_error(&e) {
                            return Err(Error::Disconnection);
                        }
                        return Err(Error::Connection(format!(
                            "Error receiving Kafka message: {}",
                            e
                        )));
                    }
                }
            }
            let received = tokio::select! {
                biased;
                _ = self.close.cancelled() => {
                    return Err(Error::Connection("The input is not connected".to_string()));
                }
                received = consumer.recv() => received,
            };
            match received {
                Ok(kafka_message) => {
                    // A successful blocking receive proves the connection is
                    // producing again; a stale reconnect signal no longer
                    // applies.
                    self.pending_reconnect.store(false, Ordering::Relaxed);
                    match Self::claim_message(&kafka_message) {
                        Claim::Data(record) => break record,
                        // Compacted topics deliver deletion markers with a null
                        // payload. They are ordinary Kafka data: settle them here,
                        // never as a fatal error (a crash loop) and never as a
                        // silent skip (the frontier would replay it forever).
                        Claim::Tombstone(site) => settle_marker(site),
                    }
                }
                Err(e) if Self::retryable_receive_error(&e) => return Err(Error::Disconnection),
                Err(e) => {
                    return Err(Error::Connection(format!(
                        "Error receiving Kafka message: {}",
                        e
                    )))
                }
            }
        };

        // This single-reader path is the only poller. rdkafka dispatches
        // rebalance callbacks from poll_queue, not the wakeup task. Sample
        // the joined member AFTER the successful first fetch (which may
        // follow the initial assignment), BEFORE polling for another record.
        // A revoke/reassign during the drain invalidates the whole proof.
        let owner = (self.txn_metadata.is_some() && self.config.topics.len() == 1)
            .then(|| direct::Generation::capture(consumer));
        // At most one early anchor per data partition, only populated
        // when a tombstone is encountered. Never buffer an unbounded null run.
        let mut pinned = HashSet::new();
        let (records, stop) = Self::drain_records(
            first,
            self.batch_max_rows,
            self.batch_max_bytes,
            || {
                let mut stream = consumer.stream();
                match stream.next().now_or_never() {
                    // Pending: nothing buffered right now — the probe claimed
                    // nothing out of the consumer's queue.
                    None => None,
                    // Kafka streams never terminate; treat it as empty.
                    Some(None) => None,
                    Some(Some(outcome)) => {
                        Some(outcome.map(|message| Self::claim_message(&message)))
                    }
                }
            },
            |site, earlier| {
                self.anchor_before_tombstone(earlier, &mut pinned);
                settle_marker(site);
            },
        )
        .map_err(|e| Error::Connection(format!("Error receiving Kafka message: {}", e)))?;
        if matches!(stop, DrainStop::Reconnect) {
            // The drained batch is still returned below (at-least-once); the
            // next `read()` surfaces the reconnect at its blocking claim
            // point once the queue has drained.
            self.pending_reconnect.store(true, Ordering::Relaxed);
        }

        // Every claim is owned storage now: release the consumer read guard
        // before the decode and assembly work.
        drop(consumer_guard);

        // Anchor each segment's frontier BEFORE the decode: decoding awaits
        // the codec (a Schema Registry fetch is a network round trip), and
        // the kernel cancels a slow `read` at its idle tick — dropping the
        // already-claimed records. Anchoring first pins the frontier below
        // the claimed first offsets even on cancellation, so no later
        // acknowledgement can pass them; a re-issued read decodes the same
        // parked delivery instead of claiming those records a second time.
        let segments = Self::group_ack_segments(&records);
        for segment in &segments {
            self.frontier.anchor_delivery(&SourcePosition {
                topic: Some(segment.topic.clone()),
                partition: segment.partition as u32,
                offset: segment.first as u64,
            });
        }

        Ok(PendingDecode {
            records,
            segments,
            owner,
            saw_tombstone,
        })
    }

    fn retryable_receive_error(error: &KafkaError) -> bool {
        if matches!(error, KafkaError::Canceled) {
            return true;
        }
        let Some(code) = (match error {
            KafkaError::MessageConsumption(code)
            | KafkaError::ConsumerQueueClose(code)
            | KafkaError::Global(code) => Some(*code),
            _ => None,
        }) else {
            return false;
        };
        matches!(
            code,
            RDKafkaErrorCode::TimedOutQueue
                | RDKafkaErrorCode::Retry
                | RDKafkaErrorCode::UnknownBroker
                | RDKafkaErrorCode::AssignmentLost
                | RDKafkaErrorCode::BrokerDestroy
                | RDKafkaErrorCode::DestroyBroker
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::WaitingForCoordinator
                | RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::NotLeaderForPartition
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::BrokerNotAvailable
                | RDKafkaErrorCode::ReplicaNotAvailable
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::RebalanceInProgress
                | RDKafkaErrorCode::ReassignmentInProgress
                | RDKafkaErrorCode::FetchSessionIdNotFound
                | RDKafkaErrorCode::InvalidFetchSessionEpoch
                | RDKafkaErrorCode::FencedLeaderEpoch
                | RDKafkaErrorCode::UnknownLeaderEpoch
                | RDKafkaErrorCode::StaleBrokerEpoch
                | RDKafkaErrorCode::OffsetNotAvailable
        )
    }

    /// Merge checkpoint positions into the COMPLETE configured assignment for
    /// one explicitly-assigned partition. Configured topics whose partitions
    /// the checkpoint omitted keep their configured starting behavior — a
    /// subset checkpoint must never unassign a configured partition.
    fn merged_restore_assignment(
        topics: &[String],
        assigned_partition: u32,
        positions: &[SourcePosition],
        start_from_latest: bool,
    ) -> TopicPartitionList {
        let mut assignment = TopicPartitionList::new();
        for topic in topics {
            let restored = positions.iter().find(|position| {
                position.topic.as_deref() == Some(topic.as_str())
                    && position.partition == assigned_partition
            });
            let offset = match restored {
                Some(position) => Offset::Offset(position.offset as i64),
                None if start_from_latest => Offset::End,
                None => Offset::Beginning,
            };
            let _ = assignment.add_partition_offset(topic, assigned_partition as i32, offset);
        }
        assignment
    }

    /// The checkpoint positions applicable to this reader: in
    /// explicit-partition mode only its own partition, in subscription mode
    /// every configured topic's matching partitions.
    fn applicable_positions(
        &self,
        positions: &[SourcePosition],
    ) -> Result<Vec<SourcePosition>, Error> {
        let assigned = *self
            .assigned_partition
            .try_read()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?;
        Ok(positions
            .iter()
            .filter(|position| {
                self.config
                    .topics
                    .iter()
                    .any(|topic| position.topic.as_deref() == Some(topic.as_str()))
                    && assigned.is_none_or(|partition| position.partition == partition)
            })
            .cloned()
            .collect())
    }
    /// Convert Kafka timestamps to SystemTime
    fn convert_kafka_timestamp(millis_since_epoch: i64) -> Option<SystemTime> {
        if millis_since_epoch < 0 {
            return None;
        }

        let millis_u64 = u64::try_from(millis_since_epoch).ok()?;
        let duration = std::time::Duration::from_millis(millis_u64);
        SystemTime::UNIX_EPOCH.checked_add(duration)
    }

    /// Build the rdkafka `ClientConfig` from the input configuration.
    ///
    /// Extracted from `connect()` so the crash-safety settings (notably
    /// `enable.auto.offset.store=false`) and the security properties are
    /// unit-testable without a broker.
    fn build_client_config(&self) -> Result<ClientConfig, Error> {
        let mut client_config = ClientConfig::new();

        // Configure the Kafka server address
        client_config.set("bootstrap.servers", self.config.brokers.join(","));

        // Set the consumer group ID
        client_config.set("group.id", &self.config.consumer_group);

        // Set the client ID
        if let Some(client_id) = &self.config.client_id {
            client_config.set("client.id", client_id);
        }

        // Set the fetch min bytes
        if let Some(fetch_min_bytes) = self.config.fetch_min_bytes {
            client_config.set("fetch.min.bytes", fetch_min_bytes.to_string());
        }
        // Set the fetch max bytes
        if let Some(fetch_max_bytes) = self.config.fetch_max_bytes {
            client_config.set("fetch.max.bytes", fetch_max_bytes.to_string());
        }
        // Set the fetch max partition bytes
        if let Some(fetch_max_partition_bytes) = self.config.fetch_max_partition_bytes {
            client_config.set(
                "max.partition.fetch.bytes",
                fetch_max_partition_bytes.to_string(),
            );
        }
        // Set the fetch max wait
        if let Some(fetch_wait_max_ms) = self.config.fetch_wait_max_ms {
            client_config.set("fetch.wait.max.ms", fetch_wait_max_ms.to_string());
        }

        // Set the offset reset policy
        if self.config.start_from_latest {
            client_config.set("auto.offset.reset", "latest");
        } else {
            client_config.set("auto.offset.reset", "earliest");
        }

        // Disable automatic offset storage so offsets are NOT advanced when a
        // message is merely delivered to the application. With the default
        // (`enable.auto.offset.store=true`) every `recv()` would store its
        // offset, and the periodic auto-commit would then commit it to the
        // broker before the downstream output has confirmed the write — a
        // crash in between loses the message.
        //
        // Disabling it makes `store_offsets()` (called in `KafkaAck::ack()`,
        // which only fires after a successful `output.write()`) the sole way
        // to advance the offset, giving at-least-once delivery across crashes.
        // The periodic auto-commit (`enable.auto.commit=true`, the default)
        // still runs, but it only commits offsets that have been explicitly
        // stored — i.e. only acked messages.
        client_config.set("enable.auto.offset.store", "false");
        if self.config.transactional_offsets {
            // The producer transaction is the only group offset writer.
            // KafkaAck::ack and undo already suppress every local store in
            // this mode, including the non-direct, frontier-clamped path.
            client_config.set("enable.auto.commit", "false");
        }

        if let Some(security) = &self.config.security {
            security.apply(&mut client_config)?;
        }

        Ok(client_config)
    }
}

#[async_trait]
impl Input for KafkaInput {
    async fn connect(&self) -> Result<(), Error> {
        let client_config = self.build_client_config()?;

        // Create consumers
        let consumer: StreamConsumer = client_config
            .create_with_context(ConsumerEpoch::default())
            .map_err(|e| Error::Connection(format!("Unable to create a Kafka consumer: {}", e)))?;

        // A replacement must use the post-compensation cursor, not a
        // snapshot taken while the old consumer's rewind is still in flight.
        let pending = self.ack_lock.lock().await;
        let mut consumer_guard = self.consumer.write().await;
        if let Some(partition) = *self
            .assigned_partition
            .try_read()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?
        {
            // Build the explicit assignment from the CONTIGUOUS ACKNOWLEDGED
            // frontier. On the first connect the frontier is empty and the
            // configured start applies (End/Beginning mirrors the
            // `auto.offset.reset` policy). On a reconnect — the only path
            // that re-enters `connect()` while a cursor exists — the
            // acknowledged frontier becomes explicit offsets: without them
            // librdkafka would apply `auto.offset.reset`, which either skips
            // every record produced during the outage (`latest`) or replays
            // the whole retained log (`earliest`).
            let mut positions = self.frontier.contiguous_positions();
            if !pending.is_empty() {
                for position in &mut positions {
                    if let Some(topic) = &position.topic {
                        if let Some(rewind) =
                            pending.get(&(topic.clone(), position.partition as i32))
                        {
                            position.offset = position.offset.min(rewind.first.max(0) as u64);
                        }
                    }
                }
            }
            let assignment = Self::merged_restore_assignment(
                &self.config.topics,
                partition,
                &positions,
                self.config.start_from_latest,
            );
            consumer.assign(&assignment).map_err(|e| {
                Error::Connection(format!("You cannot assign Kafka partitions: {}", e))
            })?;
        } else {
            // Subscribe to all partitions for the legacy single-reader path.
            let x: Vec<&str> = self
                .config
                .topics
                .iter()
                .map(|topic| topic.as_str())
                .collect();
            consumer.subscribe(&x).map_err(|e| {
                Error::Connection(format!("You cannot subscribe to a Kafka topic: {}", e))
            })?;
        }

        // Update consumer and connection status while the guards are held.
        if let Some(previous) = consumer_guard.replace(consumer) {
            previous.context().tombstones.invalidate();
        }

        // L3 bridge: publish the live group metadata for transactional
        // outputs. Group metadata is only meaningful once the consumer has
        // joined the group, which `create` + subscribe/assign initiates; the
        // broker accepts the metadata carried in the transaction regardless
        // of join timing on the same client instance.
        if self.config.transactional_offsets {
            let slot = self
                .txn_metadata
                .clone()
                .expect("transactional_offsets implies a registered slot");
            if let Some(consumer) = consumer_guard.as_ref() {
                match consumer.group_metadata() {
                    Some(metadata) => {
                        *slot.write().await = Some(std::sync::Arc::new(metadata));
                    }
                    None => {
                        return Err(Error::Connection(
                            "Kafka consumer group metadata unavailable for transactional offsets"
                                .into(),
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        // Take the one-reader slot before claiming anything. With the slot
        // already locked, a claimed batch can be parked without yielding.
        let mut slot = self.pending_decode.lock().await;
        if self.close.is_cancelled() || self.consumer.read().await.is_none() {
            return Err(Error::Connection("The input is not connected".to_string()));
        }
        if slot.is_none() {
            *slot = Some(self.claim_pending().await?);
        }

        // Decode by borrowing the parked batch. A dropped read (even a
        // second or later cancellation) releases the guard, not the batch.
        // Do not hold the consumer's read lock over a potentially slow
        // Schema Registry request: reconnect and ack can still acquire it.
        let record_batch = tokio::select! {
            biased;
            _ = self.close.cancelled() => {
                return Err(Error::Connection("The input is not connected".to_string()));
            }
            result = self.decode_and_attach(&slot.as_ref().expect("delivery is parked").records) => result?,
        };

        // After successful decoding there are no suspension points left.
        // Consume exactly once, retaining the original delivery's proof;
        // in particular, do not recapture a new owner after a rebalance.
        let PendingDecode {
            records,
            segments,
            owner,
            saw_tombstone,
        } = slot.take().expect("delivery is parked");

        let mut msg_batch = MessageBatch::new_arrow(record_batch);
        msg_batch.set_input_name(self.input_name.clone());

        // One ack per (topic, partition) segment; partitions are
        // independent frontiers, so a VecAck composes them without
        // cross-partition gap waits.
        let ack: Arc<dyn Ack> = if segments.len() == 1 {
            Arc::new(self.ack_for_segment(&segments[0]))
        } else {
            Arc::new(VecAck(
                segments
                    .iter()
                    .map(|segment| Arc::new(self.ack_for_segment(segment)) as Arc<dyn Ack>)
                    .collect(),
            ))
        };

        let batch = Arc::new(msg_batch);
        let ack = match (owner, self.config.topics.as_slice()) {
            (Some(owner), [topic]) if !saw_tombstone && batch.num_rows() == records.len() => {
                let proof = DirectOffsets {
                    batch: Arc::downgrade(&batch),
                    reader: self.consumer.clone(),
                    tombstones: owner.take_tombstones(&segments),
                    owner,
                    closed: self.close.clone(),
                    frontier: self.frontier.clone(),
                    ordered: direct::ordered(&records, topic),
                    segments,
                };
                Arc::new(direct::DirectAck { inner: ack, proof }) as Arc<dyn Ack>
            }
            _ => ack,
        };
        Ok((batch, ack))
    }

    async fn current_positions(&self) -> Result<Vec<SourcePosition>, Error> {
        // Do not checkpoint a cut whose broker rewind has not been confirmed.
        let pending = self.ack_lock.lock().await;
        if !pending.is_empty() {
            return Err(Error::Process(
                "Kafka acknowledgement compensation is pending".into(),
            ));
        }
        // Only the contiguous acknowledged frontier: a gap (fan-out
        // acknowledgement still pending) holds the position back so a
        // checkpoint never skips unacknowledged records.
        Ok(self.frontier.contiguous_positions())
    }

    async fn watermark_partitions(&self) -> Result<Vec<EventTimePartition>, Error> {
        let assigned = *self
            .assigned_partition
            .try_read()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?;
        if let Some(partition) = assigned {
            return Ok(self
                .config
                .topics
                .iter()
                .map(|topic| EventTimePartition::new(Some(topic.clone()), partition))
                .collect());
        }

        let consumer_guard = self.consumer.read().await;
        let Some(consumer) = consumer_guard.as_ref() else {
            return Err(Error::Connection("The input is not connected".into()));
        };
        let assignment = consumer
            .assignment()
            .map_err(|error| Error::Connection(format!("read Kafka assignment: {error}")))?;
        Ok(assignment
            .elements()
            .into_iter()
            .filter_map(|element| {
                (element.partition() >= 0).then(|| {
                    EventTimePartition::new(
                        Some(element.topic().to_owned()),
                        element.partition() as u32,
                    )
                })
            })
            .collect())
    }

    async fn ack_for_position(
        &self,
        position: &SourcePosition,
    ) -> Result<Option<Arc<dyn Ack>>, Error> {
        if position.offset == 0 {
            return Ok(None);
        }
        if !self
            .config
            .topics
            .iter()
            .any(|topic| position.topic.as_deref() == Some(topic.as_str()))
        {
            return Ok(None);
        }
        if self
            .assigned_partition
            .try_read()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?
            .is_some_and(|partition| partition != position.partition)
        {
            return Ok(None);
        }
        let topic = position
            .topic
            .clone()
            .ok_or_else(|| Error::Process("Kafka source position is missing its topic".into()))?;
        // WAL replay bypasses `read()`, so there was no opportunity to anchor
        // the first delivered record in the in-memory frontier.  Anchor at
        // the record offset (the checkpoint position is exclusive); otherwise
        // an out-of-order replay acknowledgement can be mistaken for the
        // first contiguous offset and skip an earlier replayed record.
        self.frontier.anchor_delivery(&SourcePosition {
            topic: Some(topic.clone()),
            partition: position.partition,
            offset: position.offset.saturating_sub(1),
        });
        let offset = i64::try_from(position.offset.saturating_sub(1))
            .map_err(|_| Error::Process("Kafka source position exceeds i64".into()))?;
        Ok(Some(Arc::new(self.ack_for_segment(&AckSegment {
            topic,
            partition: position.partition as i32,
            first: offset,
            last: offset,
        }))))
    }

    async fn restore_positions(&self, positions: &[SourcePosition]) -> Result<(), Error> {
        // Restore is a pre-read recovery operation. Seeking while a claimed
        // delivery is parked could emit pre-restore data, or discarding it
        // could lose records of a partition not included in the restore.
        let slot = self.pending_decode.lock().await;
        if slot.is_some() {
            return Err(Error::Process(
                "cannot restore Kafka positions while a delivery is pending".into(),
            ));
        }
        let pending = self.ack_lock.lock().await;
        if !pending.is_empty() {
            return Err(Error::Process(
                "cannot restore Kafka positions while compensation is pending".into(),
            ));
        }
        let assigned_partition = *self
            .assigned_partition
            .try_read()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?;
        let applicable = self.applicable_positions(positions)?;
        let consumer_guard = self.consumer.read().await;
        let Some(consumer) = consumer_guard.as_ref() else {
            return Err(Error::Process(
                "cannot restore Kafka positions before connect".into(),
            ));
        };
        // Validate every restored offset against the broker's watermarks so a
        // stale or out-of-range checkpoint fails the recovery here, keeping
        // the previous valid checkpoint selected.
        for position in &applicable {
            let (low, high) = consumer
                .fetch_watermarks(
                    position.topic.as_deref().unwrap_or_default(),
                    position.partition as i32,
                    Duration::from_secs(10),
                )
                .map_err(|error| {
                    Error::Process(format!(
                        "fetch Kafka watermarks for {}-{}: {error}",
                        position.topic.as_deref().unwrap_or_default(),
                        position.partition
                    ))
                })?;
            Self::validate_checkpoint_offset(position.offset, low, high)?;
        }
        match assigned_partition {
            Some(partition) => {
                // Explicit-partition mode: the checkpoint is merged into the
                // complete configured assignment. Omitted configured
                // partitions keep their configured start — a subset
                // checkpoint never replaces the assignment with a subset.
                let assignment = Self::merged_restore_assignment(
                    &self.config.topics,
                    partition,
                    positions,
                    self.config.start_from_latest,
                );
                consumer
                    .assign(&assignment)
                    .map_err(|error| Error::Process(format!("restore Kafka positions: {error}")))?;
            }
            None => {
                // Subscription mode: keep the full subscription; seek each
                // checkpointed partition to its offset. A partition the group
                // has not assigned yet rejects the seek right after
                // (re)connect — wait (bounded) for the assignment instead of
                // burning the retry budget while the rebalance is still in
                // flight, then re-check before every seek.
                for position in &applicable {
                    let offset =
                        Self::validate_checkpoint_offset(position.offset, i64::MIN, i64::MAX)?;
                    let topic = position.topic.as_deref().unwrap_or_default();
                    let partition = position.partition as i32;
                    let deadline = tokio::time::Instant::now() + KAFKA_ASSIGNMENT_WAIT;
                    // Shared backoff schedule (connector-resilience
                    // contract) for the seek retries: exponential 200ms
                    // capped at 1s. The loop stays deadline-shaped — the
                    // retry bound is the wall clock, not an attempt count.
                    let seek_backoff = crate::retry::RetryConfig {
                        max_attempts: u32::MAX,
                        initial_delay_ms: 200,
                        max_delay_ms: 1000,
                        backoff_multiplier: 2.0,
                        jitter: 0.0,
                    };
                    let mut backoff_base_ms = seek_backoff.initial_delay_ms as f64;
                    loop {
                        if !KafkaAck::partition_assigned(consumer, topic, partition) {
                            if tokio::time::Instant::now() >= deadline {
                                return Err(Error::Process(format!(
                                    "restore Kafka position for {topic}-{partition}: partition was not assigned within {}s",
                                    KAFKA_ASSIGNMENT_WAIT.as_secs()
                                )));
                            }
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            // The wait can straddle the deadline: re-check
                            // before the loop may start a seek with a fresh
                            // 5s timeout past the restore budget.
                            if tokio::time::Instant::now() >= deadline {
                                return Err(Error::Process(format!(
                                    "restore Kafka position for {topic}-{partition}: partition was not assigned within {}s",
                                    KAFKA_ASSIGNMENT_WAIT.as_secs()
                                )));
                            }
                            continue;
                        }
                        match consumer.seek(
                            topic,
                            partition,
                            Offset::Offset(offset),
                            Duration::from_secs(5),
                        ) {
                            Ok(()) => break,
                            Err(error) if tokio::time::Instant::now() < deadline => {
                                tracing::warn!(
                                    %error, topic, partition,
                                    "Kafka restore seek failed; waiting for group assignment"
                                );
                                // Never oversleep past the restore deadline:
                                // a wait clamped to the remaining budget
                                // plus a deadline re-check after waking
                                // keeps a fresh 5s seek from starting while
                                // the wall-clock retry budget is spent.
                                let wait = crate::retry::sleep_duration(
                                    backoff_base_ms,
                                    &seek_backoff,
                                    || rand::RngExt::random(&mut rand::rng()),
                                );
                                let remaining = deadline
                                    .checked_duration_since(tokio::time::Instant::now())
                                    .unwrap_or_default();
                                tokio::time::sleep(wait.min(remaining)).await;
                                backoff_base_ms =
                                    crate::retry::advance_backoff(backoff_base_ms, &seek_backoff);
                                if tokio::time::Instant::now() >= deadline {
                                    // The wall-clock retry budget expired
                                    // during the wait: surface the last
                                    // seek failure instead of starting
                                    // another seek.
                                    return Err(Error::Process(format!(
                                        "restore Kafka position for {topic}-{partition}: {error}"
                                    )));
                                }
                            }
                            Err(error) => {
                                return Err(Error::Process(format!(
                                    "restore Kafka position for {topic}-{partition}: {error}"
                                )));
                            }
                        }
                    }
                }
            }
        }
        // Seed the in-memory acknowledged frontier: a checkpoint taken
        // immediately after restore (before any new acknowledgement) still
        // reports the restored cursor instead of an empty position set.
        self.frontier.seed(&applicable);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.close.cancel();
        self.ack_notify.notify_waiters();
        // Closing a read wakes the receive/decode select so this lock also
        // waits for any parked handoff to stop. Use the same lock order as read.
        let mut slot = self.pending_decode.lock().await;
        let mut consumer_guard = self.consumer.write().await;
        if let Some(consumer) = consumer_guard.take() {
            if let Err(e) = consumer.unassign() {
                tracing::warn!("Error unassigning Kafka consumer: {}", e);
            }
        }
        // Nothing parked was acknowledged; the broker may redeliver it.
        *slot = None;
        Ok(())
    }

    fn assign_partition(&self, partition: u32) -> Result<(), Error> {
        if self.config.transactional_offsets {
            return Err(Error::Config(
                "Kafka transactional_offsets requires subscribe mode (group membership for \
                 send_offsets_to_transaction); a partition-assigned consumer never joins the \
                 consumer group. Use a single-reader (non-job) input for L3 flows"
                    .into(),
            ));
        }
        let mut assigned = self
            .assigned_partition
            .try_write()
            .map_err(|_| Error::Process("Kafka partition assignment lock is unavailable".into()))?;
        *assigned = Some(partition);
        Ok(())
    }

    fn supports_partitioning(&self) -> bool {
        true
    }
}

/// Kafka message acknowledgment
#[derive(Clone)]
pub struct KafkaAck {
    consumer: Arc<RwLock<Option<StreamConsumer>>>,
    frontier: Arc<CommitFrontier>,
    ack_lock: Arc<tokio::sync::Mutex<PendingCompensations>>,
    ack_notify: Arc<Notify>,
    close: CancellationToken,
    topic: String,
    partition: i32,
    /// First offset of the contiguous delivery segment this ack settles
    /// (equal to `offset` for a single-message segment). Undo rewinds the
    /// whole segment to this offset — a batch is one delivery unit under
    /// at-least-once.
    segment_start: i64,
    /// Last offset of the segment; the ack's position is `offset + 1`.
    offset: i64,
    /// L3: the broker offset commit rides the transactional output's
    /// producer transaction instead of this consumer's `store_offset`.
    transactional_offsets: bool,
}

/// How long an in-flight acknowledgement waits for the consumer to (re)gain
/// its partition assignment before settling locally without a broker offset
/// store. Covers a subscription-mode group (re)join after a reconnect or a
/// rebalance.
const KAFKA_ASSIGNMENT_WAIT: Duration = Duration::from_secs(60);

/// Store `next_offset` as the exclusive next offset to consume for a single
/// partition.
///
/// `Consumer::store_offset` forwards to librdkafka's `rd_kafka_offset_store`,
/// which increments the offset once more before storing it (`rd_kafka_offset.c`
/// in librdkafka ≥ 2.13): passing an exclusive next-offset there would pin the
/// group one record PAST it, and a restart would silently skip an undelivered
/// record. The batched `Consumer::store_offsets` API
/// (`rd_kafka_offsets_store`) stores the TPL offset verbatim as the next
/// offset to consume — the exact contract this input's frontier produces.
fn store_next_offset(
    consumer: &StreamConsumer,
    topic: &str,
    partition: i32,
    next_offset: i64,
) -> Result<(), KafkaError> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(next_offset))?;
    consumer.store_offsets(&tpl)
}

impl KafkaAck {
    /// Whether the consumer currently owns `partition` of `topic`.
    fn partition_assigned(consumer: &StreamConsumer, topic: &str, partition: i32) -> bool {
        consumer
            .assignment()
            .map(|assignment| {
                assignment
                    .elements()
                    .iter()
                    .any(|element| element.topic() == topic && element.partition() == partition)
            })
            .unwrap_or(false)
    }
}

impl KafkaAck {
    /// Rewind the local store and explicitly commit the lower broker offset.
    /// The synchronous client operation is called only on a blocking worker.
    fn rewind_broker(&self, consumer: Option<&StreamConsumer>) -> Result<(), Error> {
        let Some(consumer) = consumer else {
            return Err(Error::Connection(
                "Kafka consumer is not connected; acknowledgement compensation is retryable".into(),
            ));
        };
        if !Self::partition_assigned(consumer, &self.topic, self.partition) {
            return Err(Error::Connection(format!(
                "Kafka partition {}-{} is no longer assigned; acknowledgement compensation is retryable",
                self.topic, self.partition
            )));
        }
        store_next_offset(consumer, &self.topic, self.partition, self.segment_start)
            .map_err(|error| Error::Process(format!("restore Kafka offset: {error}")))?;
        // The periodic auto-commit may already have published the undone
        // offset, so rewinding only the local store is insufficient.
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &self.topic,
            self.partition,
            Offset::Offset(self.segment_start),
        )
        .map_err(|error| Error::Process(format!("restore Kafka offset: {error}")))?;
        consumer
            .commit(&tpl, CommitMode::Sync)
            .map_err(|error| Error::Process(format!("commit compensated Kafka offset: {error}")))
    }

    fn rewind_frontier(&self, next_offset: u64) -> Result<(), Error> {
        let mut expected = next_offset;
        while expected > self.segment_start.max(0) as u64 {
            if !self.frontier.rewind_position(
                Some(&self.topic),
                self.partition.max(0) as u32,
                expected,
            ) {
                return Err(Error::Process(
                    "Kafka acknowledgement frontier changed during compensation".into(),
                ));
            }
            expected -= 1;
        }
        Ok(())
    }

    /// Own both guards through the blocking broker operation AND its
    /// frontier result. Cancelling the caller detaches the blocking work,
    /// not its guards or its obligation to finish the state transition.
    async fn undo_with(
        &self,
        rewind: impl FnOnce(&Self, Option<&StreamConsumer>) -> Result<(), Error> + Send + 'static,
    ) -> Result<(), Error> {
        let next_offset = u64::try_from(self.offset.saturating_add(1))
            .map_err(|_| Error::Process("Kafka offset overflow".into()))?;
        let mut pending = self.ack_lock.clone().lock_owned().await;
        let key = (self.topic.clone(), self.partition);
        let segment = PendingCompensation {
            first: self.segment_start,
            last: self.offset,
        };
        let existing = pending.get(&key);
        if existing.is_some_and(|rewind| *rewind != segment) {
            return Err(Error::Process(
                "cannot compensate Kafka acknowledgement while a different segment is pending"
                    .into(),
            ));
        }
        let current = self
            .frontier
            .next_offset_of(Some(&self.topic), self.partition.max(0) as u32)
            .unwrap_or_default();
        if current < next_offset && existing.is_none() {
            return Ok(());
        }
        if current != next_offset {
            return Err(Error::Process(
                "cannot compensate Kafka acknowledgement behind a later offset or changed frontier"
                    .into(),
            ));
        }
        if self.transactional_offsets {
            // L3: only the paired producer transaction writes broker offsets.
            // The ordinary consumer's local store must remain untouched.
            self.rewind_frontier(next_offset)?;
            self.ack_notify.notify_waiters();
            return Ok(());
        }

        let consumer = self.consumer.clone().read_owned().await;
        // Install the fence before any local store is changed. On failure
        // only an undo of this exact segment may retry and remove it.
        pending.insert(key.clone(), segment);
        let ack = self.clone();
        tokio::task::spawn_blocking(move || {
            let result =
                rewind(&ack, consumer.as_ref()).and_then(|()| ack.rewind_frontier(next_offset));
            if result.is_ok() {
                pending.remove(&key);
            }
            ack.ack_notify.notify_waiters();
            drop(consumer);
            drop(pending);
            result
        })
        .await
        .map_err(|error| Error::Process(format!("Kafka compensation worker failed: {error}")))?
    }
}

impl KafkaAck {
    async fn settle_tombstone_with_retry(&self) -> bool {
        // The failure budget applies to actual settlement errors, not to a
        // pending compensation: ack_with_compensation_wait parks at that
        // fence until the matching undo clears it or the source closes.
        let retry_config = crate::retry::RetryConfig {
            max_attempts: 4,
            initial_delay_ms: 200,
            max_delay_ms: 5000,
            backoff_multiplier: 2.0,
            jitter: 0.0,
        };
        let mut backoff_base_ms = retry_config.initial_delay_ms as f64;
        for attempt in 1..=retry_config.max_attempts {
            let result = tokio::select! {
                biased;
                _ = self.close.cancelled() => return false,
                result = self.ack_with_compensation_wait(true) => result,
            };
            if result.is_ok() {
                return true;
            }
            if attempt == retry_config.max_attempts {
                break;
            }
            let delay = crate::retry::sleep_duration(backoff_base_ms, &retry_config, || {
                rand::RngExt::random(&mut rand::rng())
            });
            tokio::select! {
                biased;
                _ = self.close.cancelled() => return false,
                _ = tokio::time::sleep(delay) => {}
            }
            backoff_base_ms = crate::retry::advance_backoff(backoff_base_ms, &retry_config);
        }
        tracing::warn!(
            "Kafka tombstone settlement failed after retries; the frontier fence reports it to the next acknowledgement"
        );
        false
    }

    /// Ordinary callers see a pending compensation as an explicit failure.
    /// A detached tombstone, which has no other owner to retry it, instead
    /// waits for that fence to clear without spending the failure budget.
    async fn ack_with_compensation_wait(&self, wait_for_compensation: bool) -> Result<(), Error> {
        let position = SourcePosition {
            topic: Some(self.topic.clone()),
            partition: self.partition.max(0) as u32,
            offset: u64::try_from(self.offset.saturating_add(1))
                .map_err(|_| Error::Process("Kafka offset overflow".into()))?,
        };
        loop {
            // Register the notification before inspecting the frontier. If
            // the gap-closing ack completes between these two operations, the
            // Notify permit is retained and this wait still wakes.
            let mut notified = std::pin::pin!(self.ack_notify.notified());
            notified.as_mut().enable();
            // A reconnect or rebalance can leave this in-flight acknowledgement
            // racing the partition (re)assignment. `store_offsets` for an
            // unassigned partition fails and the failure fence would fail the
            // stream, so wait for the assignment — but NEVER inside the lock
            // scope below: that lock serializes every acknowledgement of this
            // input, and the consumer read guard blocks the `connect` that
            // installs the consumer whose assignment this wait is watching for.
            // Holding either one across the wait wedges unrelated partitions
            // (and the checkpoint drain behind them) until it expires.
            // Poll the assignment with SHORT read-lock acquisitions instead of
            // waiting while holding the guard: waiting under the read lock (up
            // to the 60s bound) would block the `connect()` write lock that
            // installs the very consumer whose assignment this wait is
            // watching for, and wedge unrelated partitions behind the consumer
            // lock. Each iteration releases the lock, so a reconnect
            // interleaves immediately and the wait follows the CURRENT
            // consumer.
            let wait_deadline = tokio::time::Instant::now() + KAFKA_ASSIGNMENT_WAIT;
            let assigned = loop {
                let assigned_now = {
                    let consumer_guard = self.consumer.read().await;
                    match consumer_guard.as_ref() {
                        Some(consumer) => {
                            Self::partition_assigned(consumer, &self.topic, self.partition)
                        }
                        // No consumer at all: the acknowledgement retries
                        // below with an explicit error instead of waiting.
                        None => true,
                    }
                };
                if assigned_now {
                    break true;
                }
                if self.close.is_cancelled() || tokio::time::Instant::now() >= wait_deadline {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            if !assigned {
                tracing::warn!(
                    topic = %self.topic,
                    partition = self.partition,
                    offset = position.offset,
                    "Kafka partition is no longer assigned; acknowledging without a broker offset store (the record may be delivered again)"
                );
            }
            let result = {
                // Keep frontier advancement and broker-side store_offset in
                // one order, but never hold this lock while waiting for an
                // earlier offset. Otherwise two out-of-order acks can
                // deadlock each other.
                let ack_guard = self.ack_lock.lock().await;
                if let Some(rewind) = ack_guard.iter().find_map(|((topic, partition), rewind)| {
                    (topic == &self.topic && *partition == self.partition).then_some(rewind)
                }) {
                    if wait_for_compensation {
                        // The notification was registered before inspecting
                        // the fence. Drop the shared lock before waiting,
                        // so the pending undo can complete and wake us.
                        drop(ack_guard);
                        tokio::select! {
                            biased;
                            _ = self.close.cancelled() => {
                                return Err(Error::Process("Kafka tombstone settlement cancelled during compensation".into()));
                            }
                            _ = notified => continue,
                        }
                    }
                    return Err(Error::Process(format!(
                        "Kafka acknowledgement is blocked by pending compensation of {}-{} offsets {}..={}",
                        self.topic, self.partition, rewind.first, rewind.last
                    )));
                }
                let consumer_mutex_guard = self.consumer.read().await;
                let Some(consumer) = consumer_mutex_guard.as_ref() else {
                    return Err(Error::Connection(
                        "Kafka consumer is not connected; acknowledgement is retryable".into(),
                    ));
                };
                let partition = self.partition.max(0) as u32;
                if let Some(failure) = self.frontier.failure(Some(&self.topic), partition) {
                    if failure.next_offset != position.offset {
                        return Err(Error::Process(format!(
                            "Kafka acknowledgement is blocked by an earlier source failure at next offset {}: {}",
                            failure.next_offset, failure.error
                        )));
                    }
                    // This is the failed delivery retrying its own source
                    // commit.  Clear only the matching fence; later
                    // deliveries must continue to observe it.
                    self.frontier
                        .clear_failure_if(Some(&self.topic), partition, position.offset);
                }
                let snapshot = self
                    .frontier
                    .snapshot_partition(Some(&self.topic), partition);
                // Acknowledge every offset of the segment individually: the
                // frontier tracks single next-offsets in a pending set, so
                // one acknowledge(last+1) would leave a gap only the segment
                // itself can close. The segment's offsets are consecutive,
                // so only the first acknowledge can report Pending.
                let mut advanced: Option<u64> = None;
                let mut blocked_on_gap = false;
                for record_offset in self.segment_start..=self.offset {
                    debug_assert!(record_offset >= 0, "Kafka record offsets are non-negative");
                    let step = SourcePosition {
                        topic: Some(self.topic.clone()),
                        partition,
                        offset: (record_offset + 1) as u64,
                    };
                    match self.frontier.acknowledge(&step) {
                        AckAdvance::Advanced { next_offset } => advanced = Some(next_offset),
                        // A retry after a durable store failure or a
                        // tombstone settlement already covered this offset.
                        AckAdvance::AlreadyCovered => {}
                        AckAdvance::Pending { .. } => {
                            blocked_on_gap = true;
                            break;
                        }
                    }
                }
                let next_offset = if blocked_on_gap {
                    None
                } else {
                    Some(advanced.unwrap_or_else(|| {
                        // Every offset was already covered: the broker store
                        // only needs to catch up to the current contiguous
                        // next offset.
                        self.frontier
                            .next_offset_of(Some(&self.topic), self.partition.max(0) as u32)
                            .unwrap_or(position.offset)
                    }))
                };

                match next_offset {
                    None => Ok::<Option<u64>, Error>(None),
                    Some(next_offset) => {
                        // `next_offset` is already the exclusive contiguous
                        // frontier. Store it through `store_offsets` (see
                        // `store_next_offset`): the single-partition
                        // `store_offset` forwards to librdkafka's
                        // `rd_kafka_offset_store`, which increments once more
                        // and would commit one record past the frontier.
                        if self.transactional_offsets {
                            // L3: the transactional output commits the
                            // covered offsets inside its producer
                            // transaction; a local store here could advance
                            // the group past a transaction that still rolls
                            // back.
                            self.ack_notify.notify_waiters();
                            return Ok(());
                        }
                        let store_offset_value = i64::try_from(next_offset)
                            .map_err(|_| Error::Process("Kafka offset overflow".into()))?;
                        // The assignment was checked (and waited for) before
                        // the lock scope, so this critical section never spans
                        // a rebalance.
                        if assigned {
                            if let Err(error) = store_next_offset(
                                consumer,
                                &self.topic,
                                self.partition,
                                store_offset_value,
                            ) {
                                let restored = self.frontier.restore_partition_if_current(
                                    Some(&self.topic),
                                    partition,
                                    next_offset,
                                    snapshot,
                                );
                                let message = if restored {
                                    format!("Failed to store Kafka offset: {error}")
                                } else {
                                    format!(
                                        "Failed to store Kafka offset: {error}; frontier changed during compensation"
                                    )
                                };
                                self.frontier.record_failure(
                                    Some(&self.topic),
                                    partition,
                                    position.offset,
                                    message.clone(),
                                );
                                // A later offset may be waiting for this
                                // frontier.  Wake it so it observes the recorded
                                // failure instead of waiting forever for a gap
                                // that can no longer close.
                                self.ack_notify.notify_waiters();
                                return Err(Error::Process(message));
                            }
                        }
                        Ok::<Option<u64>, Error>(Some(next_offset))
                    }
                }
            };
            match result {
                Ok(Some(_)) => {
                    // A successful store wakes any later branch waiting on
                    // this newly closed gap, while this caller's durable cut
                    // is now complete.
                    self.ack_notify.notify_waiters();
                    return Ok(());
                }
                Ok(None) => {
                    tokio::select! {
                        _ = notified => {}
                        _ = self.close.cancelled() => {
                            return Err(Error::Process(
                                "Kafka acknowledgement cancelled while waiting for an earlier offset".into(),
                            ));
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[async_trait]
impl Ack for KafkaAck {
    async fn ack(&self) -> Result<(), Error> {
        self.ack_with_compensation_wait(false).await
    }

    async fn undo(&self) -> Result<(), Error> {
        self.undo_with(Self::rewind_broker).await
    }
}

pub(crate) struct KafkaInputBuilder;

impl InputBuilder for KafkaInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let kafka_config: KafkaInputConfig = parse_config(config, "Kafka input")?;
        // Fail before any stream starts on an inconsistent security block
        // (spec: 构建期校验与错误语义) — `--validate` reaches this path.
        if let Some(security) = &kafka_config.security {
            security.validate()?;
        }
        Ok(Arc::new(KafkaInput::new(name, kafka_config, codec)?))
    }

    fn placement_affinity(
        &self,
        config: &Option<serde_json::Value>,
    ) -> Result<Option<String>, Error> {
        let kafka_config: KafkaInputConfig = parse_config(config, "Kafka input")?;
        if kafka_config.transactional_offsets {
            return Ok(Some(format!("kafka-txn:{}", kafka_config.consumer_group)));
        }
        Ok(None)
    }
}

pub fn init() -> Result<(), Error> {
    register_input_builder("kafka", Arc::new(KafkaInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "kafka",
        "Consumes messages from Apache Kafka topics with a consumer group.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "brokers": {"type": "array", "items": {"type": "string"}, "description": "List of Kafka broker addresses."},
                "topics": {"type": "array", "items": {"type": "string"}, "description": "Topics to subscribe to."},
                "consumer_group": {"type": "string", "description": "Consumer group ID for offset coordination."},
                "client_id": {"type": "string", "description": "Optional client identifier."},
                "start_from_latest": {"type": "boolean", "default": false, "description": "When true, the offset reset goes to the end of the partition: a partition without a usable committed offset (first run, or one out of range) starts at its newest position and skips the records already there. The reset applies only when no usable offset exists — with a single-consumer subscription a committed group offset still in range wins, so a restart resumes where the group left off. Under an explicit partition assignment committed group offsets are not used: only a checkpointed position is."},
                "fetch_min_bytes": {"type": "integer", "minimum": 0, "description": "Minimum bytes before the broker responds to a fetch request."},
                "fetch_max_bytes": {"type": "integer", "minimum": 0, "description": "Maximum bytes for a fetch request."},
                "fetch_max_partition_bytes": {"type": "integer", "minimum": 0, "description": "Maximum bytes per partition in a fetch request."},
                "fetch_wait_max_ms": {"type": "integer", "minimum": 0, "description": "Maximum time to wait for fetch data in milliseconds."},
                "batch_max_rows": {"type": "integer", "minimum": 1, "default": 1024, "description": "Maximum number of messages aggregated into one read batch (clamped to 1 minimum; 1 restores per-message batches)."},
                "batch_max_bytes": {"type": "integer", "minimum": 1, "default": 8388608, "description": "Maximum accumulated payload bytes per read batch; the first message is always included (clamped to 1 minimum)."},
                "transactional_offsets": {"type": "boolean", "default": false, "description": "L3 exactly-once: let the transactional Kafka output commit this consumer group's offsets inside its transactions (the output sets `offset_commit_group`). Requires subscribe mode."},
                "security": crate::kafka_security::json_schema()
            },
            "required": ["brokers", "topics", "consumer_group"]
        }),
    ).with_example(serde_json::json!({
        "brokers": ["localhost:9092"],
        "topics": ["events"],
        "consumer_group": "arkflow",
        "start_from_latest": false
    })))
}

/// Maps Kafka record headers into `__meta_`-prefixed metadata entries:
/// each header becomes `header_<key>`. Duplicate keys get a positional
/// suffix (`header_<key>_2`, `_3`, …) instead of silently overwriting each
/// other, and binary values are lossy-decoded rather than dropped.
fn header_metadata(headers: &impl KafkaHeaders) -> Vec<(String, String)> {
    let mut entries: Vec<(String, String)> = Vec::with_capacity(headers.count());
    let mut key_counts: HashMap<String, usize> = HashMap::new();
    for i in 0..headers.count() {
        let header = headers.get(i);
        let value = header
            .value
            .map(|v| String::from_utf8_lossy(v).into_owned())
            .unwrap_or_default();
        let count = key_counts
            .entry(header.key.to_string())
            .and_modify(|count| *count += 1)
            .or_insert(0);
        let key = if *count == 0 {
            format!("header_{}", header.key)
        } else {
            format!("header_{}_{}", header.key, *count + 1)
        };
        entries.push((key, value));
    }
    entries
}

#[cfg(test)]
mod tests;
