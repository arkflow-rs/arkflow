//! Job component adapter that rebuilds compiled-stream components verbatim.
//!
//! The stream compiler (see `stream_compiler`) stashes the original
//! `InputConfig`/`OutputConfig` payloads inside the JobSpec source/sink
//! configs. This adapter reverses that mapping so the unified kernel builds
//! exactly the components the legacy runtime would have built — including
//! codecs, names, temporary tables, and the WAL-backed input wrapper.

use crate::executor::stream_compiler::CODEC_PAYLOAD_KEY;
use crate::input::{ConcurrentAck, Input, InputConfig};
use crate::job::{JobComponentAdapter, OperatorSpec, SinkSpec, SourceSpec};
use crate::wal::{Wal, WalAck, WalConfig};
use crate::Error;
use crate::{
    codec::CodecConfig,
    output::{Output, OutputConfig},
    processor::{Processor, ProcessorConfig},
    Resource,
};
use datafusion::arrow::array::{
    Array, Int32Array, Int64Array, MapArray, StringArray, UInt32Array, UInt64Array,
};
use std::sync::Arc;

/// Adapter for one compiled stream: rebuilds components from the original
/// `StreamConfig` pieces embedded in the JobSpec, and attaches the stream's
/// WAL to the built input (the WAL is an input durability property, not an
/// execution-model property).
pub struct StreamJobAdapter {
    wal: Option<Arc<Wal>>,
    /// Temporary-table configs from the stream; `build_resource` constructs
    /// them so SQL processors find their tables in the shared Resource.
    temporary: Option<Vec<crate::temporary::TemporaryConfig>>,
}

impl StreamJobAdapter {
    /// Build the adapter for a compiled stream, opening the WAL when the
    /// stream declares enabled durability.
    pub fn new(durability: Option<&WalConfig>) -> Result<Self, Error> {
        Self::with_temporary(durability, None)
    }

    /// Adapter carrying the stream's temporary-table configs.
    pub fn with_temporary(
        durability: Option<&WalConfig>,
        temporary: Option<Vec<crate::temporary::TemporaryConfig>>,
    ) -> Result<Self, Error> {
        let wal = match durability {
            Some(config) if config.enabled => Some(Wal::open(config)?),
            _ => None,
        };
        Ok(Self { wal, temporary })
    }

    /// Construct the shared Resource with temporary tables built (SQL
    /// processors resolve `temporary_list` entries from it). Also serves as
    /// the synchronous dry-run: unknown inputs/outputs/temporaries fail
    /// here, before the kernel starts.
    pub fn build_resource(&self) -> Result<Resource, Error> {
        let mut resource = Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        if let Some(temporary_configs) = &self.temporary {
            for temporary_config in temporary_configs {
                // Two configurations with the same name would silently
                // overwrite each other; a SQL temporary_list referring to the
                // name could then read from the wrong backing store.
                if resource.temporary.contains_key(&temporary_config.name) {
                    return Err(Error::Config(format!(
                        "duplicate temporary resource name '{}'",
                        temporary_config.name
                    )));
                }
                resource.temporary.insert(
                    temporary_config.name.clone(),
                    temporary_config.build(&resource)?,
                );
            }
        }
        Ok(resource)
    }

    pub fn wal(&self) -> Option<&Arc<Wal>> {
        self.wal.as_ref()
    }

    /// Close the adapter's WAL: stop the background flusher, flush pending
    /// appends, and release the store handle's exclusive lock. Dry-run and
    /// deep-validation paths must call this — including on their error paths
    /// — before the real runtime rebuilds the adapter and reopens the same
    /// WAL path.
    pub async fn close(&self) -> Result<(), Error> {
        match &self.wal {
            Some(wal) => wal.close().await,
            None => Ok(()),
        }
    }
}

fn decode_codec(payload: &serde_json::Value) -> Result<Option<CodecConfig>, Error> {
    match payload.get(CODEC_PAYLOAD_KEY) {
        Some(value) => serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|error| {
                Error::Config(format!("compiled stream codec payload is invalid: {error}"))
            }),
        None => Ok(None),
    }
}

fn decode_name(payload: &serde_json::Value) -> Option<String> {
    payload
        .get("name")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// Live deliveries awaiting the next read's WAL hand-off (see
/// [`LiveDeliveryLease`]): shared by the input and its cancellation guard.
/// Admission bound for the WAL's not-yet-durable buffer. A failing backend
/// parks segments in the store; reading more input while the backlog exceeds
/// this bound would buffer without limit, so `WalInput::read` waits for the
/// flusher instead (backpressure, never unbounded buffering).
const WAL_RETAINED_BYTES_LIMIT: u64 = 512 * 1024 * 1024;

type PendingRetryQueue = Arc<
    std::sync::Mutex<
        std::collections::VecDeque<(
            crate::MessageBatchRef,
            Arc<dyn crate::input::Ack>,
            Option<u64>,
        )>,
    >,
>;

/// Entries recovered from the WAL per page. Recovery used to decode the
/// whole on-disk backlog before the first delivery; pages keep the peak at
/// one page plus whatever `read` has not yet consumed, even when a
/// checkpoint trims most of the backlog.
const WAL_REPLAY_PAGE_SIZE: usize = 256;

/// Paging state for the recovery replay queue. `after` is the highest WAL
/// sequence paged so far; `next_expected` tracks the contiguous prefix the
/// checkpoint already covers.
struct ReplayPager {
    after: u64,
    next_expected: u64,
    positions: Option<Vec<crate::checkpoint::SourcePosition>>,
    done: bool,
}

/// Wrap an input with the adapter's WAL: replays unacknowledged entries
/// before new reads (crash recovery), appends each batch, and gates the ack
/// on the WAL commit — exactly like the legacy `Stream::do_input` path.
pub(crate) struct WalInput {
    inner: Arc<dyn Input>,
    wal: Arc<Wal>,
    /// Unacked-entry replay queue, refilled one WAL page at a time. A std
    /// mutex: it is only ever held across a synchronous pop/push (no
    /// awaits), so the cancellation guards below can re-queue entries from
    /// `drop`.
    replay: std::sync::Mutex<std::collections::VecDeque<(u64, crate::MessageBatchRef)>>,
    /// Paging state for the replay queue; the first page is loaded on the
    /// first read (the component-builder trait is sync; WAL reads are
    /// async).
    replay_pager: tokio::sync::Mutex<Option<ReplayPager>>,
    /// Checkpoint positions are installed before the first read.  WAL
    /// entries are durable independently of the connector cursor, so the
    /// replay queue must discard entries already covered by a checkpoint
    /// while retaining entries that were read but not acknowledged.
    checkpoint_positions: tokio::sync::RwLock<Option<Vec<crate::checkpoint::SourcePosition>>>,
    /// Live deliveries whose read future was cancelled between the inner
    /// claim and the durable WAL hand-off: re-appended by the next read
    /// (at-least-once; a partially appended batch may replay as a duplicate,
    /// which is the contract floor, never a loss).
    pending_retry: PendingRetryQueue,
}

impl WalInput {
    pub fn new(inner: Arc<dyn Input>, wal: Arc<Wal>) -> Self {
        Self {
            inner,
            wal,
            replay: std::sync::Mutex::new(std::collections::VecDeque::new()),
            replay_pager: tokio::sync::Mutex::new(None),
            checkpoint_positions: tokio::sync::RwLock::new(None),
            pending_retry: Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new())),
        }
    }

    fn batch_is_covered_by_checkpoint(
        seq: u64,
        batch: &crate::MessageBatch,
        positions: &[crate::checkpoint::SourcePosition],
    ) -> bool {
        if positions.is_empty() || batch.is_empty() {
            return false;
        }

        let partition = batch
            .record_batch()
            .column_by_name(crate::meta_columns::PARTITION)
            .and_then(|column| {
                if let Some(array) = column.as_any().downcast_ref::<UInt32Array>() {
                    Some(
                        (0..array.len())
                            .map(|row| array.value(row) as u64)
                            .collect::<Vec<_>>(),
                    )
                } else if let Some(array) = column.as_any().downcast_ref::<Int32Array>() {
                    Some(
                        (0..array.len())
                            .map(|row| (!array.is_null(row)).then_some(array.value(row) as u64))
                            .collect::<Option<Vec<_>>>()?,
                    )
                } else {
                    None
                }
            });
        let offset = batch
            .record_batch()
            .column_by_name(crate::meta_columns::OFFSET)
            .and_then(|column| {
                if let Some(array) = column.as_any().downcast_ref::<UInt64Array>() {
                    Some(
                        (0..array.len())
                            .map(|row| array.value(row))
                            .collect::<Vec<_>>(),
                    )
                } else if let Some(array) = column.as_any().downcast_ref::<Int64Array>() {
                    Some(
                        (0..array.len())
                            .map(|row| (!array.is_null(row)).then_some(array.value(row) as u64))
                            .collect::<Option<Vec<_>>>()?,
                    )
                } else {
                    None
                }
            });

        // Connector metadata lets us compare a Kafka-style checkpoint's
        // next offset directly.  If a connector did not expose metadata, use
        // the WAL sequence only for the local, topic-less fallback position.
        let Some((partitions, offsets)) = partition.zip(offset) else {
            return positions.iter().any(|position| {
                position.topic.is_none() && position.partition == 0 && seq < position.offset
            });
        };
        if partitions.len() != offsets.len() || partitions.len() != batch.len() {
            return false;
        }
        (0..batch.len()).all(|row| {
            let topic = batch_topic(batch.record_batch(), row);
            positions.iter().any(|position| {
                position.partition as u64 == partitions[row]
                    && offsets[row] < position.offset
                    && position
                        .topic
                        .as_deref()
                        .is_none_or(|expected| topic.as_deref() == Some(expected))
            })
        })
    }

    /// Fill the replay queue with the next WAL page, trimming the
    /// checkpoint-covered prefix as it goes. Paging keeps recovery memory
    /// bounded: the pre-paging version decoded the entire backlog before
    /// the first delivery, even when a checkpoint later discarded most of
    /// it.
    async fn fill_replay_page(&self) -> Result<(), Error> {
        let mut pager = self.replay_pager.lock().await;
        if pager.is_none() {
            let cursor = self.wal.cursor().await?;
            *pager = Some(ReplayPager {
                after: cursor,
                next_expected: cursor.saturating_add(1),
                positions: self.checkpoint_positions.read().await.clone(),
                done: false,
            });
        }
        let state = pager.as_mut().expect("replay pager initialized");
        // The durable cursor may have advanced past the staged position when
        // a previous page's `reconcile_covered` committed and the read future
        // was then cancelled (the kernel cancels reads at its idle tick).
        // Everything at or below the cursor is already committed or
        // reconciled, so re-sync instead of leaving `next_expected` behind
        // and replaying a checkpoint-covered prefix a second time.
        let cursor = self.wal.cursor().await?;
        state.after = state.after.max(cursor);
        state.next_expected = state.next_expected.max(cursor.saturating_add(1));
        while !state.done {
            let page = self
                .wal
                .read_after(state.after, WAL_REPLAY_PAGE_SIZE)
                .await?;
            if page.is_empty() {
                state.done = true;
                return Ok(());
            }
            let page_len = page.len();
            // Stage the cursor advances locally: an await below (reconcile)
            // can cancel this read future, and the page must then be read
            // again rather than skipped.
            let mut after = state.after;
            let mut next_expected = state.next_expected;
            let mut covered = Vec::new();
            let mut retained = Vec::new();
            for (seq, batch) in page {
                after = after.max(seq);
                // Only discard the covered prefix that can be reconciled
                // contiguously. A covered entry after an uncovered WAL
                // sequence must remain replayable; otherwise the cursor
                // could never cross that missing sequence and a later
                // acknowledgement would wait forever on a filtered-out
                // entry.
                match state.positions.as_deref() {
                    Some(positions)
                        if seq == next_expected
                            && Self::batch_is_covered_by_checkpoint(seq, &batch, positions) =>
                    {
                        covered.push(seq);
                        next_expected = next_expected.saturating_add(1);
                    }
                    _ => retained.push((seq, batch)),
                }
            }
            if !covered.is_empty() {
                self.wal.reconcile_covered(&covered).await?;
            }
            if !retained.is_empty() {
                let count = retained.len();
                self.replay
                    .lock()
                    .expect("wal replay queue poisoned")
                    .extend(retained);
                state.after = after;
                state.next_expected = next_expected;
                tracing::info!(count, "WAL recovery: replaying entries");
                return Ok(());
            }
            state.after = after;
            state.next_expected = next_expected;
            // A fully covered page: keep paging until there is something to
            // replay or the backlog ends.
            if page_len < WAL_REPLAY_PAGE_SIZE {
                state.done = true;
            }
        }
        Ok(())
    }

    /// Pop the next replay entry, paging the WAL backlog in only as needed.
    async fn next_replay_entry(&self) -> Result<Option<(u64, crate::MessageBatchRef)>, Error> {
        loop {
            if let Some(entry) = self
                .replay
                .lock()
                .expect("wal replay queue poisoned")
                .pop_front()
            {
                return Ok(Some(entry));
            }
            if self
                .replay_pager
                .lock()
                .await
                .as_ref()
                .is_some_and(|state| state.done)
            {
                return Ok(None);
            }
            self.fill_replay_page().await?;
        }
    }
}

/// Cancellation guard for a replayed WAL entry: the entry was popped from
/// the replay queue, so a read future dropped before the caller takes
/// ownership must push it BACK — otherwise the record stops flowing until
/// the next process restart even though it was never acknowledged.
struct ReplayLease<'a> {
    queue: &'a std::sync::Mutex<std::collections::VecDeque<(u64, crate::MessageBatchRef)>>,
    entry: Option<(u64, crate::MessageBatchRef)>,
}

impl ReplayLease<'_> {
    /// Disarm: ownership of the entry has moved to the caller.
    fn take(&mut self) {
        self.entry = None;
    }
}

impl Drop for ReplayLease<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.entry.take() {
            if let Ok(mut queue) = self.queue.lock() {
                queue.push_front(entry);
            }
        }
    }
}

/// Cancellation guard for a live delivery claimed from the wrapped input:
/// if the read future is dropped between the claim and the durable WAL
/// hand-off, the delivery is re-queued and the next read completes the
/// hand-off — delayed by one read, never lost. The WAL sequence is recorded
/// as soon as `append` returns: re-appending would mint a NEW sequence and
/// leave the first one as a permanent unacknowledged hole (the ack frontier
/// only advances through contiguous sequences).
struct LiveDeliveryLease {
    retry: PendingRetryQueue,
    batch: crate::MessageBatchRef,
    source_ack: Arc<dyn crate::input::Ack>,
    appended_seq: std::sync::Mutex<Option<u64>>,
    disarmed: std::sync::atomic::AtomicBool,
}

impl LiveDeliveryLease {
    fn record_appended(&self, seq: u64) {
        *self.appended_seq.lock().expect("wal retry seq poisoned") = Some(seq);
    }

    fn disarm(&self) {
        self.disarmed
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl Drop for LiveDeliveryLease {
    fn drop(&mut self) {
        if !self.disarmed.load(std::sync::atomic::Ordering::Acquire) {
            let seq = *self.appended_seq.lock().expect("wal retry seq poisoned");
            if let Ok(mut queue) = self.retry.lock() {
                queue.push_back((self.batch.clone(), self.source_ack.clone(), seq));
            }
        }
    }
}

#[async_trait::async_trait]
impl Input for WalInput {
    async fn connect(&self) -> Result<(), Error> {
        self.inner.connect().await
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        // The kernel cancels a read future at any await (idle tick / barrier
        // select). Every hand-off below therefore carries a drop guard that
        // re-queues the delivery on cancellation: a record may be delayed by
        // one read, never lost.
        //
        // Replay unacked WAL entries before reading new input (spec:
        // recovery forwards pending entries before do_input starts). Pages
        // are loaded on demand so a large on-disk backlog is not decoded
        // into memory before the first delivery.
        if let Some((seq, msg)) = self.next_replay_entry().await? {
            // The guard is confined to this await-free scope where possible;
            // the lease keeps only the Mutex reference so the awaits below
            // stay Send.
            let mut lease = ReplayLease {
                queue: &self.replay,
                entry: Some((seq, Arc::clone(&msg))),
            };
            // A replayed WAL record still represents the original source
            // delivery. Rebuild its source-position acknowledgement when
            // the connector supports it; using NoopAck here would leave
            // Kafka's broker cursor behind and allow the same record to
            // be delivered again after recovery.
            let source_ack = self.replay_source_ack(&msg).await?;
            let ack: Arc<dyn crate::input::Ack> =
                Arc::new(WalAck::new(self.wal.clone(), seq, source_ack));
            lease.take();
            return Ok((msg, ack));
        }
        // Admission control: while the WAL cannot confirm what it already
        // buffers (failed seals, deferred acknowledgements), stop claiming
        // new input and let the flusher drain. Dropping this future claims
        // nothing, so the kernel's idle-tick cancellation is safe here.
        while self.wal.retained_bytes().await? >= WAL_RETAINED_BYTES_LIMIT {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        // A delivery re-queued by a cancelled read re-appends before new
        // input: at-least-once with ordering preserved.
        {
            let popped = self
                .pending_retry
                .lock()
                .expect("wal retry queue poisoned")
                .pop_front();
            if let Some((batch, source_ack, appended_seq)) = popped {
                let lease = LiveDeliveryLease {
                    retry: Arc::clone(&self.pending_retry),
                    batch: Arc::clone(&batch),
                    source_ack: Arc::clone(&source_ack),
                    appended_seq: std::sync::Mutex::new(appended_seq),
                    disarmed: std::sync::atomic::AtomicBool::new(false),
                };
                // The cancelled read may already have appended this batch to
                // the WAL: reuse that sequence. Appending again would mint a
                // new sequence and leave the first one permanently unacked,
                // parking every later acknowledgement behind the gap.
                let seq = match appended_seq {
                    Some(seq) => seq,
                    None => {
                        let seq = self.wal.append(&batch).await?;
                        lease.record_appended(seq);
                        seq
                    }
                };
                self.wal.flush().await?;
                lease.disarm();
                return Ok((
                    batch,
                    Arc::new(WalAck::new(self.wal.clone(), seq, source_ack)),
                ));
            }
        }
        let (batch, ack) = self.inner.read().await?;
        let lease = LiveDeliveryLease {
            retry: Arc::clone(&self.pending_retry),
            batch: Arc::clone(&batch),
            source_ack: Arc::clone(&ack),
            appended_seq: std::sync::Mutex::new(None),
            disarmed: std::sync::atomic::AtomicBool::new(false),
        };
        let seq = self.wal.append(&batch).await?;
        // Record the assigned sequence before the flush await: a cancelled
        // flush must retry the flush, not append the batch a second time.
        lease.record_appended(seq);
        // Group-commit and periodic WALs stage appends asynchronously. The
        // record is now being published to downstream processing, so force the
        // durable hand-off before returning it from read().
        self.wal.flush().await?;
        lease.disarm();
        Ok((batch, Arc::new(WalAck::new(self.wal.clone(), seq, ack))))
    }

    async fn restore_positions(
        &self,
        positions: &[crate::checkpoint::SourcePosition],
    ) -> Result<(), Error> {
        *self.checkpoint_positions.write().await = Some(positions.to_vec());
        self.inner.restore_positions(positions).await
    }

    async fn current_positions(&self) -> Result<Vec<crate::checkpoint::SourcePosition>, Error> {
        let positions = self.inner.current_positions().await?;
        if !positions.is_empty() {
            return Ok(positions);
        }
        // Inputs without a native cursor still get a durable local position
        // from the WAL.  The offset is expressed as the next sequence, just
        // like the Kafka connector's checkpoint position.
        let next = self.wal.cursor().await?.saturating_add(1);
        Ok(vec![crate::checkpoint::SourcePosition::for_partition(
            0, next,
        )])
    }

    async fn watermark_partitions(
        &self,
    ) -> Result<Vec<crate::event_time::EventTimePartition>, Error> {
        self.inner.watermark_partitions().await
    }

    async fn ack_for_position(
        &self,
        position: &crate::checkpoint::SourcePosition,
    ) -> Result<Option<Arc<dyn crate::input::Ack>>, Error> {
        self.inner.ack_for_position(position).await
    }

    fn supports_partitioning(&self) -> bool {
        self.inner.supports_partitioning()
    }

    fn assign_partition(&self, partition: u32) -> Result<(), Error> {
        self.inner.assign_partition(partition)
    }

    async fn close(&self) -> Result<(), Error> {
        // Close the wrapped connector first (stop its consumer/subscription),
        // then stop the WAL flusher, flush pending appends, and release the
        // redb handle so a replacement stream can reopen the same path.
        // `Wal::close` is idempotent, so a repeated close stays a no-op.
        let inner_result = self.inner.close().await;
        let wal_result = self.wal.close().await;
        match (inner_result, wal_result) {
            (Err(inner), Err(wal)) => Err(Error::Process(format!(
                "failed to close wrapped input ({inner}); failed to close WAL ({wal})"
            ))),
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
            (Ok(()), Ok(())) => Ok(()),
        }
    }
}

impl WalInput {
    /// Reconstruct source-side acknowledgements for all distinct source
    /// positions represented by a replayed batch. A single connector read can
    /// decode several rows, but it must still commit each physical source
    /// position exactly once.
    async fn replay_source_ack(
        &self,
        batch: &crate::MessageBatch,
    ) -> Result<Arc<dyn crate::input::Ack>, Error> {
        let record = batch.record_batch();
        let partitions = record
            .column_by_name(crate::meta_columns::PARTITION)
            .and_then(array_u32_values);
        let offsets = record
            .column_by_name(crate::meta_columns::OFFSET)
            .and_then(array_u64_values);
        let Some((partitions, offsets)) = partitions.zip(offsets) else {
            return Ok(Arc::new(crate::input::NoopAck));
        };
        if partitions.len() != offsets.len() || partitions.len() != batch.len() {
            return Err(Error::Process(
                "WAL replay source metadata has inconsistent lengths".into(),
            ));
        }

        let mut positions = Vec::new();
        for row in 0..batch.len() {
            let topic = batch_topic(record, row);
            let position = crate::checkpoint::SourcePosition {
                topic,
                partition: partitions[row],
                offset: offsets[row].saturating_add(1),
            };
            if !positions.contains(&position) {
                positions.push(position);
            }
        }

        let mut acks = Vec::new();
        for position in &positions {
            if let Some(ack) = self.inner.ack_for_position(position).await? {
                acks.push(ack);
            }
        }
        match acks.len() {
            0 => Ok(Arc::new(crate::input::NoopAck)),
            1 => Ok(acks.remove(0)),
            _ => Ok(Arc::new(ConcurrentAck(acks))),
        }
    }
}

fn array_u32_values(column: &Arc<dyn Array>) -> Option<Vec<u32>> {
    if let Some(array) = column.as_any().downcast_ref::<UInt32Array>() {
        return Some((0..array.len()).map(|row| array.value(row)).collect());
    }
    let array = column.as_any().downcast_ref::<Int32Array>()?;
    (0..array.len())
        .map(|row| (!array.is_null(row)).then_some(array.value(row) as u32))
        .collect()
}

fn array_u64_values(column: &Arc<dyn Array>) -> Option<Vec<u64>> {
    if let Some(array) = column.as_any().downcast_ref::<UInt64Array>() {
        return Some((0..array.len()).map(|row| array.value(row)).collect());
    }
    let array = column.as_any().downcast_ref::<Int64Array>()?;
    (0..array.len())
        .map(|row| (!array.is_null(row)).then_some(array.value(row) as u64))
        .collect()
}

fn batch_topic(batch: &datafusion::arrow::record_batch::RecordBatch, row: usize) -> Option<String> {
    let column = batch.column_by_name(crate::meta_columns::EXT)?;
    let map = column.as_any().downcast_ref::<MapArray>()?;
    let entries = map.entries();
    let keys = entries.column(0).as_any().downcast_ref::<StringArray>()?;
    let values = entries.column(1).as_any().downcast_ref::<StringArray>()?;
    let offsets = map.offsets();
    let start = offsets.get(row).copied()? as usize;
    let end = offsets.get(row + 1).copied()? as usize;
    (start..end)
        .find_map(|index| (keys.value(index) == "topic").then(|| values.value(index).to_owned()))
}

impl JobComponentAdapter for StreamJobAdapter {
    fn build_input(
        &self,
        source: &SourceSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let payload = source.config.clone();
        let config = InputConfig {
            input_type: source.input_type.clone(),
            name: decode_name(&payload),
            codec: source.codec.clone().or(decode_codec(&payload)?),
            config: strip_payload_keys(payload),
        };
        let input = config.build(resource)?;
        match &self.wal {
            Some(wal) => Ok(Arc::new(WalInput::new(input, wal.clone()))),
            None => Ok(input),
        }
    }

    fn wal(&self) -> Option<Arc<crate::wal::Wal>> {
        self.wal.clone()
    }

    fn build_output(&self, sink: &SinkSpec, resource: &Resource) -> Result<Arc<dyn Output>, Error> {
        let payload = sink.config.clone();
        OutputConfig {
            on_error: None,
            output_type: sink.output_type.clone(),
            name: decode_name(&payload),
            codec: sink.codec.clone().or(decode_codec(&payload)?),
            config: strip_payload_keys(payload),
        }
        .build(resource)
    }

    fn build_processor(
        &self,
        operator: &OperatorSpec,
        resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        let processor_type = operator
            .config
            .get("type")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::Config(format!("operator '{}' requires config.type", operator.id))
            })?;
        let config = strip_processor_config(operator.config.clone());
        let processor = ProcessorConfig {
            on_error: None,
            processor_type,
            name: decode_name(&operator.config),
            config: Some(config),
        }
        .build(resource)?;
        // Structured-DLQ: hand the processor its policy. `set_error_policy`
        // rejects `ErrorColumn` for processors without the row-error
        // protocol, surfacing the misconfiguration at build time.
        if let Some(policy_value) = operator
            .config
            .get("__arkflow_on_error")
            .and_then(serde_json::Value::as_str)
        {
            let policy = crate::processor::ProcessorOnError::parse(Some(policy_value));
            processor
                .set_error_policy(policy)
                .map_err(|error| Error::Config(format!("operator '{}': {error}", operator.id)))?;
        }
        Ok(processor)
    }
}

fn strip_payload_keys(mut payload: serde_json::Value) -> Option<serde_json::Value> {
    if let Some(object) = payload.as_object_mut() {
        object.remove(CODEC_PAYLOAD_KEY);
        object.remove("name");
        // Internal structured-DLQ markers (see the stream compiler).
        object.remove("__arkflow_on_error");
    }
    // Plugins require a present (non-null) config object; hand them `{}` when
    // nothing user-facing remains after stripping compiler metadata.
    Some(match payload {
        serde_json::Value::Null => serde_json::json!({}),
        value => value,
    })
}

/// Strip the processor-operator metadata the plugin builder must never see.
/// Shared by `build_processor` and the compiler tests that pin the
/// plugin-facing payload.
fn strip_processor_config(mut config: serde_json::Value) -> serde_json::Value {
    if let Some(object) = config.as_object_mut() {
        object.remove("type");
        object.remove("name");
        // Internal structured-DLQ marker: the graph builder owns the
        // policy; plugin builders must never see it.
        object.remove("__arkflow_on_error");
    }
    config
}

/// Compiler-test hooks: exercise the same stripping the real builder path
/// performs, so the stream compiler tests can pin what builders receive.
#[cfg(test)]
pub(crate) fn strip_processor_config_for_test(config: &serde_json::Value) -> serde_json::Value {
    strip_processor_config(config.clone())
}

#[cfg(test)]
pub(crate) fn strip_sink_payload_for_test(payload: &serde_json::Value) -> serde_json::Value {
    strip_payload_keys(payload.clone()).expect("payload stripping never returns None")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::SourcePosition;
    use crate::input::{Ack, Input};
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::collections::HashMap;

    struct EmptyInput;

    #[async_trait::async_trait]
    impl Input for EmptyInput {
        async fn connect(&self) -> Result<(), Error> {
            Ok(())
        }

        async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn Ack>), Error> {
            Err(Error::EOF)
        }

        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }

    fn metadata_batch(partition: u32, offset: u64, topic: &str) -> crate::MessageBatchRef {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let batch = crate::metadata::with_partition(batch, partition).unwrap();
        let batch = crate::metadata::with_offset(batch, offset).unwrap();
        let mut extended = HashMap::new();
        extended.insert("topic".to_owned(), topic.to_owned());
        Arc::new(crate::MessageBatch::new_arrow(
            crate::metadata::with_ext_metadata(batch, &extended).unwrap(),
        ))
    }

    /// A batch whose source metadata uses the nullable Int32/Int64 column
    /// forms some connectors produce instead of the canonical UInt32/UInt64.
    fn signed_metadata_batch(partitions: Vec<i32>, offsets: Vec<i64>) -> crate::MessageBatchRef {
        let rows = partitions.len();
        let value = Field::new("value", DataType::Int64, false);
        let partition = Field::new(crate::meta_columns::PARTITION, DataType::Int32, true);
        let offset = Field::new(crate::meta_columns::OFFSET, DataType::Int64, true);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![value, partition, offset])),
            vec![
                Arc::new(Int64Array::from(vec![1; rows])),
                Arc::new(datafusion::arrow::array::Int32Array::from(partitions)),
                Arc::new(datafusion::arrow::array::Int64Array::from(offsets)),
            ],
        )
        .unwrap();
        Arc::new(crate::MessageBatch::new_arrow(batch))
    }

    /// A two-row batch spanning two partitions (two distinct positions).
    fn two_partition_batch() -> crate::MessageBatchRef {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1, 1]))],
        )
        .unwrap();
        let batch = crate::metadata::with_partition(batch, 0).unwrap();
        let batch = crate::metadata::with_offset(batch, 0).unwrap();
        let partition = batch
            .schema()
            .index_of(crate::meta_columns::PARTITION)
            .unwrap();
        let offset = batch
            .schema()
            .index_of(crate::meta_columns::OFFSET)
            .unwrap();
        let mut columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = batch.columns().to_vec();
        columns[partition] = Arc::new(datafusion::arrow::array::UInt32Array::from(vec![1, 2]));
        columns[offset] = Arc::new(datafusion::arrow::array::UInt64Array::from(vec![10, 20]));
        Arc::new(crate::MessageBatch::new_arrow(
            RecordBatch::try_new(batch.schema(), columns).unwrap(),
        ))
    }

    fn trivial_public_batch() -> crate::MessageBatchRef {
        Arc::new(crate::MessageBatch::new_arrow(
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap(),
        ))
    }

    /// A batch carrying a partition column of an unusable type: the coverage
    /// comparison must fall back to the WAL-sequence position instead of
    /// panicking on the unexpected array type.
    fn string_partition_batch() -> crate::MessageBatchRef {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let mut fields: Vec<Arc<Field>> = batch.schema().fields().to_vec();
        let mut columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = batch.columns().to_vec();
        fields.insert(
            0,
            Arc::new(Field::new(
                crate::meta_columns::PARTITION,
                DataType::Utf8,
                false,
            )),
        );
        columns.insert(
            0,
            Arc::new(datafusion::arrow::array::StringArray::from(vec!["zero"])),
        );
        Arc::new(crate::MessageBatch::new_arrow(
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap(),
        ))
    }

    fn empty_batch() -> crate::MessageBatchRef {
        let batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )])));
        Arc::new(crate::MessageBatch::new_arrow(batch))
    }

    /// Inner connector double with configurable native positions and
    /// per-position acknowledgements, recording every delegation it sees.
    struct RecordingInnerInput {
        positions: Vec<SourcePosition>,
        restored: std::sync::Mutex<Vec<SourcePosition>>,
        acked_positions: std::sync::Mutex<Vec<SourcePosition>>,
        acknowledgements: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        assigned: std::sync::Mutex<Vec<u32>>,
        partitioning: bool,
        fail_close: bool,
    }

    impl RecordingInnerInput {
        fn new(positions: Vec<SourcePosition>) -> Self {
            Self {
                positions,
                restored: std::sync::Mutex::new(Vec::new()),
                acked_positions: std::sync::Mutex::new(Vec::new()),
                acknowledgements: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                assigned: std::sync::Mutex::new(Vec::new()),
                partitioning: true,
                fail_close: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl Input for RecordingInnerInput {
        async fn connect(&self) -> Result<(), Error> {
            Ok(())
        }

        async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn Ack>), Error> {
            Err(Error::EOF)
        }

        async fn restore_positions(&self, positions: &[SourcePosition]) -> Result<(), Error> {
            self.restored.lock().unwrap().extend_from_slice(positions);
            Ok(())
        }

        async fn current_positions(&self) -> Result<Vec<SourcePosition>, Error> {
            Ok(self.positions.clone())
        }

        async fn ack_for_position(
            &self,
            position: &SourcePosition,
        ) -> Result<Option<Arc<dyn Ack>>, Error> {
            self.acked_positions.lock().unwrap().push(position.clone());
            let counter = self.acknowledgements.clone();
            Ok(Some(Arc::new(CountingSourceAck(counter))))
        }

        fn supports_partitioning(&self) -> bool {
            self.partitioning
        }

        fn assign_partition(&self, partition: u32) -> Result<(), Error> {
            self.assigned.lock().unwrap().push(partition);
            Ok(())
        }

        async fn close(&self) -> Result<(), Error> {
            if self.fail_close {
                return Err(Error::Process("injected inner close failure".into()));
            }
            Ok(())
        }
    }

    struct CountingSourceAck(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    #[async_trait::async_trait]
    impl Ack for CountingSourceAck {
        async fn ack(&self) -> Result<(), Error> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_accessor_exposes_the_opened_wal_and_is_none_without_durability() {
        let directory = tempfile::tempdir().unwrap();
        let enabled = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let durable = StreamJobAdapter::new(Some(&enabled)).unwrap();
        assert!(durable.wal().is_some());
        durable.close().await.unwrap();

        let disabled = WalConfig::local(
            false,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let ephemeral = StreamJobAdapter::new(Some(&disabled)).unwrap();
        assert!(ephemeral.wal().is_none());
        ephemeral.close().await.unwrap();
        StreamJobAdapter::new(None).unwrap().close().await.unwrap();
    }

    #[test]
    fn invalid_compiled_codec_payload_fails_the_component_build() {
        let adapter = StreamJobAdapter::new(None).unwrap();
        let source = SourceSpec {
            codec: None,
            operator_id: "source".into(),
            input_type: "memory".into(),
            config: serde_json::json!({CODEC_PAYLOAD_KEY: "not-an-object"}),
            time: crate::job::TimeSpec {
                mode: crate::job::TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: Default::default(),
                late_event_route: None,
            },
        };
        let resource = adapter.build_resource().unwrap();
        let error = adapter
            .build_input(&source, &resource)
            .err()
            .expect("invalid codec payload must fail the build");
        assert!(
            error
                .to_string()
                .contains("compiled stream codec payload is invalid"),
            "{error}"
        );
    }

    #[test]
    fn build_processor_requires_an_explicit_type() {
        let adapter = StreamJobAdapter::new(None).unwrap();
        let operator = crate::job::OperatorSpec {
            id: "op".into(),
            kind: crate::job::OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({"name": "no-type-here"}),
        };
        let resource = adapter.build_resource().unwrap();
        let error = adapter
            .build_processor(&operator, &resource)
            .err()
            .expect("missing config.type must fail the build");
        assert!(
            error.to_string().contains("requires config.type"),
            "{error}"
        );
    }

    #[test]
    fn checkpoint_coverage_rejects_empty_positions_and_empty_batches() {
        let position = SourcePosition::for_partition(0, 3);
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            1,
            &metadata_batch(0, 1, "orders"),
            &[]
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            1,
            &empty_batch(),
            std::slice::from_ref(&position)
        ));
    }

    #[test]
    fn checkpoint_coverage_reads_signed_partition_and_offset_metadata() {
        let position = SourcePosition {
            topic: None,
            partition: 2,
            offset: 11,
        };
        // Int32 partition + Int64 offset columns compare like the unsigned
        // forms: (partition 2, offset 10) is covered by next-offset 11.
        assert!(WalInput::batch_is_covered_by_checkpoint(
            1,
            &signed_metadata_batch(vec![2], vec![10]),
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            1,
            &signed_metadata_batch(vec![2], vec![11]),
            std::slice::from_ref(&position)
        ));
    }

    #[test]
    fn checkpoint_coverage_falls_back_to_the_wal_sequence_on_unusable_metadata() {
        let position = SourcePosition::for_partition(0, 3);
        // A partition column of an unexpected type must not panic; the
        // topicless WAL-sequence fallback decides coverage instead.
        assert!(WalInput::batch_is_covered_by_checkpoint(
            2,
            &string_partition_batch(),
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            3,
            &string_partition_batch(),
            &[position]
        ));
    }

    /// Structured-DLQ (task 2.7): a decoded batch carrying codec marker
    /// rows is persisted by the WAL with its marker columns intact, and the
    /// replayed delivery is byte-identical — so the source-loop split routes
    /// the same rows to the DLQ after a recovery.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_replay_preserves_codec_marker_rows_for_the_dlq_split() {
        use datafusion::arrow::array::{BinaryArray, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new(crate::codec::ROW_PAYLOAD_COLUMN, DataType::Binary, true),
            Field::new(crate::codec::ROW_ERROR_COLUMN, DataType::Utf8, true),
        ]));
        let marked = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None])),
                Arc::new(BinaryArray::from_iter([
                    None::<&[u8]>,
                    None,
                    Some(b"{bad".as_slice()),
                ])),
                Arc::new(StringArray::from(vec![
                    None,
                    None,
                    Some("malformed json at message #2"),
                ])),
            ],
        )
        .unwrap();
        wal.append(&Arc::new(crate::MessageBatch::new_arrow(marked.clone())))
            .await
            .unwrap();

        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());
        let (batch, ack) = input.read().await.expect("replayed delivery");
        let record = batch.record_batch();
        assert_eq!(record.num_rows(), 3, "row count survives the round trip");
        let payload = record
            .column_by_name(crate::codec::ROW_PAYLOAD_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
            .expect("marker payload column survives");
        assert_eq!(payload.value(2), b"{bad");
        let reasons = record
            .column_by_name(crate::codec::ROW_ERROR_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .expect("marker reason column survives");
        assert!(reasons.value(2).contains("malformed json"));
        // Settle the replayed delivery, then the WAL-backed input ends.
        ack.ack().await.unwrap();
        assert!(matches!(input.read().await, Err(Error::EOF)));
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_current_positions_falls_back_to_the_wal_cursor() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        wal.append(&metadata_batch(0, 1, "orders")).await.unwrap();
        wal.append(&metadata_batch(0, 2, "orders")).await.unwrap();
        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());
        // The WAL cursor only advances on acknowledgement: two unacked
        // appends leave the next durable position at sequence 1.
        let positions = input.current_positions().await.unwrap();
        assert_eq!(positions, vec![SourcePosition::for_partition(0, 1)]);
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_current_positions_prefers_native_connector_positions() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let native = vec![SourcePosition {
            topic: Some("orders".into()),
            partition: 4,
            offset: 100,
        }];
        let input = WalInput::new(
            Arc::new(RecordingInnerInput::new(native.clone())),
            wal.clone(),
        );
        let positions = input.current_positions().await.unwrap();
        assert_eq!(positions, native);
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_delegates_positioning_and_position_acks_to_the_connector() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let inner = Arc::new(RecordingInnerInput::new(Vec::new()));
        let input = WalInput::new(inner.clone(), wal.clone());

        assert!(input.supports_partitioning());
        input.assign_partition(7).unwrap();
        assert_eq!(*inner.assigned.lock().unwrap(), vec![7]);

        let position = SourcePosition {
            topic: Some("orders".into()),
            partition: 1,
            offset: 9,
        };
        input
            .restore_positions(std::slice::from_ref(&position))
            .await
            .unwrap();
        assert_eq!(*inner.restored.lock().unwrap(), vec![position.clone()]);

        assert!(input.ack_for_position(&position).await.unwrap().is_some());
        assert_eq!(*inner.acked_positions.lock().unwrap(), vec![position]);
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_close_surfaces_the_inner_connector_close_failure() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let mut inner = RecordingInnerInput::new(Vec::new());
        inner.fail_close = true;
        let input = WalInput::new(Arc::new(inner), wal.clone());
        let error = input
            .close()
            .await
            .expect_err("inner close failure must surface");
        assert!(
            error.to_string().contains("injected inner close failure"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_without_source_metadata_acks_with_noop() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        wal.append(&trivial_public_batch()).await.unwrap();
        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());
        let (batch, ack) = input.read().await.unwrap();
        assert_eq!(batch.len(), 1);
        ack.ack().await.unwrap();
        assert_eq!(wal.cursor().await.unwrap(), 1);
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_builds_one_source_ack_per_distinct_position() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let inner = Arc::new(RecordingInnerInput::new(Vec::new()));
        let acknowledgements = inner.acknowledgements.clone();
        // One row: a single distinct position acks through its own ack.
        wal.append(&metadata_batch(1, 5, "orders")).await.unwrap();
        // Two rows on different partitions: both distinct positions must be
        // acknowledged concurrently by one WalAck.
        wal.append(&two_partition_batch()).await.unwrap();
        let input = WalInput::new(inner.clone(), wal.clone());

        let (_, single) = input.read().await.unwrap();
        single.ack().await.unwrap();
        assert_eq!(
            acknowledgements.load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        let (_, concurrent) = input.read().await.unwrap();
        concurrent.ack().await.unwrap();
        assert_eq!(
            acknowledgements.load(std::sync::atomic::Ordering::SeqCst),
            3
        );
        // The replayed metadata covers exactly the distinct source positions.
        assert_eq!(inner.acked_positions.lock().unwrap().len(), 3);
        input.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_reads_signed_partition_and_offset_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let inner = Arc::new(RecordingInnerInput::new(Vec::new()));
        wal.append(&signed_metadata_batch(vec![3], vec![42]))
            .await
            .unwrap();
        let input = WalInput::new(inner.clone(), wal.clone());
        let (batch, ack) = input.read().await.unwrap();
        assert_eq!(batch.len(), 1);
        ack.ack().await.unwrap();
        let positions = inner.acked_positions.lock().unwrap().clone();
        assert_eq!(
            positions,
            vec![SourcePosition {
                topic: None,
                partition: 3,
                offset: 43,
            }]
        );
        input.close().await.unwrap();
    }

    /// The `EmptyInput` double's own trait methods stay exercised so the
    /// double itself is fully covered.
    #[tokio::test]
    async fn empty_input_double_trait_methods_are_callable() {
        let input = EmptyInput;
        input.connect().await.unwrap();
        assert!(input.read().await.is_err());
        input.close().await.unwrap();
    }

    #[test]
    fn checkpoint_coverage_requires_matching_topic_partition_and_next_offset() {
        let position = SourcePosition {
            topic: Some("orders".into()),
            partition: 2,
            offset: 11,
        };
        assert!(WalInput::batch_is_covered_by_checkpoint(
            1,
            &metadata_batch(2, 10, "orders"),
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            1,
            &metadata_batch(2, 11, "orders"),
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            1,
            &metadata_batch(2, 10, "payments"),
            &[position]
        ));
    }

    #[test]
    fn checkpoint_coverage_has_topicless_wal_sequence_fallback() {
        let batch = Arc::new(crate::MessageBatch::new_arrow(
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap(),
        ));
        let position = SourcePosition::for_partition(0, 3);
        assert!(WalInput::batch_is_covered_by_checkpoint(
            2,
            &batch,
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            3,
            &batch,
            &[position]
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_queue_skips_wal_entries_already_covered_by_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        wal.append(&metadata_batch(2, 10, "orders")).await.unwrap();
        wal.append(&metadata_batch(2, 11, "orders")).await.unwrap();

        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());
        input
            .restore_positions(&[SourcePosition {
                topic: Some("orders".into()),
                partition: 2,
                offset: 11,
            }])
            .await
            .unwrap();
        input.fill_replay_page().await.unwrap();
        {
            let entries = input.replay.lock().expect("wal replay queue poisoned");
            assert_eq!(entries.len(), 1);
            assert_eq!(entries.front().unwrap().0, 2);
        }
        assert_eq!(wal.cursor().await.unwrap(), 1);

        // The covered prefix is now part of the local cursor. A replay of
        // sequence 2 can complete, and the first newly appended sequence 3
        // must not wait forever for the filtered sequence 1.
        let (_, replay_ack) = input.read().await.unwrap();
        replay_ack.ack().await.unwrap();
        assert_eq!(wal.cursor().await.unwrap(), 2);
        let sequence = wal.append(&metadata_batch(2, 12, "orders")).await.unwrap();
        assert_eq!(sequence, 3);
        WalAck::new(wal.clone(), sequence, Arc::new(crate::input::NoopAck))
            .ack()
            .await
            .unwrap();
        assert_eq!(wal.cursor().await.unwrap(), 3);

        wal.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_resyncs_after_a_reconcile_committed_before_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        for offset in 1..=4u64 {
            wal.append(&metadata_batch(0, offset, "orders"))
                .await
                .unwrap();
        }
        // A previous page covered 1..=2 and its reconcile committed (cursor
        // moved to 2) before the read future was cancelled, so the pager
        // state still says after=0/next_expected=1.
        wal.reconcile_covered(&[1, 2]).await.unwrap();
        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());
        input
            .restore_positions(&[SourcePosition::for_partition(0, 5)])
            .await
            .unwrap();
        *input.replay_pager.lock().await = Some(ReplayPager {
            after: 0,
            next_expected: 1,
            positions: Some(vec![SourcePosition::for_partition(0, 5)]),
            done: false,
        });

        input.fill_replay_page().await.unwrap();
        {
            let queued = input.replay.lock().expect("wal replay queue poisoned");
            assert!(
                queued.is_empty(),
                "entries 3..=4 are checkpoint-covered and must not be replayed \
                 after the cursor re-sync (queued {})",
                queued.len()
            );
        }
        assert_eq!(
            wal.cursor().await.unwrap(),
            4,
            "the covered tail is reconciled with the durable cursor"
        );
        wal.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replay_pages_the_wal_backlog() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let total = WAL_REPLAY_PAGE_SIZE + 7;
        for offset in 0..total {
            wal.append(&metadata_batch(0, offset as u64, "orders"))
                .await
                .unwrap();
        }
        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());

        // Recovery loads one page at a time instead of decoding the whole
        // backlog before the first delivery.
        input.fill_replay_page().await.unwrap();
        {
            let entries = input.replay.lock().expect("wal replay queue poisoned");
            assert_eq!(entries.len(), WAL_REPLAY_PAGE_SIZE);
            assert_eq!(entries.front().unwrap().0, 1);
            assert_eq!(entries.back().unwrap().0, WAL_REPLAY_PAGE_SIZE as u64);
        }
        input
            .replay
            .lock()
            .expect("wal replay queue poisoned")
            .clear();

        input.fill_replay_page().await.unwrap();
        {
            let entries = input.replay.lock().expect("wal replay queue poisoned");
            assert_eq!(entries.len(), 7);
            assert_eq!(entries.front().unwrap().0, WAL_REPLAY_PAGE_SIZE as u64 + 1);
            assert_eq!(entries.back().unwrap().0, total as u64);
        }

        wal.close().await.unwrap();
    }

    #[test]
    fn build_resource_rejects_unknown_temporary_types() {
        let adapter = StreamJobAdapter::with_temporary(
            None,
            Some(vec![crate::temporary::TemporaryConfig {
                temporary_type: "no-such-temporary".into(),
                name: "missing".into(),
                config: None,
            }]),
        )
        .unwrap();
        let error = adapter
            .build_resource()
            .err()
            .expect("unknown temporary type must fail the dry run");
        assert!(
            error.to_string().contains("Unknown temporary type"),
            "{error}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn build_resource_builds_registered_temporaries_into_the_resource() {
        struct StubTemporary;
        #[async_trait::async_trait]
        impl crate::temporary::Temporary for StubTemporary {
            async fn connect(&self) -> Result<(), Error> {
                Ok(())
            }
            async fn get(&self, _keys: &[String]) -> Result<Option<crate::MessageBatch>, Error> {
                Ok(None)
            }
            async fn close(&self) -> Result<(), Error> {
                Ok(())
            }
        }
        struct StubTemporaryBuilder;
        impl crate::temporary::TemporaryBuilder for StubTemporaryBuilder {
            fn build(
                &self,
                _config: &Option<serde_json::Value>,
                _resource: &Resource,
            ) -> Result<Arc<dyn crate::temporary::Temporary>, Error> {
                Ok(Arc::new(StubTemporary))
            }
        }
        crate::temporary::register_temporary_builder(
            "coverage-stub-temporary",
            Arc::new(StubTemporaryBuilder),
        )
        .unwrap();
        let adapter = StreamJobAdapter::with_temporary(
            None,
            Some(vec![crate::temporary::TemporaryConfig {
                temporary_type: "coverage-stub-temporary".into(),
                name: "stub".into(),
                config: None,
            }]),
        )
        .unwrap();
        let resource = adapter.build_resource().unwrap();
        let temporary = resource
            .temporary
            .get("stub")
            .cloned()
            .expect("the registered temporary was built");
        // The built double's trait methods stay exercised.
        temporary.connect().await.unwrap();
        assert!(temporary.get(&[]).await.unwrap().is_none());
        temporary.close().await.unwrap();
    }

    #[test]
    fn checkpoint_coverage_ignores_an_offset_column_of_an_unusable_type() {
        // A usable partition column beside an unusable offset column must
        // fall back to the WAL-sequence position instead of panicking.
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("value", DataType::Int64, false),
                Field::new(crate::meta_columns::PARTITION, DataType::UInt32, false),
                Field::new(crate::meta_columns::OFFSET, DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(datafusion::arrow::array::StringArray::from(vec!["zero"])),
            ],
        )
        .unwrap();
        let batch = Arc::new(crate::MessageBatch::new_arrow(batch));
        let position = SourcePosition::for_partition(0, 3);
        assert!(WalInput::batch_is_covered_by_checkpoint(
            2,
            &batch,
            std::slice::from_ref(&position)
        ));
        assert!(!WalInput::batch_is_covered_by_checkpoint(
            3,
            &batch,
            &[position]
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_delegates_watermark_partitions_and_the_double_stays_exercised() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            crate::wal::SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let inner = Arc::new(RecordingInnerInput::new(Vec::new()));
        let input = WalInput::new(inner.clone(), wal.clone());
        assert!(input.watermark_partitions().await.unwrap().is_empty());
        // The recording double's own trait methods stay exercised.
        inner.connect().await.unwrap();
        assert!(inner.read().await.is_err());
        input.close().await.unwrap();
    }

    #[test]
    fn build_processor_strips_compiler_keys_and_null_configs_become_empty_objects() {
        let adapter = StreamJobAdapter::new(None).unwrap();
        let resource = adapter.build_resource().unwrap();

        // The compiler metadata keys ("type"/"name") are stripped before the
        // processor config reaches the plugin registry.
        let operator = crate::job::OperatorSpec {
            id: "op".into(),
            kind: crate::job::OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: serde_json::json!({
                "type": "no-such-processor",
                "name": "worker",
                "field": 1
            }),
        };
        let error = adapter
            .build_processor(&operator, &resource)
            .err()
            .expect("unknown processor type must fail the build");
        assert!(
            error.to_string().contains("Unknown processor type"),
            "{error}"
        );

        // A payload stripped down to JSON null hands plugins `{}` rather than
        // a null config object.
        let source = SourceSpec {
            codec: None,
            operator_id: "source".into(),
            input_type: "no-such-input".into(),
            config: serde_json::Value::Null,
            time: crate::job::TimeSpec {
                mode: crate::job::TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: Default::default(),
                late_event_route: None,
            },
        };
        let error = adapter
            .build_input(&source, &resource)
            .err()
            .expect("unknown input type must fail the build");
        assert!(error.to_string().contains("Unknown input type"), "{error}");
    }
}

#[cfg(test)]
mod wal_lifecycle_tests {
    use super::*;
    use crate::input::Ack as _;
    use crate::wal::{SyncPolicy, Wal, WalConfig};
    use std::sync::Mutex;

    struct EmptyInput;

    #[async_trait::async_trait]
    impl Input for EmptyInput {
        async fn connect(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn read(
            &self,
        ) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
            Err(Error::EOF)
        }
        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }

    struct OneInput {
        batch: Mutex<Option<crate::MessageBatchRef>>,
    }

    #[async_trait::async_trait]
    impl Input for OneInput {
        async fn connect(&self) -> Result<(), Error> {
            Ok(())
        }

        async fn read(
            &self,
        ) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
            self.batch
                .lock()
                .unwrap()
                .take()
                .map(|batch| {
                    (
                        batch,
                        Arc::new(crate::input::NoopAck) as Arc<dyn crate::input::Ack>,
                    )
                })
                .ok_or(Error::EOF)
        }

        async fn close(&self) -> Result<(), Error> {
            Ok(())
        }
    }

    fn trivial_batch() -> crate::MessageBatchRef {
        Arc::new(crate::MessageBatch::new_arrow(
            datafusion::arrow::record_batch::RecordBatch::try_new(
                Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                    datafusion::arrow::datatypes::Field::new(
                        "value",
                        datafusion::arrow::datatypes::DataType::Int64,
                        false,
                    ),
                ])),
                vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    1,
                ]))],
            )
            .unwrap(),
        ))
    }

    /// Task 2.3: a normal shutdown closes the wrapped connector, stops and
    /// flushes the WAL flusher, and releases the redb handle so the same
    /// path reopens without an exclusive-lock failure — including appends
    /// still pending under `group-commit`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_close_flushes_pending_and_releases_the_handle() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            SyncPolicy::GroupCommit,
        );
        let wal = Wal::open(&config).unwrap();
        // A pending append the background flusher has not committed yet.
        wal.append(&trivial_batch()).await.unwrap();
        let input = WalInput::new(Arc::new(EmptyInput), wal.clone());

        input.close().await.unwrap();
        // Idempotent close.
        input.close().await.unwrap();
        // redb releases its flock when the last handle drops: the closed
        // WalInput and the test's reference both go away before the reopen,
        // mirroring the runtime dropping the finished adapter.
        drop(input);
        drop(wal);

        // The same path reopens (no exclusive lock) and the pending entry
        // survived the close-time flush.
        let reopened = Wal::open(&config).unwrap();
        let pending = reopened.read_after_cursor().await.unwrap();
        assert_eq!(pending.len(), 1);
        reopened.close().await.unwrap();
    }

    /// Task 2.4's companion: a WAL opened during validation or a partial
    /// startup must be closed before another adapter opens the same path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_close_after_partial_startup_releases_the_lock() {
        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            SyncPolicy::PerEntry,
        );
        {
            let wal = Wal::open(&config).unwrap();
            let input = WalInput::new(Arc::new(EmptyInput), wal);
            // Simulate a partial startup: nothing read, immediate close.
            input.close().await.unwrap();
        }
        // The next adapter can open the same redb path.
        let second = Wal::open(&config).unwrap();
        second.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wal_input_read_flushes_group_and_periodic_entries_before_publish() {
        for sync in [
            SyncPolicy::GroupCommit,
            SyncPolicy::Periodic(std::time::Duration::from_secs(60)),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let config =
                WalConfig::local(true, directory.path().to_string_lossy().to_string(), sync);
            let wal = Wal::open(&config).unwrap();
            let input = WalInput::new(
                Arc::new(OneInput {
                    batch: Mutex::new(Some(trivial_batch())),
                }),
                wal.clone(),
            );
            input.connect().await.unwrap();
            let _ = input.read().await.unwrap();

            // The read has crossed the publication boundary. It must already
            // be present in storage even though both policies normally stage
            // appends for a later flusher tick.
            assert_eq!(wal.read_after_cursor().await.unwrap().len(), 1);
            input.close().await.unwrap();
            drop(input);
            drop(wal);

            let reopened = Wal::open(&config).unwrap();
            assert_eq!(reopened.read_after_cursor().await.unwrap().len(), 1);
            reopened.close().await.unwrap();
        }
    }
    /// Graceful shutdown drains a parked WAL acknowledgement: sequence 2
    /// parks behind sequence 1's in-flight source commit; close fires mid-
    /// park; once the commit settles within the drain window, sequence 2
    /// completes normally instead of failing the stream. Deterministic: the
    /// release is coordinated by a Notify, not sleeps.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_drains_parked_acknowledgement_after_in_flight_settles() {
        use tokio::sync::Notify;

        struct GatedAck {
            gate: Arc<Notify>,
            entered: Arc<Notify>,
            release: Arc<Notify>,
            acked: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl crate::input::Ack for GatedAck {
            async fn ack(&self) -> Result<(), Error> {
                // Readiness signal: sequence 1's source commit is now
                // in-flight (the WAL acknowledge is parked on the gate).
                self.entered.notify_waiters();
                // Hold in-flight until the test releases (after close).
                self.release.notified().await;
                self.acked.store(true, std::sync::atomic::Ordering::SeqCst);
                self.gate.notify_waiters();
                Ok(())
            }

            fn mark_held(&self) {}
            fn release_held(&self) {}
            async fn undo(&self) -> Result<(), Error> {
                Ok(())
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        let seq1 = wal.append(&trivial_batch()).await.unwrap();
        let seq2 = wal.append(&trivial_batch()).await.unwrap();
        assert_eq!(seq1, 1);
        assert_eq!(seq2, 2);

        let gate = Arc::new(Notify::new());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let seq1_ack = Arc::new(GatedAck {
            gate: gate.clone(),
            entered: entered.clone(),
            release: release.clone(),
            acked: std::sync::atomic::AtomicBool::new(false),
        });

        // Sequence 1 enters the in-flight source commit and blocks on the
        // release gate. The `entered` signal proves it is parked in-flight
        // before anything else happens.
        let wal_for_a = wal.clone();
        let wal_for_close = wal.clone();
        let ack_for_a = seq1_ack.clone();
        let task_a = tokio::spawn(async move {
            crate::wal::WalAck::new(wal_for_a, seq1, ack_for_a)
                .ack()
                .await
                .unwrap();
        });
        entered.notified().await;

        // Sequence 2 parks behind the in-flight sequence 1. The 150ms sleep
        // lets sequence 2 reach Wal::acknowledge's parked branch before the
        // close fires; the drain window (30s) is far longer, so B stays
        // parked until A settles.
        let wal_for_b = wal.clone();
        let task_b = tokio::spawn(async move {
            crate::wal::WalAck::new(wal_for_b, seq2, Arc::new(crate::input::NoopAck))
                .ack()
                .await
                .is_ok()
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        // Close fires while sequence 2 is parked: the drain window opens.
        let close_task = tokio::spawn(async move { wal_for_close.close().await });

        // Release sequence 1's source commit while the drain window is open.
        release.notify_waiters();

        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let _ = tokio::join!(task_a, task_b);
        })
        .await
        .expect("both acknowledgements settle within the drain window");

        assert!(
            seq1_ack.acked.load(std::sync::atomic::Ordering::SeqCst),
            "sequence 1 source commit completed"
        );
        assert_eq!(
            wal.cursor().await.unwrap(),
            2,
            "both sequences committed through the drain"
        );
        let _ = close_task.await;
        // The gated double's remaining trait methods stay exercised.
        seq1_ack.mark_held();
        seq1_ack.release_held();
        seq1_ack.undo().await.unwrap();
    }

    /// The drain window is bounded: when the earlier in-flight delivery
    /// never settles after a close request, the parked acknowledgement
    /// fails with the pending-error message instead of parking forever
    /// (which would leak the `Arc<Wal>` and hold the redb file lock).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_drain_window_expiry_fails_the_parked_acknowledgement() {
        use tokio::sync::Notify;

        struct GatedAck {
            release: Arc<Notify>,
            entered: Arc<Notify>,
        }

        #[async_trait::async_trait]
        impl crate::input::Ack for GatedAck {
            async fn ack(&self) -> Result<(), Error> {
                self.entered.notify_waiters();
                // Never settles until the test explicitly releases.
                self.release.notified().await;
                Ok(())
            }

            fn mark_held(&self) {}
            fn release_held(&self) {}
            async fn undo(&self) -> Result<(), Error> {
                Ok(())
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let config = WalConfig::local(
            true,
            directory.path().to_string_lossy().to_string(),
            SyncPolicy::PerEntry,
        );
        let wal = Wal::open(&config).unwrap();
        wal.override_ack_drain_window_for_tests(std::time::Duration::from_millis(200));
        let seq1 = wal.append(&trivial_batch()).await.unwrap();
        let seq2 = wal.append(&trivial_batch()).await.unwrap();
        assert_eq!((seq1, seq2), (1, 2));

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let seq1_ack = Arc::new(GatedAck {
            release: release.clone(),
            entered: entered.clone(),
        });

        // Sequence 1 enters its in-flight source commit and blocks.
        let wal_for_a = wal.clone();
        let ack_for_a = seq1_ack.clone();
        let task_a = tokio::spawn(async move {
            crate::wal::WalAck::new(wal_for_a, seq1, ack_for_a)
                .ack()
                .await
                .unwrap();
        });
        entered.notified().await;

        // Sequence 2 parks behind the in-flight sequence 1.
        let wal_for_b = wal.clone();
        let task_b = tokio::spawn(async move {
            crate::wal::WalAck::new(wal_for_b, seq2, Arc::new(crate::input::NoopAck))
                .ack()
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;

        // Close fires and sequence 1 never settles: the shortened drain
        // window must expire and fail the parked acknowledgement.
        let wal_for_close = wal.clone();
        let close_task = tokio::spawn(async move { wal_for_close.close().await });

        let seq2_result = tokio::time::timeout(std::time::Duration::from_secs(30), task_b)
            .await
            .expect("parked acknowledgement settles within the test budget")
            .unwrap();
        let error = seq2_result.expect_err("window expiry fails the parked acknowledgement");
        assert!(
            error
                .to_string()
                .contains("WAL closed while acknowledgement was pending"),
            "unexpected error: {error}"
        );

        // Let sequence 1 settle so the test's tasks all complete.
        release.notify_waiters();
        tokio::time::timeout(std::time::Duration::from_secs(30), task_a)
            .await
            .expect("sequence 1 settles after release")
            .unwrap();
        let _ = close_task.await;
        // The gated double's remaining trait methods stay exercised.
        seq1_ack.mark_held();
        seq1_ack.release_held();
        seq1_ack.undo().await.unwrap();
    }

    /// The lifecycle module's `EmptyInput` double stays fully exercised.
    #[tokio::test]
    async fn lifecycle_empty_input_double_trait_methods_are_callable() {
        let input = EmptyInput;
        input.connect().await.unwrap();
        assert!(input.read().await.is_err());
        input.close().await.unwrap();
    }
}
