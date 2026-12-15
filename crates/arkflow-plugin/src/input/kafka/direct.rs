// SPDX-License-Identifier: Apache-2.0
//! Delivery-bound Kafka transaction evidence. This never comes from Arrow
//! metadata (which a transformation can rewrite) or a global group lookup.

use super::{tombstones, AckSegment, ClaimedRecord};
use arkflow_core::checkpoint::SourcePosition;
use arkflow_core::executor::commit::CommitFrontier;
use arkflow_core::input::Ack;
use arkflow_core::{Error, MessageBatch, MessageBatchRef};
use async_trait::async_trait;
use rdkafka::consumer::{
    BaseConsumer, Consumer, ConsumerContext, ConsumerGroupMetadata, Rebalance,
};
use rdkafka::{ClientContext, Offset, TopicPartitionList};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

pub(super) type StreamConsumer = rdkafka::consumer::StreamConsumer<ConsumerEpoch>;

#[derive(Default)]
pub(super) struct ConsumerEpoch {
    epoch: AtomicU64,
    pub(super) tombstones: tombstones::Tombstones,
}

impl ConsumerEpoch {
    fn current(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }
}

impl ClientContext for ConsumerEpoch {}

impl ConsumerContext for ConsumerEpoch {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, _: &Rebalance<'_>) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        self.tombstones.invalidate();
    }
}

pub(super) struct Generation {
    connection: Arc<ConsumerEpoch>,
    epoch: u64,
    metadata: Option<Arc<ConsumerGroupMetadata>>,
}

impl Generation {
    pub(super) fn capture(consumer: &impl Consumer<ConsumerEpoch>) -> Self {
        Self {
            connection: consumer.context().clone(),
            epoch: consumer.context().current(),
            metadata: consumer.group_metadata().map(Arc::new),
        }
    }

    pub(super) fn take_tombstones(&self, segments: &[AckSegment]) -> Vec<tombstones::Fence> {
        self.connection.tombstones.take(segments)
    }

    fn is_current(&self, consumer: &impl Consumer<ConsumerEpoch>) -> bool {
        Arc::ptr_eq(&self.connection, consumer.context()) && self.connection.current() == self.epoch
    }
}

pub(super) struct DirectAck {
    pub(super) inner: Arc<dyn Ack>,
    pub(super) proof: DirectOffsets,
}

#[async_trait]
impl Ack for DirectAck {
    fn direct_context(&self) -> Option<&(dyn std::any::Any + Send + Sync)> {
        Some(&self.proof)
    }

    async fn ack(&self) -> Result<(), Error> {
        self.inner.ack().await
    }

    async fn abort(&self) -> Result<(), Error> {
        self.inner.abort().await
    }

    async fn undo(&self) -> Result<(), Error> {
        self.inner.undo().await
    }

    fn mark_held(&self) {
        self.inner.mark_held();
    }

    fn release_held(&self) {
        self.inner.release_held();
    }
}

pub(crate) struct PendingCommit {
    pub(crate) offsets: TopicPartitionList,
    pub(crate) positions: Vec<(i32, i64)>,
}

pub(crate) struct DirectOffsets {
    pub(super) batch: Weak<MessageBatch>,
    pub(super) reader: Arc<RwLock<Option<StreamConsumer>>>,
    pub(super) owner: Generation,
    pub(super) tombstones: Vec<tombstones::Fence>,
    pub(super) closed: CancellationToken,
    pub(super) frontier: Arc<CommitFrontier>,
    pub(super) ordered: bool,
    pub(super) segments: Vec<AckSegment>,
}

// Kafka can omit offsets (control batches, compaction). Only a single,
// uninterrupted poll sequence for this topic proves those gaps are real.
// Do not infer ordering or completeness from a per-partition maximum.
pub(super) fn ordered(records: &[ClaimedRecord], topic: &str) -> bool {
    let mut seen = HashMap::new();
    !records.is_empty()
        && records.iter().all(|row| {
            row.topic == topic
                && row.partition >= 0
                && row.offset >= 0
                && row.offset < i64::MAX
                && seen
                    .insert(row.partition, row.offset)
                    .is_none_or(|prev| row.offset > prev)
        })
}

impl DirectOffsets {
    pub(crate) async fn wait_for_tombstones(&self) -> Result<(), Error> {
        tombstones::wait(&self.tombstones, &self.closed).await
    }

    pub(crate) fn is_exclusive(&self, group: &str, claim: &Arc<()>) -> Result<bool, Error> {
        crate::kafka_txn::is_exclusive_pair(group, &self.frontier, claim)
    }

    /// Check ownership both before TxnOffsetCommit and before EndTxn. The
    /// broker additionally checks the captured group generation on receipt.
    pub(crate) async fn verify(
        &self,
        batch: &MessageBatchRef,
        group: &str,
        claim: &Arc<()>,
        output_cluster: Option<&str>,
    ) -> Result<(), Error> {
        let guard = self.reader.read().await;
        let consumer = guard.as_ref().ok_or(Error::Disconnection)?;
        if self.closed.is_cancelled()
            || consumer.assignment_lost()
            || !self.is_exclusive(group, claim)?
        {
            return Err(Error::Process(format!(
                "Kafka group '{group}' has no exclusive live direct pair"
            )));
        }
        if !self.ordered || !self.batch.ptr_eq(&Arc::downgrade(batch)) {
            return Err(Error::Process(
                "Kafka direct delivery replaced or out of order".into(),
            ));
        }
        if output_cluster.is_none_or(str::is_empty)
            || consumer
                .client()
                .fetch_cluster_id(Duration::ZERO)
                .as_deref()
                != output_cluster
        {
            return Err(Error::Config(
                "Kafka direct transactions require the same verified source and sink cluster"
                    .into(),
            ));
        }
        let assignment = consumer
            .assignment()
            .map_err(|err| Error::Connection(err.to_string()))?;
        for segment in &self.segments {
            let first = SourcePosition {
                topic: Some(segment.topic.clone()),
                partition: segment.partition as u32,
                offset: segment.first as u64,
            };
            if assignment
                .find_partition(&segment.topic, segment.partition)
                .is_none()
                || !self.frontier.is_next_delivery(&first, segment.last as u64)
            {
                return Err(Error::Process(format!("Kafka direct transaction cannot cover {}[{}] at offset {}: assignment or frontier changed",
                    segment.topic, segment.partition, segment.first)));
            }
        }
        if !self.owner.is_current(consumer) {
            return Err(Error::Process(
                "Kafka direct transaction crossed a rebalance".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn metadata(&self) -> Result<Arc<ConsumerGroupMetadata>, Error> {
        self.owner.metadata.clone().ok_or_else(|| {
            Error::Connection("Kafka direct transaction has no joined group metadata".into())
        })
    }

    pub(crate) fn offsets(&self, last_sent: &HashMap<i32, i64>) -> Result<PendingCommit, Error> {
        let mut offsets = TopicPartitionList::new();
        let mut positions = Vec::with_capacity(self.segments.len());
        for segment in &self.segments {
            if last_sent
                .get(&segment.partition)
                .is_some_and(|prev| *prev > segment.first)
            {
                return Err(Error::Process(
                    "Kafka direct transaction would replay a committed offset".into(),
                ));
            }
            let next = segment
                .last
                .checked_add(1)
                .ok_or_else(|| Error::Process("Kafka offset overflow".into()))?;
            offsets
                .add_partition_offset(&segment.topic, segment.partition, Offset::Offset(next))
                .map_err(|e| {
                    Error::Process(format!(
                        "Kafka direct transaction invalid source offset: {e}"
                    ))
                })?;
            positions.push((segment.partition, next));
        }
        Ok(PendingCommit { offsets, positions })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_generation_rejects_same_partition_reassignment_and_reconnect() {
        let consumer = || -> BaseConsumer<ConsumerEpoch> {
            rdkafka::ClientConfig::new()
                .set("group.id", "direct-epoch")
                .create_with_context(ConsumerEpoch::default())
                .unwrap()
        };
        let reader = consumer();
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition("orders", 0);
        let assign = Rebalance::Assign(&partitions);
        let revoke = Rebalance::Revoke(&partitions);
        reader.context().pre_rebalance(&reader, &assign);
        let captured = Generation::capture(&reader);
        assert!(captured.is_current(&reader));
        reader.context().pre_rebalance(&reader, &revoke);
        reader.context().pre_rebalance(&reader, &assign);
        // Assignment membership alone now looks the same; the delivery is stale.
        assert!(!captured.is_current(&reader));
        let replacement = consumer();
        replacement.context().pre_rebalance(&replacement, &assign);
        assert_eq!(captured.epoch, replacement.context().current());
        assert!(!captured.is_current(&replacement));
    }
}
