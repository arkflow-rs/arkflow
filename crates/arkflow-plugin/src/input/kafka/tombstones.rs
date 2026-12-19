// SPDX-License-Identifier: Apache-2.0
//! A direct transaction may overtake a previous read's detached marker ACK.
//! Fence only the preceding work for the same consumer assignment and partition.

use super::AckSegment;
use arkflow_core::Error;
use std::collections::HashMap;
use std::sync::Mutex;
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::{task_tracker::TaskTrackerToken, TaskTracker};

#[derive(Default)]
pub(super) struct Tombstones(Mutex<Assignment>);

#[derive(Default)]
struct Assignment {
    invalidated: CancellationToken,
    partitions: HashMap<i32, Fence>,
}

pub(super) struct Fence {
    pending: TaskTracker,
    failed: CancellationToken,
}

// Dropping an unsuccessful ACK must signal failure before releasing the
// last ticket. In particular, cancellation is not a successful settlement.
pub(super) struct Ticket {
    failure: DropGuard,
    _pending: TaskTrackerToken,
}

impl Ticket {
    pub(super) fn settled(self) {
        self.failure.disarm();
    }
}

impl Tombstones {
    pub(super) fn begin(&self, partition: i32) -> Ticket {
        let mut state = self.0.lock().unwrap();
        let Assignment {
            invalidated,
            partitions,
        } = &mut *state;
        let fence = partitions.entry(partition).or_insert_with(|| Fence {
            pending: TaskTracker::new(),
            failed: invalidated.child_token(),
        });
        Ticket {
            failure: fence.failed.clone().drop_guard(),
            _pending: fence.pending.token(),
        }
    }

    /// Cut a finite prefix before the next read. Waiting on a live global
    /// counter could also wait on a later marker blocked by this very batch.
    pub(super) fn take(&self, segments: &[AckSegment]) -> Vec<Fence> {
        let mut state = self.0.lock().unwrap();
        if state.partitions.is_empty() {
            return Vec::new();
        }
        segments
            .iter()
            .filter_map(|segment| {
                let fence = state.partitions.remove(&segment.partition)?;
                fence.pending.close();
                Some(fence)
            })
            .collect()
    }

    pub(super) fn invalidate(&self) {
        let old = std::mem::take(&mut *self.0.lock().unwrap());
        old.invalidated.cancel();
    }
}

pub(super) async fn wait(fences: &[Fence], closed: &CancellationToken) -> Result<(), Error> {
    for fence in fences {
        tokio::select! {
            _ = closed.cancelled() => return Err(Error::Disconnection),
            _ = fence.failed.cancelled() => return Err(Error::Disconnection),
            _ = fence.pending.wait() => {}
        }
        // Both branches may be ready when the last worker failed.
        if closed.is_cancelled() || fence.failed.is_cancelled() {
            return Err(Error::Disconnection);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::checkpoint::SourcePosition;
    use arkflow_core::executor::commit::{AckAdvance, CommitFrontier};
    use std::time::Duration;

    fn segment(partition: i32, offset: i64) -> AckSegment {
        AckSegment {
            topic: "orders".into(),
            partition,
            first: offset,
            last: offset,
        }
    }

    fn position(offset: u64) -> SourcePosition {
        SourcePosition {
            topic: Some("orders".into()),
            partition: 0,
            offset,
        }
    }

    #[tokio::test]
    async fn clean_read_waits_only_for_its_preceding_marker_acks() {
        let markers = Tombstones::default();
        let frontier = CommitFrontier::new();
        let closed = CancellationToken::new();
        // The previous read pinned row 0 and queued a marker at 1. Its
        // output has completed but the detached marker has not run yet.
        frontier.anchor_delivery(&position(0));
        frontier.anchor_delivery(&position(1));
        let previous = markers.begin(0);
        assert_eq!(
            frontier.acknowledge(&position(1)),
            AckAdvance::Advanced { next_offset: 1 }
        );

        let other = markers.begin(1);
        frontier.anchor_delivery(&position(2));
        let prefix = markers.take(&[segment(0, 2)]);
        let later = markers.begin(0);
        assert!(!frontier.is_next_delivery(&position(2), 2));
        let ready = wait(&prefix, &closed);
        tokio::pin!(ready);
        assert!(futures::poll!(&mut ready).is_pending());
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(1));

        assert_eq!(
            frontier.acknowledge(&position(2)),
            AckAdvance::Advanced { next_offset: 2 }
        );
        previous.settled();
        tokio::time::timeout(Duration::from_secs(1), ready)
            .await
            .unwrap()
            .unwrap();
        assert!(frontier.is_next_delivery(&position(2), 2));
        // Preflight is read-only; only the transaction may cover row 2.
        assert_eq!(frontier.next_offset_of(Some("orders"), 0), Some(2));
        assert_eq!(markers.take(&[segment(0, 4), segment(1, 4)]).len(), 2);
        later.settled();
        other.settled();
    }

    #[tokio::test]
    async fn multiple_markers_require_every_ack_and_never_treat_task_exit_as_success() {
        let markers = Tombstones::default();
        let first = markers.begin(0);
        let second = markers.begin(0);
        let closed = CancellationToken::new();
        let prefix = markers.take(&[segment(0, 2)]);
        second.settled();
        let ready = wait(&prefix, &closed);
        tokio::pin!(ready);
        assert!(futures::poll!(&mut ready).is_pending());
        drop(first);
        assert!(tokio::time::timeout(Duration::from_secs(1), ready)
            .await
            .unwrap()
            .is_err());
        // Also fail if the last worker exited before the sink first polled.
        assert!(wait(&prefix, &closed).await.is_err());
    }

    #[tokio::test]
    async fn close_or_assignment_change_interrupts_the_wait_without_blocking_a_new_owner() {
        for rebalance in [false, true] {
            let markers = Tombstones::default();
            let previous = markers.begin(0);
            let closed = CancellationToken::new();
            let prefix = markers.take(&[segment(0, 1)]);
            let ready = wait(&prefix, &closed);
            tokio::pin!(ready);
            assert!(futures::poll!(&mut ready).is_pending());
            if rebalance {
                markers.invalidate();
                let next = markers.begin(0);
                let new_prefix = markers.take(&[segment(0, 1)]);
                next.settled();
                tokio::time::timeout(Duration::from_secs(1), wait(&new_prefix, &closed))
                    .await
                    .unwrap()
                    .unwrap();
            } else {
                closed.cancel();
            }
            assert!(tokio::time::timeout(Duration::from_secs(1), ready)
                .await
                .unwrap()
                .is_err());
            previous.settled();
        }
    }
}
