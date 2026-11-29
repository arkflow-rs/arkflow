use super::*;
use crate::executor::graph::Chain;
use crate::processor::Processor;
use crate::MessageBatchRef;
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A processor that stalls every delivery forever, so the pool's collector
/// can never advance its ordered sequence.
struct StallingProcessor {
    started: Arc<AtomicUsize>,
}

#[async_trait]
impl Processor for StallingProcessor {
    async fn process(&self, _batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        self.started.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<()>().await;
        unreachable!()
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

fn pool_chain(parallelism: usize, started: Arc<AtomicUsize>) -> Chain {
    Chain::for_pool_test(parallelism, vec![Arc::new(StallingProcessor { started })])
}

/// Regression: the failure channel disconnecting means every worker and the
/// collector exited WITHOUT recording a failure (a panicking worker drops
/// its sender). Reading that as a clean shutdown retired the pool without
/// settling its queued deliveries and silently disabled the chain's
/// ordering fences; it must be reported as a failure.
#[tokio::test]
async fn a_disconnected_failure_channel_is_a_failure_not_a_clean_shutdown() {
    let started = Arc::new(AtomicUsize::new(0));
    let chain = pool_chain(2, started.clone());
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &CancellationToken::new())
            .expect("a chain with parallelism > 1 owns a pool");
    // Retire the pool: every worker returns, then the collector drains and
    // exits, so the failure channel disconnects with no error recorded —
    // exactly the state a panicking worker leaves behind.
    let failure = pool.failure.clone();
    pool.cancel_and_join().await.expect("the pool drains");
    let error = tokio::time::timeout(std::time::Duration::from_secs(5), pool_failure(&failure))
        .await
        .expect("the failure report must resolve once the pool exits");
    assert!(
        error
            .to_string()
            .contains("exited without recording a failure"),
        "a silently dead pool must be reported: {error}"
    );
}

/// Regression: the control-event fence used to wait for the pool with no
/// bound, so one stalled delivery parked the chain forever (no error, no
/// output, no checkpoint progress). The fence now reports the condition
/// within its bound; paused time exercises the real bound instantly.
#[tokio::test(start_paused = true)]
async fn a_stalled_pool_fails_the_control_fence_within_its_bound() {
    let started = Arc::new(AtomicUsize::new(0));
    let chain = pool_chain(2, started.clone());
    let pool =
        ProcessorWorkerPool::start(&chain, &ChainHooks::default(), &CancellationToken::new())
            .expect("a chain with parallelism > 1 owns a pool");
    pool.submit((
        Arc::new(crate::MessageBatch::new_arrow(
            datafusion::arrow::array::RecordBatch::new_empty(std::sync::Arc::new(
                datafusion::arrow::datatypes::Schema::empty(),
            )),
        )),
        Arc::new(crate::input::NoopAck),
    ))
    .await
    .unwrap();
    // The delivery never publishes, so the fence must report the condition
    // once its bound elapses rather than parking the chain.
    let error = pool
        .flush()
        .await
        .expect_err("a delivery that never publishes must fail the fence");
    assert!(
        error.to_string().contains("did not publish delivery"),
        "the fence reports the stalled delivery: {error}"
    );
}

/// The stalling double's close path is a plain success.
#[tokio::test]
async fn a_stalling_processor_closes_cleanly() {
    let processor = StallingProcessor {
        started: Arc::new(AtomicUsize::new(0)),
    };
    processor.close().await.expect("close must succeed");
}
