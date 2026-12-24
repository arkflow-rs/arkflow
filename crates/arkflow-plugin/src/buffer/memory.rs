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

//! Memory Buffer Implementation
//!
//! This module implements a memory-based buffer that accumulates messages until
//! either a capacity threshold is reached or a timeout occurs. When either condition
//! is met, the buffer releases all accumulated messages as a single batch.

use crate::time::deserialize_duration;
use arkflow_core::buffer::{register_buffer_builder, Buffer, BufferBuilder};
use arkflow_core::component::{register_buffer_metadata, ComponentMetadata};
use arkflow_core::input::{Ack, VecAck};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};
use async_trait::async_trait;
use datafusion::arrow;
use datafusion::arrow::array::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time;
use tokio::sync::{Notify, RwLock};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

/// Configuration for the memory buffer
#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoryBufferConfig {
    /// Maximum number of messages to accumulate before releasing
    capacity: u32,
    /// Maximum time to wait before releasing accumulated messages
    #[serde(deserialize_with = "deserialize_duration")]
    timeout: time::Duration,
}

/// Memory buffer implementation
/// Accumulates messages in memory until capacity or timeout conditions are met
struct MemoryBuffer {
    /// Configuration parameters for the memory buffer
    config: MemoryBufferConfig,
    /// Thread-safe queue to store message batches and their acknowledgments
    #[allow(clippy::type_complexity)]
    queue: Arc<RwLock<VecDeque<(MessageBatchRef, Arc<dyn Ack>)>>>,
    /// Total retained rows, maintained incrementally at every queue mutation
    /// point while the queue's write lock is held (an O(1) capacity check in
    /// `write` instead of a whole-queue sum). Relaxed ordering suffices
    /// because every read and write of the counter happens under that lock.
    total_rows: std::sync::atomic::AtomicUsize,
    /// Notification mechanism for signaling between threads
    notify: Arc<Notify>,
    /// Set by a timer tick or flush; reset when a new batch starts.
    release_partial: Arc<AtomicBool>,
    /// Token for cancellation of background tasks
    close: CancellationToken,
}

impl MemoryBuffer {
    /// Creates a new memory buffer with the given configuration
    ///
    /// # Arguments
    /// * `config` - Configuration parameters for the memory buffer
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new memory buffer instance or an error
    fn new(config: MemoryBufferConfig) -> Result<Self, Error> {
        let notify = Arc::new(Notify::new());
        let notify_clone = Arc::clone(&notify);
        let release_partial = Arc::new(AtomicBool::new(false));
        let timer_release = Arc::clone(&release_partial);
        let duration = config.timeout;
        let close = CancellationToken::new();
        let close_clone = close.clone();

        tokio::spawn(async move {
            loop {
                let timer = sleep(duration);
                tokio::select! {
                    _ = timer => {
                        timer_release.store(true, Ordering::Relaxed);
                        // notify read
                        notify_clone.notify_waiters();
                    }
                    _ = close_clone.cancelled() => {
                         // notify read
                        notify_clone.notify_waiters();
                        break;
                    }
                    _ = notify_clone.notified() => {
                    }
                }
            }
        });
        Ok(Self {
            close,
            notify,
            release_partial,
            config,
            queue: Arc::new(Default::default()),
            total_rows: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Processes accumulated messages by merging them into a single batch
    ///
    /// The merge runs on clones while the queue is still intact; the queue is
    /// only cleared after the merge succeeded, so a merge failure leaves every
    /// retained message and acknowledgement available for a later retry.
    ///
    /// # Returns
    /// * `Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error>` - The merged message batch and combined acknowledgment,
    ///   or None if the queue is empty
    fn process_messages(
        &self,
        queue_lock: &mut VecDeque<(MessageBatchRef, Arc<dyn Ack>)>,
    ) -> Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error> {
        if queue_lock.is_empty() {
            return Ok(None);
        }

        // Writes push to the front, so the back of the deque is the oldest
        // delivery; merge oldest-first to preserve arrival order.
        let schema = queue_lock.back().map(|(msg, _)| msg.schema()).unwrap();
        let x: Vec<RecordBatch> = queue_lock
            .iter()
            .rev()
            .map(|(msg, _)| (**msg).clone().into())
            .collect();
        let new_batch = arrow::compute::concat_batches(&schema, &x)
            .map_err(|e| Error::Process(format!("Merge batches failed: {}", e)))?;
        let acks: Vec<Arc<dyn Ack>> = queue_lock
            .iter()
            .rev()
            .map(|(_, ack)| Arc::clone(ack))
            .collect();

        queue_lock.clear();
        self.total_rows
            .store(0, std::sync::atomic::Ordering::Relaxed);
        // Capacity released: wake writers that are waiting for room.
        self.notify.notify_waiters();

        let new_ack: Arc<dyn Ack> = Arc::new(VecAck(acks));
        Ok(Some((
            Arc::new(MessageBatch::new_arrow(new_batch)),
            new_ack,
        )))
    }
}

#[async_trait]
impl Buffer for MemoryBuffer {
    /// Writes a message batch to the memory buffer
    ///
    /// Once the retained message count reaches `capacity`, the write awaits a
    /// drain instead of accumulating further, so backpressure propagates
    /// upstream. An awaiting write is released when the buffer closes.
    ///
    /// # Arguments
    /// * `msg` - The message batch to write
    /// * `arc` - The acknowledgment for the message batch
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn write(&self, msg: MessageBatchRef, arc: Arc<dyn Ack>) -> Result<(), Error> {
        loop {
            if self.close.is_cancelled() {
                return Err(Error::Process("memory buffer is closed".to_string()));
            }
            // Register for a capacity notification before checking the fill
            // level: a drain between the check and the wait must not be lost
            // (the periodic timer would only paper over it one timeout
            // later).
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            {
                let mut queue_lock = self.queue.write().await;
                // Retained row count, maintained at every mutation point
                // under this write lock: the O(1) capacity check replaces the
                // whole-queue per-write sum.
                let cnt = self.total_rows.load(std::sync::atomic::Ordering::Relaxed);

                if cnt < self.config.capacity as usize {
                    if queue_lock.is_empty() {
                        // A tick/flush before the first write doesn't release this batch.
                        self.release_partial.store(false, Ordering::Relaxed);
                    }
                    queue_lock.push_front((Arc::clone(&msg), Arc::clone(&arc)));
                    self.total_rows
                        .fetch_add(msg.len(), std::sync::atomic::Ordering::Relaxed);
                    // If capacity threshold is reached, notify readers to process the batch
                    if cnt + msg.len() >= self.config.capacity as usize {
                        self.notify.notify_waiters();
                    }
                    return Ok(());
                }
                // At capacity: wait for a drain (or close) outside the lock.
            }
            tokio::select! {
                _ = notified => {}
                _ = self.close.cancelled() => {
                    return Err(Error::Process(
                        "memory buffer closed while awaiting capacity".to_string(),
                    ));
                }
            }
        }
    }

    /// Reads a message batch from the memory buffer
    /// Waits until either messages are available or the buffer is closed
    ///
    /// # Returns
    /// * `Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error>` - The merged message batch and combined acknowledgment,
    ///   or None if the buffer is closed and empty
    async fn read(&self) -> Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error> {
        loop {
            // Register before checking: close can fire between the queue
            // check and `notified().await`, and its `notify_waiters` would
            // otherwise be lost, parking the reader forever.
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            {
                // Check eligibility and drain under one lock: a competing reader
                // must not consume a subsequent partial batch on the same wakeup.
                let mut queue = self.queue.write().await;
                if !queue.is_empty()
                    && (self.close.is_cancelled()
                        || self.total_rows.load(Ordering::Relaxed) >= self.config.capacity as usize
                        || self.release_partial.load(Ordering::Relaxed))
                {
                    return self.process_messages(&mut queue);
                }
                if queue.is_empty() && self.close.is_cancelled() {
                    return Ok(None);
                }
            }
            tokio::select! {
                _ = &mut notified => {}
                _ = self.close.cancelled() => {}
            }
        }
    }

    /// Flushes the buffer by waking waiting readers
    ///
    /// Non-terminal: the accumulated messages are drained by the readers and
    /// the timeout-release task keeps running. Only `close` terminates it.
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn flush(&self) -> Result<(), Error> {
        self.release_partial.store(true, Ordering::Relaxed);
        self.notify.notify_waiters();
        Ok(())
    }

    /// Closes the buffer by cancelling the background task
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn close(&self) -> Result<(), Error> {
        self.close.cancel();
        Ok(())
    }
}
struct MemoryBufferBuilder;

impl BufferBuilder for MemoryBufferBuilder {
    /// Builds a memory buffer from the provided configuration
    ///
    /// # Arguments
    /// * `config` - JSON configuration for the memory buffer
    ///
    /// # Returns
    /// * `Result<Arc<dyn Buffer>, Error>` - A new memory buffer instance or an error
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Buffer>, Error> {
        if config.is_none() {
            return Err(Error::Config(
                "Memory buffer configuration is missing".to_string(),
            ));
        }

        let config: MemoryBufferConfig = serde_json::from_value(config.clone().unwrap())?;
        // The capacity bound is what makes `write` backpressure instead of
        // accumulating without limit; a zero capacity would block every
        // write forever, so reject it here rather than at the schema layer
        // only (serde does not enforce the documented `minimum: 1`).
        if config.capacity == 0 {
            return Err(Error::Config(
                "memory buffer 'capacity' must be at least 1".to_string(),
            ));
        }
        Ok(Arc::new(MemoryBuffer::new(config)?))
    }
}

/// Initializes the memory buffer by registering its builder
///
/// # Returns
/// * `Result<(), Error>` - Success or an error
pub fn init() -> Result<(), Error> {
    register_buffer_builder("memory", Arc::new(MemoryBufferBuilder))?;
    register_buffer_metadata(ComponentMetadata::with_schema(
        "memory",
        "In-memory buffer that releases a batch when it reaches capacity or after a timeout.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "capacity": {"type": "integer", "minimum": 1, "description": "Maximum number of messages to accumulate before releasing."},
                "timeout": {"type": "string", "description": "Maximum time to wait before releasing a partial batch (humantime)."}
            },
            "required": ["capacity", "timeout"]
        }),
    ).with_example(serde_json::json!({"capacity": 1000, "timeout": "5s"})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::input::NoopAck;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Acknowledgement double that can inject a failure and counts undos.
    struct RecordingAck {
        fail: bool,
        undos: AtomicUsize,
    }

    impl RecordingAck {
        fn new(fail: bool) -> Arc<Self> {
            Arc::new(Self {
                fail,
                undos: AtomicUsize::new(0),
            })
        }
    }

    #[async_trait]
    impl Ack for RecordingAck {
        async fn ack(&self) -> Result<(), Error> {
            if self.fail {
                Err(Error::Process(
                    "injected acknowledgement failure".to_string(),
                ))
            } else {
                Ok(())
            }
        }

        async fn undo(&self) -> Result<(), Error> {
            self.undos.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn binary_msg(body: &str) -> MessageBatchRef {
        Arc::new(MessageBatch::new_binary(vec![body.as_bytes().to_vec()]).unwrap())
    }

    #[tokio::test]
    async fn test_memory_buffer_partial_read_waits_for_batch() {
        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 2,
            timeout: time::Duration::from_secs(60),
        })
        .unwrap();
        buf.write(binary_msg("a"), Arc::new(NoopAck)).await.unwrap();
        // Poll the reader once, without advancing time. One row is not a full batch.
        tokio::select! {
            biased;
            _ = buf.read() => panic!("partial batch was released before capacity or timeout"),
            _ = std::future::ready(()) => {}
        }
        buf.write(binary_msg("b"), Arc::new(NoopAck)).await.unwrap();
        let (batch, _) = buf.read().await.unwrap().expect("both rows are ready");
        assert_eq!(
            batch
                .to_binary(arkflow_core::DEFAULT_BINARY_VALUE_FIELD)
                .unwrap(),
            vec![b"a".as_slice(), b"b".as_slice()]
        );
    }

    #[tokio::test]
    async fn test_memory_buffer_capacity_limit() {
        let buf = Arc::new(
            MemoryBuffer::new(MemoryBufferConfig {
                capacity: 2,
                timeout: time::Duration::from_millis(100),
            })
            .unwrap(),
        );
        let reader_buf = Arc::clone(&buf);
        let reader = tokio::spawn(async move {
            let mut total = 0usize;
            while total < 3 {
                match reader_buf.read().await {
                    Ok(Some((batch, _))) => total += batch.len(),
                    Ok(None) => break,
                    Err(_) => break,
                }
            }
            total
        });

        // The third write blocks at capacity until the reader drains.
        for body in ["a", "b", "c"] {
            buf.write(binary_msg(body), Arc::new(NoopAck))
                .await
                .unwrap();
        }

        let total = tokio::time::timeout(time::Duration::from_secs(2), reader)
            .await
            .expect("reads should complete as the writer is released")
            .unwrap();
        assert_eq!(total, 3);
    }

    #[tokio::test]
    async fn test_memory_buffer_timeout_notify() {
        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 10,
            timeout: time::Duration::from_millis(100),
        })
        .unwrap();
        buf.write(binary_msg("x"), Arc::new(NoopAck)).await.unwrap();
        let r = tokio::time::timeout(time::Duration::from_millis(200), buf.read()).await;
        assert!(r.is_ok());
        let batch = r.unwrap().unwrap();
        assert!(batch.is_some());
    }

    #[tokio::test]
    async fn test_memory_buffer_flush_keeps_timeout_release() {
        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 10,
            timeout: time::Duration::from_millis(100),
        })
        .unwrap();
        buf.write(binary_msg("first"), Arc::new(NoopAck))
            .await
            .unwrap();
        buf.flush().await.unwrap();

        // The pending message is readable right after the flush.
        let first = tokio::time::timeout(time::Duration::from_secs(1), buf.read())
            .await
            .expect("flush should make pending messages readable")
            .unwrap()
            .expect("pending message expected");
        assert_eq!(first.0.len(), 1);

        // A later write below capacity must still be released by the
        // timeout task: flush must not have terminated it.
        buf.write(binary_msg("second"), Arc::new(NoopAck))
            .await
            .unwrap();
        let second = tokio::time::timeout(time::Duration::from_millis(400), buf.read())
            .await
            .expect("timeout release must still fire after a flush")
            .unwrap()
            .expect("message expected");
        assert_eq!(second.0.len(), 1);
    }

    #[tokio::test]
    async fn test_memory_buffer_close() {
        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 10,
            timeout: time::Duration::from_secs(10),
        })
        .unwrap();
        buf.write(binary_msg("close"), Arc::new(NoopAck))
            .await
            .unwrap();
        buf.close().await.unwrap();

        // Pending messages are drained after close...
        let pending = tokio::time::timeout(time::Duration::from_millis(100), buf.read())
            .await
            .expect("close must not hang a pending read")
            .unwrap()
            .expect("pending message expected");
        assert_eq!(pending.0.len(), 1);

        // ...then the reader observes the end of the stream.
        let end = tokio::time::timeout(time::Duration::from_millis(100), buf.read())
            .await
            .expect("closed empty buffer must return")
            .unwrap();
        assert!(end.is_none());
    }

    #[tokio::test]
    async fn test_memory_buffer_close_unblocks_awaiting_write() {
        let buf = Arc::new(
            MemoryBuffer::new(MemoryBufferConfig {
                capacity: 1,
                timeout: time::Duration::from_secs(10),
            })
            .unwrap(),
        );
        buf.write(binary_msg("full"), Arc::new(NoopAck))
            .await
            .unwrap();

        let writer_buf = Arc::clone(&buf);
        let mut writer = tokio::spawn(async move {
            writer_buf
                .write(binary_msg("overflow"), Arc::new(NoopAck))
                .await
        });

        // The overflowing write sits at capacity and must not complete
        // while nothing drains.
        sleep(time::Duration::from_millis(50)).await;
        assert!(
            tokio::time::timeout(time::Duration::from_millis(100), &mut writer)
                .await
                .is_err(),
            "write should await capacity release"
        );

        // Closing releases the awaiting write instead of hanging shutdown.
        buf.close().await.unwrap();
        let result = tokio::time::timeout(time::Duration::from_secs(1), writer)
            .await
            .expect("close must release the awaiting write")
            .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_memory_buffer_zero_capacity_rejected() {
        use arkflow_core::Resource;
        use std::cell::RefCell;

        let resource = Resource {
            temporary: std::collections::HashMap::new(),
            input_names: RefCell::new(Vec::new()),
        };
        let error = MemoryBufferBuilder
            .build(
                None,
                &Some(serde_json::json!({"capacity": 0, "timeout": "1s"})),
                &resource,
            )
            .err()
            .expect("zero capacity must be rejected at build time");
        assert!(error.to_string().contains("capacity"));
    }

    #[tokio::test]
    async fn test_memory_buffer_merge_failure_retains_queue() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 2,
            timeout: time::Duration::from_secs(10),
        })
        .unwrap();

        buf.write(binary_msg("a"), Arc::new(NoopAck)).await.unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let arrow_batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))]).unwrap();
        buf.write(
            Arc::new(MessageBatch::new_arrow(arrow_batch)),
            Arc::new(NoopAck),
        )
        .await
        .unwrap();

        // The merge fails on the incompatible schemas...
        assert!(buf.read().await.is_err());

        // ...but the queue kept both deliveries: a retry sees the same
        // failure instead of an emptied buffer.
        {
            let queue = buf.queue.read().await;
            assert_eq!(queue.len(), 2);
        }
        assert!(buf.read().await.is_err());
    }

    #[tokio::test]
    async fn test_memory_buffer_merged_ack_compensates_sibling_failure() {
        let ok_ack = RecordingAck::new(false);
        let fail_ack = RecordingAck::new(true);
        let buf = MemoryBuffer::new(MemoryBufferConfig {
            capacity: 2,
            timeout: time::Duration::from_secs(10),
        })
        .unwrap();

        buf.write(binary_msg("first"), ok_ack.clone())
            .await
            .unwrap();
        buf.write(binary_msg("second"), fail_ack.clone())
            .await
            .unwrap();

        let (merged, ack) = buf.read().await.unwrap().expect("merged batch expected");
        assert_eq!(merged.len(), 2);

        // The composite acknowledgement fails on the second constituent and
        // compensates the already-successful first one (VecAck semantics).
        assert!(ack.ack().await.is_err());
        assert_eq!(ok_ack.undos.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_memory_buffer_concurrent_write_read() {
        let buf = Arc::new(
            MemoryBuffer::new(MemoryBufferConfig {
                capacity: 100,
                timeout: time::Duration::from_millis(100),
            })
            .unwrap(),
        );
        let buf2 = buf.clone();
        let handle = tokio::spawn(async move {
            for i in 0..10 {
                buf2.write(binary_msg(&format!("msg{}", i)), Arc::new(NoopAck))
                    .await
                    .unwrap();
            }
        });
        let mut total = 0;
        let mut tries = 0;
        while total < 10 && tries < 10 {
            let r = tokio::time::timeout(time::Duration::from_millis(200), buf.read()).await;
            if let Ok(Ok(Some((batch, _)))) = r {
                total += batch.len();
            }
            tries += 1;
        }
        handle.await.unwrap();
        assert_eq!(total, 10);
    }

    /// The incremental row counter must always agree with a whole-queue sum.
    /// Sampling holds the queue's read lock, which excludes the writers (the
    /// counter is only mutated under the write lock), so every sample is a
    /// consistent cut of both values.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_memory_buffer_row_count_matches_queue_sum_under_stress() {
        let buf = Arc::new(
            MemoryBuffer::new(MemoryBufferConfig {
                capacity: 32,
                timeout: time::Duration::from_millis(2),
            })
            .unwrap(),
        );

        const WRITERS: usize = 4;
        const WRITES: usize = 60;
        let expected_total: usize = (0..WRITERS)
            .map(|w| (0..WRITES).map(|i| (i + w) % 3 + 1).sum::<usize>())
            .sum();

        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let buf = buf.clone();
                tokio::spawn(async move {
                    for i in 0..WRITES {
                        let rows = (i + w) % 3 + 1;
                        let payloads: Vec<Vec<u8>> = (0..rows)
                            .map(|r| format!("w{w}-{i}-{r}").into_bytes())
                            .collect();
                        buf.write(
                            Arc::new(MessageBatch::new_binary(payloads).unwrap()),
                            Arc::new(NoopAck),
                        )
                        .await
                        .unwrap();
                    }
                })
            })
            .collect();

        let sampler_buf = buf.clone();
        let sampler = tokio::spawn(async move {
            let deadline = std::time::Instant::now() + time::Duration::from_millis(400);
            let mut samples = 0usize;
            while std::time::Instant::now() < deadline {
                let queue = sampler_buf.queue.read().await;
                let sum: usize = queue.iter().map(|(msg, _)| msg.len()).sum();
                let counted = sampler_buf
                    .total_rows
                    .load(std::sync::atomic::Ordering::Relaxed);
                assert_eq!(
                    sum, counted,
                    "incremental row counter diverged from the queue sum mid-flight"
                );
                samples += 1;
            }
            samples
        });

        let reader_buf = buf.clone();
        let reader = tokio::spawn(async move {
            let mut total = 0usize;
            while total < expected_total {
                match reader_buf.read().await {
                    Ok(Some((batch, _))) => total += batch.len(),
                    Ok(None) => break,
                    Err(_) => break,
                }
            }
            total
        });

        for writer in writers {
            writer.await.unwrap();
        }
        let read_total = tokio::time::timeout(time::Duration::from_secs(10), reader)
            .await
            .unwrap()
            .unwrap();
        sampler.abort();
        assert_eq!(read_total, expected_total);

        // Quiescent: everything drained, so the counter is back to zero and
        // agrees with the (empty) queue.
        {
            let queue = buf.queue.read().await;
            let sum: usize = queue.iter().map(|(msg, _)| msg.len()).sum();
            assert_eq!(sum, 0);
            assert_eq!(buf.total_rows.load(std::sync::atomic::Ordering::Relaxed), 0);
        }
    }
}
