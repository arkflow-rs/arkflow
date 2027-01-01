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

//! Session Window Buffer Implementation
//!
//! This module implements a session window buffer that groups messages into sessions
//! based on a configurable gap duration. Messages are considered part of the same session
//! if they arrive within the gap duration of each other. When the gap duration elapses
//! without new messages, the session is closed and all accumulated messages are emitted.

use crate::buffer::join::JoinConfig;
use crate::buffer::window::BaseWindow;
use crate::time::deserialize_duration;
use arkflow_core::buffer::{register_buffer_builder, Buffer, BufferBuilder};
use arkflow_core::component::{register_buffer_metadata, ComponentMetadata};
use arkflow_core::input::Ack;
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Configuration for the session window buffer
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SessionWindowConfig {
    /// The maximum time gap between messages in a session
    /// If no new messages arrive within this duration, the session is considered complete
    #[serde(deserialize_with = "deserialize_duration")]
    gap: time::Duration,
    /// Optional join configuration for SQL join operations on message batches
    /// When specified, allows joining multiple message sources using SQL queries
    join: Option<JoinConfig>,
}

struct Session {
    last_write: Instant,
    batches: Vec<(MessageBatchRef, Arc<dyn Ack>)>,
}

/// Session window buffer implementation
/// Groups messages into sessions based on timing gaps between messages
struct SessionWindow {
    /// Configuration parameters for the session window
    config: SessionWindowConfig,
    base_window: BaseWindow,
    /// Notification mechanism for signaling between threads
    notify: Arc<Notify>,
    /// Token for cancellation of background tasks
    close: CancellationToken,
    /// Arrival-time boundaries are recorded even when the downstream reader is busy.
    sessions: Mutex<VecDeque<Session>>,
    /// Only one reader may stage or retry a session in the shared merge queue.
    reader: Mutex<()>,
}

impl SessionWindow {
    /// Creates a new session window buffer with the given configuration
    ///
    /// # Arguments
    /// * `config` - Configuration parameters for the session window
    ///
    /// # Returns
    /// * `Result<Self, Error>` - A new session window instance or an error
    fn new(config: SessionWindowConfig, resource: &Resource) -> Result<Self, Error> {
        let notify = Arc::new(Notify::new());
        let notify_clone = Arc::clone(&notify);
        let gap = config.gap;
        let close = CancellationToken::new();
        let close_clone = close.clone();
        let base_window = BaseWindow::new(
            config.join.clone(),
            notify_clone,
            close_clone,
            gap,
            resource,
        )?;

        Ok(Self {
            close,
            notify,
            config,
            base_window,
            sessions: Mutex::new(VecDeque::new()),
            reader: Mutex::new(()),
        })
    }
}

#[async_trait]
impl Buffer for SessionWindow {
    /// Writes a message batch to the session window buffer
    ///
    /// # Arguments
    /// * `msg` - The message batch to write
    /// * `ack` - The acknowledgment for the message batch
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn write(&self, msg: MessageBatchRef, ack: Arc<dyn Ack>) -> Result<(), Error> {
        let mut sessions = self.sessions.lock().await;
        let now = Instant::now();
        match sessions.back_mut() {
            Some(session) if now - session.last_write < self.config.gap => {
                session.batches.push((msg, ack));
                session.last_write = now;
            }
            _ => sessions.push_back(Session {
                last_write: now,
                batches: vec![(msg, ack)],
            }),
        }
        drop(sessions);
        self.notify.notify_waiters();
        Ok(())
    }

    /// Reads a message batch from the session window buffer
    /// Waits until either the session gap has elapsed or the buffer is closed
    ///
    /// # Returns
    /// * `Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error>` - The merged message batch and combined acknowledgment,
    ///   or None if the buffer is closed and empty
    async fn read(&self) -> Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error> {
        let _reader = self.reader.lock().await;
        // process_window restores failed/cancelled merges here; retry that same
        // session before staging another one.
        if !self.base_window.queue_is_empty().await {
            return self.base_window.process_window().await;
        }
        loop {
            // Subscribe before checking the queue so writes or close cannot be missed.
            let notified = self.notify.notified();
            {
                let mut sessions = self.sessions.lock().await;
                if let Some(first) = sessions.front() {
                    if sessions.len() > 1
                        || first.last_write.elapsed() >= self.config.gap
                        || self.close.is_cancelled()
                    {
                        let session = sessions.pop_front().expect("front was present");
                        for (msg, ack) in session.batches {
                            self.base_window.enqueue(msg, ack);
                        }
                        break;
                    }
                } else if self.close.is_cancelled() {
                    return Ok(None);
                }
            }
            tokio::select! {
                _ = notified => {}
                _ = self.close.cancelled() => {}
            }
        }
        self.base_window.process_window().await
    }

    /// Flushes the buffer by cancelling the background task and notifying waiters
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn flush(&self) -> Result<(), Error> {
        self.base_window.flush().await
    }

    /// Closes the buffer by cancelling the background task
    ///
    /// # Returns
    /// * `Result<(), Error>` - Success or an error
    async fn close(&self) -> Result<(), Error> {
        self.base_window.close().await
    }
}

struct SessionWindowBuilder;

impl BufferBuilder for SessionWindowBuilder {
    /// Builds a session window buffer from the provided configuration
    ///
    /// # Arguments
    /// * `config` - JSON configuration for the session window
    ///
    /// # Returns
    /// * `Result<Arc<dyn Buffer>, Error>` - A new session window buffer instance or an error
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        resource: &Resource,
    ) -> Result<Arc<dyn Buffer>, Error> {
        if config.is_none() {
            return Err(Error::Config(
                "Session window configuration is missing".to_string(),
            ));
        }

        let config: SessionWindowConfig = serde_json::from_value(config.clone().unwrap())?;
        Ok(Arc::new(SessionWindow::new(config, resource)?))
    }
}

/// Initializes the session window buffer by registering its builder
///
/// # Returns
/// * `Result<(), Error>` - Success or an error
pub fn init() -> Result<(), Error> {
    register_buffer_builder("session_window", Arc::new(SessionWindowBuilder))?;
    register_buffer_metadata(ComponentMetadata::with_schema(
        "session_window",
        "Groups messages into sessions based on a maximum gap between messages.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "gap": {"type": "string", "description": "Maximum idle time before a session is closed (humantime)."},
                "join": {
                    "type": "object",
                    "description": "Optional SQL join across input sources.",
                    "properties": {
                        "query": {"type": "string"},
                        "value_field": {"type": "string"},
                        "codec": {"type": "object"},
                        "thread_num": {"type": "integer", "minimum": 1}
                    },
                    "required": ["query", "codec"]
                }
            },
            "required": ["gap"]
        }),
    ).with_example(serde_json::json!({"gap": "30s"})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::input::NoopAck;
    use arkflow_core::MessageBatch;

    fn create_test_resource() -> Resource {
        Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn test_session_window_config_deserialization() {
        let config_json = serde_json::json!({
            "gap": "1s"
        });

        let config: SessionWindowConfig = serde_json::from_value(config_json).unwrap();
        assert_eq!(config.gap, time::Duration::from_secs(1));
        assert!(config.join.is_none());
    }

    #[tokio::test]
    async fn test_session_window_config_with_join() {
        let config_json = serde_json::json!({
            "gap": "500ms",
            "join": {
                "query": "SELECT * FROM flow",
                "codec": {
                    "type": "json"
                }
            }
        });

        let config: SessionWindowConfig = serde_json::from_value(config_json).unwrap();
        assert_eq!(config.gap, time::Duration::from_millis(500));
        assert!(config.join.is_some());
    }

    #[tokio::test]
    async fn test_session_window_basic() {
        let buf = SessionWindow::new(
            SessionWindowConfig {
                gap: time::Duration::from_millis(100),
                join: None,
            },
            &create_test_resource(),
        )
        .unwrap();

        let msg = Arc::new(MessageBatch::new_binary(vec![b"test".to_vec()]).unwrap());
        buf.write(msg, Arc::new(NoopAck)).await.unwrap();

        // Wait for gap to elapse
        tokio::time::sleep(time::Duration::from_millis(150)).await;

        let result = buf.read().await;
        assert!(result.is_ok());
        let batch = result.unwrap();
        assert!(batch.is_some());
    }

    #[tokio::test]
    async fn test_session_window_multiple_messages() {
        let buf = SessionWindow::new(
            SessionWindowConfig {
                gap: time::Duration::from_millis(200),
                join: None,
            },
            &create_test_resource(),
        )
        .unwrap();

        // Send multiple messages within the gap
        for i in 0..5 {
            let msg =
                Arc::new(MessageBatch::new_binary(vec![format!("msg{}", i).into_bytes()]).unwrap());
            buf.write(msg, Arc::new(NoopAck)).await.unwrap();
            tokio::time::sleep(time::Duration::from_millis(50)).await;
        }

        // Wait for gap to elapse
        tokio::time::sleep(time::Duration::from_millis(250)).await;

        let result = buf.read().await;
        assert!(result.is_ok());
        let batch = result.unwrap();
        assert!(batch.is_some());
    }

    #[tokio::test]
    async fn delayed_reader_preserves_completed_session_boundaries() {
        let resource = create_test_resource();
        let config = Some(serde_json::json!({"gap": "5ms"}));
        let buffer = SessionWindowBuilder
            .build(None, &config, &resource)
            .unwrap();
        let write = |value: u8| Arc::new(MessageBatch::new_binary(vec![vec![value]]).unwrap());
        buffer.write(write(1), Arc::new(NoopAck)).await.unwrap();
        tokio::time::sleep(time::Duration::from_millis(12)).await;
        buffer.write(write(2), Arc::new(NoopAck)).await.unwrap();
        buffer.flush().await.unwrap();
        for value in [1u8, 2u8] {
            let (batch, _) = buffer.read().await.unwrap().expect("session");
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::BinaryArray>()
                .unwrap();
            assert_eq!(batch.num_rows(), 1, "one batch per session");
            assert_eq!(values.value(0), &[value]);
        }
        assert!(buffer.read().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_session_window_multiple_sessions() {
        let buf = Arc::new(
            SessionWindow::new(
                SessionWindowConfig {
                    gap: time::Duration::from_millis(100),
                    join: None,
                },
                &create_test_resource(),
            )
            .unwrap(),
        );

        // First session
        let msg1 = Arc::new(MessageBatch::new_binary(vec![b"session1-msg1".to_vec()]).unwrap());
        buf.write(msg1, Arc::new(NoopAck)).await.unwrap();
        tokio::time::sleep(time::Duration::from_millis(50)).await;

        let msg2 = Arc::new(MessageBatch::new_binary(vec![b"session1-msg2".to_vec()]).unwrap());
        buf.write(msg2, Arc::new(NoopAck)).await.unwrap();

        // Wait for first session to close
        tokio::time::sleep(time::Duration::from_millis(150)).await;

        let result1 = buf.read().await;
        assert!(result1.is_ok());
        let batch1 = result1.unwrap();
        assert!(batch1.is_some());

        // Second session
        tokio::time::sleep(time::Duration::from_millis(50)).await;
        let msg3 = Arc::new(MessageBatch::new_binary(vec![b"session2-msg1".to_vec()]).unwrap());
        buf.write(msg3, Arc::new(NoopAck)).await.unwrap();

        // Wait for second session to close
        tokio::time::sleep(time::Duration::from_millis(150)).await;

        let result2 = buf.read().await;
        assert!(result2.is_ok());
        let batch2 = result2.unwrap();
        assert!(batch2.is_some());
    }

    #[tokio::test]
    async fn test_session_window_close() {
        let buf = SessionWindow::new(
            SessionWindowConfig {
                gap: time::Duration::from_secs(10),
                join: None,
            },
            &create_test_resource(),
        )
        .unwrap();

        let msg = Arc::new(MessageBatch::new_binary(vec![b"test".to_vec()]).unwrap());
        buf.write(msg, Arc::new(NoopAck)).await.unwrap();

        buf.close().await.unwrap();

        let result = buf.read().await;
        assert!(result.is_ok());
        // After close, should return None when queue is empty
        // or Some if there were pending messages
    }

    #[tokio::test]
    async fn test_session_window_flush() {
        let buf = SessionWindow::new(
            SessionWindowConfig {
                gap: time::Duration::from_secs(10),
                join: None,
            },
            &create_test_resource(),
        )
        .unwrap();

        let msg = Arc::new(MessageBatch::new_binary(vec![b"flush-test".to_vec()]).unwrap());
        buf.write(msg, Arc::new(NoopAck)).await.unwrap();

        buf.flush().await.unwrap();

        // After flush, should be able to read the pending message
        let result = tokio::time::timeout(time::Duration::from_millis(100), buf.read()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_session_window_builder_with_valid_config() {
        let builder = SessionWindowBuilder;
        let config_json = serde_json::json!({
            "gap": "1s"
        });

        let result = builder.build(
            Some("test-buffer"),
            &Some(config_json),
            &create_test_resource(),
        );

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_session_window_builder_with_invalid_config() {
        let builder = SessionWindowBuilder;
        let config_json = serde_json::json!({
            "gap": "invalid"
        });

        let result = builder.build(
            Some("test-buffer"),
            &Some(config_json),
            &create_test_resource(),
        );

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_session_window_builder_without_config() {
        let builder = SessionWindowBuilder;
        let result = builder.build(Some("test-buffer"), &None, &create_test_resource());

        assert!(result.is_err());
    }
}
