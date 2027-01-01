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

//! Memory input component
//!
//! Read data from an in-memory message queue

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio::sync::Mutex;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};

/// Memory input configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryInputConfig {
    /// Initial message for the memory queue
    pub messages: Option<Vec<String>>,
}

/// Memory input component
pub struct MemoryInput {
    input_name: Option<String>,
    queue: Arc<Mutex<VecDeque<MessageBatch>>>,
    connected: AtomicBool,
    codec: Option<Arc<dyn Codec>>,
}

/// Decode one initial message from a SYNC constructor.
///
/// - inside a multi-thread runtime: `block_in_place` keeps the runtime
///   driving the decode;
/// - inside a current-thread runtime: blocking would deadlock the only
///   worker — fail with a configuration error instead of panicking;
/// - outside any runtime: a temporary current-thread runtime decodes it;
/// - on wasm (no tokio runtime at all): a plain executor poll, which is
///   exact for the wasm-safe codecs (they never actually await).
fn decode_initial_message(codec: &Arc<dyn Codec>, payload: Vec<u8>) -> Result<MessageBatch, Error> {
    #[cfg(target_family = "wasm")]
    {
        // No tokio runtime exists in the wasm sandbox; the wasm-safe codecs
        // never actually await, so a plain executor poll suffices.
        return futures::executor::block_on(codec.decode(vec![payload]));
    }
    #[cfg(not(target_family = "wasm"))]
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                tokio::task::block_in_place(|| handle.block_on(codec.decode(vec![payload])))
            } else {
                Err(Error::Config(
                    "memory input cannot decode initial messages inside a current-thread \
                     runtime; build it outside the async context or omit the codec"
                        .into(),
                ))
            }
        }
        Err(_) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| {
                    Error::Config(format!("memory input decode runtime build failed: {e}"))
                })?;
            runtime.block_on(codec.decode(vec![payload]))
        }
    }
}

impl MemoryInput {
    /// Create a new memory input component
    pub fn new(
        name: Option<&str>,
        config: MemoryInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        let mut queue = VecDeque::new();

        // If there is an initial message in the configuration, it is added to the queue
        if let Some(messages) = &config.messages {
            for msg_str in messages {
                // Apply codec if configured
                let msg_batch = if let Some(c) = &codec {
                    // Codec decode is async; `new()` is sync (called from
                    // `InputBuilder::build`). `block_in_place` only exists
                    // on a multi-thread runtime and `Handle::current()` PANICS
                    // with no runtime — the old code did both
                    // unconditionally. Pick the safe path per context.
                    decode_initial_message(c, msg_str.as_bytes().to_vec())?
                } else {
                    MessageBatch::from_string(msg_str)?
                };
                queue.push_back(msg_batch);
            }
        }

        Ok(Self {
            input_name: name.map(str::to_string),
            queue: Arc::new(Mutex::new(queue)),
            connected: AtomicBool::new(false),
            codec,
        })
    }

    /// Add a message to the memory input
    pub async fn push(&self, msg: MessageBatch) -> Result<(), Error> {
        let mut queue = self.queue.lock().await;
        queue.push_back(msg);
        Ok(())
    }

    /// Add raw bytes to the memory input (codec will be applied if configured)
    pub async fn push_bytes(&self, data: Vec<u8>) -> Result<(), Error> {
        let msg_batch =
            crate::input::codec_helper::apply_codec_to_payload(&data, &self.codec).await?;
        let mut queue = self.queue.lock().await;
        queue.push_back(msg_batch);
        Ok(())
    }
}

#[async_trait]
impl Input for MemoryInput {
    async fn connect(&self) -> Result<(), Error> {
        self.connected
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        if !self.connected.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::Connection("The input is not connected".to_string()));
        }

        // Try to get a message from the queue
        let msg_option;
        {
            let mut queue = self.queue.lock().await;
            msg_option = queue.pop_front();
        }

        if let Some(mut msg) = msg_option {
            msg.set_input_name(self.input_name.clone());

            Ok((Arc::new(msg), Arc::new(NoopAck)))
        } else {
            Err(Error::EOF)
        }
    }

    async fn close(&self) -> Result<(), Error> {
        self.connected
            .store(false, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

pub(crate) struct MemoryInputBuilder;
impl InputBuilder for MemoryInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let config: MemoryInputConfig = match config {
            None => MemoryInputConfig { messages: None },
            Some(_) => parse_config(config, "Memory input")?,
        };
        Ok(Arc::new(MemoryInput::new(name, config, codec)?))
    }
}

pub fn init() -> Result<(), Error> {
    register_input_builder("memory", Arc::new(MemoryInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "memory",
        "In-memory input queue seeded with an initial list of messages. Primarily for tests and demos.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "messages": {"type": "array", "items": {"type": "string"}, "description": "Initial messages to enqueue."}
            }
        }),
    ).with_optional().with_example(serde_json::json!({
        "messages": ["hello", "world"]
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::DEFAULT_BINARY_VALUE_FIELD;

    #[tokio::test]
    async fn builder_accepts_omitted_config_as_an_empty_queue() {
        let resource = Resource {
            temporary: Default::default(),
            input_names: Default::default(),
        };
        let input = MemoryInputBuilder
            .build(None, &None, None, &resource)
            .unwrap();
        input.connect().await.unwrap();
        assert!(matches!(input.read().await, Err(Error::EOF)));

        let invalid = Some(serde_json::json!({"messages": 7}));
        assert!(matches!(
            MemoryInputBuilder.build(None, &invalid, None, &resource),
            Err(Error::Config(_))
        ));
    }

    #[tokio::test]
    async fn test_memory_input_connect() {
        let config = MemoryInputConfig { messages: None };
        let input = MemoryInput::new(None, config, None).unwrap();
        assert!(input.connect().await.is_ok());
        assert!(input.connected.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_memory_input_read() {
        let config = MemoryInputConfig {
            messages: Some(vec!["test message".to_string()]),
        };
        let input = MemoryInput::new(None, config, None).unwrap();
        input.connect().await.unwrap();

        let (msg, ack) = input.read().await.unwrap();
        let result = msg.to_binary(DEFAULT_BINARY_VALUE_FIELD).unwrap();
        assert_eq!(
            String::from_utf8_lossy(result.first().unwrap()),
            "test message"
        );
        let _ = ack.ack().await;
    }

    #[tokio::test]
    async fn test_memory_input_read_not_connected() {
        let config = MemoryInputConfig { messages: None };
        let input = MemoryInput::new(None, config, None).unwrap();

        let result = input.read().await;
        assert!(result.is_err());
        if let Err(Error::Connection(err)) = result {
            assert_eq!(err, "The input is not connected");
        } else {
            panic!("Expected connection error");
        }
    }

    #[tokio::test]
    async fn test_memory_input_close() {
        let config = MemoryInputConfig { messages: None };
        let input = MemoryInput::new(None, config, None).unwrap();
        input.connect().await.unwrap();
        assert!(input.close().await.is_ok());
        assert!(!input.connected.load(std::sync::atomic::Ordering::SeqCst));
    }
}
