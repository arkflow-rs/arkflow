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

//! `py_collect` — SDK-internal output forwarding batches to Python through a
//! bounded flume channel (design D2/D4/D14). Registered only when the native
//! module loads.
//!
//! Delivery semantics (D14, sampling): the output acks its input when a
//! batch is **enqueued** — the bounded channel capacity is the delivery
//! window. Abandoning a bounded run does not rewind offsets/state; only
//! `run()` to a real sink carries end-to-end delivery semantics.
//!
//! Backpressure: the channel is the standard bounded flume (1024) — a slow
//! Python consumer blocks the pipeline instead of buffering unboundedly.

use std::sync::Arc;

use arkflow_core::codec::Codec;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatchRef};
use async_trait::async_trait;
use flume::Sender;
use serde_json::Value;

pub(crate) struct PyCollectOutput {
    sender: Sender<MessageBatchRef>,
}

pub(crate) struct PyCollectOutputBuilder;

#[async_trait]
impl Output for PyCollectOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        // Ack-on-enqueue (D14): Ok once the batch sits in the bounded
        // channel. A full channel awaits here — that IS the backpressure,
        // and the ASYNC send stays cancellable: a consumer that stopped
        // reading (dropped receiver) disconnects the channel and fails this
        // write instead of pinning the pipeline forever on a sync send no
        // token can interrupt.
        self.sender
            .send_async(msg)
            .await
            .map_err(|_| Error::Disconnection)
    }

    async fn close(&self) -> Result<(), Error> {
        // Dropping the sender closes the channel: the Python side sees EOS.
        Ok(())
    }
}

/// Extract and consume the `_rust_handle` binding (the flume sender the
/// execution primitive registered).
fn sender_from_config(config: &Option<Value>) -> Result<Sender<MessageBatchRef>, Error> {
    let id = match config {
        Some(Value::Object(map)) => match map.get("_rust_handle") {
            Some(Value::Number(number)) => number
                .as_u64()
                .ok_or_else(|| Error::Config("py_collect: invalid _rust_handle".to_string()))?,
            _ => return Err(Error::Config(
                "py_collect: missing `_rust_handle` (the SDK binds the batch channel through it)"
                    .to_string(),
            )),
        },
        _ => {
            return Err(Error::Config(
                "py_collect: SDK-internal config object required".to_string(),
            ))
        }
    };
    let object = crate::rust_get(id).ok_or_else(|| {
        Error::Config(
            "py_collect: the bound channel handle is gone (was the Pipeline dropped?)".to_string(),
        )
    })?;
    object
        .downcast::<Sender<MessageBatchRef>>()
        .map(|sender| (*sender).clone())
        .map_err(|_| Error::Config("py_collect: bound object is not a batch channel".to_string()))
}

#[async_trait]
impl OutputBuilder for PyCollectOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        let sender = sender_from_config(config)?;
        Ok(Arc::new(PyCollectOutput { sender }))
    }
}

pub(crate) fn register() -> Result<(), Error> {
    register_output_builder("py_collect", Arc::new(PyCollectOutputBuilder))?;
    arkflow_core::component::register_output_metadata(
        arkflow_core::component::ComponentMetadata::with_schema(
            "py_collect",
            "SDK-internal output forwarding batches to Python over a bounded channel",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "_rust_handle": {"type": "integer", "description": "SDK-internal handle to the batch channel"}
                },
                "required": ["_rust_handle"]
            }),
        ),
    )?;
    Ok(())
}
