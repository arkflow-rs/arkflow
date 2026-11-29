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

//! `py_iter` — SDK-internal input sourcing batches from a Python iterable
//! (design D2/D16). Registered only when the native module loads.
//!
//! Cancellation safety: `read()` may be dropped by the engine's select loop
//! at any await point. Pulling from a Python iterator is a blocking,
//! GIL-holding call — it runs on `spawn_blocking`, and the pulled batch is
//! parked in the shared buffer *before* the blocking task completes, so a
//! dropped `read()` never loses a claimed delivery (the next `read()` picks
//! the buffered batch up first).
//!
//! Durability: a Python iterator has no durable offsets — the source acks
//! with `NoopAck` per batch. Persistence comes from the *durable* sources
//! (kafka/…), not from `from_iter`.

use std::sync::{Arc, Mutex};

use arkflow_core::component::ComponentMetadata;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatch, MessageBatchRef};
use async_trait::async_trait;
use pyo3::prelude::*;
use serde_json::Value;

use crate::arrow_bridge::convert_item;
use crate::runtime;

/// One pulled batch (or terminal outcome) parked in the cancellation buffer.
type PullOutcome = Result<(MessageBatch, Arc<dyn Ack>), Error>;

/// Shared pull state between the component and its blocking tasks.
struct PullState {
    /// The `_py_handle` bound at config time.
    handle_id: u64,
    /// The Python iterator, taken from the handle registry at `connect`.
    iterator: Mutex<Option<Py<PyAny>>>,
    /// Cancellation-safety buffer: the batch pulled by an in-flight (or
    /// already-completed) blocking task that no `read()` has consumed yet.
    buffer: Mutex<Option<PullOutcome>>,
    /// Set once the iterator signalled StopIteration.
    eos: Mutex<bool>,
}

pub(crate) struct PyIterInput {
    state: Arc<PullState>,
}

pub(crate) struct PyIterInputBuilder;

#[async_trait]
impl Input for PyIterInput {
    async fn connect(&self) -> Result<(), Error> {
        // Take the iterator out of the registry: the pipeline owns it now.
        let iterator = crate::handle_get(self.state.handle_id()).ok_or_else(|| {
            Error::Config(
                "py_iter: the bound Python iterator handle is gone (was the Pipeline dropped?)"
                    .to_string(),
            )
        })?;
        *self
            .state
            .iterator
            .lock()
            .expect("py_iter iterator mutex poisoned") = Some(iterator);
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        // 1. Serve a buffered (already-claimed) batch first.
        {
            let mut buffer = self
                .state
                .buffer
                .lock()
                .expect("py_iter buffer mutex poisoned");
            if let Some(ready) = buffer.take() {
                return ready.map(|(batch, ack)| (Arc::new(batch) as MessageBatchRef, ack));
            }
            if *self.state.eos.lock().expect("py_iter eos mutex poisoned") {
                return Err(Error::EOF);
            }
        }
        // 2. Pull the next item off the GIL on a blocking thread, parking the
        //    result in the buffer before returning so cancellation stays safe.
        let state = self.state.clone();
        runtime::shared()
            .spawn_blocking(move || {
                let outcome = Python::attach(|py| {
                    let iterator_guard = state
                        .iterator
                        .lock()
                        .expect("py_iter iterator mutex poisoned");
                    let Some(iterator) = iterator_guard.as_ref() else {
                        return Err(Error::Config(
                            "py_iter: read() before connect()".to_string(),
                        ));
                    };
                    let outcome: Result<Option<MessageBatch>, Error> = match iterator
                        .bind(py)
                        .call_method0("__next__")
                    {
                        Ok(item) => {
                            let batch = convert_item(py, &item).map_err(|error| {
                                Error::Process(format!("py_iter: converting item failed: {error}"))
                            })?;
                            Ok(Some(MessageBatch::new_arrow(batch)))
                        }
                        Err(stop)
                            if stop.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) =>
                        {
                            Ok(None)
                        }
                        Err(py_error) => Err(Error::Process(format!(
                            "py_iter: iterator raised: {py_error}"
                        ))),
                    };
                    outcome
                });
                let mut buffer = state.buffer.lock().expect("py_iter buffer mutex poisoned");
                match outcome {
                    Ok(Some(batch)) => {
                        *buffer = Some(Ok((batch, Arc::new(NoopAck))));
                    }
                    Ok(None) => {
                        *state.eos.lock().expect("py_iter eos mutex poisoned") = true;
                        *buffer = Some(Err(Error::EOF));
                    }
                    Err(error) => {
                        *buffer = Some(Err(error));
                    }
                }
            })
            .await
            .map_err(|error| Error::Process(format!("py_iter: pull task failed: {error}")))?;
        // The buffer now holds the outcome.
        let mut buffer = self
            .state
            .buffer
            .lock()
            .expect("py_iter buffer mutex poisoned");
        match buffer.take() {
            Some(ready) => ready.map(|(batch, ack)| (Arc::new(batch) as MessageBatchRef, ack)),
            None => Err(Error::Process(
                "py_iter: pull task finished without producing a result".to_string(),
            )),
        }
    }

    async fn close(&self) -> Result<(), Error> {
        // Drop the iterator reference; Python GC reclaims it.
        *self
            .state
            .iterator
            .lock()
            .expect("py_iter iterator mutex poisoned") = None;
        Ok(())
    }
}

impl PullState {
    fn handle_id(&self) -> u64 {
        self.handle_id
    }
}

#[async_trait]
impl InputBuilder for PyIterInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        eprintln!("py_iter build config = {:?}", config);
        let handle_id = handle_id_from_config(config, "py_iter")?;
        Ok(Arc::new(PyIterInput {
            state: Arc::new(PullState {
                iterator: Mutex::new(None),
                buffer: Mutex::new(None),
                eos: Mutex::new(false),
                handle_id,
            }),
        }))
    }
}

/// Extract and consume the `_py_handle` binding from a component config.
pub(crate) fn handle_id_from_config(config: &Option<Value>, component: &str) -> Result<u64, Error> {
    match config {
        Some(Value::Object(map)) => match map.get("_py_handle") {
            Some(Value::Number(number)) => number
                .as_u64()
                .ok_or_else(|| Error::Config(format!("{component}: invalid _py_handle"))),
            _ => Err(Error::Config(format!(
                "{component}: missing `_py_handle` (the SDK binds Python objects through it)"
            ))),
        },
        _ => Err(Error::Config(format!(
            "{component}: SDK-internal config object required"
        ))),
    }
}

pub(crate) fn register() -> Result<(), Error> {
    register_input_builder("py_iter", Arc::new(PyIterInputBuilder))?;
    arkflow_core::component::register_input_metadata(ComponentMetadata::with_schema(
        "py_iter",
        "SDK-internal input sourcing batches from a Python iterable",
        serde_json::json!({
            "type": "object",
            "properties": {
                "_py_handle": {"type": "integer", "description": "SDK-internal handle to the bound Python iterable"}
            },
            "required": ["_py_handle"]
        }),
    ))?;
    Ok(())
}
