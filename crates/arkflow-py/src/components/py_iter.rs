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
//! at any await point. The pull runs on ONE dedicated background thread that
//! exclusively owns the Python iterator (no Rust lock is held across the
//! `__next__` call, so a generator that sleeps — releasing the GIL — can
//! never wedge another pull against the iterator mutex). Pulled batches land
//! in a capacity-1 `flume` channel; `recv_async` is cancellation-safe, so a
//! dropped `read()` loses nothing: the batch stays queued and the next
//! `read()` delivers it. The old design spawned a fresh `spawn_blocking` per
//! empty buffer; two overlapping pulls could both write the single shared
//! slot and the later write clobbered the earlier one — silently dropping
//! rows.
//!
//! Durability: a Python iterator has no durable offsets — the source acks
//! with `NoopAck` per batch. Persistence comes from the *durable* sources
//! (kafka/…), not from `from_iter`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arkflow_core::component::ComponentMetadata;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatch, MessageBatchRef};
use async_trait::async_trait;
use flume::SendTimeoutError;
use pyo3::prelude::*;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::arrow_bridge::convert_item;

/// One pulled batch (or terminal outcome) delivered to `read()`.
type PullOutcome = Result<(MessageBatch, Arc<dyn Ack>), Error>;

/// How long a pull-thread send waits on the bounded channel before it
/// re-checks the cancellation token: a consumer that stopped reading
/// (cancelled `read()`, torn-down pipeline) must not pin the thread forever.
const SEND_POLL: Duration = Duration::from_millis(100);

/// The live pull worker: its cancellation token and the receiving half of
/// the capacity-1 channel the pull thread feeds.
struct WorkerHandle {
    stop: CancellationToken,
    receiver: flume::Receiver<PullOutcome>,
}

/// Shared pull state between the component and its single worker thread.
struct PullState {
    /// The `_py_handle` bound at config time.
    handle_id: u64,
    /// The current worker, installed at `connect`. A reconnect cancels the
    /// previous worker first so no thread outlives its input.
    worker: Mutex<Option<WorkerHandle>>,
}

pub(crate) struct PyIterInput {
    state: Arc<PullState>,
}

pub(crate) struct PyIterInputBuilder;

/// The pull thread's body: it exclusively owns the iterator and feeds one
/// batch at a time into the bounded channel. No Rust lock is ever held
/// while calling into Python.
fn pull_loop(iterator: Py<PyAny>, sender: flume::Sender<PullOutcome>, stop: CancellationToken) {
    loop {
        if stop.is_cancelled() {
            break;
        }
        let outcome: Result<Option<MessageBatch>, Error> =
            Python::attach(|py| match iterator.bind(py).call_method0("__next__") {
                Ok(item) => convert_item(py, &item)
                    .map(|batch| Some(MessageBatch::new_arrow(batch)))
                    .map_err(|error| {
                        Error::Process(format!("py_iter: converting item failed: {error}"))
                    }),
                Err(stop_iteration)
                    if stop_iteration.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) =>
                {
                    Ok(None)
                }
                Err(py_error) => Err(Error::Process(format!(
                    "py_iter: iterator raised: {py_error}"
                ))),
            });
        match outcome {
            Ok(Some(batch)) => {
                // Bounded send with a cancellation-aware wait: the thread
                // stays interruptible while the channel is full, and the
                // value is recycled by the timeout error (no clone).
                let mut delivery: PullOutcome = Ok((batch, Arc::new(NoopAck) as Arc<dyn Ack>));
                loop {
                    if stop.is_cancelled() {
                        return;
                    }
                    match sender.send_timeout(delivery, SEND_POLL) {
                        Ok(()) => break,
                        Err(SendTimeoutError::Timeout(returned)) => delivery = returned,
                        Err(SendTimeoutError::Disconnected(returned)) => {
                            drop(returned);
                            return;
                        }
                    }
                }
            }
            Ok(None) => {
                let _ = sender.send(Err(Error::EOF));
                break;
            }
            Err(error) => {
                let _ = sender.send(Err(error));
                break;
            }
        }
    }
}

#[async_trait]
impl Input for PyIterInput {
    async fn connect(&self) -> Result<(), Error> {
        // Take the iterator out of the registry: the pipeline owns it now.
        // The ORIGINAL container object is stored by the SDK (`from_iter`
        // binds the container, not a one-shot iterator): take a FRESH
        // iterator per connect so every execution restarts lists/tuples
        // from the beginning, while a one-shot generator — whose `__iter__`
        // returns itself — naturally exhausts on its second run.
        let container = crate::handle_get(self.state.handle_id()).ok_or_else(|| {
            Error::Config(
                "py_iter: the bound Python iterator handle is gone (was the Pipeline dropped?)"
                    .to_string(),
            )
        })?;
        let iterator = Python::attach(|py| {
            container
                .bind(py)
                .call_method0("__iter__")
                .map(|bound| bound.unbind())
                .map_err(|error| {
                    Error::Process(format!("py_iter: iter(container) failed: {error}"))
                })
        })?;
        let mut worker = self
            .state
            .worker
            .lock()
            .expect("py_iter worker mutex poisoned");
        // A reconnect must not leak the previous pull thread.
        if let Some(previous) = worker.take() {
            previous.stop.cancel();
        }
        let (sender, receiver) = flume::bounded::<PullOutcome>(1);
        let stop = CancellationToken::new();
        let thread_stop = stop.clone();
        std::thread::Builder::new()
            .name("arkflow-py-iter".into())
            .spawn(move || pull_loop(iterator, sender, thread_stop))
            .map_err(|error| {
                Error::Process(format!("py_iter: spawning pull thread failed: {error}"))
            })?;
        *worker = Some(WorkerHandle { stop, receiver });
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        let receiver = {
            let worker = self
                .state
                .worker
                .lock()
                .expect("py_iter worker mutex poisoned");
            let Some(worker) = worker.as_ref() else {
                return Err(Error::Config(
                    "py_iter: read() before connect()".to_string(),
                ));
            };
            worker.receiver.clone()
        };
        // Cancellation-safe: a dropped read leaves the delivery queued for
        // the next one.
        match receiver.recv_async().await {
            Ok(Ok((batch, ack))) => Ok((Arc::new(batch) as MessageBatchRef, ack)),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(Error::EOF),
        }
    }

    async fn close(&self) -> Result<(), Error> {
        let mut worker = self
            .state
            .worker
            .lock()
            .expect("py_iter worker mutex poisoned");
        if let Some(previous) = worker.take() {
            previous.stop.cancel();
            // Dropping the receiver disconnects the channel; the pull
            // thread's next bounded-send poll observes it and exits,
            // releasing the iterator back to the Python GC.
            drop(previous.receiver);
        }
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
        let handle_id = handle_id_from_config(config, "py_iter")?;
        Ok(Arc::new(PyIterInput {
            state: Arc::new(PullState {
                worker: Mutex::new(None),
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
