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

//! The four execution primitives (design D3–D5, D14/D15) plus the
//! reentrancy guard and signal discipline. Each execution constructs a
//! fresh `Engine` with the D12/D13 builder options set.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arkflow_core::config::EngineConfig;
use arkflow_core::engine::Engine;
use arkflow_core::{Error, MessageBatchRef};
use pyo3::exceptions::{PyKeyboardInterrupt, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use tokio_util::sync::CancellationToken;

use crate::arrow_bridge::PyArrowBatch;
use crate::errors::{config_err_from, raise};
pub(crate) use crate::pipeline::Pipeline;
use crate::runtime;

const SIGNAL_TICK: Duration = Duration::from_millis(100);

fn ensure_not_reentrant() -> PyResult<()> {
    // Calling an execution primitive from inside a running pipeline (e.g.
    // from a `map_batches` UDF on a runtime worker) would block_on inside an
    // async context — panic or deadlock. Fail deterministically instead.
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(crate::errors::raise(&Error::Process(
            "arkflow execution primitives cannot be reentered from within a running pipeline (a UDF called run/take/collect/iter_batches/start_background)".to_string(),
        )));
    }
    Ok(())
}

/// Check Python signals; `true` means a KeyboardInterrupt is pending.
pub(crate) fn poll_signals() -> bool {
    Python::attach(|py| py.check_signals().is_err())
}

/// Flatten an engine error for the `Ungil` detach boundary while keeping
/// the structured taxonomy: downcast to the concrete enum when possible.
fn flatten_engine_error(error: Box<dyn std::error::Error>) -> Error {
    match error.downcast::<Error>() {
        Ok(structured) => *structured,
        Err(other) => Error::Process(other.to_string()),
    }
}

pub(crate) fn raise_keyboard_interrupt() -> PyErr {
    PyKeyboardInterrupt::new_err("arkflow pipeline interrupted")
}

fn build_engine(config: serde_json::Value) -> PyResult<Engine> {
    let engine_config: EngineConfig = serde_json::from_value(config)
        .map_err(|error| config_err_from(format!("pipeline configuration invalid: {error}")))?;
    Ok(Engine::new(engine_config)
        .with_eos_termination(true)
        .with_signal_watchers(false))
}

/// (channel, channel handle id) for the sampling sink.
fn sampling_channel(pipeline: &Pipeline) -> PyResult<(flume::Receiver<MessageBatchRef>, u64)> {
    let (sender, receiver) = flume::bounded::<MessageBatchRef>(1024);
    let id = crate::rust_insert(Arc::new(sender));
    pipeline.track_rust_handle(id);
    Ok((receiver, id))
}

/// Execution primitives (called from the single `#[pymethods]` block in
/// `pipeline.rs`; pyo3 allows only one impl block per class).
impl Pipeline {
    /// Execute to EOS (or Ctrl-C), blocking the calling thread with the GIL
    /// released. SIGINT triggers graceful cancellation first.
    pub(crate) fn run_impl(&self, py: Python<'_>) -> PyResult<()> {
        ensure_not_reentrant()?;
        let config = self.with_draft(|draft| self.assemble_locked(draft, None))?;
        let engine = build_engine(config)?;
        let token = CancellationToken::new();
        let interrupt = Arc::new(AtomicBool::new(false));
        let interrupt_loop = interrupt.clone();
        // The engine future carries `Box<dyn Error>` (not `Ungil`), so the
        // detach boundary flattens failures to strings; the GIL-side maps
        // them back onto the error hierarchy.
        let outcome: Result<(), String> = py.detach(|| {
            runtime::shared().block_on(async move {
                let engine_fut = engine.run_with_cancellation(token.clone());
                tokio::pin!(engine_fut);
                let mut tick = tokio::time::interval(SIGNAL_TICK);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        result = &mut engine_fut => {
                            return result.map_err(|error| error.to_string());
                        }
                        _ = tick.tick() => {
                            if poll_signals() {
                                interrupt_loop.store(true, Ordering::SeqCst);
                                token.cancel();
                            }
                        }
                    }
                }
            })
        });
        if interrupt.load(Ordering::SeqCst) {
            return Err(raise_keyboard_interrupt());
        }
        outcome.map_err(|message| raise(&Error::Process(format!("pipeline run failed: {message}"))))
    }

    /// Bounded sampling: return up to `n` output batches (design D14 —
    /// sampling semantics, offsets are not rewound).
    pub(crate) fn take_impl(&self, py: Python<'_>, n: usize) -> PyResult<Vec<PyArrowBatch>> {
        ensure_not_reentrant()?;
        let (receiver, token, engine) = self.prepare_sampling()?;
        let interrupt = Arc::new(AtomicBool::new(false));
        let interrupt_loop = interrupt.clone();
        let collected: Result<Vec<PyArrowBatch>, Error> = py.detach(|| {
            runtime::shared().block_on(async move {
                let engine_fut = engine.run_with_cancellation(token.clone());
                tokio::pin!(engine_fut);
                let mut out: Vec<PyArrowBatch> = Vec::with_capacity(n);
                let mut tick = tokio::time::interval(SIGNAL_TICK);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // The engine future panics if awaited after completion, so
                // track whether the settle arm already consumed it.
                let mut engine_done = false;
                loop {
                    if out.len() >= n {
                        break;
                    }
                    tokio::select! {
                        biased;
                        batch = receiver.recv_async() => match batch {
                            Ok(batch) => out.push(PyArrowBatch::from_message(&batch)),
                            Err(_) => break, // channel closed: EOS
                        },
                        result = &mut engine_fut => {
                            // Engine settled; drain whatever already arrived.
                            engine_done = true;
                            if let Err(error) = result {
                                return Err(flatten_engine_error(error));
                            }
                            while let Ok(batch) = receiver.try_recv() {
                                if out.len() < n {
                                    out.push(PyArrowBatch::from_message(&batch));
                                } else {
                                    break;
                                }
                            }
                            break;
                        }
                        _ = tick.tick() => {
                            if poll_signals() {
                                interrupt_loop.store(true, Ordering::SeqCst);
                                token.cancel();
                            }
                        }
                    }
                }
                token.cancel();
                if !engine_done {
                    // Graceful drain — only when the settle arm has not
                    // already completed the future.
                    let _ = (&mut engine_fut).await;
                }
                Ok(out)
            })
        });
        let batches = collected.map_err(|error| raise(&error))?;
        if interrupt.load(Ordering::SeqCst) {
            return Err(raise_keyboard_interrupt());
        }
        Ok(batches)
    }

    /// Bounded sampling for at most `duration` seconds (design D14).
    pub(crate) fn collect_impl(
        &self,
        py: Python<'_>,
        duration: f64,
    ) -> PyResult<Vec<PyArrowBatch>> {
        ensure_not_reentrant()?;
        if duration <= 0.0 {
            return Err(PyValueError::new_err("duration must be positive"));
        }
        let (receiver, token, engine) = self.prepare_sampling()?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(duration);
        let interrupt = Arc::new(AtomicBool::new(false));
        let interrupt_loop = interrupt.clone();
        let collected: Result<Vec<PyArrowBatch>, Error> = py.detach(|| {
            runtime::shared().block_on(async move {
                let engine_fut = engine.run_with_cancellation(token.clone());
                tokio::pin!(engine_fut);
                let mut out: Vec<PyArrowBatch> = Vec::new();
                let mut tick = tokio::time::interval(SIGNAL_TICK);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                // See take_impl: the future must not be awaited twice.
                let mut engine_done = false;
                loop {
                    tokio::select! {
                        batch = receiver.recv_async() => match batch {
                            Ok(batch) => out.push(PyArrowBatch::from_message(&batch)),
                            Err(_) => break,
                        },
                        _ = tokio::time::sleep_until(deadline) => break,
                        result = &mut engine_fut => {
                            engine_done = true;
                            if let Err(error) = result {
                                return Err(flatten_engine_error(error));
                            }
                            while let Ok(batch) = receiver.try_recv() {
                                out.push(PyArrowBatch::from_message(&batch));
                            }
                            break;
                        }
                        _ = tick.tick() => {
                            if poll_signals() {
                                interrupt_loop.store(true, Ordering::SeqCst);
                                token.cancel();
                            }
                        }
                    }
                }
                token.cancel();
                if !engine_done {
                    let _ = (&mut engine_fut).await;
                }
                Ok(out)
            })
        });
        let batches = collected.map_err(|error| raise(&error))?;
        if interrupt.load(Ordering::SeqCst) {
            return Err(raise_keyboard_interrupt());
        }
        Ok(batches)
    }

    /// Lazy batch iterator (bounded prefetch; abandoning it cancels the run).
    pub(crate) fn iter_batches_impl(
        &self,
        _py: Python<'_>,
        include_meta: bool,
    ) -> PyResult<BatchIterator> {
        let _ = include_meta; // projection handled by the sampling sink wrapper (task 6.3)
        ensure_not_reentrant()?;
        let (receiver, token, engine) = self.prepare_sampling()?;
        let finished = Arc::new(AtomicBool::new(false));
        let driver_token = token.clone();
        let thread = std::thread::Builder::new()
            .name("arkflow-pipeline-driver".into())
            .spawn(move || {
                // The engine future is created ON this thread, so its
                // `!Send` error type never has to cross a thread boundary.
                runtime::shared().block_on(async move {
                    let engine_fut = engine.run_with_cancellation(driver_token);
                    tokio::pin!(engine_fut);
                    tokio::select! {
                        result = &mut engine_fut => {
                            if let Err(error) = result {
                                tracing::warn!("arkflow pipeline failed: {error}");
                            }
                        }
                    }
                });
            })
            .map_err(|error| PyRuntimeError::new_err(format!("driver thread failed: {error}")))?;
        Ok(BatchIterator {
            receiver,
            token,
            thread: Arc::new(Mutex::new(Some(thread))),
            finished,
        })
    }

    /// Non-blocking execution returning a controllable handle (design D15:
    /// runs on a dedicated OS thread; Ctrl-C does not reach it — use stop()).
    pub(crate) fn start_background_impl(&self, py: Python<'_>) -> PyResult<PipelineHandle> {
        ensure_not_reentrant()?;
        let _ = py; // the background thread never touches the GIL after setup
        let config = self.with_draft(|draft| self.assemble_locked(draft, None))?;
        let engine = Arc::new(build_engine(config)?);
        let token = CancellationToken::new();
        let driver_token = token.clone();
        let thread_engine = engine.clone();
        let thread = std::thread::Builder::new()
            .name("arkflow-pipeline-background".into())
            .spawn(move || {
                runtime::shared().block_on(async move {
                    let engine_fut = thread_engine.run_with_cancellation(driver_token.clone());
                    tokio::pin!(engine_fut);
                    let _ = (&mut engine_fut).await;
                });
            })
            .map_err(|error| {
                PyRuntimeError::new_err(format!("background thread failed: {error}"))
            })?;
        let handle_token = token.clone();
        let hook = Arc::new(move || {
            handle_token.cancel();
        });
        let hook_id = crate::pipelines::register_stop_hook(hook);
        let handle = PipelineHandle {
            token,
            thread: Arc::new(Mutex::new(Some(thread))),
            engine,
            hook_id: Arc::new(Mutex::new(Some(hook_id))),
            stopped: Arc::new(AtomicBool::new(false)),
            last_metrics: Arc::new(Mutex::new(PyDict::new(py).unbind())),
        };
        Ok(handle)
    }
}

impl Pipeline {
    /// Prepare a sampling execution: engine config with the bounded
    /// collector sink, plus the receiver side of the channel.
    fn prepare_sampling(
        &self,
    ) -> PyResult<(flume::Receiver<MessageBatchRef>, CancellationToken, Engine)> {
        let (receiver, channel_id) = sampling_channel(self)?;
        let sink = serde_json::json!({
            "type": "py_collect",
            "_rust_handle": channel_id
        });
        let config = self.with_draft(|draft| self.assemble_locked(draft, Some(sink)))?;
        let engine = build_engine(config)?;
        Ok((receiver, CancellationToken::new(), engine))
    }
}

/// Lazy iterator over output batches.
#[pyclass]
pub(crate) struct BatchIterator {
    receiver: flume::Receiver<MessageBatchRef>,
    token: CancellationToken,
    thread: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
    finished: Arc<AtomicBool>,
}

#[pymethods]
impl BatchIterator {
    fn __iter__(self_: PyRef<'_, Self>) -> PyRef<'_, Self> {
        self_
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<PyArrowBatch>> {
        if self.finished.load(Ordering::SeqCst) {
            return Ok(None);
        }
        // GIL released while waiting; poll signals on a 100ms tick.
        let outcome = py.detach(|| loop {
            match self.receiver.recv_timeout(SIGNAL_TICK) {
                Ok(batch) => return Some(Ok(PyArrowBatch::from_message(&batch))),
                Err(flume::RecvTimeoutError::Timeout) => {
                    if poll_signals() {
                        self.token.cancel();
                        return Some(Err(raise_keyboard_interrupt()));
                    }
                }
                Err(flume::RecvTimeoutError::Disconnected) => return None::<PyResult<PyArrowBatch>>,
            }
        });
        match outcome {
            None => {
                self.finished.store(true, Ordering::SeqCst);
                self.token.cancel();
                self.join_driver();
                Ok(None)
            }
            Some(Ok(batch)) => Ok(Some(batch)),
            Some(Err(error)) => {
                self.finished.store(true, Ordering::SeqCst);
                self.token.cancel();
                self.join_driver();
                Err(error)
            }
        }
    }

    fn close(&self) {
        if !self.finished.swap(true, Ordering::SeqCst) {
            self.token.cancel();
            self.join_driver();
        }
    }

    fn __del__(&self) {
        self.close();
    }
}

impl BatchIterator {
    fn join_driver(&self) {
        if let Ok(mut guard) = self.thread.lock() {
            if let Some(thread) = guard.take() {
                let _ = thread.join();
            }
        }
    }
}

/// Handle returned by `start_background()`.
#[pyclass]
pub(crate) struct PipelineHandle {
    token: CancellationToken,
    thread: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
    engine: Arc<Engine>,
    hook_id: Arc<Mutex<Option<u64>>>,
    stopped: Arc<AtomicBool>,
    last_metrics: Arc<Mutex<Py<PyDict>>>,
}

#[pymethods]
impl PipelineHandle {
    /// Metrics snapshot (engine control-plane runtime metrics per stream).
    fn metrics(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        if self.stopped.load(Ordering::SeqCst) {
            return Ok(self
                .last_metrics
                .lock()
                .expect("metrics mutex poisoned")
                .clone_ref(py));
        }
        let snapshots =
            runtime::shared().block_on(self.engine.control_plane().runtime_manager().snapshots());
        let dict = PyDict::new(py);
        for snapshot in snapshots {
            let entry = PyDict::new(py);
            entry
                .set_item("state", format!("{:?}", snapshot.state))
                .ok();
            entry
                .set_item("input_batches", snapshot.metrics.input_batches)
                .ok();
            entry
                .set_item("output_batches", snapshot.metrics.output_batches)
                .ok();
            entry
                .set_item("errors", snapshot.metrics.processing_errors)
                .ok();
            dict.set_item(snapshot.id, entry).ok();
        }
        *self.last_metrics.lock().expect("metrics mutex poisoned") = dict.clone().unbind();
        Ok(dict.unbind())
    }

    /// Graceful stop (idempotent).
    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            self.token.cancel();
            if let Ok(mut guard) = self.hook_id.lock() {
                if let Some(id) = guard.take() {
                    crate::pipelines::unregister_stop_hook(id);
                }
            }
            py.detach(|| {
                if let Ok(mut guard) = self.thread.lock() {
                    if let Some(thread) = guard.take() {
                        let _ = thread.join();
                    }
                }
            });
            // Freeze the last metrics snapshot.
            let _ = self.metrics(py);
        }
        Ok(())
    }

    fn __del__(&self) {
        self.stop_via_token();
    }
}

impl PipelineHandle {
    fn stop_via_token(&self) {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            self.token.cancel();
            if let Ok(mut guard) = self.hook_id.lock() {
                if let Some(id) = guard.take() {
                    crate::pipelines::unregister_stop_hook(id);
                }
            }
        }
    }
}
