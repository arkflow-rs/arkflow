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

//! `py_udf` — SDK-internal processor invoking a Python callable per batch
//! (design D2/D6/D16). Powers `map_batches` and `run_yaml` injection.
//! Registered only when the native module loads.
//!
//! Discipline mirrors the registered `python` processor contract: the UDF
//! runs on a blocking thread with the GIL held for the call only, `timeout_ms`
//! (default 60000) bounds the wait, and a Python exception (with traceback)
//! maps to `Error::Process` so the engine's structured DLQ / `on_error`
//! routing applies unchanged.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult};
use async_trait::async_trait;
use pyo3::prelude::*;
use serde_json::Value;

use crate::arrow_bridge::{convert_item, PyArrowBatch};
use crate::components::py_iter::handle_id_from_config;
use crate::runtime;

struct UdfState {
    handle_id: u64,
    callable: Mutex<Option<Py<PyAny>>>,
    timeout: Duration,
}

pub(crate) struct PyUdfProcessor {
    state: Arc<UdfState>,
}

pub(crate) struct PyUdfProcessorBuilder;

#[async_trait]
impl Processor for PyUdfProcessor {
    async fn process(&self, batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        let state = self.state.clone();
        let task = runtime::shared().spawn_blocking(move || {
            let outcome: Result<Option<MessageBatch>, Error> = Python::attach(|py| {
                {
                    // Lazy handle resolution on first use (the Processor
                    // trait has no connect phase).
                    let mut guard = state.callable.lock().expect("py_udf callable mutex poisoned");
                    if guard.is_none() {
                        let callable = crate::handle_take(state.handle_id).ok_or_else(|| {
                            Error::Config(
                                "py_udf: the bound Python callable handle is gone (was the Pipeline dropped?)"
                                    .to_string(),
                            )
                        })?;
                        *guard = Some(callable);
                    }
                }
                let guard = state.callable.lock().expect("py_udf callable mutex poisoned");
                let Some(callable) = guard.as_ref() else {
                    return Err(Error::Process(
                        "py_udf: the callable vanished mid-stream".to_string(),
                    ));
                };
                let argument = match Py::new(py, PyArrowBatch::from_message(&batch)) {
                    Ok(argument) => argument.bind(py).clone(),
                    Err(error) => {
                        return Err(Error::Process(format!(
                            "py_udf: wrapping the batch failed: {error}"
                        )))
                    }
                };
                match callable.bind(py).call1((argument,)) {
                    Ok(result) => {
                        if result.is_none() {
                            // `None` drops the batch (filter semantics).
                            return Ok(None);
                        }
                        convert_item(py, &result)
                            .map(|record_batch| Some(MessageBatch::new_arrow(record_batch)))
                            .map_err(|conversion| {
                                Error::Process(format!(
                                    "py_udf: converting the UDF result failed: {conversion}"
                                ))
                            })
                    }
                    Err(py_error) => {
                        // Capture the traceback text so DLQ records carry the
                        // Python-side context.
                        let detail = py_error
                            .value(py)
                            .getattr("__traceback__")
                            .ok()
                            .map(|_| {
                                py.import("traceback")
                                    .and_then(|traceback| {
                                        traceback.call_method1("format_exc", ())
                                    })
                                    .and_then(|formatted| formatted.extract::<String>())
                                    .unwrap_or_else(|_| format!("{py_error}"))
                            })
                            .unwrap_or_else(|| format!("{py_error}"));
                        Err(Error::Process(format!(
                            "py_udf: the callable raised: {detail}"
                        )))
                    }
                }
            });
            outcome
        });
        let outcome = tokio::time::timeout(self.state.timeout, task)
            .await
            .map_err(|_| {
                Error::Process(format!(
                    "py_udf: the callable exceeded its {:?} timeout (the underlying thread stays occupied until the UDF returns)",
                    self.state.timeout
                ))
            })?
            .map_err(|error| Error::Process(format!("py_udf: UDF task failed: {error}")))?;
        match outcome? {
            Some(batch) => Ok(ProcessResult::Single(Arc::new(batch) as MessageBatchRef)),
            None => Ok(ProcessResult::None),
        }
    }

    async fn close(&self) -> Result<(), Error> {
        *self
            .state
            .callable
            .lock()
            .expect("py_udf callable mutex poisoned") = None;
        Ok(())
    }
}

#[async_trait]
impl ProcessorBuilder for PyUdfProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _resource: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        let handle_id = handle_id_from_config(config, "py_udf")?;
        let timeout_ms = match config {
            Some(Value::Object(map)) => map
                .get("timeout_ms")
                .and_then(|value| value.as_u64())
                .unwrap_or(60_000),
            _ => 60_000,
        };
        Ok(Arc::new(PyUdfProcessor {
            state: Arc::new(UdfState {
                handle_id,
                callable: Mutex::new(None),
                timeout: Duration::from_millis(timeout_ms),
            }),
        }))
    }
}

pub(crate) fn register() -> Result<(), Error> {
    register_processor_builder("py_udf", Arc::new(PyUdfProcessorBuilder))?;
    arkflow_core::component::register_processor_metadata(
        arkflow_core::component::ComponentMetadata::with_schema(
            "py_udf",
            "SDK-internal processor invoking a bound Python callable per batch",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "_py_handle": {"type": "integer", "description": "SDK-internal handle to the bound Python callable"},
                    "timeout_ms": {"type": "integer", "default": 60000, "description": "Maximum UDF wait before the batch fails"}
                },
                "required": ["_py_handle"]
            }),
        ),
    )?;
    Ok(())
}
