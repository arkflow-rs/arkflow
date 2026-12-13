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

//! # ArkFlow embedded Python SDK (EXPERIMENTAL)
//!
//! Built from source (`maturin develop` in this crate; no `arkflow` package
//! exists on PyPI yet) — in-process stream processing on the ArkFlow Tokio +
//! Arrow kernel. **The API surface is experimental and may change or break in
//! any release** until stabilization is announced; the Python package carries
//! the same notice (import warning + Alpha classifier) and every SDK docs
//! page opens with an experimental admonition.
//!
//! Layout: `runtime` (shared Tokio runtime), `errors` (Python exception
//! hierarchy), `arrow_bridge` (Arrow PyCapsule interchange), `handles`
//! (process-local registry binding Python objects into component configs),
//! and the SDK-internal components (`py_iter` input, `py_collect` output,
//! `py_udf` processor) registered only when this native module loads.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use pyo3::prelude::*;
use pyo3::types::PyModule;

pub(crate) mod arrow_bridge;
pub(crate) mod components;
pub(crate) mod errors;
pub(crate) mod execution;
pub(crate) mod pipeline;
pub(crate) mod pipelines;
pub(crate) mod runtime;

/// Latches a successful `arkflow_plugin::initialize()`. A failed step stays
/// retryable (matching the plugin crate's own latch semantics).
static PLUGIN_INIT: OnceLock<()> = OnceLock::new();

/// Process-local registry binding Python objects (iterators, UDF callables)
/// to numeric handles embeddable in the JSON-assembled component config
/// (design D16 of `add-python-embedded-sdk`). Wired into `py_iter`/`py_udf`
/// in the component tasks.
#[allow(dead_code)]
static HANDLE_REGISTRY: OnceLock<Mutex<HashMap<u64, Py<PyAny>>>> = OnceLock::new();
#[allow(dead_code)]
static HANDLE_NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[allow(dead_code)]
fn handle_registry() -> &'static Mutex<HashMap<u64, Py<PyAny>>> {
    HANDLE_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Register every component builder once per process. Idempotent and latched
/// on success only, mirroring the plugin crate's init semantics.
pub(crate) fn ensure_initialized() -> Result<(), arkflow_core::Error> {
    if PLUGIN_INIT.get().is_some() {
        return Ok(());
    }
    let result = arkflow_plugin::initialize();
    if result.is_ok() {
        let _ = PLUGIN_INIT.set(());
    }
    result
}

#[allow(dead_code)] // wired by the py_iter/py_udf component tasks
pub(crate) fn handle_insert(obj: Py<PyAny>) -> u64 {
    let id = HANDLE_NEXT_ID.fetch_add(1, Ordering::Relaxed);
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .insert(id, obj);
    id
}

/// Borrow (clone under the GIL) a registered Python object WITHOUT
/// consuming it: pipelines can execute repeatedly, so components must not
/// take ownership out of the registry.
#[allow(dead_code)] // wired by the py_iter/py_udf component tasks
pub(crate) fn handle_get(id: u64) -> Option<Py<PyAny>> {
    let guard = handle_registry()
        .lock()
        .expect("handle registry mutex poisoned");
    guard
        .get(&id)
        .map(|object| Python::attach(|py| object.clone_ref(py)))
}

#[allow(dead_code)] // wired by the py_iter/py_udf component tasks
pub(crate) fn handle_take(id: u64) -> Option<Py<PyAny>> {
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .remove(&id)
}

#[allow(dead_code)] // wired by the py_iter/py_udf component tasks
pub(crate) fn handle_remove(id: u64) {
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .remove(&id);
}

// --- Rust-object handles --------------------------------------------------
//
// The same JSON-config problem applies to pure-Rust side-channel objects the
// SDK must hand to its components (e.g. the bounded channel sender a
// `py_collect` output forwards batches into). They live in a parallel
// registry under the `_rust_handle` config key.

#[allow(dead_code)] // wired by the py_collect component task
static RUST_OBJECTS: OnceLock<Mutex<HashMap<u64, Arc<dyn std::any::Any + Send + Sync>>>> =
    OnceLock::new();
#[allow(dead_code)]
static RUST_OBJECT_NEXT_ID: AtomicU64 = AtomicU64::new(1);

#[allow(dead_code)]
fn rust_objects() -> &'static Mutex<HashMap<u64, Arc<dyn std::any::Any + Send + Sync>>> {
    RUST_OBJECTS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[allow(dead_code)] // wired by the py_collect component task
pub(crate) fn rust_insert(obj: Arc<dyn std::any::Any + Send + Sync>) -> u64 {
    let id = RUST_OBJECT_NEXT_ID.fetch_add(1, Ordering::Relaxed);
    rust_objects()
        .lock()
        .expect("rust object registry mutex poisoned")
        .insert(id, obj);
    id
}

/// Borrow (clone the Arc) a registered Rust object WITHOUT consuming it:
/// validation deep-builds and real starts both construct the component.
#[allow(dead_code)] // wired by the py_collect component task
pub(crate) fn rust_get(id: u64) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
    let guard = rust_objects()
        .lock()
        .expect("rust object registry mutex poisoned");
    guard.get(&id).cloned()
}

#[allow(dead_code)] // wired by the py_collect component task
pub(crate) fn rust_take(id: u64) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
    rust_objects()
        .lock()
        .expect("rust object registry mutex poisoned")
        .remove(&id)
}

#[allow(dead_code)] // wired by the pipeline Drop cleanup
pub(crate) fn rust_remove(id: u64) {
    rust_objects()
        .lock()
        .expect("rust object registry mutex poisoned")
        .remove(&id);
}

/// Python API entry points defined across the SDK tasks (builder primitives,
/// error classes, `run_yaml`) are added to the module here as they land.
#[pymodule]
fn _arkflow(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    ensure_initialized().map_err(|error| crate::errors::raise(&error))?;
    crate::components::register_sdk_builders().map_err(|error| crate::errors::raise(&error))?;
    crate::errors::init(py)?;
    let exceptions = crate::errors::exceptions();
    module.add("ArkFlowError", exceptions.base.clone_ref(py))?;
    module.add("ConfigError", exceptions.config.clone_ref(py))?;
    module.add("ExecutionError", exceptions.execution.clone_ref(py))?;
    module.add("ConnectorError", exceptions.connector.clone_ref(py))?;
    module.add(
        "_debug_panic",
        wrap_pyfunction!(crate::errors::py_debug_panic, module)?,
    )?;
    module.add(
        "_shutdown_runtime",
        wrap_pyfunction!(crate::runtime::py_shutdown_runtime, module)?,
    )?;
    module.add_class::<crate::arrow_bridge::PyArrowBatch>()?;
    module.add_class::<crate::pipeline::Pipeline>()?;
    module.add_class::<crate::execution::PipelineHandle>()?;
    module.add_class::<crate::execution::BatchIterator>()?;
    module.add(
        "_dicts_to_batch",
        wrap_pyfunction!(crate::arrow_bridge::py_dicts_to_batch, module)?,
    )?;
    module.add(
        "_capsules_to_batch",
        wrap_pyfunction!(crate::arrow_bridge::py_capsules_to_batch, module)?,
    )?;
    module.add(
        "_batch_capsules",
        wrap_pyfunction!(crate::arrow_bridge::py_batch_capsules, module)?,
    )?;
    module.add(
        "run_yaml",
        wrap_pyfunction!(crate::pipeline::py_run_yaml, module)?,
    )?;
    module.add("__experimental__", true)?;
    Ok(())
}
