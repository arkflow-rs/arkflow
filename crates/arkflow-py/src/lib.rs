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
//! `pip install arkflow` — in-process stream processing on the ArkFlow Tokio +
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
use std::sync::{Mutex, OnceLock};

use pyo3::prelude::*;
use pyo3::types::PyModule;

pub(crate) mod components;

/// Latches a successful `arkflow_plugin::initialize()`. A failed step stays
/// retryable (matching the plugin crate's own latch semantics).
static PLUGIN_INIT: OnceLock<()> = OnceLock::new();

/// Process-local registry binding Python objects (iterators, UDF callables)
/// to numeric handles embeddable in the JSON-assembled component config
/// (design D16 of `add-python-embedded-sdk`).
static HANDLE_REGISTRY: OnceLock<Mutex<HashMap<u64, Py<PyAny>>>> = OnceLock::new();
static HANDLE_NEXT_ID: AtomicU64 = AtomicU64::new(1);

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

pub(crate) fn handle_insert(obj: Py<PyAny>) -> u64 {
    let id = HANDLE_NEXT_ID.fetch_add(1, Ordering::Relaxed);
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .insert(id, obj);
    id
}

pub(crate) fn handle_take(id: u64) -> Option<Py<PyAny>> {
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .remove(&id)
}

pub(crate) fn handle_remove(id: u64) {
    handle_registry()
        .lock()
        .expect("handle registry mutex poisoned")
        .remove(&id);
}

/// Python API entry points defined across the SDK tasks (builder primitives,
/// error classes, `run_yaml`) are added to the module here as they land.
#[pymodule]
fn _arkflow(module: &Bound<'_, PyModule>) -> PyResult<()> {
    ensure_initialized().map_err(|error| {
        pyo3::exceptions::PyRuntimeError::new_err(format!(
            "arkflow component initialization failed: {error}"
        ))
    })?;
    crate::components::register_sdk_builders().map_err(|error| {
        pyo3::exceptions::PyRuntimeError::new_err(format!(
            "arkflow SDK component registration failed: {error}"
        ))
    })?;
    module.add("__experimental__", true)?;
    Ok(())
}
