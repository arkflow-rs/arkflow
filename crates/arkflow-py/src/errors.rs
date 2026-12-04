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

//! The Python exception hierarchy (design D10 of `add-python-embedded-sdk`).
//!
//! Classes are created once at native-module init via the `type()` three-arg
//! form — no interpreter-level magic, no serde of exception state:
//!
//! - `arkflow.ArkFlowError(Exception)`
//! - `arkflow.ConfigError` — engine `Config` / `Serialization` errors
//! - `arkflow.ConnectorError` — engine `Connection` / `Disconnection` /
//!   `Authentication` errors
//! - `arkflow.ExecutionError` — everything else, including captured Rust
//!   panics (pyo3's `PanicException` is remapped here so the interpreter
//!   never dies).

use std::sync::OnceLock;

use pyo3::exceptions::PyException;
use pyo3::prelude::*;

/// The engine's error taxonomy, mapped onto the Python classes.
pub(crate) enum ErrorClass {
    Config,
    Execution,
    Connector,
}

pub(crate) struct Exceptions {
    pub base: Py<PyAny>,
    pub config: Py<PyAny>,
    pub execution: Py<PyAny>,
    pub connector: Py<PyAny>,
}

static EXCEPTIONS: OnceLock<Exceptions> = OnceLock::new();

fn make_class(py: Python<'_>, name: &str, bases: &[&Bound<'_, PyAny>]) -> PyResult<Py<PyAny>> {
    let ty = py
        .import("builtins")?
        .getattr("type")?
        .cast_into::<pyo3::types::PyType>()?;
    let bases = pyo3::types::PyTuple::new(py, bases)?;
    let namespace = pyo3::types::PyDict::new(py);
    namespace.set_item("__module__", "arkflow")?;
    let class = ty.call((name, bases, namespace), None)?;
    Ok(class.unbind())
}

/// Create the exception classes once and stash them for `classify`.
pub(crate) fn init(py: Python<'_>) -> PyResult<()> {
    if EXCEPTIONS.get().is_some() {
        return Ok(());
    }
    let builtins = py.import("builtins")?;
    let exception_base = builtins.getattr("Exception")?;
    let base = make_class(py, "ArkFlowError", &[&exception_base])?;
    let base_bound = base.bind(py);
    let config = make_class(py, "ConfigError", &[base_bound])?;
    let execution = make_class(py, "ExecutionError", &[base_bound])?;
    let connector = make_class(py, "ConnectorError", &[base_bound])?;
    let _ = EXCEPTIONS.set(Exceptions {
        base,
        config,
        execution,
        connector,
    });
    Ok(())
}

pub(crate) fn exceptions() -> &'static Exceptions {
    EXCEPTIONS
        .get()
        .expect("arkflow exceptions initialized at module import")
}

/// Map an engine error onto the Python hierarchy per design D10:
/// `Config`/`Serialization` → `ConfigError`;
/// `Connection`/`Disconnection`/`Authentication` → `ConnectorError`;
/// everything else → `ExecutionError`.
pub(crate) fn classify(error: &arkflow_core::Error) -> ErrorClass {
    use arkflow_core::Error as E;
    match error {
        E::Config(_) | E::Serialization(_) => ErrorClass::Config,
        E::Connection(_) | E::Disconnection | E::Authentication(_) => ErrorClass::Connector,
        _ => ErrorClass::Execution,
    }
}

/// Config-classed error from a plain message (builder validation).
pub(crate) fn config_err_from(message: impl Into<String>) -> PyErr {
    raise(&arkflow_core::Error::Config(message.into()))
}

/// Build the `PyErr` for an engine error (message preserved verbatim).
pub(crate) fn raise(error: &arkflow_core::Error) -> PyErr {
    Python::attach(|py| {
        let class = match classify(error) {
            ErrorClass::Config => exceptions().config.clone_ref(py),
            ErrorClass::Execution => exceptions().execution.clone_ref(py),
            ErrorClass::Connector => exceptions().connector.clone_ref(py),
        };
        let value = match class.bind(py).call1((error.to_string(),)) {
            Ok(value) => value,
            Err(_) => PyException::new_err(error.to_string())
                .value(py)
                .clone()
                .into_any(),
        };
        PyErr::from_value(value)
    })
}

/// Boundary normalization: pyo3 surfaces Rust panics as `PanicException`
/// (a `BaseException` subclass). Remap it to `ExecutionError` so a panic
/// never aborts the interpreter and callers can catch it uniformly.
#[allow(dead_code)] // wired by the execution-primitive tasks
pub(crate) fn normalize(py: Python<'_>, error: PyErr) -> PyErr {
    if error.is_instance_of::<pyo3::panic::PanicException>(py) {
        let message = error.value(py).to_string();
        let value = exceptions()
            .execution
            .bind(py)
            .call1((format!("internal engine panic: {message}"),));
        match value {
            Ok(value) => return PyErr::from_value(value),
            Err(propagated) => return propagated,
        }
    }
    error
}

/// Deliberate panic hook used by the pytest suite to prove that a Rust panic
/// at the FFI boundary surfaces as `arkflow.ExecutionError` without killing
/// the interpreter. Underscore-private: not part of the public API surface.
#[pyfunction]
#[pyo3(name = "_debug_panic")]
pub(crate) fn py_debug_panic() -> PyResult<()> {
    // Prove the panic-remap path: catch at the FFI boundary the same way the
    // execution primitives do, and re-raise as `ExecutionError`.
    let result = std::panic::catch_unwind(|| -> Result<(), arkflow_core::Error> {
        panic!("synthetic arkflow panic for tests");
    });
    match result {
        Ok(inner) => inner,
        Err(payload) => Err(arkflow_core::Error::Process(format!(
            "internal engine panic: {}",
            panic_message(&payload)
        ))),
    }
    .map_err(|error| raise(&error))
}

/// Best-effort panic payload message (`panic::set_hook` is not configured).
fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_string();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "unknown panic".to_string()
}
