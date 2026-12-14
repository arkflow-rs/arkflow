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

//! The `Pipeline` builder (design D1/D7/D16): assembles a stream-shaped
//! `serde_json` value that deserializes into `EngineConfig`, binding Python
//! objects through the handle registries. Execution primitives live in
//! [`crate::execution`]; construction never starts execution.

use std::sync::{Arc, Mutex};

use crate::runtime;
use arkflow_core::Error;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyDict};

fn config_err(message: impl Into<String>) -> PyErr {
    crate::errors::raise(&Error::Config(message.into()))
}

#[derive(Clone, Default)]
pub(crate) struct Draft {
    input: Option<serde_json::Value>,
    processors: Vec<serde_json::Value>,
    output: Option<serde_json::Value>,
    /// Python/Rust handle ids owned by this pipeline (dropped with it).
    py_handles: Vec<u64>,
    rust_handles: Vec<u64>,
}

/// Shared builder state: chained `from_*` calls return new `Pipeline`
/// pyobjects over the SAME draft (one owner set; handles are removed when
/// the last clone drops).
#[derive(Default)]
pub(crate) struct PipelineShared {
    draft: Mutex<Draft>,
    state_path: Option<String>,
}

impl Drop for PipelineShared {
    fn drop(&mut self) {
        if let Ok(draft) = self.draft.lock() {
            for id in &draft.py_handles {
                crate::handle_remove(*id);
            }
            for id in &draft.rust_handles {
                crate::rust_remove(*id);
            }
        }
    }
}

/// The stream pipeline builder.
#[pyclass]
pub(crate) struct Pipeline {
    shared: Arc<PipelineShared>,
}

impl Drop for Pipeline {
    fn drop(&mut self) {
        // Registry cleanup happens in `PipelineShared::drop` when the last
        // clone goes away; nothing to do per-object.
    }
}

/// Component configs from arbitrary keyword arguments: the JSON dict is
/// passed through to the component builder, so the engine's validation and
/// feature hints name exact keys on mistakes.
fn kwargs_to_config(kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Option<serde_json::Value>> {
    let Some(kwargs) = kwargs else {
        return Ok(None);
    };
    if kwargs.is_empty() {
        return Ok(None);
    }
    let mut value = serde_json::Map::new();
    for (key, item) in kwargs.iter() {
        let key = key.extract::<String>().map_err(|error| {
            PyValueError::new_err(format!("component config keys must be strings: {error}"))
        })?;
        let converted = item
            .call_method0("__str__")
            .and_then(|text| text.extract::<String>())
            .map(serde_json::Value::String)
            .or_else(|_| Ok(serde_json::Value::Null))
            .map_err(|error: PyErr| PyValueError::new_err(error.to_string()))?;
        value.insert(key, converted);
    }
    Ok(Some(serde_json::Value::Object(value)))
}

#[pymethods]
impl Pipeline {
    /// Build a pipeline. `state_path` selects persistence (design D7):
    /// `None` → ephemeral; a local path → the durable embedded state root;
    /// an `s3://` URI → S3 WAL persistence.
    #[new]
    #[pyo3(signature = (state_path=None))]
    fn new(state_path: Option<String>) -> PyResult<Self> {
        if let Some(path) = &state_path {
            if !path.starts_with("s3://") {
                std::fs::create_dir_all(path).map_err(|error| {
                    config_err(format!(
                        "state_path '{path}' cannot be created as a state root: {error}"
                    ))
                })?;
            }
        }
        Ok(Self {
            shared: Arc::new(PipelineShared {
                draft: Mutex::new(Draft::default()),
                state_path,
            }),
        })
    }

    /// Source from any Python iterable yielding Arrow PyCapsule objects,
    /// dicts, or lists of dicts.
    #[allow(clippy::wrong_self_convention)] // pymethods builder API
    fn from_iter(&self, py: Python<'_>, iterable: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        // Bind the ITERATOR (a bare list has no __next__): repeated
        // executions re-__iter__ the container, so re-run works.
        let object = iterable
            .call_method0("__iter__")
            .map_err(|error| {
                config_err(format!(
                    "from_iter expects an iterable (list/tuple/generator): {error}"
                ))
            })?
            .into_any()
            .unbind();
        let id = crate::handle_insert(object);
        self.push_py_handle(id);
        // NOTE: component config is `#[serde(flatten)]` — settings live at
        // the TOP level next to `type` (a nested "config" key would be
        // captured as a stray flattened key and double-wrap the binding).
        self.set_input(serde_json::json!({
            "type": "py_iter",
            "_py_handle": id
        }))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Source from Kafka (config keys follow the engine's `kafka` input
    /// schema; requires the kafka feature on wheel builds).
    #[pyo3(signature = (**kwargs))]
    #[allow(clippy::wrong_self_convention)] // pymethods builder API
    fn from_kafka(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.set_input(component("kafka", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Source from HTTP polling.
    #[pyo3(signature = (**kwargs))]
    #[allow(clippy::wrong_self_convention)] // pymethods builder API
    fn from_http(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.set_input(component("http", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// SQL transform (DataFusion dialect, operates on the batch as a table).
    fn sql(&self, py: Python<'_>, query: String) -> PyResult<Py<Self>> {
        self.push_processor(serde_json::json!({
            "type": "sql",
            "query": query
        }))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Vectorized Python UDF: the callable receives a batch and returns a
    /// batch, `None` (drop), dicts, or an Arrow PyCapsule object.
    fn map_batches(&self, py: Python<'_>, callable: &Bound<'_, PyAny>) -> PyResult<Py<Self>> {
        if !callable_check(callable) {
            return Err(config_err("map_batches expects a callable"));
        }
        let object = callable.clone().into_any().unbind();
        let id = crate::handle_insert(object);
        self.push_py_handle(id);
        self.push_processor(serde_json::json!({
            "type": "py_udf",
            "_py_handle": id
        }))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Embedding processor (ai-vector family).
    #[pyo3(signature = (**kwargs))]
    fn embedding(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.push_processor(component("embedding", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// LLM processor (ai-vector family).
    #[pyo3(signature = (**kwargs))]
    fn llm(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.push_processor(component("llm", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Sink to Qdrant (ai-vector family).
    #[pyo3(signature = (**kwargs))]
    fn to_qdrant(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.set_output(component("qdrant", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Sink to Kafka.
    #[pyo3(signature = (**kwargs))]
    fn to_kafka(&self, py: Python<'_>, kwargs: Option<&Bound<'_, PyDict>>) -> PyResult<Py<Self>> {
        self.set_output(component("kafka", kwargs_to_config(kwargs)?))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Sink to stdout (JSON-encoded batches — works for any schema).
    fn to_stdout(&self, py: Python<'_>) -> PyResult<Py<Self>> {
        self.set_output(serde_json::json!({
            "type": "stdout",
            "codec": {"type": "json"}
        }))?;
        Py::new(py, self.clone_for_chaining())
    }

    /// Export deployment-ready YAML (design D15). Pipelines with an
    /// in-memory source (`from_iter`) or no sink are rejected: in-memory
    /// Python data cannot be serialized — swap in a connector source/sink.
    /// A `map_batches` callable exports as a `python` processor placeholder
    /// restorable via `arkflow.run_yaml(..., python_processors={...})`.
    #[pyo3(signature = (path=None))]
    fn to_yaml(&self, _py: Python<'_>, path: Option<String>) -> PyResult<Option<String>> {
        let draft = self
            .shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned");
        let in_memory_source = draft
            .input
            .as_ref()
            .and_then(|input| input.get("type"))
            .and_then(|kind| kind.as_str())
            .is_some_and(|kind| kind == "py_iter");
        if in_memory_source {
            return Err(config_err(
                "to_yaml: this pipeline sources from in-memory Python data (from_iter), which cannot be serialized; replace it with a connector source (from_kafka/from_http/...) before exporting",
            ));
        }
        if draft.output.is_none() {
            return Err(config_err(
                "to_yaml: this pipeline has no sink; add a sink (to_stdout/to_kafka/to_qdrant/...) before exporting",
            ));
        }
        let config = self.assemble_locked(&draft, None)?;
        let yaml = serde_yaml::to_string(&config).map_err(|error| {
            PyValueError::new_err(format!("YAML serialization failed: {error}"))
        })?;
        match path {
            Some(path) => {
                std::fs::write(&path, yaml).map_err(|error| {
                    config_err(format!("writing YAML to '{path}' failed: {error}"))
                })?;
                Ok(None)
            }
            None => Ok(Some(yaml)),
        }
    }

    /// Execute to EOS (or Ctrl-C), blocking the calling thread with the GIL
    /// released. SIGINT triggers graceful cancellation first.
    fn run(&self, py: Python<'_>) -> PyResult<()> {
        crate::execution::Pipeline::run_impl(self, py)
    }

    /// Bounded sampling: return up to `n` output batches (sampling
    /// semantics — offsets are not rewound; only `run()` delivers end-to-end).
    fn take(&self, py: Python<'_>, n: usize) -> PyResult<Vec<crate::arrow_bridge::PyArrowBatch>> {
        crate::execution::Pipeline::take_impl(self, py, n)
    }

    /// Bounded sampling for at most `duration` seconds.
    #[pyo3(signature = (duration))]
    fn collect(
        &self,
        py: Python<'_>,
        duration: f64,
    ) -> PyResult<Vec<crate::arrow_bridge::PyArrowBatch>> {
        crate::execution::Pipeline::collect_impl(self, py, duration)
    }

    /// Lazy batch iterator (bounded prefetch; abandoning it cancels the run).
    #[pyo3(signature = (include_meta=false))]
    fn iter_batches(
        &self,
        py: Python<'_>,
        include_meta: bool,
    ) -> PyResult<crate::execution::BatchIterator> {
        crate::execution::Pipeline::iter_batches_impl(self, py, include_meta)
    }

    /// Non-blocking execution returning a controllable handle (Ctrl-C does
    /// not reach background pipelines; use `stop()`).
    fn start_background(&self, py: Python<'_>) -> PyResult<crate::execution::PipelineHandle> {
        crate::execution::Pipeline::start_background_impl(self, py)
    }

    fn __repr__(&self) -> String {
        let draft = self
            .shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned");
        format!(
            "Pipeline(input={}, processors={}, output={}, state_path={})",
            draft
                .input
                .as_ref()
                .map(|i| i["type"].to_string())
                .unwrap_or_else(|| "none".into()),
            draft.processors.len(),
            draft
                .output
                .as_ref()
                .map(|o| o["type"].to_string())
                .unwrap_or_else(|| "none".into()),
            self.shared.state_path.as_deref().unwrap_or("None"),
        )
    }
}

fn callable_check(callable: &Bound<'_, PyAny>) -> bool {
    callable.hasattr("__call__").unwrap_or(false)
}

fn component(kind: &str, config: Option<serde_json::Value>) -> serde_json::Value {
    let mut value = serde_json::json!({"type": kind});
    if let (Some(object), Some(serde_json::Value::Object(map))) = (value.as_object_mut(), config) {
        for (key, item) in map {
            object.insert(key, item);
        }
    }
    value
}

impl Pipeline {
    fn clone_for_chaining(&self) -> Pipeline {
        Pipeline {
            shared: self.shared.clone(),
        }
    }

    fn push_py_handle(&self, id: u64) {
        self.shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned")
            .py_handles
            .push(id);
    }

    fn set_input(&self, input: serde_json::Value) -> PyResult<()> {
        self.shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned")
            .input = Some(input);
        Ok(())
    }

    fn push_processor(&self, processor: serde_json::Value) -> PyResult<()> {
        self.shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned")
            .processors
            .push(processor);
        Ok(())
    }

    fn set_output(&self, output: serde_json::Value) -> PyResult<()> {
        self.shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned")
            .output = Some(output);
        Ok(())
    }

    /// Assemble the full `EngineConfig` JSON for an execution. The caller
    /// holds the draft lock. `sink_override` replaces the drafted sink
    /// (the bounded sampling channel for `take`/`collect`/`iter_batches`).
    pub(crate) fn assemble_locked(
        &self,
        draft: &Draft,
        sink_override: Option<serde_json::Value>,
    ) -> PyResult<serde_json::Value> {
        let Some(input) = &draft.input else {
            return Err(config_err(
                "this pipeline has no source; add one (from_iter/from_kafka/from_http/...)",
            ));
        };
        let Some(output) = sink_override.or_else(|| draft.output.clone()) else {
            return Err(config_err(
                "this pipeline has no sink; add one (to_stdout/to_kafka/to_qdrant/...)",
            ));
        };
        let mut config = serde_json::json!({
            "streams": [{
                "id": "arkflow-py-pipeline",
                "input": input,
                "pipeline": {"processors": draft.processors},
                "output": output,
            }]
        });
        if let Some(path) = &self.shared.state_path {
            if !path.starts_with("s3://") {
                // D7 (verified): the stream-level state section is honored —
                // `embedded_kv` + `durable` + `root` opens the embedded
                // RedbStateBackend at that root.
                config["streams"][0]["state"] = serde_json::json!({
                    "backend": "embedded_kv",
                    "durability": "durable",
                    "root": path,
                });
            }
        }
        Ok(config)
    }

    pub(crate) fn with_draft<R>(&self, f: impl FnOnce(&Draft) -> PyResult<R>) -> PyResult<R> {
        let draft = self
            .shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned");
        f(&draft)
    }

    pub(crate) fn track_rust_handle(&self, id: u64) {
        self.shared
            .draft
            .lock()
            .expect("pipeline draft mutex poisoned")
            .rust_handles
            .push(id);
    }
}

// ---------------------------------------------------------------------------
// run_yaml (design D11): standard YAML in-process, Python callables injected
// ---------------------------------------------------------------------------

/// Rewrite matching `python` processor entries into `py_udf` entries bound to
/// the injected callables — BEFORE registry lookup, so injection works on
/// wheel builds without `connectors-python`.
fn inject_python_processors(
    config: &mut serde_json::Value,
    python_processors: &Bound<'_, PyDict>,
) -> PyResult<usize> {
    let mut injected = 0;
    let streams = config
        .get_mut("streams")
        .and_then(|value| value.as_array_mut());
    let Some(streams) = streams else {
        return Ok(0);
    };
    for stream in streams {
        let Some(processors) = stream
            .get_mut("pipeline")
            .and_then(|pipeline| pipeline.get_mut("processors"))
            .and_then(|value| value.as_array_mut())
        else {
            continue;
        };
        for processor in processors.iter_mut() {
            let kind = processor.get("type").and_then(|value| value.as_str());
            if kind != Some("python") {
                continue;
            }
            let function = processor
                .get("config")
                .and_then(|config| config.get("function"))
                .and_then(|value| value.as_str())
                .map(|name| name.to_string());
            let Some(function) = function else {
                continue;
            };
            let Some(callable) = python_processors.get_item(function.as_str())? else {
                continue;
            };
            let object = callable.clone().into_any().unbind();
            let id = crate::handle_insert(object);
            *processor = serde_json::json!({
                "type": "py_udf",
                "_py_handle": id
            });
            injected += 1;
        }
    }
    Ok(injected)
}

/// Run a standard ArkFlow YAML config in-process (path or YAML string),
/// optionally injecting named Python callables for `python` processor
/// entries. Non-injected `python` entries fail with the standard
/// `connectors-python` feature hint on wheel builds.
#[pyfunction]
#[pyo3(name = "run_yaml", signature = (config, python_processors=None))]
pub(crate) fn py_run_yaml(
    py: Python<'_>,
    config: &Bound<'_, PyAny>,
    python_processors: Option<&Bound<'_, PyDict>>,
) -> PyResult<()> {
    crate::ensure_initialized().map_err(|error| crate::errors::raise(&error))?;
    let text = match config.extract::<String>() {
        Ok(candidate) => {
            // Path-or-YAML-string: a path wins when the file exists.
            let path = std::path::Path::new(&candidate);
            if path.is_file() {
                std::fs::read_to_string(path).map_err(|error| {
                    config_err(format!(
                        "reading YAML config '{}' failed: {error}",
                        candidate
                    ))
                })?
            } else {
                candidate
            }
        }
        Err(_) => {
            return Err(config_err(
                "run_yaml expects a YAML string or a path to a YAML file",
            ))
        }
    };
    let mut value: serde_json::Value = serde_yaml::from_str(&text)
        .map_err(|error| config_err(format!("YAML config parse failed: {error}")))?;
    if let Some(processors) = python_processors {
        if !processors.is_empty() {
            inject_python_processors(&mut value, processors)?;
        }
    }
    let engine_config: arkflow_core::config::EngineConfig = serde_json::from_value(value)
        .map_err(|error| config_err(format!("YAML config invalid: {error}")))?;
    let engine = arkflow_core::engine::Engine::new(engine_config)
        .with_eos_termination(true)
        .with_signal_watchers(false);
    let token = tokio_util::sync::CancellationToken::new();
    let interrupt = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let interrupt_loop = interrupt.clone();
    let outcome: Result<(), arkflow_core::Error> = py.detach(|| {
        runtime::shared().block_on(async move {
            let engine_fut = engine.run_with_cancellation(token.clone());
            tokio::pin!(engine_fut);
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(100));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    result = &mut engine_fut => {
                        return result.map_err(|error| {
                            match error.downcast::<arkflow_core::Error>() {
                                Ok(structured) => *structured,
                                Err(other) => arkflow_core::Error::Process(other.to_string()),
                            }
                        });
                    }
                    _ = tick.tick() => {
                        if crate::execution::poll_signals() {
                            interrupt_loop.store(true, std::sync::atomic::Ordering::SeqCst);
                            token.cancel();
                        }
                    }
                }
            }
        })
    });
    if interrupt.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(crate::execution::raise_keyboard_interrupt());
    }
    outcome.map_err(|error| {
        // Class-preserving context wrap: the SDK contract routes engine
        // `Config`/`Serialization` errors to `ConfigError` (errors.rs
        // classify), so a config-validation failure reaching this outcome
        // must NOT be blanket-wrapped into `Process` — that would misroute
        // it to `ExecutionError`. Other classes keep the historical
        // Process wrap (message context included).
        let wrapped = match error {
            arkflow_core::Error::Config(message) => {
                arkflow_core::Error::Config(format!("run_yaml failed: {message}"))
            }
            other => arkflow_core::Error::Process(format!("run_yaml failed: {other}")),
        };
        crate::errors::raise(&wrapped)
    })
}
