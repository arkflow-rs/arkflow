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

//! arkflow-wasm — browser sandbox spike (research deliverable).
//!
//! Proves that the L1 surface (EngineConfig parsing, spec + semantic
//! validation, JobSpec DAG JSON export) compiles to `wasm32-unknown-unknown`
//! and runs in a WASM runtime while reusing `arkflow-core` unchanged — the
//! same parse/validate/compile code the native binary uses, zero drift.
//!
//! Full findings and measurements: `docs/research/arkflow-wasm-spike.md`
//! (the spike branch also carries the exact edits that made this compile).

use std::ffi::{c_char, CString};
use std::slice;
use std::sync::Arc;

use arkflow_core::config::EngineConfig;
use arkflow_core::executor::stream_compiler;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{configuration, Error, MessageBatchRef};

/// Register the spike's in-memory component subset.
///
/// The real engine resolves components through runtime-injected builder
/// registries (`arkflow_plugin::initialize()`). A browser build registers its
/// own wasm-safe subset — here the two dummies below — so the *unmodified*
/// deep-validation path (`configuration::validate_config`) can dry-run
/// component construction and graph building in the sandbox.
pub fn register_spike_components() {
    let _ = register_input_builder("spike_in", Arc::new(SpikeInputBuilder));
    let _ = register_output_builder("spike_out", Arc::new(SpikeOutputBuilder));
}

/// `register_*_builder` rejects duplicate registrations, so guard with a
/// process-wide `Once` (the registries are process-lifetime singletons).
fn register_spike_components_once() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(register_spike_components);
}

struct SpikeInputBuilder;

impl InputBuilder for SpikeInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(SpikeInput))
    }
}

/// Validation-only input: the deep validator constructs components and
/// builds the graph but never starts source loops, so `read` is unreachable.
struct SpikeInput;

#[async_trait::async_trait]
impl Input for SpikeInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        Err(Error::Config(
            "spike_in never streams (validation-only)".to_string(),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct SpikeOutputBuilder;

impl OutputBuilder for SpikeOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &arkflow_core::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(SpikeOutput))
    }
}

struct SpikeOutput;

#[async_trait::async_trait]
impl Output for SpikeOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: MessageBatchRef) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Parse a YAML/JSON/TOML document into an EngineConfig.
///
/// Same entry point the native engine uses for `--config -`; parse errors
/// keep their serde_yaml line/column locations.
pub fn parse_config_str(content: &str) -> Result<EngineConfig, Error> {
    EngineConfig::from_yaml_str(content)
}

/// Deep-validate a document: syntax, stream/job identity, spec + graph
/// checks, and component construction against the registered builders —
/// the identical `configuration::validate_config` the native `--validate`
/// command and the control plane run.
pub fn validate_str(content: &str) -> Result<configuration::ConfigValidationReport, Error> {
    register_spike_components_once();
    let config = parse_config_str(content)?;
    Ok(configuration::validate_config(&config))
}

/// Compile every stream into JobSpecs and export them as JSON (nodes =
/// operators/sources/sinks, edges = `edges`). Same compiler the unified
/// kernel executes.
pub fn dag_export_str(content: &str) -> Result<String, Error> {
    let config = parse_config_str(content)?;
    let specs = stream_compiler::compile_engine_streams(&config)?;
    serde_json::to_string(&specs).map_err(|e| Error::Config(e.to_string()))
}

fn json_ok<T: serde::Serialize>(value: &T) -> *mut c_char {
    let payload = serde_json::json!({ "ok": true, "data": value });
    cstr_from_string(payload.to_string())
}

fn json_err(message: &str) -> *mut c_char {
    let payload = serde_json::json!({ "ok": false, "error": message });
    cstr_from_string(payload.to_string())
}

fn cstr_from_string(text: String) -> *mut c_char {
    // Raw NUL bytes cannot occur inside serde_json output (they are escaped
    // as \u0000), so CString::new cannot fail here.
    match CString::new(text) {
        Ok(text) => text.into_raw(),
        Err(_) => CString::default().into_raw(),
    }
}

unsafe fn read_input(ptr: *const u8, len: u32) -> Result<String, Error> {
    let bytes = unsafe { slice::from_raw_parts(ptr, len as usize) };
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|e| Error::Config(format!("input is not valid UTF-8: {e}")))
}

// ---------------------------------------------------------------------------
// C ABI surface. The spike deliberately avoids wasm-bindgen: raw exports keep
// the measured artifact close to the engine's own footprint. A production
// embedder would add wasm-bindgen + console_error_panic_hook on top.
// ---------------------------------------------------------------------------

/// Allocate `len` bytes for the host to write an input buffer into.
#[no_mangle]
pub extern "C" fn arkflow_wasm_alloc(len: u32) -> *mut u8 {
    let mut buffer = Vec::<u8>::with_capacity(len as usize);
    let ptr = buffer.as_mut_ptr();
    std::mem::forget(buffer);
    ptr
}

/// Free an input buffer previously handed out by [`arkflow_wasm_alloc`].
///
/// # Safety
/// `ptr` must be a pointer returned by [`arkflow_wasm_alloc`] with its
/// original `len`, and must not be freed twice.
#[no_mangle]
pub unsafe extern "C" fn arkflow_wasm_free(ptr: *mut u8, len: u32) {
    if ptr.is_null() {
        return;
    }
    drop(unsafe { Vec::from_raw_parts(ptr, 0, len as usize) });
}

/// Free a result string returned by an `arkflow_*` export.
///
/// # Safety
/// `ptr` must be a pointer previously returned by one of the `arkflow_*`
/// exports, and must not be freed twice.
#[no_mangle]
pub unsafe extern "C" fn arkflow_wasm_free_result(ptr: *mut c_char) {
    if ptr.is_null() {
        return;
    }
    drop(unsafe { CString::from_raw(ptr) });
}

/// Parse a config document. Returns a JSON result string (host frees it via
/// `arkflow_wasm_free_result`).
///
/// # Safety
/// `ptr`/`len` must describe a readable UTF-8 input buffer.
#[no_mangle]
pub unsafe extern "C" fn arkflow_parse_config(ptr: *const u8, len: u32) -> *mut c_char {
    register_spike_components_once();
    match unsafe { read_input(ptr, len) }.and_then(|ref content| parse_config_str(content)) {
        Ok(config) => json_ok(&config),
        Err(error) => json_err(&error.to_string()),
    }
}

/// Deep-validate a config document (same engine validation as `--validate`).
///
/// # Safety
/// `ptr`/`len` must describe a readable UTF-8 input buffer.
#[no_mangle]
pub unsafe extern "C" fn arkflow_validate(ptr: *const u8, len: u32) -> *mut c_char {
    register_spike_components_once();
    match unsafe { read_input(ptr, len) }.and_then(|ref content| validate_str(content)) {
        Ok(report) => json_ok(&report),
        Err(error) => json_err(&error.to_string()),
    }
}

/// Export the compiled JobSpec DAG of every stream as JSON.
///
/// # Safety
/// `ptr`/`len` must describe a readable UTF-8 input buffer.
#[no_mangle]
pub unsafe extern "C" fn arkflow_dag_export(ptr: *const u8, len: u32) -> *mut c_char {
    match unsafe { read_input(ptr, len) }.and_then(|ref content| dag_export_str(content)) {
        Ok(dag) => json_ok(&dag),
        Err(error) => json_err(&error.to_string()),
    }
}
