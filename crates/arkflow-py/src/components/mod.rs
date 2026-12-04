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

//! SDK-internal components, registered only when the native module loads:
//! `py_iter` (Python-iterable input), `py_collect` (batch-collector output),
//! and `py_udf` (in-process Python callable processor). They never enter the
//! standalone binary's registry, so the component inventory, registry
//! consistency, and metadata-conformance gates are unaffected.

use arkflow_core::Error;

pub(crate) mod py_collect;
pub(crate) mod py_iter;
pub(crate) mod py_udf;

/// Register the SDK-internal component builders into the process-local
/// component registry. Called once from the native module initializer after
/// `arkflow_plugin::initialize()`.
///
/// Names are SDK-namespaced (`py_iter` / `py_collect` / `py_udf`) so they can
/// never collide with the binary's component types, and the standalone binary
/// never sees them (this registration runs only when the native module
/// loads) — the component inventory and registry gates are unaffected.
pub(crate) fn register_sdk_builders() -> Result<(), Error> {
    py_iter::register()?;
    py_collect::register()?;
    py_udf::register()?;
    Ok(())
}
