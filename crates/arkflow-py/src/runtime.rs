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

//! The SDK's shared background Tokio runtime (design D3 of
//! `add-python-embedded-sdk`). One multi-threaded runtime per process,
//! created lazily; Python-facing calls block on it with the GIL released so
//! other Python threads keep running (design D6).

use std::future::Future;
use std::sync::OnceLock;

use pyo3::prelude::*;

#[allow(dead_code)] // wired by the execution-primitive tasks (5/6)
static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

/// The process-wide shared runtime. Engine futures are driven here because
/// the embedding application owns no event loop (asyncio integration is
/// explicitly out of scope for V1).
#[allow(dead_code)] // wired by the execution-primitive tasks (5/6)
pub(crate) fn shared() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build the shared ArkFlow Tokio runtime")
    })
}

/// Await `future` on the shared runtime with the GIL released for the whole
/// wait; only the result conversion re-acquires it.
///
/// Panics if called from within a runtime worker (reentrancy — the execution
/// primitives guard against that upstream, raising `ExecutionError`).
#[allow(dead_code)] // wired by the execution-primitive tasks (5/6)
pub(crate) fn block_on_allowed<T, F>(py: Python<'_>, fut: F) -> T
where
    F: Future<Output = T> + Send,
    T: Send,
{
    py.detach(|| shared().block_on(fut))
}

/// Interpreter-exit hook (registered via `atexit` on the Python side).
///
/// `Runtime::shutdown_timeout` consumes the runtime by value, which a
/// process-lifetime `OnceLock` cannot hand over — and deliberately so: at
/// interpreter finalization the correct behavior is *cooperative cancel +
/// leak*, not teardown. Active pipelines are asked to stop (bounded, via the
/// pipeline handle registry); the runtime itself is then abandoned to
/// process exit, which reclaims its threads. Embedding hosts that manage
/// their own teardown may call this earlier or not at all.
#[pyfunction]
#[pyo3(name = "_shutdown_runtime")]
pub(crate) fn py_shutdown_runtime() -> PyResult<()> {
    crate::pipelines::stop_all_for_exit();
    Ok(())
}
