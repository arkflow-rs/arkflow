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

//! Registry of actively running pipelines, backing the interpreter-exit
//! safety net (design D15): every running execution registers a stop hook;
//! `_shutdown_runtime` (atexit) invokes them all best-effort so a leaked
//! `start_background()` handle cannot outlive the interpreter mid-flight.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};

type StopHook = Arc<dyn Fn() + Send + Sync>;

static STOP_HOOKS: OnceLock<Mutex<std::collections::HashMap<u64, StopHook>>> = OnceLock::new();
static NEXT_HOOK_ID: AtomicU64 = AtomicU64::new(1);

fn hooks() -> &'static Mutex<std::collections::HashMap<u64, StopHook>> {
    STOP_HOOKS.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// Register a stop hook for a running pipeline; returns its id for
/// unregistration when the handle stops (or drops).
#[allow(dead_code)] // wired by the start_background task
pub(crate) fn register_stop_hook(hook: StopHook) -> u64 {
    let id = NEXT_HOOK_ID.fetch_add(1, Ordering::Relaxed);
    hooks()
        .lock()
        .expect("pipeline stop-hook mutex poisoned")
        .insert(id, hook);
    id
}

#[allow(dead_code)] // wired by the start_background task
pub(crate) fn unregister_stop_hook(id: u64) {
    hooks()
        .lock()
        .expect("pipeline stop-hook mutex poisoned")
        .remove(&id);
}

/// Best-effort stop of every running pipeline. Invoked from the Python
/// `atexit` hook (`_shutdown_runtime`): each hook requests graceful
/// cancellation via the engine token; no blocking wait happens here (the
/// interpreter is going away regardless).
pub(crate) fn stop_all_for_exit() {
    let mut hooks = hooks().lock().expect("pipeline stop-hook mutex poisoned");
    let pending: Vec<StopHook> = hooks.drain().map(|(_, hook)| hook).collect();
    drop(hooks);
    for hook in pending {
        hook();
    }
}
