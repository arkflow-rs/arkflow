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

// The benchmark suite is a native CLI concern (std::time::Instant and the
// schema-registry codec both panic/absent on wasm32-unknown-unknown).
#[cfg(not(target_family = "wasm"))]
pub mod benchmark;
pub mod buffer;
pub mod codec;
pub mod component;
pub mod context_pool;
pub mod expr;
mod feature_hints;
// reqwest helper for the network components; all users are native-only
// (ai-vector family + the gated http/influxdb outputs).
#[cfg(not(target_family = "wasm"))]
pub mod http_util;
pub mod input;
#[cfg(feature = "connectors-kafka")]
pub mod kafka_security;
#[cfg(feature = "connectors-kafka")]
pub mod kafka_txn;
#[cfg(feature = "connectors-mqtt")]
pub mod mqtt_tls;
pub mod output;
pub mod processor;
#[cfg(feature = "connectors-pulsar")]
pub mod pulsar;
pub mod rate_limiter;
pub mod retry;
#[cfg(any(
    feature = "connectors-sql",
    feature = "ai-vector",
    feature = "ai-vector-rustls"
))]
pub mod sql_ident;
pub mod temporary;
pub mod time;
pub mod udf;
#[cfg(any(feature = "ai-vector", feature = "ai-vector-rustls"))]
pub mod vector_util;
pub mod wal;

/// Compile-check the Rust snippets in the plugin development guide.
///
/// Every `rust` fence in `docs/docs/develop/plugins.md` is compiled as a
/// doctest against this crate's real public API (`cargo test --doc -p
/// arkflow-plugin`), so a trait-signature or wiring change that invalidates a
/// snippet fails the workspace test run instead of shipping silent drift.
/// `#[cfg(doctest)]` keeps the marker out of normal builds and rustdoc output;
/// it exists only for the doctest pass.
#[cfg(doctest)]
#[doc = include_str!("../../../docs/docs/develop/plugins.md")]
pub struct PluginGuideDocTests;

/// Capacity of input components' internal delivery channels, aligned with
/// the kernel edge-channel capacity (`arkflow_core::executor::graph`
/// `DEFAULT_CHANNEL_CAPACITY`, 1024). Component-internal channels use the
/// same bound so backpressure depth is uniform across the pipeline; the
/// hygiene test (`connector skeleton`) bans independent magic numbers.
pub(crate) const DELIVERY_CHANNEL_CAPACITY: usize = 1024;

use arkflow_core::Error;
use std::sync::Mutex;

/// Run one registration step under a success-only latch.
///
/// Component registration is insert-only (registering an already-registered
/// name reports a duplicate), so a step that already succeeded
/// short-circuits, while a failure stays unlatched: the next call re-runs
/// the step and can succeed once the failure cause is resolved. The latch
/// also serializes concurrent first calls of the same step.
///
/// Every kind's `init()` routes through this helper (and multi-step
/// registrations latch per step), which is what makes `initialize()`
/// retryable end to end — an inner `OnceLock<Result<..>>` would cache the
/// first failure and defeat the retry.
pub(crate) fn init_latched(
    latch: &'static Mutex<Option<()>>,
    register: fn() -> Result<(), Error>,
) -> Result<(), Error> {
    let mut guard = latch
        .lock()
        .map_err(|_| Error::Config("plugin initialization lock poisoned".to_string()))?;
    if guard.is_some() {
        return Ok(());
    }
    let outcome = register();
    if outcome.is_ok() {
        *guard = Some(());
    }
    outcome
}

/// Register a component catalogue step by step. Unlike a single latch around
/// the whole list, a later step's failure leaves earlier steps recorded, so a
/// retry resumes at the failed step instead of re-registering names that are
/// already present (which the registry rejects as duplicates).
pub(crate) fn init_steps(
    completed: &std::sync::Mutex<std::collections::BTreeSet<usize>>,
    steps: &[fn() -> Result<(), Error>],
) -> Result<(), Error> {
    for (index, step) in steps.iter().enumerate() {
        if completed
            .lock()
            .map_err(|_| Error::Config("plugin initialization lock poisoned".to_string()))?
            .contains(&index)
        {
            continue;
        }
        step()?;
        completed
            .lock()
            .map_err(|_| Error::Config("plugin initialization lock poisoned".to_string()))?
            .insert(index);
    }
    Ok(())
}

/// Register the built-in component catalogue once per process.
///
/// Both the local Engine and the standalone Hub expose this metadata to
/// operators, so their startup paths must share one idempotent initializer.
/// A failed registration run is not cached: the next call re-runs the chain,
/// every already-registered kind short-circuits through its own success
/// latch, and the retry resumes at the first failed kind.
pub fn initialize() -> Result<(), Error> {
    // Feature hints must precede the kind registrations: they tell a
    // minimal build *why* a gated type is unknown, not just that it is.
    feature_hints::register()?;
    input::init()?;
    output::init()?;
    processor::init()?;
    buffer::init()?;
    temporary::init()?;
    codec::init()?;
    wal::init()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU8, Ordering};

    /// Success latches: the chain runs once, later calls short-circuit.
    #[test]
    fn initialize_latches_success() {
        initialize().expect("first init succeeds");
        initialize().expect("latched init succeeds");
    }

    /// Every kind's init() is directly re-runnable: direct callers (the
    /// benchmark harness, integration tests) bypass `initialize()`, so the
    /// per-kind success latches — not a top-level cache — carry the
    /// idempotency.
    #[test]
    fn kind_inits_are_directly_idempotent() {
        input::init().expect("input re-init");
        output::init().expect("output re-init");
        processor::init().expect("processor re-init");
        buffer::init().expect("buffer re-init");
        temporary::init().expect("temporary re-init");
        codec::init().expect("codec re-init");
        wal::init().expect("wal re-init");
    }

    /// A failed step stays retryable: the failure is not cached, the retry
    /// re-invokes the step, and once it succeeds the latch short-circuits
    /// all later calls.
    #[test]
    fn init_latched_retries_failure_and_latches_success() {
        static LATCH: Mutex<Option<()>> = Mutex::new(None);
        static CALLS: AtomicU8 = AtomicU8::new(0);
        fn fail_once_then_succeed() -> Result<(), Error> {
            if CALLS.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(Error::Process("transient registration failure".into()));
            }
            Ok(())
        }
        fn unused() -> Result<(), Error> {
            unreachable!("latched steps must not invoke their register fn");
        }
        assert!(
            init_latched(&LATCH, fail_once_then_succeed).is_err(),
            "first failure surfaces"
        );
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
        init_latched(&LATCH, fail_once_then_succeed).expect("retry is not cached");
        // Latched: the register fn is never invoked again.
        init_latched(&LATCH, unused).expect("latched step short-circuits");
        assert_eq!(CALLS.load(Ordering::SeqCst), 2);
    }
}
