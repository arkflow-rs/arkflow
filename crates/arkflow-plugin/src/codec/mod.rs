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
use arkflow_core::Error;

pub mod avro_arrow;
pub mod debezium;
pub mod json;
#[cfg(feature = "codecs-protobuf")]
pub mod protobuf;
// The Confluent Schema Registry codec is an HTTP client (reqwest); its wasm32
// fetch backend yields !Send futures that cannot satisfy the async-trait Send
// bound, and the sandbox has no network — native-only, like the http input.
#[cfg(all(feature = "codecs-protobuf", not(target_family = "wasm")))]
pub mod schema_registry;

fn register_components() -> Result<(), Error> {
    // `mut` is exercised only when family features append their init steps;
    // with every family off the vec is complete at construction.
    #[allow(unused_mut)]
    let mut steps: Vec<fn() -> Result<(), Error>> = vec![json::init, debezium::init];
    #[cfg(feature = "codecs-protobuf")]
    steps.push(protobuf::init);
    #[cfg(all(feature = "codecs-protobuf", not(target_family = "wasm")))]
    steps.push(schema_registry::init);
    crate::init_steps(&COMPLETED, &steps)
}

static COMPLETED: std::sync::Mutex<std::collections::BTreeSet<usize>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Component registration is process-global, so `init()` is idempotent:
/// the first successful call registers every builder and later calls
/// (tests, multi-entry binaries) short-circuit without touching the
/// registries again. A failed registration is NOT cached — the next call
/// re-runs it, so a transient failure does not permanently break the
/// process (see `init_latched`).
static INIT: std::sync::Mutex<Option<()>> = std::sync::Mutex::new(None);

pub fn init() -> Result<(), Error> {
    crate::init_latched(&INIT, register_components)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_codec_init() {
        // Test that codec initialization succeeds
        let result = init();
        assert!(result.is_ok());
    }
}
