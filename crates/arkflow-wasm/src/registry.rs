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

//! Playground component whitelist for the browser sandbox.
//!
//! The real engine resolves components through runtime-injected builder
//! registries (`arkflow_plugin::initialize()`). Since L2, the plugin's
//! wasm-safe base compiles for `wasm32-unknown-unknown` (its axum/tower
//! http stack is native-only; see the plugin's Cargo.toml WASM divergence
//! table and docs/research/arkflow-wasm-spike.md §3.2), so the browser
//! build registers the REAL builders for the execute subset
//! ([`REAL_L2_COMPONENTS`]) and keeps construction stubs for the
//! validation-only rest. Both register into the same runtime-injected
//! registries the *unmodified* deep-validation path
//! (`configuration::validate_config`) dry-runs.
//!
//! Honest boundaries, surfaced through `capabilities()`:
//! - **Real builders only for the L2 subset.** Everything else remains a
//!   construction stub: the deep validator proves the component type is
//!   known and the graph compiles, but component-specific configuration
//!   semantics are NOT checked for stubbed components.
//! - **Deprecated components are rejected.** A deprecated type registers a
//!   builder that always fails, so a document referencing it cannot pass
//!   validation even if the stream compiler ever stopped rejecting it.
//!
//! The whitelist is aligned against `docs/reference/component-inventory.json`
//! (v3) by `tests/registry_alignment.rs` so names cannot drift from the real
//! registry.

use std::sync::Arc;

use arkflow_core::buffer::{Buffer, BufferBuilder};
use arkflow_core::codec::{Codec, CodecBuilder, Decoder, Encoder};
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::processor::{Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};
use serde::Serialize;

/// Component kinds the Playground whitelist can declare. Mirrors the `kind`
/// values in `docs/reference/component-inventory.json`; only the kinds a
/// stream config references are covered (no temporary/`wal` builders).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComponentKind {
    Input,
    Output,
    Processor,
    Buffer,
    Codec,
}

/// One Playground-advertised component.
#[derive(Debug, Clone, Copy)]
pub struct PlaygroundComponent {
    pub kind: ComponentKind,
    pub name: &'static str,
    /// Deprecated types are advertised (so the UI can flag them) but their
    /// registered builder always fails: validation rejects any document
    /// that references them.
    pub deprecated: bool,
}

/// The Playground's wasm-safe component subset (L1). Every entry must exist
/// in `docs/reference/component-inventory.json` with the same kind — the
/// alignment test fails the workspace run if the two drift apart.
pub const PLAYGROUND_COMPONENTS: &[PlaygroundComponent] = &[
    PlaygroundComponent {
        kind: ComponentKind::Input,
        name: "generate",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Input,
        name: "memory",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Output,
        name: "stdout",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Output,
        name: "drop",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "json_to_arrow",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "arrow_to_json",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Codec,
        name: "json",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "batch",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "sql",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "protobuf_to_arrow",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Processor,
        name: "arrow_to_protobuf",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Codec,
        name: "debezium_json",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Codec,
        name: "protobuf",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Buffer,
        name: "memory",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Buffer,
        name: "tumbling_window",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Buffer,
        name: "session_window",
        deprecated: false,
    },
    PlaygroundComponent {
        kind: ComponentKind::Input,
        name: "multiple_inputs",
        deprecated: false,
    },
    // Deprecated: the stream compiler already rejects this buffer with a
    // migration message (see docs/docs/components/1-buffers/sliding_window.md);
    // the rejecting stub below keeps that rejection in the sandbox's own
    // registry too, so the contract holds even if the compiler ever loosens.
    PlaygroundComponent {
        kind: ComponentKind::Buffer,
        name: "sliding_window",
        deprecated: true,
    },
];

/// Serialize the whitelist for `capabilities()` consumers.
pub fn advertised_components() -> Vec<serde_json::Value> {
    PLAYGROUND_COMPONENTS
        .iter()
        .map(|component| {
            serde_json::json!({
                "kind": component.kind,
                "name": component.name,
                "deprecated": component.deprecated,
            })
        })
        .collect()
}

/// Components whose builders come from the real plugin crate (L2): the
/// wasm-safe base modules register the same builders the native engine
/// runs, so browser validation constructs real components and the execute
/// sandbox drives them. Every name here must stay in `PLAYGROUND_COMPONENTS`
/// (the whitelist still governs what the UI may reference).
///
/// The base build (default features) executes the phase-1 subset only; the
/// phase-2 `heavy` feature unlocks the full browser-executable surface
/// (l2-execute-contract.md §6). Whitelist entries outside this list remain
/// construction stubs — they validate but the sandbox does not drive them.
#[cfg(not(feature = "phase2"))]
const REAL_L2_COMPONENTS: &[&str] = &[
    "generate",
    "memory",
    "stdout",
    "drop",
    "json_to_arrow",
    "arrow_to_json",
    "json",
];

#[cfg(feature = "phase2")]
const REAL_L2_COMPONENTS: &[&str] = &[
    "generate",
    "memory",
    "stdout",
    "drop",
    "json_to_arrow",
    "arrow_to_json",
    "json",
    // Phase 2: the full browser-executable component surface.
    "batch",
    "sql",
    "protobuf_to_arrow",
    "arrow_to_protobuf",
    "debezium_json",
    "protobuf",
    "memory",
    "tumbling_window",
    "session_window",
    "multiple_inputs",
];

/// Register the real plugin builders for the L2 subset: the wasm-safe base
/// modules' own `init()` steps (builder + metadata), exactly what the
/// native binary runs at startup for these components. Phase-2 additions
/// compile only behind the `phase2` feature (see [`REAL_L2_COMPONENTS`]).
fn register_real_l2_components() {
    let _ = arkflow_plugin::input::generate::init();
    let _ = arkflow_plugin::input::memory::init();
    let _ = arkflow_plugin::output::stdout::init();
    let _ = arkflow_plugin::output::drop::init();
    let _ = arkflow_plugin::processor::json::init();
    let _ = arkflow_plugin::codec::json::init();

    #[cfg(feature = "phase2")]
    {
        let _ = arkflow_plugin::processor::batch::init();
        let _ = arkflow_plugin::processor::sql::init();
        let _ = arkflow_plugin::processor::protobuf::init();
        let _ = arkflow_plugin::codec::debezium::init();
        let _ = arkflow_plugin::codec::protobuf::init();
        let _ = arkflow_plugin::buffer::memory::init();
        let _ = arkflow_plugin::buffer::tumbling_window::init();
        let _ = arkflow_plugin::buffer::session_window::init();
        let _ = arkflow_plugin::input::multiple_inputs::init();
    }
}

/// Register the whole whitelist into the engine's runtime-injected builder
/// registries. Components backed by the real plugin builders
/// ([`REAL_L2_COMPONENTS`]) are left untouched (theirs were registered
/// first); the rest get construction stubs; deprecated components get
/// rejecting stubs.
///
/// `register_*_builder` rejects duplicate registrations, so callers guard
/// with [`register_once`] (the registries are process-lifetime singletons).
pub fn register_playground_components() {
    register_real_l2_components();
    for component in PLAYGROUND_COMPONENTS {
        // The real builder is already registered (and is the more honest
        // one): a stub would only downgrade construction fidelity.
        if !component.deprecated && REAL_L2_COMPONENTS.contains(&component.name) {
            continue;
        }
        match component.kind {
            ComponentKind::Input => {
                let builder: Arc<dyn InputBuilder> = if component.deprecated {
                    Arc::new(RejectedInputBuilder(component.name))
                } else {
                    Arc::new(StubInputBuilder)
                };
                let _ = register_input_builder(component.name, builder);
            }
            ComponentKind::Output => {
                let builder: Arc<dyn OutputBuilder> = if component.deprecated {
                    Arc::new(RejectedOutputBuilder(component.name))
                } else {
                    Arc::new(StubOutputBuilder)
                };
                let _ = register_output_builder(component.name, builder);
            }
            ComponentKind::Processor => {
                let builder: Arc<dyn ProcessorBuilder> = if component.deprecated {
                    Arc::new(RejectedProcessorBuilder(component.name))
                } else {
                    Arc::new(StubProcessorBuilder)
                };
                let _ =
                    arkflow_core::processor::register_processor_builder(component.name, builder);
            }
            ComponentKind::Buffer => {
                let builder: Arc<dyn BufferBuilder> = if component.deprecated {
                    Arc::new(RejectedBufferBuilder(component.name))
                } else {
                    Arc::new(StubBufferBuilder)
                };
                let _ = arkflow_core::buffer::register_buffer_builder(component.name, builder);
            }
            ComponentKind::Codec => {
                let builder: Arc<dyn CodecBuilder> = if component.deprecated {
                    Arc::new(RejectedCodecBuilder(component.name))
                } else {
                    Arc::new(StubCodecBuilder)
                };
                let _ = arkflow_core::codec::register_codec_builder(component.name, builder);
            }
        }
    }
}

/// Process-lifetime singleton guard for [`register_playground_components`].
pub fn register_once() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(register_playground_components);
}

// ---------------------------------------------------------------------------
// Construction stubs
//
// The deep validator constructs components and builds the graph but never
// starts source loops or executes data, so the streaming methods below are
// unreachable in the sandbox — they error out loudly rather than pretend to
// stream.
// ---------------------------------------------------------------------------

struct StubInputBuilder;

impl InputBuilder for StubInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(StubInput))
    }
}

struct StubInput;

#[async_trait::async_trait]
impl Input for StubInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        Err(Error::Config(
            "playground input is validation-only (L1 never streams)".to_string(),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct StubOutputBuilder;

impl OutputBuilder for StubOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(StubOutput))
    }
}

struct StubOutput;

#[async_trait::async_trait]
impl Output for StubOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: MessageBatchRef) -> Result<(), Error> {
        Err(Error::Config(
            "playground output is validation-only (L1 never streams)".to_string(),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct StubProcessorBuilder;

impl ProcessorBuilder for StubProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        Ok(Arc::new(StubProcessor))
    }
}

struct StubProcessor;

#[async_trait::async_trait]
impl Processor for StubProcessor {
    async fn process(&self, _msg: MessageBatchRef) -> Result<arkflow_core::ProcessResult, Error> {
        Err(Error::Config(
            "playground processor is validation-only (L1 never executes)".to_string(),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct StubBufferBuilder;

impl BufferBuilder for StubBufferBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Buffer>, Error> {
        Ok(Arc::new(StubBuffer))
    }
}

struct StubBuffer;

#[async_trait::async_trait]
impl Buffer for StubBuffer {
    async fn write(&self, _msg: MessageBatchRef, _ack: Arc<dyn Ack>) -> Result<(), Error> {
        Err(Error::Config(
            "playground buffer is validation-only (L1 never streams)".to_string(),
        ))
    }

    async fn read(&self) -> Result<Option<(MessageBatchRef, Arc<dyn Ack>)>, Error> {
        Err(Error::Config(
            "playground buffer is validation-only (L1 never streams)".to_string(),
        ))
    }

    async fn flush(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct StubCodecBuilder;

impl CodecBuilder for StubCodecBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Codec>, Error> {
        Ok(Arc::new(StubCodec))
    }
}

struct StubCodec;

#[async_trait::async_trait]
impl Encoder for StubCodec {
    async fn encode(&self, _b: MessageBatch) -> Result<Vec<arkflow_core::Bytes>, Error> {
        Err(Error::Config(
            "playground codec is validation-only (L1 never encodes)".to_string(),
        ))
    }
}

#[async_trait::async_trait]
impl Decoder for StubCodec {
    async fn decode(&self, _b: Vec<arkflow_core::Bytes>) -> Result<MessageBatch, Error> {
        Err(Error::Config(
            "playground codec is validation-only (L1 never decodes)".to_string(),
        ))
    }
}

// ---------------------------------------------------------------------------
// Deprecated-component rejecting builders: construction always fails, so a
// document referencing a deprecated type cannot pass deep validation.
// ---------------------------------------------------------------------------

fn rejected_error(kind: ComponentKind, name: &str) -> Error {
    Error::Config(format!(
        "component '{name}' ({kind:?}) is deprecated and rejected by the playground registry"
    ))
}

struct RejectedInputBuilder(&'static str);

impl InputBuilder for RejectedInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Err(rejected_error(ComponentKind::Input, self.0))
    }
}

struct RejectedOutputBuilder(&'static str);

impl OutputBuilder for RejectedOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Err(rejected_error(ComponentKind::Output, self.0))
    }
}

struct RejectedProcessorBuilder(&'static str);

impl ProcessorBuilder for RejectedProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        Err(rejected_error(ComponentKind::Processor, self.0))
    }
}

struct RejectedBufferBuilder(&'static str);

impl BufferBuilder for RejectedBufferBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Buffer>, Error> {
        Err(rejected_error(ComponentKind::Buffer, self.0))
    }
}

struct RejectedCodecBuilder(&'static str);

impl CodecBuilder for RejectedCodecBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Codec>, Error> {
        Err(rejected_error(ComponentKind::Codec, self.0))
    }
}
