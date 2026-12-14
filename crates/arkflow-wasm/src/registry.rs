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

//! Browser support is keyed by (kind, name), never by name alone.
//! Native-only components get a structural dry run (required keys and
//! the real Stream compiler), never a pretend network connection.
//! Only explicitly enabled components may enter the replay executor.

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
    required: &'static [&'static str],
}

/// Generated from the same inventory as the docs. New components are
/// structural-only until explicitly enabled here.
pub const PLAYGROUND_COMPONENTS: &[PlaygroundComponent] =
    include!(concat!(env!("OUT_DIR"), "/components.rs"));

pub(crate) fn executable(kind: ComponentKind, name: &str) -> bool {
    use ComponentKind::*;
    // The base build's executable surface (#1471's extend-playground-replay
    // contract): bounded-SQL processor, processing-time window playback and
    // the multiple_inputs fan-in included.
    let base = matches!(
        (kind, name),
        (Input, "generate" | "memory" | "multiple_inputs")
            | (Output, "stdout" | "drop")
            | (
                Processor,
                "json_to_arrow" | "arrow_to_json" | "batch" | "sql"
            )
            | (Buffer, "memory" | "tumbling_window" | "session_window")
            | (Codec, "json" | "debezium_json")
    );
    if base {
        return true;
    }
    // The phase-2 heavy build adds the protobuf trio. Their real builders
    // compile only behind the feature (see `register_real_l2_components`),
    // so admitting them in the base build would leave components with no
    // builder at all.
    cfg!(feature = "phase2")
        && matches!(
            (kind, name),
            (Processor, "protobuf_to_arrow" | "arrow_to_protobuf") | (Codec, "protobuf")
        )
}

impl PlaygroundComponent {
    fn check_required(&self, config: &Option<serde_json::Value>) -> Result<(), Error> {
        for field in self.required {
            if config
                .as_ref()
                .and_then(|v| v.get(*field))
                .is_none_or(serde_json::Value::is_null)
            {
                return Err(Error::Config(format!(
                    "{:?} '{}' requires '{}' (structural check only)",
                    self.kind, self.name, field
                )));
            }
        }
        Ok(())
    }
}

/// Serialize the whitelist for `capabilities()` consumers.
pub fn advertised_components() -> Vec<serde_json::Value> {
    PLAYGROUND_COMPONENTS
        .iter()
        .map(|component| {
            serde_json::json!({
                "kind": component.kind,
                "name": component.name,
                "deprecated": component.deprecated,
                "support": if component.deprecated { "rejected" }
                    else if component.kind == ComponentKind::Processor && component.name == "sql" {
                        // The base build runs the bounded sandbox SQL subset;
                        // the heavy build registers the real DataFusion
                        // processor, which is full execute.
                        if cfg!(feature = "phase2") { "execute" } else { "subset" }
                    }
                    else if executable(component.kind, component.name) { "execute" }
                    else { "structure" },
            })
        })
        .collect()
}

/// Real plugin builders use the same construction path as native. Stream
/// buffers are handled by the compiler: memory is a no-op and the two
/// processing-time windows use the kernel operator, not legacy tokio timers.
/// Phase-2 additions (the protobuf trio and the full SQL engine) compile
/// only behind the `phase2` feature.
fn register_real_l2_components() {
    let _ = arkflow_plugin::input::generate::init();
    let _ = arkflow_plugin::input::memory::init();
    let _ = arkflow_plugin::input::multiple_inputs::init();
    let _ = arkflow_plugin::output::stdout::init();
    let _ = arkflow_plugin::output::drop::init();
    let _ = arkflow_plugin::processor::json::init();
    let _ = arkflow_plugin::processor::batch::init();
    let _ = arkflow_plugin::codec::json::init();
    let _ = arkflow_plugin::codec::debezium::init();

    // Registered before the stub loop, so in the heavy build the real SQL
    // builder wins over the bounded-SQL stub registration below.
    #[cfg(feature = "phase2")]
    {
        let _ = arkflow_plugin::processor::sql::init();
        let _ = arkflow_plugin::processor::protobuf::init();
        let _ = arkflow_plugin::codec::protobuf::init();
    }
}

/// `register_*_builder` rejects duplicate registrations, so callers guard
/// with [`register_once`] (the registries are process-lifetime singletons).
pub fn register_playground_components() {
    register_real_l2_components();
    for component in PLAYGROUND_COMPONENTS {
        // The real builder is already registered (and is the more honest
        // one): a stub would only downgrade construction fidelity.
        if component.kind != ComponentKind::Buffer
            && !(component.kind == ComponentKind::Processor && component.name == "sql")
            && executable(component.kind, component.name)
        {
            continue;
        }
        match component.kind {
            ComponentKind::Input => {
                let builder: Arc<dyn InputBuilder> = if component.deprecated {
                    Arc::new(RejectedInputBuilder(component.name))
                } else {
                    Arc::new(StubInputBuilder(component))
                };
                let _ = register_input_builder(component.name, builder);
            }
            ComponentKind::Output => {
                let builder: Arc<dyn OutputBuilder> = if component.deprecated {
                    Arc::new(RejectedOutputBuilder(component.name))
                } else {
                    Arc::new(StubOutputBuilder(component))
                };
                let _ = register_output_builder(component.name, builder);
            }
            ComponentKind::Processor => {
                let builder: Arc<dyn ProcessorBuilder> = if component.deprecated {
                    Arc::new(RejectedProcessorBuilder(component.name))
                } else {
                    Arc::new(PlaygroundProcessorBuilder(component))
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
                    Arc::new(StubCodecBuilder(component))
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

struct StubInputBuilder(&'static PlaygroundComponent);

impl InputBuilder for StubInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        self.0.check_required(config)?;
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

struct StubOutputBuilder(&'static PlaygroundComponent);

impl OutputBuilder for StubOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        self.0.check_required(config)?;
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

struct PlaygroundProcessorBuilder(&'static PlaygroundComponent);

impl ProcessorBuilder for PlaygroundProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        self.0.check_required(config)?;
        if self.0.name == "sql" {
            // Out-of-subset queries keep L1 structure/DAG support. The
            // document admission pass will reject them before execution.
            if config
                .as_ref()
                .and_then(|c| c["query"].as_str())
                .is_none_or(|q| q.trim().is_empty())
            {
                return Err(Error::Config(
                    "sql requires a non-empty query string".into(),
                ));
            }
            if let Ok(plan) = crate::sql::Select::compile(config.as_ref()) {
                return Ok(Arc::new(plan));
            }
        }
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

struct StubCodecBuilder(&'static PlaygroundComponent);

impl CodecBuilder for StubCodecBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Codec>, Error> {
        self.0.check_required(config)?;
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
