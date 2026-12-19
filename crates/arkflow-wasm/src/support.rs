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

//! Admission is based on the actual document, including stages that
//! disappear during compilation (memory buffers) and nested input codecs.

use arkflow_core::{
    codec::CodecConfig, config::EngineConfig, input::InputConfig, job::StateDurability,
};

use crate::registry::{executable, ComponentKind};

fn require(kind: ComponentKind, name: &str) -> Result<(), String> {
    if executable(kind, name) {
        Ok(())
    } else {
        Err(format!("{kind:?} '{name}' requires native ArkFlow; only its configuration structure and graph can be checked here"))
    }
}

fn codec(config: Option<&CodecConfig>) -> Result<(), String> {
    if let Some(codec) = config {
        require(ComponentKind::Codec, &codec.codec_type)?;
    }
    Ok(())
}

/// Flatten only the scheduler, not the sources: every leaf is still built
/// by its real input builder, with its own name, codec and error policy.
pub(crate) fn leaves(input: &InputConfig) -> Result<Vec<InputConfig>, String> {
    let mut pending = vec![input.clone()];
    let mut leaves = Vec::new();
    while let Some(input) = pending.pop() {
        require(ComponentKind::Input, &input.input_type)?;
        codec(input.codec.as_ref())?;
        if input.input_type == "multiple_inputs" {
            if input.codec.is_some() {
                return Err(
                    "multiple_inputs requires a codec on each child, not on the parent".into(),
                );
            }
            let children = arkflow_plugin::input::multiple_inputs::child_inputs(&input.config)
                .map_err(|error| error.to_string())?;
            pending.extend(children.into_iter().rev());
        } else {
            leaves.push(input);
        }
    }
    Ok(leaves)
}

pub(crate) fn check(config: &EngineConfig) -> Result<(), String> {
    let [stream] = config.streams.as_slice() else {
        return Err("browser replay requires exactly one Stream".into());
    };
    if !config.jobs.is_empty()
        || stream.durability.is_some()
        || stream
            .temporary
            .as_ref()
            .is_some_and(|resources| !resources.is_empty())
        || stream
            .state
            .as_ref()
            .is_some_and(|state| state.durability != StateDurability::Ephemeral)
    {
        return Err(
            "Jobs, WAL, temporary resources and durable state require native ArkFlow".into(),
        );
    }
    leaves(&stream.input)?;
    if let Some(buffer) = &stream.buffer {
        require(ComponentKind::Buffer, &buffer.buffer_type)?;
        // On base, these windows replay their original payloads. Explicit
        // event-time fields need the heavy engine instead. Inspect only the
        // parsed window config; comments and JSON payloads are not settings.
        #[cfg(not(feature = "phase2"))]
        if matches!(
            buffer.buffer_type.as_str(),
            "tumbling_window" | "session_window"
        ) && buffer.config.as_ref().is_some_and(|fields| {
            [
                "time_field",
                "timestamp_field",
                "aggregate_fields",
                "value_fields",
            ]
            .iter()
            .any(|key| fields.get(*key).is_some())
        }) {
            return Err("event-time window replay requires the heavy Playground engine".into());
        }
    }
    for processor in &stream.pipeline.processors {
        require(ComponentKind::Processor, &processor.processor_type)?;
        // Base build only: admission into the bounded sandbox SQL subset.
        // The heavy build registers the real DataFusion processor, whose
        // construction itself validates the full SQL surface.
        #[cfg(not(feature = "phase2"))]
        if processor.processor_type == "sql" {
            crate::sql::Select::compile(processor.config.as_ref())?;
        }
    }
    for output in std::iter::once(&stream.output).chain(stream.error_output.iter()) {
        require(ComponentKind::Output, &output.output_type)?;
        codec(output.codec.as_ref())?;
    }
    if stream
        .error_output
        .as_ref()
        .is_some_and(|output| output.codec.is_some())
    {
        return Err(
            "the Playground displays DLQ envelopes; error_output codecs require native ArkFlow"
                .into(),
        );
    }
    Ok(())
}
