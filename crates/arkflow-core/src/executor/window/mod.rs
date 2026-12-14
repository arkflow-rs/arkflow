//! Columnar window operator: vectorized tumbling window assignment with
//! keyed aggregation state, watermark and processing-time triggers.
//!
//! Assignment is O(1) full-column computations over the timestamp column
//! (`window_start = ts.div_euclid(size) * size`); rows are grouped per batch
//! and merged into per-(window, key) aggregate buffers held in the state
//! backend. Watermarks (or the processing-time trigger) fire windows whose
//! end has passed, emitting the aggregate batch downstream.

mod aggregate;
mod firing;
mod operator;

#[cfg(test)]
mod tests;

pub(crate) use firing::{WindowKind, WindowOperatorConfig, WindowTrigger};
pub(crate) use operator::ColumnarWindowOperator;

use crate::Error;

/// Build the columnar window operator for an out-of-kernel event-time replay
/// driver (the browser sandbox executes a stream's window buffer as a
/// watermark-triggered window). Parsing and validation are the graph
/// builder's own (`WindowOperatorConfig` deserialize + `validate`), and the
/// returned processor is the same [`ColumnarWindowOperator`] the kernel runs
/// for Job DAG windows — driven through `process` (accumulate),
/// `on_watermark` (fire windows past their end) and `finish` (drain at EOS).
///
/// The caller supplies the state backend; a sandbox uses
/// [`crate::state::InMemoryStateBackend`] since the replay has no durable
/// state surface.
pub fn replay_window_operator(
    config: serde_json::Value,
    backend: std::sync::Arc<dyn crate::state::StateBackend>,
    namespace: impl Into<String>,
) -> Result<std::sync::Arc<dyn crate::processor::Processor>, Error> {
    let config: WindowOperatorConfig = serde_json::from_value(config)
        .map_err(|error| Error::Config(format!("window operator config invalid: {error}")))?;
    config.validate()?;
    Ok(std::sync::Arc::new(ColumnarWindowOperator::for_replay(
        config, backend, namespace,
    )))
}

/// Build a compiled Stream window for bounded, process-local playback.
/// The regular operator performs assignment, buffering, firing and draining;
/// no persistence or recovery is implied by this entry point.
pub fn replay_window(
    config: &serde_json::Value,
    format_version: u32,
) -> Result<std::sync::Arc<dyn crate::processor::Processor>, crate::Error> {
    let config: WindowOperatorConfig = serde_json::from_value(config.clone())?;
    config.validate()?;
    if !config.legacy_payload || config.trigger != WindowTrigger::ProcessingTime {
        return Err(crate::Error::Config(
            "replay requires a processing-time Stream buffer".into(),
        ));
    }
    let backend = crate::state::InMemoryStateBackend::new(format_version)?;
    Ok(std::sync::Arc::new(ColumnarWindowOperator::new(
        config,
        std::sync::Arc::new(backend),
        "replay",
    )))
}

// Names below exist for the extracted `tests` module (and the test modules
// nested inside it), reached through `use super::*` /
// `use crate::executor::window::*`; they are compiled out of the non-test
// library build.
#[cfg(test)]
pub(crate) use aggregate::{
    decode_buffer, encode_buffer, numeric_array, AggregateBuffer, NumericKind, NumericValue,
};
#[cfg(test)]
pub(crate) use firing::default_max_buffered_keys;
#[cfg(test)]
pub(crate) use operator::{
    append_late_session_output, compensate_window_acks, filter_window_batch,
    mark_late_session_batch,
};

// Bindings the extracted test modules reach through glob imports, mirroring
// the former file-level import list (test-used subset only).
#[cfg(test)]
use crate::input::Ack;
#[cfg(test)]
use crate::job::LateEventPolicy;
#[cfg(test)]
use crate::processor::Processor;
#[cfg(test)]
use crate::state::StateBackend;
#[cfg(test)]
use crate::MessageBatchRef;
#[cfg(test)]
use crate::ProcessResult;
#[cfg(test)]
use async_trait::async_trait;
#[cfg(test)]
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, StringArray, UInt64Array,
};
#[cfg(test)]
use datafusion::arrow::datatypes::{DataType, Field, Schema};
#[cfg(test)]
use datafusion::arrow::record_batch::RecordBatch;
#[cfg(test)]
use std::sync::Arc;
