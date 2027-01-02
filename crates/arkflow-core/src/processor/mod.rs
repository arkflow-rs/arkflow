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

//! Processor component module
//!
//! The processor component is responsible for transforming, filtering, enriching, and so on.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::{Error, MessageBatchRef, ProcessResult, Resource};

lazy_static::lazy_static! {
    static ref PROCESSOR_BUILDERS: RwLock<HashMap<String, Arc<dyn ProcessorBuilder>>> = RwLock::new(HashMap::new());
}

/// Characteristic interface of the processor component
#[async_trait]
pub trait Processor: Send + Sync {
    /// Process messages using Arc for zero-copy
    ///
    /// # Zero-Copy Example
    ///
    /// ```rust,no_run
    /// use arkflow_core::{MessageBatchRef, ProcessResult};
    /// use arkflow_core::Error;
    ///
    /// struct MyProcessor;
    ///
    /// impl MyProcessor {
    ///     async fn process(&self, batch: MessageBatchRef) -> Result<ProcessResult, Error> {
    ///         // Forward without copying
    ///         Ok(ProcessResult::Single(batch))
    ///     }
    /// }
    /// ```
    ///
    /// # Conditional Processing
    ///
    /// ```rust,no_run
    /// use arkflow_core::{MessageBatch, MessageBatchRef, ProcessResult, Error};
    /// use std::sync::Arc;
    ///
    /// fn needs_transform(_: &MessageBatchRef) -> bool { false }
    /// fn transform(_: &MessageBatch) -> Result<MessageBatch, Error> {
    ///     Ok(MessageBatch::new_binary(vec![]).unwrap())
    /// }
    ///
    /// struct MyProcessor;
    ///
    /// impl MyProcessor {
    ///     async fn process(&self, batch: MessageBatchRef) -> Result<ProcessResult, Error> {
    ///         if needs_transform(&batch) {
    ///             let new_batch = transform(&*batch)?;
    ///             Ok(ProcessResult::Single(Arc::new(new_batch)))
    ///         } else {
    ///             Ok(ProcessResult::Single(batch))
    ///         }
    ///     }
    /// }
    /// ```
    async fn process(&self, batch: MessageBatchRef) -> Result<ProcessResult, Error>;

    /// Process a batch while allowing stateful processors to take ownership
    /// of its source acknowledgement. Stateless processors use the default
    /// implementation; a processor that buffers input can return a
    /// `ProcessResult` carrying a replacement acknowledgement once the
    /// buffered data is emitted.
    async fn process_with_ack(
        &self,
        batch: MessageBatchRef,
        _ack: Arc<dyn crate::input::Ack>,
    ) -> Result<ProcessResult, Error> {
        self.process(batch).await
    }

    /// Flush processor-owned state when an upstream bounded source reaches
    /// EOS. Stateless processors have nothing to emit; buffering processors
    /// may return an output carrying the acknowledgements for their retained
    /// input deliveries.
    async fn finish(&self) -> Result<ProcessResult, Error> {
        Ok(ProcessResult::None)
    }

    /// Give a processor a chance to fire a processing-time trigger while its
    /// input is idle. Stateful timers use this hook; ordinary processors keep
    /// the no-op default.
    async fn on_tick(&self) -> Result<ProcessResult, Error> {
        Ok(ProcessResult::None)
    }

    /// Receive a watermark control event. Window-like processors may emit
    /// aggregates whose end has passed the watermark; ordinary processors
    /// keep the no-op default and the kernel forwards the control envelope.
    async fn on_watermark(&self, _watermark_ms: i64) -> Result<ProcessResult, Error> {
        Ok(ProcessResult::None)
    }

    /// Turn off the processor
    async fn close(&self) -> Result<(), Error>;

    /// Opt into row isolation for an explicit `drop` without an error
    /// sink. Return true only for a known bad record and when replaying
    /// sub-batches is safe. `Error::Process` alone is not proof: it can
    /// also represent a failed query, remote request or configuration.
    fn can_isolate_record_error(&self, _batch: &MessageBatchRef, _error: &Error) -> bool {
        false
    }

    /// Does this processor mark individual failed rows for standalone
    /// `drop`? Ordinary data columns must not opt a processor in. A marker
    /// producer can reject reserved-name collisions before processing.
    fn standalone_row_errors(&self, _input: &MessageBatchRef) -> Result<bool, Error> {
        Ok(false)
    }

    /// Learn the operator's error policy after build (structured-dlq). The
    /// adapter invokes this once after build, before the processor is
    /// shared, so implementations MUST use interior mutability (for example
    /// an atomic) rather than expecting `&mut`. The default accepts
    /// `Fail`/`Dlq`/`Drop` as a no-op — the kernel applies those policies
    /// itself — and rejects `ErrorColumn`, which only processors
    /// implementing the row-error protocol can support.
    fn set_error_policy(&self, policy: ProcessorOnError) -> Result<(), Error> {
        match policy {
            ProcessorOnError::ErrorColumn => Err(Error::Config(
                "this processor does not implement the row-error protocol; on_error: \
                 error_column is not supported"
                    .into(),
            )),
            _ => Ok(()),
        }
    }

    /// Inject this chain's runtime metrics handle after build (data-plane
    /// observability). Processors that issue AI calls record per-call token,
    /// latency, rate-limit, circuit-breaker, and validation counters into this
    /// handle. The default implementation is a no-op.
    fn set_metrics(&self, _metrics: Arc<crate::executor::metrics::ChainMetrics>) {}
}

impl ProcessorOnError {
    /// Parse the compiled `__arkflow_on_error` string.
    pub fn parse(value: Option<&str>) -> Self {
        match value {
            Some("dlq") => Self::Dlq,
            Some("drop") => Self::Drop,
            Some("error_column") => Self::ErrorColumn,
            _ => Self::Fail,
        }
    }
}

/// Processor-level error policy.
///
/// `None` (omitted) keeps the legacy behavior: route the failed batch to
/// `error_output` when one is configured, otherwise fail the operator.
/// An explicit [`ProcessorOnError::Fail`] never routes to `error_output`.
/// See the `structured-dlq` spec.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessorOnError {
    /// Fail the operator; never route to `error_output`.
    #[default]
    Fail,
    /// Route failed records to `error_output` as dead-letter envelope rows.
    Dlq,
    /// Discard failed records (with a warning) and continue.
    Drop,
    /// Pass failed rows downstream with the error text in an `__error` column.
    /// Only valid on processors that implement the row-error protocol.
    ErrorColumn,
}

/// Processor configuration
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProcessorConfig {
    #[serde(rename = "type")]
    pub processor_type: String,
    pub name: Option<String>,
    #[serde(flatten)]
    pub config: Option<serde_json::Value>,
    /// Error policy. `None` (omitted) keeps the legacy routing behavior.
    #[serde(default)]
    pub on_error: Option<ProcessorOnError>,
}

impl ProcessorConfig {
    /// Build the processor components according to the configuration
    pub fn build(&self, resource: &Resource) -> Result<Arc<dyn Processor>, Error> {
        let builders = PROCESSOR_BUILDERS.read().unwrap();

        if let Some(builder) = builders.get(&self.processor_type) {
            builder.build(self.name.as_deref(), &self.config, resource)
        } else {
            Err(Error::Config(
                crate::component::feature_hints::unknown_type_message(
                    "processor",
                    &self.processor_type,
                ),
            ))
        }
    }
}

pub trait ProcessorBuilder: Send + Sync {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error>;
}

pub fn register_processor_builder(
    type_name: &str,
    builder: Arc<dyn ProcessorBuilder>,
) -> Result<(), Error> {
    let mut builders = PROCESSOR_BUILDERS.write().unwrap();
    if builders.contains_key(type_name) {
        return Err(Error::Config(format!(
            "Processor type already registered: {}",
            type_name
        )));
    }
    builders.insert(type_name.to_string(), builder);
    Ok(())
}

/// Names of all registered processor builders, sorted. Used by the registry
/// consistency test to detect builders without docs metadata.
pub fn registered_names() -> Vec<String> {
    let mut names: Vec<String> = PROCESSOR_BUILDERS.read().unwrap().keys().cloned().collect();
    names.sort();
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_error_lands_in_the_typed_field_not_in_flattened_config() {
        let config: ProcessorConfig = serde_json::from_value(serde_json::json!({
            "type": "sql", "on_error": "dlq", "query": "SELECT 1"
        }))
        .unwrap();
        assert_eq!(config.on_error, Some(ProcessorOnError::Dlq));
        assert_eq!(
            config.config,
            Some(serde_json::json!({"query": "SELECT 1"}))
        );
    }

    #[test]
    fn omitted_on_error_is_none() {
        let config: ProcessorConfig =
            serde_json::from_value(serde_json::json!({"type": "sql"})).unwrap();
        assert_eq!(config.on_error, None);
    }

    #[test]
    fn unknown_on_error_value_names_the_value() {
        let error = serde_json::from_value::<ProcessorConfig>(serde_json::json!(
            {"type": "sql", "on_error": "explode"}
        ))
        .unwrap_err();
        assert!(error.to_string().contains("explode"), "{error}");
    }
}
