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

//! Stream configuration — the legacy YAML stream schema.
//!
//! The linear-pipeline executor that used to live here is retired: streams
//! compile to JobSpecs (`executor::stream_compiler`) and execute on the
//! unified kernel (`executor::task::run_graph`). This module keeps the
//! configuration type as the compiler's input and the control plane's
//! resource identity.

use crate::wal::WalConfig;
use crate::Error;

/// Stream configuration
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StreamConfig {
    /// Stable logical identifier used by the control plane. Older
    /// configurations may omit this field and receive a deterministic
    /// `stream-<index>` identifier at runtime.
    #[serde(default)]
    pub id: Option<String>,
    pub input: crate::input::InputConfig,
    pub pipeline: crate::pipeline::PipelineConfig,
    pub output: crate::output::OutputConfig,
    pub error_output: Option<crate::output::OutputConfig>,
    pub buffer: Option<crate::buffer::BufferConfig>,
    pub durability: Option<WalConfig>,
    /// Optional state contract for legacy streams that compile to a stateful
    /// Job operator (for example a tumbling or session window). Durable
    /// state belongs in a declarative `jobs` entry with a checkpoint policy;
    /// legacy streams may explicitly opt into `ephemeral` state for local,
    /// non-recoverable windowing.
    #[serde(default)]
    pub state: Option<crate::job::StateSpec>,
    pub temporary: Option<Vec<crate::temporary::TemporaryConfig>>,
    /// Dead-letter queue settings. Requires `error_output`; see the
    /// `structured-dlq` spec.
    #[serde(default)]
    pub dlq: Option<DlqConfig>,
}

/// Dead-letter queue settings for a stream.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DlqConfig {
    /// Maximum byte length of `__dlq_payload` and `__dlq_error_msg` in the
    /// dead-letter envelope.
    #[serde(default = "default_max_payload_bytes")]
    pub max_payload_bytes: u64,
    /// Consecutive disposed records that trip the circuit breaker of an
    /// operator. `None` (omitted) disables the breaker; `Some(0)` is a
    /// configuration error — omit the field to disable it.
    #[serde(default)]
    pub max_consecutive_errors: Option<usize>,
}

fn default_max_payload_bytes() -> u64 {
    65_536
}

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            max_payload_bytes: default_max_payload_bytes(),
            max_consecutive_errors: None,
        }
    }
}

impl DlqConfig {
    pub fn validate(&self) -> Result<(), Error> {
        if self.max_payload_bytes == 0 {
            return Err(Error::Config(
                "dlq.max_payload_bytes must be at least 1".into(),
            ));
        }
        if self.max_consecutive_errors == Some(0) {
            return Err(Error::Config(
                "dlq.max_consecutive_errors must be at least 1; omit the field to disable the \
                 breaker"
                    .into(),
            ));
        }
        Ok(())
    }
}

impl StreamConfig {
    /// Return the configured ID, or the deterministic compatibility ID for a
    /// legacy configuration that does not contain one.
    pub fn effective_id(&self, index: usize) -> String {
        self.id.clone().unwrap_or_else(|| format!("stream-{index}"))
    }

    /// Validate the configured ID when present. IDs are intentionally kept
    /// URL-safe because they are also used as control-plane resource names.
    pub fn validate_id(&self, index: usize) -> Result<(), Error> {
        let Some(id) = &self.id else {
            return Ok(());
        };

        if id.is_empty()
            || !id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(Error::Config(format!(
                "Invalid stream id '{}' at index {}; use non-empty letters, numbers, '-' or '_'",
                id, index
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(id: Option<&str>) -> StreamConfig {
        StreamConfig {
            dlq: None,
            id: id.map(str::to_owned),
            input: crate::input::InputConfig {
                input_type: "generate".into(),
                name: None,
                codec: None,
                config: None,
            },
            pipeline: crate::pipeline::PipelineConfig {
                thread_num: 1,
                processors: vec![],
            },
            output: crate::output::OutputConfig {
                on_error: None,
                output_type: "drop".into(),
                name: None,
                codec: None,
                config: None,
            },
            error_output: None,
            buffer: None,
            durability: None,
            state: None,
            temporary: None,
        }
    }

    #[test]
    fn effective_id_falls_back_to_index() {
        assert_eq!(stream(None).effective_id(2), "stream-2");
        assert_eq!(stream(Some("orders")).effective_id(0), "orders");
    }

    #[test]
    fn validate_id_rejects_unsafe_ids() {
        assert!(stream(Some("orders")).validate_id(0).is_ok());
        assert!(stream(Some("")).validate_id(0).is_err());
        assert!(stream(Some("bad id")).validate_id(0).is_err());
        assert!(stream(None).validate_id(0).is_ok());
    }

    #[test]
    fn dlq_defaults_are_valid_and_truncate_at_64kib() {
        let config = DlqConfig::default();
        assert_eq!(config.max_payload_bytes, 65_536);
        assert_eq!(config.max_consecutive_errors, None);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn dlq_rejects_zero_payload_limit() {
        let error = DlqConfig {
            max_payload_bytes: 0,
            ..DlqConfig::default()
        }
        .validate()
        .unwrap_err();
        assert!(error.to_string().contains("max_payload_bytes"), "{error}");
    }

    #[test]
    fn dlq_rejects_zero_breaker_threshold() {
        let error = DlqConfig {
            max_consecutive_errors: Some(0),
            ..DlqConfig::default()
        }
        .validate()
        .unwrap_err();
        assert!(
            error.to_string().contains("max_consecutive_errors"),
            "{error}"
        );
    }

    #[test]
    fn dlq_parses_with_documented_defaults() {
        let config: DlqConfig = serde_json::from_value(serde_json::json!({
            "max_payload_bytes": 1024,
            "max_consecutive_errors": 100
        }))
        .unwrap();
        assert_eq!(config.max_payload_bytes, 1024);
        assert_eq!(config.max_consecutive_errors, Some(100));
        // Omitted fields fall back to the documented defaults.
        let config: DlqConfig = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(config.max_payload_bytes, 65_536);
        assert_eq!(config.max_consecutive_errors, None);
    }
}
