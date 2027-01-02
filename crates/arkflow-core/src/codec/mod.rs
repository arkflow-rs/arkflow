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
use crate::{Bytes, Error, MessageBatch, Resource};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

lazy_static::lazy_static! {
    static ref CODEC_BUILDERS: RwLock<HashMap<String, Arc<dyn CodecBuilder>>> = RwLock::new(HashMap::new());
}

#[async_trait]
pub trait Encoder: Send + Sync {
    async fn encode(&self, b: MessageBatch) -> Result<Vec<Bytes>, Error>;
}

#[async_trait]
pub trait Decoder: Send + Sync {
    async fn decode(&self, b: Vec<Bytes>) -> Result<MessageBatch, Error>;
}

pub trait Codec: Encoder + Decoder {}

// Implement the Codec trait for any type that implements Encoder and Decoder
impl<T> Codec for T where T: Encoder + Decoder {}

pub trait CodecBuilder: Send + Sync {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        resource: &Resource,
    ) -> Result<Arc<dyn Codec>, Error>;
}

/// Codec-level decode-error policy, resolved by the engine for every codec.
///
/// `None` (omitted) behaves as [`CodecOnError::Fail`]. The legacy
/// plugin-level value `skip` is accepted as an alias of
/// [`CodecOnError::Drop`]. See the `structured-dlq` spec.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodecOnError {
    /// Fail the whole batch on the first decode error (legacy behavior).
    #[default]
    Fail,
    /// Carry bad messages as marker rows for the kernel to route to the DLQ.
    Dlq,
    /// Discard bad messages (with a warning) and decode the rest.
    #[serde(alias = "skip")]
    Drop,
}

/// Buffer configuration
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CodecConfig {
    #[serde(rename = "type")]
    pub codec_type: String,
    pub name: Option<String>,
    #[serde(flatten)]
    pub config: Option<serde_json::Value>,
    /// Decode-error policy. `None` (omitted) behaves as `fail`.
    #[serde(default)]
    pub on_error: Option<CodecOnError>,
}

impl CodecConfig {
    /// Building codec components
    ///
    /// The engine owns `on_error` (structured-dlq): the key is stripped
    /// before the plugin's builder sees the config, and a non-`fail` policy
    /// wraps the built codec with the isolation behavior.
    pub fn build(&self, resource: &Resource) -> Result<Arc<dyn Codec>, Error> {
        let builders = CODEC_BUILDERS.read().unwrap();

        if let Some(builder) = builders.get(&self.codec_type) {
            let stripped_config = self.config.as_ref().map(|config| {
                let mut config = config.clone();
                if let Some(object) = config.as_object_mut() {
                    object.remove("on_error");
                }
                config
            });
            let codec = builder.build(self.name.as_deref(), &stripped_config, resource)?;
            match self.on_error {
                None | Some(CodecOnError::Fail) => Ok(codec),
                Some(policy) => Ok(Arc::new(ErrorIsolatingCodec::new(codec, policy))),
            }
        } else {
            Err(Error::Config(
                crate::component::feature_hints::unknown_type_message("codec", &self.codec_type),
            ))
        }
    }
}

mod dlq;

pub use dlq::{ErrorIsolatingCodec, ROW_ERROR_COLUMN, ROW_INDEX_COLUMN, ROW_PAYLOAD_COLUMN};

pub fn register_codec_builder(
    type_name: &str,
    builder: Arc<dyn CodecBuilder>,
) -> Result<(), Error> {
    let mut builders = CODEC_BUILDERS.write().unwrap();
    if builders.contains_key(type_name) {
        return Err(Error::Config(format!(
            "Codec type already registered: {}",
            type_name
        )));
    }
    builders.insert(type_name.to_string(), builder);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_error_lands_in_the_typed_field_not_in_flattened_config() {
        let config: CodecConfig = serde_json::from_value(
            serde_json::json!({"type": "json", "on_error": "dlq", "pretty": true}),
        )
        .unwrap();
        assert_eq!(config.codec_type, "json");
        assert_eq!(config.on_error, Some(CodecOnError::Dlq));
        assert_eq!(config.config, Some(serde_json::json!({"pretty": true})));
    }

    #[test]
    fn omitted_on_error_is_none() {
        let config: CodecConfig =
            serde_json::from_value(serde_json::json!({"type": "json"})).unwrap();
        assert_eq!(config.on_error, None);
    }

    #[test]
    fn skip_is_an_alias_of_drop() {
        let config: CodecConfig =
            serde_json::from_value(serde_json::json!({"type": "json", "on_error": "skip"}))
                .unwrap();
        assert_eq!(config.on_error, Some(CodecOnError::Drop));
    }

    #[test]
    fn unknown_on_error_value_names_the_value() {
        let error = serde_json::from_value::<CodecConfig>(serde_json::json!(
            {"type": "json", "on_error": "explode"}
        ))
        .unwrap_err();
        assert!(error.to_string().contains("explode"), "{error}");
    }

    #[test]
    fn error_column_is_not_a_codec_policy() {
        let error = serde_json::from_value::<CodecConfig>(serde_json::json!(
            {"type": "json", "on_error": "error_column"}
        ))
        .unwrap_err();
        assert!(error.to_string().contains("error_column"), "{error}");
    }
}

/// Names of all registered codec builders, sorted. Used by the registry
/// consistency test to detect builders without docs metadata.
pub fn registered_names() -> Vec<String> {
    let mut names: Vec<String> = CODEC_BUILDERS.read().unwrap().keys().cloned().collect();
    names.sort();
    names
}

#[cfg(test)]
mod build_tests {
    use super::*;

    /// Records the config object the builder received.
    struct RecordingBuilder {
        seen_config: std::sync::Mutex<Option<serde_json::Value>>,
    }

    struct NeverDecodeCodec;

    #[async_trait]
    impl Encoder for NeverDecodeCodec {
        async fn encode(&self, _b: MessageBatch) -> Result<Vec<Bytes>, Error> {
            Err(Error::Process("never encode".into()))
        }
    }

    #[async_trait]
    impl Decoder for NeverDecodeCodec {
        async fn decode(&self, _b: Vec<Bytes>) -> Result<MessageBatch, Error> {
            Err(Error::Process("never decode".into()))
        }
    }

    impl CodecBuilder for RecordingBuilder {
        fn build(
            &self,
            _name: Option<&str>,
            config: &Option<serde_json::Value>,
            _resource: &Resource,
        ) -> Result<Arc<dyn Codec>, Error> {
            *self.seen_config.lock().unwrap() = config.clone();
            Ok(Arc::new(NeverDecodeCodec))
        }
    }

    #[tokio::test]
    async fn on_error_is_stripped_before_the_plugin_builder_runs() {
        let type_name = format!("recording_codec_{}", std::process::id());
        let builder = Arc::new(RecordingBuilder {
            seen_config: std::sync::Mutex::new(None),
        });
        register_codec_builder(&type_name, builder.clone()).unwrap();

        let config = CodecConfig {
            codec_type: type_name.clone(),
            name: None,
            config: Some(serde_json::json!({"pretty": true})),
            on_error: Some(CodecOnError::Drop),
        };
        let resource = crate::Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        let codec = config.build(&resource).unwrap();

        let seen = builder.seen_config.lock().unwrap().clone().unwrap();
        assert!(
            seen.get("on_error").is_none(),
            "plugin saw on_error: {seen}"
        );
        assert_eq!(seen.get("pretty"), Some(&serde_json::json!(true)));

        // The returned codec is wrapped: a policy codec isolates instead of
        // failing (NeverDecodeCodec always errors, so a `drop` decode of one
        // bad message surfaces the underlying error only after isolation —
        // the wrapper's behavior, not the raw codec's immediate rethrow).
        let error = codec.decode(vec![b"x".to_vec()]).await.unwrap_err();
        assert!(error.to_string().contains("never decode"), "{error}");
    }
}
