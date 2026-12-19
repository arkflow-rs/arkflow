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
use crate::component;
use arkflow_core::codec::{Codec, CodecBuilder, Decoder, Encoder};
use arkflow_core::component::{register_codec_metadata, ComponentMetadata};
use arkflow_core::{codec, Bytes, Error, MessageBatch, Resource};
use async_trait::async_trait;
use datafusion::arrow;
use serde_json::Value;
use std::sync::Arc;

struct JsonCodec;

#[async_trait]
impl Encoder for JsonCodec {
    async fn encode(&self, batch: MessageBatch) -> Result<Vec<Bytes>, Error> {
        let mut buf = Vec::new();
        let mut writer = arrow::json::LineDelimitedWriter::new(&mut buf);
        writer
            .write(&batch)
            .map_err(|e| Error::Process(format!("Arrow JSON Serialization error: {}", e)))?;
        writer.finish().map_err(|e| {
            Error::Process(format!("Arrow JSON Serialization Complete Error: {}", e))
        })?;
        let json_str = String::from_utf8(buf)
            .map_err(|e| Error::Process(format!("Conversion to UTF-8 string failed:{}", e)))?;
        let new_batch: Vec<Bytes> = json_str.lines().map(|s| s.as_bytes().to_vec()).collect();
        Ok(new_batch)
    }
}

#[async_trait]
impl Decoder for JsonCodec {
    async fn decode(&self, b: Vec<Bytes>) -> Result<MessageBatch, Error> {
        // Decode-error policy lives at the engine level (`on_error` on
        // `CodecConfig`, structured-dlq); the plugin only implements the
        // plain fail path.
        let json_data: Vec<u8> = b.join(b"\n" as &[u8]);

        let arrow = component::json::try_to_arrow(&json_data, None)?;
        Ok(MessageBatch::new_arrow(arrow))
    }
}

pub(crate) struct JsonCodecBuilder;
impl CodecBuilder for JsonCodecBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Codec>, Error> {
        Ok(Arc::new(JsonCodec))
    }
}

/// Register the json codec (builder + docs metadata). Public for the wasm
/// sandbox's L2 registry, which runs the real plugin builders for the
/// execute subset.
pub fn init() -> Result<(), Error> {
    codec::register_codec_builder("json", Arc::new(JsonCodecBuilder))?;
    register_codec_metadata(
        ComponentMetadata::with_schema(
            "json",
            "Encodes/decodes Arrow RecordBatches as JSON byte payloads.",
            serde_json::json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
        )
        .with_optional(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_resource() -> Resource {
        Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        }
    }

    #[tokio::test]
    async fn test_json_codec_encode() {
        let codec = JsonCodec;

        // Create a simple message batch
        let batch = MessageBatch::new_binary(vec![
            br#"{"name":"Alice","age":30}"#.to_vec(),
            br#"{"name":"Bob","age":25}"#.to_vec(),
        ])
        .unwrap();

        let result = codec.encode(batch).await;
        assert!(result.is_ok());
        let encoded = result.unwrap();

        // Should have encoded the data
        assert!(!encoded.is_empty());
    }

    #[tokio::test]
    async fn test_json_codec_decode() {
        let codec = JsonCodec;

        let json_data = vec![
            br#"{"name":"Alice","age":30}"#.to_vec(),
            br#"{"name":"Bob","age":25}"#.to_vec(),
        ];

        let result = codec.decode(json_data).await;
        assert!(result.is_ok());
        let batch = result.unwrap();

        // Should have decoded to a message batch
        assert!(!batch.is_empty());
    }

    #[tokio::test]
    async fn test_json_codec_encode_decode_roundtrip() {
        let codec = JsonCodec;

        let original_data = vec![
            br#"{"id":1,"value":"test1"}"#.to_vec(),
            br#"{"id":2,"value":"test2"}"#.to_vec(),
        ];

        // Decode
        let batch = codec.decode(original_data.clone()).await.unwrap();

        // Encode
        let encoded = codec.encode(batch.clone()).await.unwrap();

        // Decode again
        let final_batch = codec.decode(encoded).await.unwrap();

        // Both batches should have the same number of rows
        assert_eq!(batch.len(), final_batch.len());
    }

    #[tokio::test]
    async fn test_json_codec_decode_empty() {
        let codec = JsonCodec;
        let result = codec.decode(vec![]).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_json_codec_decode_invalid_json() {
        let codec = JsonCodec;
        let invalid_data = vec![b"{invalid json}".to_vec()];
        let result = codec.decode(invalid_data).await;
        // Invalid JSON must surface as a decode error, never as a silent
        // success (the old `is_err() || is_ok()` form was a tautology).
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_json_codec_builder() {
        let builder = JsonCodecBuilder;
        let result = builder.build(Some("test-codec"), &None, &create_test_resource());

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_json_codec_builder_with_config() {
        let builder = JsonCodecBuilder;
        let config = serde_json::json!({});

        let result = builder.build(Some("test-codec"), &Some(config), &create_test_resource());

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_json_codec_encode_single_message() {
        let codec = JsonCodec;
        let batch = MessageBatch::new_binary(vec![br#"{"test":"data"}"#.to_vec()]).unwrap();

        let result = codec.encode(batch).await;
        assert!(result.is_ok());
        let encoded = result.unwrap();

        assert!(!encoded.is_empty());
    }

    #[tokio::test]
    async fn test_json_codec_decode_complex_json() {
        let codec = JsonCodec;

        let complex_json = vec![
            br#"{"user":{"name":"Alice","tags":["admin","user"]},"active":true}"#.to_vec(),
            br#"{"user":{"name":"Bob","tags":["user"]},"active":false}"#.to_vec(),
        ];

        let result = codec.decode(complex_json).await;
        assert!(result.is_ok());
        let batch = result.unwrap();

        assert!(!batch.is_empty());
    }

    #[tokio::test]
    async fn test_json_codec_merged_decode_widens_int_float_and_keeps_late_fields() {
        // Regression: merged (whole-batch) decode must infer the schema from
        // ALL records. Inference limited to the first record inferred `v` as
        // Int64 and never saw `tag`, so `{"v":1.5}` was silently truncated
        // to 1 and the `tag` column was silently dropped.
        let codec = JsonCodec;
        let batch = codec
            .decode(vec![
                br#"{"v":1}"#.to_vec(),
                br#"{"v":1.5}"#.to_vec(),
                br#"{"v":2.9,"tag":"x"}"#.to_vec(),
            ])
            .await
            .unwrap();

        assert_eq!(batch.len(), 3);
        let schema = batch.record_batch().schema();
        let v_field = schema.field_with_name("v").unwrap();
        assert_eq!(
            v_field.data_type(),
            &arrow::datatypes::DataType::Float64,
            "Int64 + Float64 across records must widen to Float64, not truncate"
        );
        let tag_field = schema.field_with_name("tag").unwrap();
        assert_eq!(
            tag_field.data_type(),
            &arrow::datatypes::DataType::Utf8,
            "fields first seen in later records must still become columns"
        );
        assert!(tag_field.is_nullable());

        use datafusion::arrow::array::AsArray;
        let v_col = batch.record_batch().column_by_name("v").unwrap();
        let v = v_col.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        assert_eq!(v.value(0), 1.0);
        assert_eq!(v.value(1), 1.5);
        assert_eq!(v.value(2), 2.9);

        let tag_col = batch.record_batch().column_by_name("tag").unwrap();
        assert!(tag_col.is_null(0));
        assert!(tag_col.is_null(1));
        assert!(!tag_col.is_null(2));
    }

    #[tokio::test]
    async fn test_json_codec_merged_decode_all_int_stays_int64() {
        // Full-batch inference widens only when needed: an all-integer
        // column must stay Int64.
        let codec = JsonCodec;
        let batch = codec
            .decode(vec![
                br#"{"v":1}"#.to_vec(),
                br#"{"v":2}"#.to_vec(),
                br#"{"v":3}"#.to_vec(),
            ])
            .await
            .unwrap();

        assert_eq!(batch.len(), 3);
        let schema = batch.record_batch().schema();
        let v_field = schema.field_with_name("v").unwrap();
        assert_eq!(v_field.data_type(), &arrow::datatypes::DataType::Int64);
        use datafusion::arrow::array::AsArray;
        let v_col = batch.record_batch().column_by_name("v").unwrap();
        let v = v_col.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(v.value(0), 1);
        assert_eq!(v.value(1), 2);
        assert_eq!(v.value(2), 3);
    }
}
