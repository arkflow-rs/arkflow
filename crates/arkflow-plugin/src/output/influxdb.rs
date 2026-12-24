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

//! InfluxDB output component
//!
//! Write the processed data to InfluxDB 2.x

use arkflow_core::codec::Codec;
use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use datafusion::arrow::datatypes::DataType;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;

/// InfluxDB output configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InfluxDBOutputConfig {
    /// InfluxDB server URL
    pub url: String,
    /// Organization name
    pub org: String,
    /// Bucket name
    pub bucket: String,
    /// Authentication token
    pub token: String,

    /// Measurement name
    pub measurement: String,

    /// Tag mappings (indexed fields)
    pub tags: Option<Vec<TagMapping>>,

    /// Field mappings (value fields)
    pub fields: Vec<FieldMapping>,

    /// Timestamp field name
    pub timestamp_field: Option<String>,

    /// Batch size for writes
    pub batch_size: Option<usize>,

    /// Flush interval in seconds
    pub flush_interval: Option<u64>,

    /// Retry count on failure
    pub retry_count: Option<u32>,

    /// Timeout in milliseconds
    pub timeout_ms: Option<u64>,
}

/// Tag field mapping
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TagMapping {
    /// Field name in MessageBatch
    pub field: String,
    /// Tag name in InfluxDB
    pub tag_name: String,
}

/// Field mapping
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldMapping {
    /// Field name in MessageBatch
    pub field: String,
    /// Field name in InfluxDB
    pub field_name: String,
    /// Field type (optional)
    pub field_type: Option<FieldType>,
}

/// Field type
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Float,
    Integer,
    Boolean,
    String,
}

/// InfluxDB output component
pub struct InfluxDBOutput {
    config: InfluxDBOutputConfig,
    client: Arc<Mutex<Option<Client>>>,
    batch_buffer: Arc<Mutex<Vec<String>>>,
    last_flush: Arc<Mutex<Instant>>,
    connected: AtomicBool,
}

impl InfluxDBOutput {
    /// Create a new InfluxDB output component
    pub fn new(config: InfluxDBOutputConfig) -> Result<Self, Error> {
        if config.batch_size == Some(0) {
            return Err(Error::Config(
                "InfluxDB batch_size must be greater than zero".to_string(),
            ));
        }
        // These names are written into a single line-protocol point.
        // Source Arrow column names are only used for lookup.
        validate_identifier(&config.measurement, "measurement")?;
        if let Some(tags) = &config.tags {
            for (index, tag) in tags.iter().enumerate() {
                validate_identifier(&tag.tag_name, format_args!("tags[{index}].tag_name"))?;
            }
        }
        for (index, field) in config.fields.iter().enumerate() {
            validate_identifier(
                &field.field_name,
                format_args!("fields[{index}].field_name"),
            )?;
        }
        Ok(Self {
            config,
            client: Arc::new(Mutex::new(None)),
            batch_buffer: Arc::new(Mutex::new(Vec::new())),
            last_flush: Arc::new(Mutex::new(Instant::now())),
            connected: AtomicBool::new(false),
        })
    }

    /// Get column index by name
    fn get_column_index(msg: &MessageBatch, field_name: &str) -> Option<usize> {
        let schema = msg.schema();
        for (i, field) in schema.fields().iter().enumerate() {
            if field.name() == field_name {
                return Some(i);
            }
        }
        None
    }

    /// Convert MessageBatch to InfluxDB Line Protocol
    fn convert_to_line_protocol(&self, msg: &MessageBatch) -> Result<Vec<String>, Error> {
        let mut lines = Vec::new();

        // Get measurement
        let measurement = escape_identifier(&self.config.measurement);

        // Get row count
        let num_rows = msg.len();

        for row_idx in 0..num_rows {
            // 1. Find the point's fields before validating its tags.
            // A row with no emitted fields is not a point.
            let mut field_pairs = Vec::new();
            for field_mapping in &self.config.fields {
                if let Some(col_idx) = Self::get_column_index(msg, &field_mapping.field) {
                    let column = msg.column(col_idx);

                    match field_mapping.field_type.as_ref() {
                        Some(FieldType::Float) => {
                            if let Some(value) = Self::get_float_value(column, row_idx) {
                                let escaped_key = escape_identifier(&field_mapping.field_name);
                                field_pairs.push(format!("{}={}", escaped_key, value));
                            }
                        }
                        Some(FieldType::Integer) => {
                            if let Some(value) = Self::get_int_value(column, row_idx)? {
                                let escaped_key = escape_identifier(&field_mapping.field_name);
                                field_pairs.push(format!("{}={}i", escaped_key, value));
                            }
                        }
                        Some(FieldType::Boolean) => {
                            if let Some(value) = Self::get_bool_value(column, row_idx) {
                                let escaped_key = escape_identifier(&field_mapping.field_name);
                                field_pairs.push(format!("{}={}", escaped_key, value));
                            }
                        }
                        Some(FieldType::String) | None => {
                            if let Some(value) = Self::get_string_value(column, row_idx) {
                                validate_text_value(&value, &field_mapping.field, row_idx)?;
                                let escaped_key = escape_identifier(&field_mapping.field_name);
                                let escaped_value = escape_field_value(&value);
                                field_pairs.push(format!("{}=\"{}\"", escaped_key, escaped_value));
                            }
                        }
                    }
                }
            }

            if field_pairs.is_empty() {
                continue; // Skip rows with no fields
            }

            let mut line_parts = Vec::new();

            // 2. Add measurement
            line_parts.push(measurement.clone());

            // 3. Add tags
            let mut tag_pairs = Vec::new();
            if let Some(ref tags) = self.config.tags {
                for tag_mapping in tags {
                    if let Some(col_idx) = Self::get_column_index(msg, &tag_mapping.field) {
                        let column = msg.column(col_idx);
                        if let Some(value) = Self::get_string_value(column, row_idx) {
                            // An empty tag value is invalid in line protocol;
                            // omit the optional tag, not its point.
                            if value.is_empty() {
                                continue;
                            }
                            validate_text_value(&value, &tag_mapping.field, row_idx)?;
                            let escaped_key = escape_identifier(&tag_mapping.tag_name);
                            let escaped_value = escape_tag_value(&value);
                            tag_pairs.push(format!("{}={}", escaped_key, escaped_value));
                        }
                    }
                }
            }

            if !tag_pairs.is_empty() {
                line_parts[0].push(',');
                line_parts[0].push_str(&tag_pairs.join(","));
            }

            line_parts.push(field_pairs.join(","));

            // 4. Add timestamp
            if let Some(ref ts_field) = self.config.timestamp_field {
                if let Some(col_idx) = Self::get_column_index(msg, ts_field) {
                    let column = msg.column(col_idx);
                    if let Some(ts) = Self::get_timestamp_nanos(column, row_idx)? {
                        line_parts.push(format!("{}", ts));
                    } else {
                        // Use current time
                        line_parts.push(format!("{}", Self::current_timestamp_nanos()));
                    }
                } else {
                    line_parts.push(format!("{}", Self::current_timestamp_nanos()));
                }
            } else {
                line_parts.push(format!("{}", Self::current_timestamp_nanos()));
            }

            lines.push(line_parts.join(" "));
        }

        Ok(lines)
    }

    /// Get string value from column
    fn get_string_value(column: &dyn Array, row_index: usize) -> Option<String> {
        macro_rules! primitive_string {
            ($array:ty) => {{
                let array = column
                    .as_any()
                    .downcast_ref::<$array>()
                    .expect("Arrow data type and array type must match");
                if array.is_null(row_index) {
                    None
                } else {
                    Some(array.value(row_index).to_string())
                }
            }};
        }

        let data_type = column.data_type();
        match data_type {
            DataType::Utf8 => {
                let array = column.as_any().downcast_ref::<StringArray>().unwrap();
                if array.is_null(row_index) {
                    None
                } else {
                    Some(array.value(row_index).to_string())
                }
            }
            DataType::LargeUtf8 => {
                let array = column
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
                    .unwrap();
                (!array.is_null(row_index)).then(|| array.value(row_index).to_string())
            }
            DataType::Utf8View => primitive_string!(datafusion::arrow::array::StringViewArray),
            DataType::Int8 => primitive_string!(Int8Array),
            DataType::Int16 => primitive_string!(Int16Array),
            DataType::Int32 => primitive_string!(Int32Array),
            DataType::Int64 => primitive_string!(Int64Array),
            DataType::UInt8 => primitive_string!(UInt8Array),
            DataType::UInt16 => primitive_string!(UInt16Array),
            DataType::UInt32 => primitive_string!(UInt32Array),
            DataType::UInt64 => primitive_string!(UInt64Array),
            DataType::Float32 => primitive_string!(Float32Array),
            DataType::Float64 => primitive_string!(Float64Array),
            DataType::Boolean => {
                let array = column.as_any().downcast_ref::<BooleanArray>().unwrap();
                if array.is_null(row_index) {
                    None
                } else {
                    Some(array.value(row_index).to_string())
                }
            }
            _ => None,
        }
    }

    /// Get float value from column
    fn get_float_value(column: &dyn Array, row_index: usize) -> Option<f64> {
        macro_rules! primitive_float {
            ($array:ty) => {
                if let Some(array) = column.as_any().downcast_ref::<$array>() {
                    return (!array.is_null(row_index)).then(|| array.value(row_index) as f64);
                }
            };
        }

        primitive_float!(Float32Array);
        primitive_float!(Float64Array);
        primitive_float!(Int8Array);
        primitive_float!(Int16Array);
        primitive_float!(Int32Array);
        primitive_float!(Int64Array);
        primitive_float!(UInt8Array);
        primitive_float!(UInt16Array);
        primitive_float!(UInt32Array);
        primitive_float!(UInt64Array);
        None
    }

    /// Get int value from column
    fn get_int_value(column: &dyn Array, row_index: usize) -> Result<Option<i64>, Error> {
        macro_rules! signed_int {
            ($array:ty) => {
                if let Some(array) = column.as_any().downcast_ref::<$array>() {
                    return Ok((!array.is_null(row_index)).then(|| array.value(row_index) as i64));
                }
            };
        }
        macro_rules! unsigned_int {
            ($array:ty) => {
                if let Some(array) = column.as_any().downcast_ref::<$array>() {
                    if array.is_null(row_index) {
                        return Ok(None);
                    }
                    return i64::try_from(array.value(row_index))
                        .map(Some)
                        .map_err(|_| {
                            Error::Process(
                                "Unsigned Arrow integer exceeds InfluxDB's signed i64 range"
                                    .to_string(),
                            )
                        });
                }
            };
        }

        signed_int!(Int8Array);
        signed_int!(Int16Array);
        signed_int!(Int32Array);
        signed_int!(Int64Array);
        unsigned_int!(UInt8Array);
        unsigned_int!(UInt16Array);
        unsigned_int!(UInt32Array);
        unsigned_int!(UInt64Array);
        Ok(None)
    }

    /// The write API uses nanoseconds. Arrow timestamp values retain their
    /// own unit; integer timestamp columns are already nanoseconds.
    fn get_timestamp_nanos(column: &dyn Array, row: usize) -> Result<Option<i64>, Error> {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::{
            TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
            TimestampSecondType,
        };

        let DataType::Timestamp(unit, _) = column.data_type() else {
            return Self::get_int_value(column, row);
        };
        if column.is_null(row) {
            return Ok(None);
        }
        let (value, multiplier) = match unit {
            TimeUnit::Second => (
                column.as_primitive::<TimestampSecondType>().value(row),
                1_000_000_000,
            ),
            TimeUnit::Millisecond => (
                column.as_primitive::<TimestampMillisecondType>().value(row),
                1_000_000,
            ),
            TimeUnit::Microsecond => (
                column.as_primitive::<TimestampMicrosecondType>().value(row),
                1_000,
            ),
            TimeUnit::Nanosecond => (
                column.as_primitive::<TimestampNanosecondType>().value(row),
                1,
            ),
        };
        value.checked_mul(multiplier).map(Some).ok_or_else(|| {
            Error::Process(format!(
                "InfluxDB row {}: timestamp exceeds the nanosecond range",
                row + 1
            ))
        })
    }

    /// Get bool value from column
    fn get_bool_value(column: &dyn Array, row_index: usize) -> Option<bool> {
        if let Some(array) = column.as_any().downcast_ref::<BooleanArray>() {
            return (!array.is_null(row_index)).then(|| array.value(row_index));
        }
        None
    }

    /// Get current timestamp in nanoseconds
    fn current_timestamp_nanos() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    }

    /// Flush batch buffer to InfluxDB
    async fn flush(&self) -> Result<(), Error> {
        let mut buffer = self.batch_buffer.lock().await;

        if buffer.is_empty() {
            return Ok(());
        }

        let client_guard = self.client.lock().await;
        // Clone the client out so the retry closure can own a handle per
        // call (reqwest clients are cheap Arc-backed handles).
        let client = client_guard
            .as_ref()
            .ok_or_else(|| Error::Connection("InfluxDB client not initialized".to_string()))?
            .clone();

        // Build URL
        let url = format!("{}/api/v2/write", self.config.url.trim_end_matches('/'));

        // Join lines with newline
        let body = buffer.join("\n");

        // `retry_count` names the TOTAL HTTP attempts per flush (the schema
        // documents it) — keep that meaning, no +1 remap.
        let retry_config = crate::retry::RetryConfig {
            max_attempts: self.config.retry_count.unwrap_or(3).max(1),
            ..Default::default()
        };

        // Failure payload keeps the transport/server distinction so the
        // final Error variant and message match the pre-consolidation texts.
        enum Fail {
            Transport(String),
            // `StatusCode` (not `u16`) keeps the reason phrase in the
            // returned message byte-identical to the pre-retry single-shot
            // path ("InfluxDB write failed: 401 Unauthorized - …").
            Status(reqwest::StatusCode, String),
        }
        impl std::fmt::Display for Fail {
            // Retry-log safety: intermediate attempts may be followed by a
            // success, so the per-attempt warning must not carry the
            // response body (it can echo submitted line-protocol data).
            // Only the FINAL returned error exposes the body, via
            // `map_err` below.
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    Fail::Transport(e) => write!(f, "{e}"),
                    Fail::Status(code, _) => write!(f, "status {code}"),
                }
            }
        }

        crate::retry::RetryUtils::retry_with_backoff_classified(
            || {
                let request = client
                    .post(&url)
                    .query(&[
                        ("org", self.config.org.as_str()),
                        ("bucket", self.config.bucket.as_str()),
                        ("precision", "ns"),
                    ])
                    .header("Authorization", format!("Token {}", self.config.token))
                    .header("Content-Type", "text/plain")
                    .body(body.clone());
                async move {
                    match request.send().await {
                        Ok(resp) => {
                            let status = resp.status();
                            if status.is_success() {
                                return Ok(());
                            }
                            let error_body = resp.text().await.unwrap_or_default();
                            // Shared classifier (connector-resilience
                            // contract): 429/5xx transient, other 4xx
                            // deterministic — a bad token or wrong bucket
                            // must fail on the first attempt, not burn the
                            // retry budget.
                            let retryable = crate::retry::is_retryable_status(status.as_u16());
                            Err(crate::retry::OperationError {
                                error: Fail::Status(status, error_body),
                                retryable,
                            })
                        }
                        Err(e) => Err(crate::retry::OperationError {
                            error: Fail::Transport(e.to_string()),
                            retryable: true,
                        }),
                    }
                }
            },
            &retry_config,
            "influxdb write",
        )
        .await
        .map_err(|fail| match fail {
            Fail::Transport(e) => Error::Connection(format!("InfluxDB request failed: {}", e)),
            Fail::Status(code, body) => {
                Error::Connection(format!("InfluxDB write failed: {} - {}", code, body))
            }
        })?;

        // Only a confirmed write clears the buffer.
        buffer.clear();
        *self.last_flush.lock().await = Instant::now();
        Ok(())
    }
}

#[async_trait]
impl Output for InfluxDBOutput {
    async fn connect(&self) -> Result<(), Error> {
        // Create HTTP client
        let timeout = std::time::Duration::from_millis(self.config.timeout_ms.unwrap_or(5000));
        let client_builder = Client::builder().timeout(timeout);

        let client_arc = self.client.clone();
        client_arc.lock().await.replace(
            client_builder
                .build()
                .map_err(|e| Error::Connection(format!("Failed to create HTTP client: {}", e)))?,
        );

        self.connected.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        self.write_batch(&[msg]).await
    }

    async fn write_batch(&self, msgs: &[MessageBatchRef]) -> Result<(), Error> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(Error::Connection(
                "InfluxDB output not connected".to_string(),
            ));
        }

        let mut lines = Vec::new();
        for msg in msgs {
            lines.extend(self.convert_to_line_protocol(msg)?);
        }
        if !lines.is_empty() {
            let mut buffer = self.batch_buffer.lock().await;
            buffer.extend(lines);
            drop(buffer);

            // The acknowledgement must imply durability: returning Ok with
            // lines still buffered in memory let the kernel commit the source
            // while the data existed only in this process — a crash silently
            // lost it. Every write flushes before returning, so cross-call
            // buffering and the `flush_interval` knob no longer apply on the
            // ack path (`batch_size` still batches WITHIN one write_batch
            // call through the buffer).
            self.flush().await?;
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        // Flush any remaining data
        self.flush().await?;

        // Close client
        let mut client_guard = self.client.lock().await;
        *client_guard = None;

        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
}

/// Line protocol does not preserve raw line breaks in a point's text
/// values. Fail conversion before any lines enter the HTTP write buffer.
fn validate_text_value(value: &str, column: &str, index: usize) -> Result<(), Error> {
    if value.contains(['\r', '\n']) {
        return Err(Error::Process(format!(
            "InfluxDB row {} column {column:?}: line breaks are not supported in tag or string field values",
            index + 1
        )));
    }
    Ok(())
}

fn validate_identifier(name: &str, setting: impl std::fmt::Display) -> Result<(), Error> {
    if name.contains(['\r', '\n']) {
        return Err(Error::Config(format!(
            "InfluxDB {setting} must not contain line breaks"
        )));
    }
    Ok(())
}

/// Escape measurement/tag/field keys
fn escape_identifier(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace(' ', "\\ ")
        .replace(',', "\\,")
        .replace('=', "\\=")
}

/// Escape tag values
fn escape_tag_value(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace(' ', "\\ ")
        .replace(',', "\\,")
        .replace('=', "\\=")
}

/// Escape field string values
fn escape_field_value(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

pub(crate) struct InfluxDBOutputBuilder;

impl OutputBuilder for InfluxDBOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        if codec.is_some() {
            return Err(Error::Config(
                "InfluxDB output requires typed Arrow fields and does not support codecs"
                    .to_string(),
            ));
        }
        let config: InfluxDBOutputConfig = parse_config(config, "InfluxDBOutput config")?;

        Ok(Arc::new(InfluxDBOutput::new(config)?))
    }
}

pub fn init() -> Result<(), Error> {
    register_output_builder("influxdb", Arc::new(InfluxDBOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "influxdb",
        "Writes time-series data to InfluxDB v2.x using the Line Protocol.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "url": {"type": "string", "description": "InfluxDB server URL (e.g. http://localhost:8086)."},
                "org": {"type": "string", "description": "Organization name."},
                "bucket": {"type": "string", "description": "Destination bucket."},
                "token": {"type": "string", "description": "Authentication token."},
                "measurement": {"type": "string", "description": "Measurement name."},
                "tags": {"type": "array", "items": {"type": "object", "properties": {"field": {"type": "string"}, "tag_name": {"type": "string"}}, "required": ["field", "tag_name"]}, "description": "Tag mappings (label fields)."},
                "fields": {"type": "array", "items": {"type": "object", "properties": {"field": {"type": "string"}, "field_name": {"type": "string"}, "field_type": {"enum": ["float", "integer", "boolean", "string"]}}, "required": ["field", "field_name"]}, "description": "Field mappings (value fields)."},
                "timestamp_field": {"type": "string", "description": "Source field for the point timestamp."},
                "batch_size": {"type": "integer", "minimum": 1, "description": "Batch size for write requests."},
                "flush_interval": {"type": "integer", "minimum": 1, "description": "Maximum seconds to wait before flushing a partial batch."},
                "retry_count": {"type": "integer", "minimum": 1, "description": "Number of HTTP attempts per flush."},
                "timeout_ms": {"type": "integer", "minimum": 1, "description": "HTTP request timeout in milliseconds."}
            },
            "required": ["url", "org", "bucket", "token", "measurement", "fields"]
        }),
    ).with_example(serde_json::json!({
        "url": "http://localhost:8086",
        "org": "arkflow",
        "bucket": "metrics",
        "token": "${INFLUX_TOKEN}",
        "measurement": "sensor",
        "tags": [{"field": "sensor", "tag_name": "sensor"}],
        "fields": [{"field": "value", "field_name": "value", "field_type": "float"}],
        "timestamp_field": "timestamp"
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    fn typed_batch() -> MessageBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sensor", DataType::Utf8, true),
            Field::new("value", DataType::Float64, false),
            Field::new("timestamp", DataType::Int64, false),
        ]));
        MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("lab 1")])),
                    Arc::new(Float64Array::from(vec![42.5])),
                    Arc::new(Int64Array::from(vec![1_700_000_000_000_000_000i64])),
                ],
            )
            .unwrap(),
        )
    }

    fn typed_config(url: String, batch_size: usize) -> InfluxDBOutputConfig {
        InfluxDBOutputConfig {
            url,
            org: "my org".into(),
            bucket: "metrics".into(),
            token: "token".into(),
            measurement: "sensor data".into(),
            tags: Some(vec![TagMapping {
                field: "sensor".into(),
                tag_name: "device".into(),
            }]),
            fields: vec![FieldMapping {
                field: "value".into(),
                field_name: "reading".into(),
                field_type: Some(FieldType::Float),
            }],
            timestamp_field: Some("timestamp".into()),
            batch_size: Some(batch_size),
            flush_interval: None,
            retry_count: Some(1),
            timeout_ms: Some(1000),
        }
    }

    #[test]
    fn test_escape_identifier() {
        assert_eq!(escape_identifier("test"), "test");
        assert_eq!(escape_identifier("test value"), "test\\ value");
        assert_eq!(escape_identifier("test,value"), "test\\,value");
        assert_eq!(escape_identifier("test\\value"), "test\\\\value");
        assert_eq!(escape_identifier("test=value"), "test\\=value");
    }

    #[test]
    fn test_escape_tag_value() {
        assert_eq!(escape_tag_value("value"), "value");
        assert_eq!(escape_tag_value("value space"), "value\\ space");
        assert_eq!(escape_tag_value("value=equals"), "value\\=equals");
    }

    #[test]
    fn test_escape_field_value() {
        assert_eq!(escape_field_value("value"), "value");
        assert_eq!(escape_field_value("value\"quote"), "value\\\"quote");
        assert_eq!(escape_field_value("value\\slash"), "value\\\\slash");
    }

    #[test]
    fn test_builder_missing_config() {
        let builder = InfluxDBOutputBuilder;
        let resource = Resource {
            temporary: Default::default(),
            input_names: std::cell::RefCell::new(Default::default()),
        };
        let result = builder.build(None, &None, None, &resource);
        assert!(matches!(result, Err(Error::Config(_))));
    }

    #[test]
    fn test_convert_typed_batch_to_line_protocol() {
        let batch = typed_batch();
        let output = InfluxDBOutput::new(typed_config("http://localhost:8086".into(), 10)).unwrap();

        assert_eq!(
            output.convert_to_line_protocol(&batch).unwrap(),
            vec!["sensor\\ data,device=lab\\ 1 reading=42.5 1700000000000000000"]
        );
    }

    #[test]
    fn test_all_arrow_integer_widths_are_mapped_without_unsigned_wrap() {
        let float_inputs: Vec<(Box<dyn Array>, f64)> = vec![
            (Box::new(Int8Array::from(vec![-8])), -8.0),
            (Box::new(Int16Array::from(vec![-16])), -16.0),
            (Box::new(Int32Array::from(vec![-32])), -32.0),
            (Box::new(Int64Array::from(vec![-64])), -64.0),
            (Box::new(UInt8Array::from(vec![8])), 8.0),
            (Box::new(UInt16Array::from(vec![16])), 16.0),
            (Box::new(UInt32Array::from(vec![32])), 32.0),
            (Box::new(UInt64Array::from(vec![64])), 64.0),
        ];
        for (array, expected) in float_inputs {
            assert_eq!(
                InfluxDBOutput::get_float_value(array.as_ref(), 0),
                Some(expected)
            );
        }

        let integer_inputs: Vec<(Box<dyn Array>, i64)> = vec![
            (Box::new(Int8Array::from(vec![-8])), -8),
            (Box::new(Int16Array::from(vec![-16])), -16),
            (Box::new(Int32Array::from(vec![-32])), -32),
            (Box::new(Int64Array::from(vec![-64])), -64),
            (Box::new(UInt8Array::from(vec![8])), 8),
            (Box::new(UInt16Array::from(vec![16])), 16),
            (Box::new(UInt32Array::from(vec![32])), 32),
            (Box::new(UInt64Array::from(vec![64])), 64),
        ];
        for (array, expected) in integer_inputs {
            assert_eq!(
                InfluxDBOutput::get_int_value(array.as_ref(), 0).unwrap(),
                Some(expected)
            );
        }

        let too_large = UInt64Array::from(vec![u64::MAX]);
        assert!(matches!(
            InfluxDBOutput::get_int_value(&too_large, 0),
            Err(Error::Process(message)) if message.contains("signed i64 range")
        ));
    }

    #[test]
    fn test_builder_accepts_typed_config() {
        let resource = Resource {
            temporary: Default::default(),
            input_names: std::cell::RefCell::new(Default::default()),
        };
        let codec = None;
        let config = Some(serde_json::json!({
            "url": "http://localhost:8086",
            "org": "org",
            "bucket": "bucket",
            "token": "token",
            "measurement": "measurement",
            "fields": [{"field": "value", "field_name": "value"}]
        }));
        let builder = InfluxDBOutputBuilder;
        assert!(builder.build(None, &config, codec, &resource).is_ok());
    }

    #[tokio::test]
    #[ignore = "sandbox disallows binding a local TCP listener; run in CI or a normal host"]
    async fn test_successful_http_flush_contains_encoded_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let count = socket.read(&mut chunk).await.unwrap();
                request.extend_from_slice(&chunk[..count]);
                let complete = request
                    .windows(4)
                    .position(|window| window == b"\r\n\r\n")
                    .map(|end| request.len() >= end + 4 + 70)
                    .unwrap_or(false);
                if complete || count == 0 {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            request
        });

        let output = InfluxDBOutput::new(typed_config(format!("http://{}", address), 1)).unwrap();
        output.connect().await.unwrap();
        output.write(Arc::new(typed_batch())).await.unwrap();
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("POST /api/v2/write?"));
        assert!(request.contains("org=my+org"));
        assert!(request.contains("bucket=metrics"));
        assert!(request.contains("Authorization: Token token"));
        assert!(request.contains("sensor\\ data,device=lab\\ 1 reading=42.5"));
    }

    #[tokio::test]
    async fn test_failed_flush_retains_buffered_lines() {
        let output = InfluxDBOutput::new(InfluxDBOutputConfig {
            url: "http://127.0.0.1:1".into(),
            ..typed_config("http://127.0.0.1:1".into(), 1)
        })
        .unwrap();
        output.connect().await.unwrap();
        assert!(output.write(Arc::new(typed_batch())).await.is_err());
        assert_eq!(output.batch_buffer.lock().await.len(), 1);
    }

    /// A no-op codec used to exercise the codec-rejection branches.
    struct NoopCodec;

    #[async_trait]
    impl arkflow_core::codec::Encoder for NoopCodec {
        async fn encode(&self, _b: MessageBatch) -> Result<Vec<arkflow_core::Bytes>, Error> {
            Ok(Vec::new())
        }
    }

    #[async_trait]
    impl arkflow_core::codec::Decoder for NoopCodec {
        async fn decode(&self, b: Vec<arkflow_core::Bytes>) -> Result<MessageBatch, Error> {
            MessageBatch::new_binary(b)
        }
    }

    fn flexible_config(
        fields: Vec<FieldMapping>,
        tags: Option<Vec<TagMapping>>,
        timestamp_field: Option<String>,
    ) -> InfluxDBOutputConfig {
        InfluxDBOutputConfig {
            url: "http://127.0.0.1:1".into(),
            org: "org".into(),
            bucket: "bucket".into(),
            token: "token".into(),
            measurement: "m".into(),
            tags,
            fields,
            timestamp_field,
            batch_size: Some(1000),
            flush_interval: None,
            retry_count: Some(1),
            timeout_ms: Some(1000),
        }
    }

    #[test]
    fn line_breaks_in_destination_identifiers_are_rejected_at_construction() {
        for label in ["sensor\nroom", "sensor\rroom", "sensor\r\nroom"] {
            let valid = typed_config("http://127.0.0.1:1".into(), 10);
            let mut bad_measurement = valid.clone();
            bad_measurement.measurement = label.into();
            let mut bad_tag = valid.clone();
            bad_tag.tags.as_mut().unwrap()[0].tag_name = label.into();
            let mut bad_field = valid;
            bad_field.fields[0].field_name = label.into();

            for (setting, config) in [
                ("measurement", bad_measurement),
                ("tags[0].tag_name", bad_tag),
                ("fields[0].field_name", bad_field),
            ] {
                let result = InfluxDBOutput::new(config);
                assert!(
                    matches!(
                        result,
                        Err(Error::Config(ref msg)) if msg.contains(setting)
                            && msg.contains("line breaks") && !msg.contains(label)
                    ),
                    "{setting} should reject a line break without echoing the name"
                );
            }
        }
    }

    #[test]
    fn test_zero_batch_size_rejected() {
        let error = match InfluxDBOutput::new(typed_config("http://127.0.0.1:1".into(), 0)) {
            Ok(_) => panic!("zero batch_size must be rejected"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("batch_size"), "{error}");
    }

    #[test]
    fn test_builder_rejects_codec() {
        let resource = Resource {
            temporary: Default::default(),
            input_names: std::cell::RefCell::new(Default::default()),
        };
        let config = Some(serde_json::json!({
            "url": "http://localhost:8086",
            "org": "org",
            "bucket": "bucket",
            "token": "token",
            "measurement": "m",
            "fields": [{"field": "value", "field_name": "value"}]
        }));
        let error = match InfluxDBOutputBuilder.build(
            None,
            &config,
            Some(Arc::new(NoopCodec)),
            &resource,
        ) {
            Ok(_) => panic!("codec must be rejected"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("codec"), "{error}");
    }

    #[tokio::test]
    async fn test_write_before_connect_fails() {
        let output = InfluxDBOutput::new(typed_config("http://127.0.0.1:1".into(), 10)).unwrap();
        let error = output.write(Arc::new(typed_batch())).await.unwrap_err();
        assert!(error.to_string().contains("not connected"), "{error}");
        let error = output
            .write_batch(&[Arc::new(typed_batch())])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not connected"), "{error}");
    }

    fn column_batch(columns: Vec<(&str, ArrayRef)>) -> MessageBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
            .collect();
        MessageBatch::new_arrow(
            RecordBatch::try_new(
                Arc::new(Schema::new(fields)),
                columns.into_iter().map(|(_, c)| c).collect(),
            )
            .unwrap(),
        )
    }

    #[test]
    fn test_integer_fields_render_i_suffix() {
        let msg = column_batch(vec![
            ("count", Arc::new(Int64Array::from(vec![Some(7)]))),
            ("ts", Arc::new(Int64Array::from(vec![Some(99)]))),
        ]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "count".into(),
                field_name: "count".into(),
                field_type: Some(FieldType::Integer),
            }],
            None,
            Some("ts".into()),
        ))
        .unwrap();
        assert_eq!(
            output.convert_to_line_protocol(&msg).unwrap(),
            vec!["m count=7i 99"]
        );
    }

    #[test]
    fn test_boolean_fields_render_bare_values() {
        let msg = column_batch(vec![("ok", Arc::new(BooleanArray::from(vec![Some(true)])))]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "ok".into(),
                field_name: "ok".into(),
                field_type: Some(FieldType::Boolean),
            }],
            None,
            Some("ts".into()), // missing column -> now() fallback
        ))
        .unwrap();
        let lines = output.convert_to_line_protocol(&msg).unwrap();
        assert_eq!(lines.len(), 1);
        let line = &lines[0];
        assert!(line.starts_with("m ok=true "), "{line}");
        let timestamp = line.rsplit(' ').next().unwrap();
        assert!(
            timestamp
                .parse::<u128>()
                .is_ok_and(|v| v > 1_600_000_000_000_000_000),
            "fallback timestamp must be current nanos: {timestamp}"
        );
    }

    #[test]
    fn test_string_fields_default_to_quoted_strings() {
        let msg = column_batch(vec![(
            "note",
            Arc::new(StringArray::from(vec![Some("a\"b")])),
        )]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "note".into(),
                field_name: "note".into(),
                field_type: None,
            }],
            None,
            None,
        ))
        .unwrap();
        let lines = output.convert_to_line_protocol(&msg).unwrap();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].starts_with("m note=\"a\\\"b\" "), "{}", lines[0]);
    }

    #[test]
    fn test_null_tag_and_field_values_are_skipped() {
        let msg = column_batch(vec![
            ("region", Arc::new(StringArray::from(vec![None::<&str>]))),
            ("host", Arc::new(StringArray::from(vec![Some("h1")]))),
            ("value", Arc::new(Float64Array::from(vec![None::<f64>]))),
        ]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "value".into(),
                field_name: "value".into(),
                field_type: Some(FieldType::Float),
            }],
            Some(vec![
                TagMapping {
                    field: "region".into(),
                    tag_name: "region".into(),
                },
                TagMapping {
                    field: "host".into(),
                    tag_name: "host".into(),
                },
            ]),
            None,
        ))
        .unwrap();
        // Null tag dropped, null field dropped -> row has no fields -> skipped.
        assert!(output.convert_to_line_protocol(&msg).unwrap().is_empty());
    }

    #[test]
    fn test_missing_tag_column_is_ignored() {
        let msg = column_batch(vec![("value", Arc::new(Float64Array::from(vec![1.5])))]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "value".into(),
                field_name: "value".into(),
                field_type: Some(FieldType::Float),
            }],
            Some(vec![TagMapping {
                field: "nope".into(),
                tag_name: "nope".into(),
            }]),
            Some("also-nope".into()),
        ))
        .unwrap();
        let lines = output.convert_to_line_protocol(&msg).unwrap();
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].starts_with("m value=1.5 "),
            "missing tag/timestamp columns must not add sections: {}",
            lines[0]
        );
    }

    #[test]
    fn arrow_event_timestamps_keep_their_instant_in_line_protocol() {
        use datafusion::arrow::array::{
            TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
            TimestampSecondArray,
        };
        let output = InfluxDBOutput::new(typed_config(String::new(), 10)).unwrap();
        let cases: Vec<(ArrayRef, i64)> = vec![
            (Arc::new(TimestampSecondArray::from(vec![1])), 1_000_000_000),
            (
                Arc::new(TimestampMillisecondArray::from(vec![-3]).with_timezone("UTC")),
                -3_000_000,
            ),
            (Arc::new(TimestampMicrosecondArray::from(vec![5])), 5_000),
            (Arc::new(TimestampNanosecondArray::from(vec![7])), 7),
        ];
        for (timestamp, expected) in cases {
            let msg = column_batch(vec![
                ("value", Arc::new(Float64Array::from(vec![1.5]))),
                ("timestamp", timestamp),
            ]);
            let lines = output.convert_to_line_protocol(&msg).unwrap();
            assert_eq!(lines, vec![format!("sensor\\ data reading=1.5 {expected}")]);
        }
    }

    #[test]
    fn overflowing_arrow_event_time_is_not_written_as_now() {
        use datafusion::arrow::array::TimestampSecondArray;
        let output = InfluxDBOutput::new(typed_config(String::new(), 10)).unwrap();
        let msg = column_batch(vec![
            ("value", Arc::new(Float64Array::from(vec![1.5]))),
            (
                "timestamp",
                Arc::new(TimestampSecondArray::from(vec![10_000_000_000])),
            ),
        ]);
        assert!(matches!(
            output.convert_to_line_protocol(&msg),
            Err(Error::Process(message)) if message.contains("nanosecond range")
        ));
    }

    #[test]
    fn test_null_timestamp_falls_back_to_now() {
        let msg = column_batch(vec![
            ("value", Arc::new(Float64Array::from(vec![2.0]))),
            ("ts", Arc::new(Int64Array::from(vec![None::<i64>]))),
        ]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "value".into(),
                field_name: "value".into(),
                field_type: Some(FieldType::Float),
            }],
            None,
            Some("ts".into()),
        ))
        .unwrap();
        let lines = output.convert_to_line_protocol(&msg).unwrap();
        let timestamp = lines[0].rsplit(' ').next().unwrap();
        assert!(
            timestamp
                .parse::<u128>()
                .is_ok_and(|v| v > 1_600_000_000_000_000_000),
            "null timestamp must fall back to now: {timestamp}"
        );
    }

    #[test]
    fn test_multiple_rows_each_become_a_line() {
        let msg = column_batch(vec![
            (
                "host",
                Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            ),
            ("value", Arc::new(Float64Array::from(vec![1.0, 2.0]))),
            ("ts", Arc::new(Int64Array::from(vec![10, 20]))),
        ]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "value".into(),
                field_name: "value".into(),
                field_type: Some(FieldType::Float),
            }],
            Some(vec![TagMapping {
                field: "host".into(),
                tag_name: "host".into(),
            }]),
            Some("ts".into()),
        ))
        .unwrap();
        assert_eq!(
            output.convert_to_line_protocol(&msg).unwrap(),
            vec!["m,host=a value=1 10", "m,host=b value=2 20"]
        );
    }

    #[test]
    fn string_view_fields_and_tags_are_emitted_in_line_protocol() {
        use datafusion::arrow::array::StringViewArray;

        let msg = column_batch(vec![
            (
                "host",
                Arc::new(StringViewArray::from(vec![
                    Some("lab 1"),
                    Some(""),
                    Some("a"),
                ])),
            ),
            (
                "note",
                Arc::new(StringViewArray::from(vec![
                    Some("a longer status message"),
                    Some(""),
                    None,
                ])),
            ),
            ("ts", Arc::new(Int64Array::from(vec![10, 20, 30]))),
        ]);
        let output = InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "note".into(),
                field_name: "note".into(),
                field_type: Some(FieldType::String),
            }],
            Some(vec![TagMapping {
                field: "host".into(),
                tag_name: "host".into(),
            }]),
            Some("ts".into()),
        ))
        .unwrap();
        assert_eq!(
            output.convert_to_line_protocol(&msg).unwrap(),
            [
                r#"m,host=lab\ 1 note="a longer status message" 10"#,
                r#"m note="" 20"#
            ],
        );
    }

    fn string_value_output() -> InfluxDBOutput {
        InfluxDBOutput::new(flexible_config(
            vec![FieldMapping {
                field: "note".into(),
                field_name: "note".into(),
                field_type: None,
            }],
            Some(vec![TagMapping {
                field: "host".into(),
                tag_name: "host".into(),
            }]),
            Some("ts".into()),
        ))
        .unwrap()
    }

    #[test]
    fn line_breaks_in_tags_and_fields_are_conversion_errors() {
        use datafusion::arrow::array::StringViewArray;

        let output = string_value_output();
        for invalid in ["north\nbay", "north\rbay", "north\r\nbay"] {
            for (host, note, column) in [(invalid, "ready", "host"), ("station", invalid, "note")] {
                let msg = column_batch(vec![
                    ("host", Arc::new(StringViewArray::from(vec![host]))),
                    ("note", Arc::new(StringArray::from(vec![note]))),
                    ("ts", Arc::new(Int64Array::from(vec![10]))),
                ]);
                let error = output.convert_to_line_protocol(&msg).unwrap_err();
                assert!(matches!(&error, Error::Process(_)));
                let message = error.to_string();
                assert!(message.contains(column) && message.contains("line breaks"));
                assert!(!message.contains(invalid));
            }
        }
    }

    #[test]
    fn fieldless_rows_do_not_validate_tags_or_block_other_points() {
        let msg = column_batch(vec![
            (
                "host",
                Arc::new(StringArray::from(vec!["north\nbay", "station"])),
            ),
            (
                "note",
                Arc::new(StringArray::from(vec![None, Some("ready")])),
            ),
            ("ts", Arc::new(Int64Array::from(vec![10, 20]))),
        ]);

        assert_eq!(
            string_value_output()
                .convert_to_line_protocol(&msg)
                .unwrap(),
            [r#"m,host=station note="ready" 20"#],
        );
    }

    #[tokio::test]
    async fn invalid_text_does_not_poison_pending_writes() {
        let output = string_value_output();
        // Leave the HTTP client absent deliberately: this test never sends
        // anything, and observes the conversion failure before network I/O.
        output.connected.store(true, Ordering::SeqCst);
        let make = |note| {
            Arc::new(column_batch(vec![
                ("host", Arc::new(StringArray::from(vec!["station"]))),
                ("note", Arc::new(StringArray::from(vec![note]))),
                ("ts", Arc::new(Int64Array::from(vec![10]))),
            ]))
        };

        let error = output
            .write_batch(&[make("ready"), make("shift\nchange")])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Process(_)));
        assert!(output.batch_buffer.lock().await.is_empty());
    }

    #[test]
    fn test_get_string_value_covers_arrow_variants() {
        let large = datafusion::arrow::array::LargeStringArray::from(vec![Some("big")]);
        assert_eq!(
            InfluxDBOutput::get_string_value(&large, 0),
            Some("big".to_string())
        );
        assert_eq!(
            InfluxDBOutput::get_string_value(&Int32Array::from(vec![42]), 0),
            Some("42".to_string())
        );
        assert_eq!(
            InfluxDBOutput::get_string_value(&Float64Array::from(vec![1.5]), 0),
            Some("1.5".to_string())
        );
        assert_eq!(
            InfluxDBOutput::get_string_value(&BooleanArray::from(vec![true]), 0),
            Some("true".to_string())
        );
        let unsupported = datafusion::arrow::array::BinaryArray::from(vec![b"x" as &[u8]]);
        assert_eq!(InfluxDBOutput::get_string_value(&unsupported, 0), None);
        let null_utf8 = StringArray::from(vec![None::<&str>]);
        assert_eq!(InfluxDBOutput::get_string_value(&null_utf8, 0), None);
    }

    /// The acknowledgement must imply durability: every write flushes before
    /// returning, even when the buffer stays below `batch_size` — the old
    /// threshold-gated path returned Ok with lines still only in memory,
    /// letting the kernel commit the source over data a crash would lose.
    #[tokio::test]
    async fn test_write_batch_flushes_below_batch_size_before_returning() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let mut config = typed_config(server.uri(), 1);
        config.batch_size = Some(10);
        let output = InfluxDBOutput::new(config).unwrap();
        output.connect().await.unwrap();
        // One line, far below batch_size=10: the write must still reach the
        // server before Ok is returned.
        output.write(Arc::new(typed_batch())).await.unwrap();
        let requests = server.received_requests().await.unwrap_or_default();
        assert_eq!(requests.len(), 1, "below-threshold writes still flush");
        assert!(output.batch_buffer.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_flush_without_client_fails() {
        let output = InfluxDBOutput::new(typed_config("http://127.0.0.1:1".into(), 1000)).unwrap();
        output.batch_buffer.lock().await.push("m v=1".into());
        let error = output.flush().await.unwrap_err();
        assert!(error.to_string().contains("not initialized"), "{error}");
    }

    #[tokio::test]
    async fn test_flush_succeeds_clears_buffer_and_sends_encoded_request() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let output = InfluxDBOutput::new(typed_config(server.uri(), 1)).unwrap();
        output.connect().await.unwrap();
        output.write(Arc::new(typed_batch())).await.unwrap();
        assert!(
            output.batch_buffer.lock().await.is_empty(),
            "successful flush must clear the buffer"
        );

        let requests = server.received_requests().await.unwrap_or_default();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        let url = request.url.to_string();
        assert!(url.contains("/api/v2/write"), "{url}");
        assert!(url.contains("bucket=metrics"), "{url}");
        assert!(url.contains("precision=ns"), "{url}");
        let authorization = request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        assert_eq!(authorization, "Token token");
        let body = String::from_utf8(request.body.clone()).unwrap();
        assert_eq!(
            body,
            "sensor\\ data,device=lab\\ 1 reading=42.5 1700000000000000000"
        );
    }

    #[tokio::test]
    async fn test_flush_server_error_retains_buffered_lines() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .mount(&server)
            .await;

        let output = InfluxDBOutput::new(typed_config(server.uri(), 1)).unwrap();
        output.connect().await.unwrap();
        let error = output.write(Arc::new(typed_batch())).await.unwrap_err();
        assert!(error.to_string().contains("500"), "{error}");
        assert!(error.to_string().contains("boom"), "{error}");
        assert_eq!(output.batch_buffer.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn test_flush_deterministic_error_fails_immediately() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        // A 401 (bad token) is the endpoint's deterministic answer: exactly
        // one attempt even with retry budget left, buffered lines retained
        // (connector-resilience contract).
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(401).set_body_string("unauthorized"))
            .expect(1)
            .mount(&server)
            .await;

        let mut config = typed_config(server.uri(), 1);
        config.retry_count = Some(5);
        let output = InfluxDBOutput::new(config).unwrap();
        output.connect().await.unwrap();
        let error = output.write(Arc::new(typed_batch())).await.unwrap_err();
        // Reason phrase included, byte-identical to the single-shot path.
        assert!(error.to_string().contains("401 Unauthorized"), "{error}");
        assert!(error.to_string().contains("unauthorized"), "{error}");
        assert_eq!(output.batch_buffer.lock().await.len(), 1);
        assert_eq!(
            server.received_requests().await.unwrap_or_default().len(),
            1,
            "a deterministic 4xx must not be retried"
        );
    }

    #[tokio::test]
    async fn test_flush_retries_then_succeeds() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let mut config = typed_config(server.uri(), 1);
        config.retry_count = Some(3);
        let output = InfluxDBOutput::new(config).unwrap();
        output.connect().await.unwrap();
        output.write(Arc::new(typed_batch())).await.unwrap();
        assert!(output.batch_buffer.lock().await.is_empty());
        assert_eq!(
            server.received_requests().await.unwrap_or_default().len(),
            2,
            "1 fail + 1 success"
        );
    }

    #[tokio::test]
    async fn test_close_flushes_remaining_buffer() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        // `write` flushes before returning (the ack must imply durability),
        // so stage a line directly in the buffer to exercise the close-time
        // flush path.
        let output = InfluxDBOutput::new(typed_config(server.uri(), 1000)).unwrap();
        output.connect().await.unwrap();
        output
            .batch_buffer
            .lock()
            .await
            .push("staged measure field=1i".to_string());
        assert_eq!(output.batch_buffer.lock().await.len(), 1);

        output.close().await.unwrap();
        assert!(
            output.batch_buffer.lock().await.is_empty(),
            "close must flush pending lines"
        );
        assert_eq!(
            server.received_requests().await.unwrap_or_default().len(),
            1
        );

        // After close the output is disconnected again.
        let error = output.write(Arc::new(typed_batch())).await.unwrap_err();
        assert!(error.to_string().contains("not connected"), "{error}");
    }
}
