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

//! Qdrant output component
//!
//! Upserts each batch's rows as Qdrant points through the REST API: the
//! vector comes from a `FixedSizeList(Float32)`/`List(Float32)` column
//! (typically produced by the `embedding` processor), an optional id column
//! keys the point, and every remaining column lands in the point payload.
//! `api_key` supports secret references (`${env:...}`).

use std::collections::HashMap;
use std::sync::Arc;

use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, LargeStringArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tracing::error;

pub fn init() -> Result<(), Error> {
    register_output_builder("qdrant", Arc::new(QdrantOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "qdrant",
        "Upserts batch rows as Qdrant points over the REST API: a vector column, an optional id column, and all remaining columns as payload.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "url": {"type": "string", "description": "Qdrant base URL, e.g. http://localhost:6333."},
                "collection": {"type": "string", "description": "Target collection name."},
                "vector_field": {"type": "string", "description": "Name of the vector column (FixedSizeList/List of Float32). Defaults to 'embedding'."},
                "id_field": {"type": "string", "description": "Column used as the point id (unsigned integer or string). When omitted, a deterministic UUID is derived from each row's vector and payload content: identical rows share one id, and replays no longer duplicate points."},
                "payload_fields": {"type": "array", "items": {"type": "string"}, "description": "Columns to include in the point payload. Defaults to every column except the vector and id columns."},
                "api_key": {"type": "string", "description": "API key sent as 'Authorization: Bearer'; supports secret references."},
                "timeout_ms": {"type": "integer", "description": "HTTP request timeout in milliseconds. Defaults to 30000."},
                "retry_count": {"type": "integer", "description": "Retry attempts for connection errors and 5xx responses. Defaults to 3."},
                "headers": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra HTTP headers."}
            },
            "required": ["url", "collection"]
        }),
    )
    .with_example(serde_json::json!({
        "url": "http://localhost:6333",
        "collection": "documents",
        "vector_field": "embedding",
        "id_field": "doc_id"
    })))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QdrantOutputConfig {
    url: String,
    collection: String,
    #[serde(default = "default_vector_field")]
    vector_field: String,
    #[serde(default)]
    id_field: Option<String>,
    #[serde(default)]
    payload_fields: Option<Vec<String>>,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
    #[serde(default = "default_retry_count")]
    retry_count: u32,
    #[serde(default)]
    headers: Option<HashMap<String, String>>,
}

fn default_vector_field() -> String {
    "embedding".to_string()
}
fn default_timeout_ms() -> u64 {
    30000
}
fn default_retry_count() -> u32 {
    3
}

/// Points per upsert request: keeps each JSON body well below REST request
/// size limits. Batches at or below this size stay a single request.
const QDRANT_POINTS_PER_REQUEST: usize = 1000;

struct QdrantOutput {
    config: QdrantOutputConfig,
    client: Client,
}

#[async_trait]
impl Output for QdrantOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        self.write_batch(std::slice::from_ref(&msg)).await
    }

    /// All messages of one ack range in one merged, fail-fast flush: the
    /// kernel settles the source acknowledgements only after this returns
    /// `Ok`. At most 1,000 points per request; Qdrant applies requests per
    /// shard, so even a within-limit request can be partially applied —
    /// replays converge via the point ids and idempotent upsert.
    async fn write_batch(&self, msgs: &[MessageBatchRef]) -> Result<(), Error> {
        if msgs.iter().all(|msg| msg.num_rows() == 0) {
            return Ok(());
        }
        // Extract and validate EVERY message before any HTTP request: a data
        // error in any message must fail the batch with zero requests sent.
        let mut points: Vec<Value> = Vec::new();
        for msg in msgs {
            let rows = msg.num_rows();
            if rows == 0 {
                continue;
            }
            let vectors = crate::vector_util::extract_vectors(
                "qdrant output",
                msg,
                &self.config.vector_field,
            )?;
            let ids = extract_ids(msg, &self.config.id_field)?;
            let payloads = extract_payloads(msg, &self.config)?;
            let empty_payload = Value::Object(Map::new());
            for (row, vector) in vectors.iter().enumerate() {
                let mut point = Map::new();
                match ids.as_ref().and_then(|ids| ids.get(row)) {
                    Some(id) => {
                        point.insert("id".to_string(), id.clone());
                    }
                    None => {
                        // Qdrant requires every point to carry an id: derive
                        // a stable UUID from the row content so retries and
                        // at-least-once replays reuse it instead of inserting
                        // duplicate points. Identical rows share one id —
                        // configure id_field to keep them distinct.
                        let payload = payloads.get(row).unwrap_or(&empty_payload);
                        let id = crate::vector_util::deterministic_point_uuid(vector, payload);
                        point.insert("id".to_string(), json!(id));
                    }
                }
                point.insert("vector".to_string(), json!(vector));
                if let Some(payload) = payloads.get(row) {
                    point.insert("payload".to_string(), payload.clone());
                }
                points.push(Value::Object(point));
            }
        }

        // Large batches are split into bounded requests so a single JSON
        // body cannot exceed REST request size limits; slices preserve row
        // order. Any chunk failure aborts immediately — no
        // continue-on-error — and a failure after chunk 1 reports how much
        // of the batch is already visible remotely.
        let total_chunks = points.len().div_ceil(QDRANT_POINTS_PER_REQUEST);
        for (chunk_idx, chunk) in points.chunks(QDRANT_POINTS_PER_REQUEST).enumerate() {
            if let Err(error) = self.upsert(chunk).await {
                return Err(if chunk_idx == 0 {
                    error
                } else {
                    // chunk_idx (0-based) is also the count of committed
                    // prefix chunks: chunks 1..=chunk_idx are visible.
                    crate::vector_util::partial_batch_error(
                        error,
                        chunk_idx * QDRANT_POINTS_PER_REQUEST,
                        points.len(),
                        chunk_idx,
                        total_chunks,
                        "points",
                        "safe to replay idempotently",
                    )
                });
            }
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

impl QdrantOutput {
    async fn upsert(&self, points: &[Value]) -> Result<(), Error> {
        let url = crate::http_util::join_url_base(
            &self.config.url,
            &format!("collections/{}/points?wait=true", self.config.collection),
        );
        let mut request = self.client.put(&url).json(&json!({ "points": points }));
        if let Some(key) = &self.config.api_key {
            request = request.bearer_auth(key);
        }
        let request = crate::http_util::apply_headers(request, self.config.headers.as_ref());
        // Materialize construction errors (e.g. an invalid header value)
        // before the retry loop: try_clone on an error-state builder
        // returns None, which would mask the real reason.
        let built = request
            .build()
            .map_err(|e| Error::Connection(format!("Qdrant request failed: {e}")))?;

        // `retry_count` names the RETRIES, so max_attempts is one more than
        // it (the shared RetryUtils bound counts the initial attempt).
        let retry_config = crate::retry::RetryConfig {
            max_attempts: self.config.retry_count.saturating_add(1),
            ..Default::default()
        };
        // Failure payload keeps the transport/server distinction so the
        // final Error variant matches the pre-consolidation mapping.
        enum Fail {
            Transport(String),
            Status(u16, String),
        }
        impl std::fmt::Display for Fail {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                match self {
                    Fail::Transport(e) => write!(f, "{e}"),
                    Fail::Status(code, body) => write!(f, "{code}: {body}"),
                }
            }
        }

        crate::retry::RetryUtils::retry_with_backoff_classified(
            || {
                let cloned = built.try_clone();
                async move {
                    let request = match cloned {
                        Some(request) => request,
                        None => {
                            return Err(crate::retry::OperationError {
                                error: Fail::Transport("request is not cloneable".into()),
                                retryable: false,
                            });
                        }
                    };
                    match self.client.execute(request).await {
                        Ok(response) => {
                            let status = response.status();
                            // A read failure on a 2xx means the write is
                            // unconfirmed: retry it. Non-2xx bodies only
                            // carry the error text.
                            let body = if status.is_success() {
                                match response.text().await {
                                    Ok(body) => body,
                                    Err(e) => {
                                        error!("Qdrant upsert body read failed: {e}");
                                        return Err(crate::retry::OperationError {
                                            error: Fail::Transport(format!(
                                                "response body read failed: {e}"
                                            )),
                                            retryable: true,
                                        });
                                    }
                                }
                            } else {
                                response
                                    .text()
                                    .await
                                    .unwrap_or_else(|_| "<unreadable body>".to_string())
                            };
                            if status.is_success() {
                                return Ok(());
                            }
                            let body = crate::http_util::truncate_body(&body).to_string();
                            // Shared classifier (connector-resilience
                            // contract): 429/5xx transient, other 4xx
                            // deterministic.
                            let retryable = crate::retry::is_retryable_status(status.as_u16());
                            if !retryable {
                                error!("Qdrant upsert rejected: {status} {body}");
                            } else {
                                error!("Qdrant upsert attempt failed: {status} {body}");
                            }
                            Err(crate::retry::OperationError {
                                error: Fail::Status(status.as_u16(), body),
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
            "qdrant upsert",
        )
        .await
        .map_err(|fail| match fail {
            Fail::Transport(e) => Error::Connection(format!("Qdrant request failed: {}", e)),
            Fail::Status(code, body) => {
                Error::Process(format!("Qdrant returned {}: {}", code, body))
            }
        })
    }
}

fn extract_ids(
    batch: &MessageBatchRef,
    field: &Option<String>,
) -> Result<Option<Vec<Value>>, Error> {
    let field = match field {
        Some(field) if !field.trim().is_empty() => field.clone(),
        _ => return Ok(None),
    };
    let column = find_column(batch, &field)?;
    let mut ids = Vec::with_capacity(column.len());
    match column.data_type() {
        DataType::Int64 => {
            let array = column
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(Error::Process(format!(
                        "qdrant output: id column '{field}' has a null value at row {row}"
                    )));
                }
                let value = array.value(row);
                let id = u64::try_from(value).map_err(|_| {
                    Error::Process(format!(
                        "qdrant output: id column '{field}' has a negative value {value} at row {row}"
                    ))
                })?;
                ids.push(json!(id));
            }
        }
        DataType::Int32 => {
            let array = column
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(Error::Process(format!(
                        "qdrant output: id column '{field}' has a null value at row {row}"
                    )));
                }
                ids.push(json!(u64::try_from(array.value(row)).map_err(|_| {
                    Error::Process(format!(
                        "qdrant output: id column '{field}' has a negative value at row {row}"
                    ))
                })?));
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            for row in 0..column.len() {
                if column.is_null(row) {
                    return Err(Error::Process(format!(
                        "qdrant output: id column '{field}' has a null value at row {row}"
                    )));
                }
                let value = downcast_string_value(column, row)?;
                ids.push(json!(value));
            }
        }
        other => {
            return Err(Error::Process(format!(
                "qdrant output: id column '{}' must be Int64/Int32 or Utf8, got {:?}",
                field, other
            )));
        }
    }
    Ok(Some(ids))
}

fn downcast_string_value(column: &Arc<dyn Array>, row: usize) -> Result<&str, Error> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Ok(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        Ok(array.value(row))
    } else {
        Err(Error::Process(
            "qdrant output: unexpected string array type".to_string(),
        ))
    }
}

fn extract_payloads(
    batch: &MessageBatchRef,
    config: &QdrantOutputConfig,
) -> Result<Vec<Value>, Error> {
    let all_fields: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let payload_columns: Vec<String> = match &config.payload_fields {
        Some(fields) => {
            for field in fields {
                if !all_fields.contains(field) {
                    return Err(Error::Process(format!(
                        "qdrant output: payload column '{}' not found",
                        field
                    )));
                }
            }
            fields.clone()
        }
        None => all_fields
            .iter()
            .filter(|name| {
                name.as_str() != config.vector_field
                    && Some(name.as_str()) != config.id_field.as_deref()
            })
            .cloned()
            .collect(),
    };
    if payload_columns.is_empty() {
        return Ok(vec![Value::Object(Map::new()); batch.num_rows()]);
    }

    let filtered = batch.filter_columns(
        &payload_columns
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>(),
    )?;
    let mut buffer = Vec::new();
    let mut writer = datafusion::arrow::json::LineDelimitedWriter::new(&mut buffer);
    writer.write(&filtered).map_err(|e| {
        Error::Process(format!(
            "qdrant output: payload serialization failed: {}",
            e
        ))
    })?;
    writer.finish().map_err(|e| {
        Error::Process(format!(
            "qdrant output: payload serialization failed: {}",
            e
        ))
    })?;

    let text = String::from_utf8(buffer)
        .map_err(|e| Error::Process(format!("qdrant output: payload is not UTF-8: {}", e)))?;
    text.lines()
        .map(|line| {
            serde_json::from_str(line)
                .map_err(|e| Error::Process(format!("qdrant output: payload parse failed: {}", e)))
        })
        .collect()
}

fn find_column<'a>(batch: &'a MessageBatchRef, field: &str) -> Result<&'a Arc<dyn Array>, Error> {
    batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| Error::Process(format!("qdrant output: column '{}' not found", field)))
}

struct QdrantOutputBuilder;
impl OutputBuilder for QdrantOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        let config: QdrantOutputConfig = parse_config(config, "qdrant output")?;
        if config.url.trim().is_empty() {
            return Err(Error::Config(
                "qdrant output: 'url' must not be empty".to_string(),
            ));
        }
        if config.collection.trim().is_empty() {
            return Err(Error::Config(
                "qdrant output: 'collection' must not be empty".to_string(),
            ));
        }
        let client = crate::http_util::build_http_client(config.timeout_ms, &config.url)?;
        Ok(Arc::new(QdrantOutput { config, client }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::MessageBatch;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::array::{FixedSizeListArray, Float32Array};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::cell::RefCell;
    use std::time::Duration;

    fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    struct MockQdrant {
        addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    }

    impl MockQdrant {
        fn spawn<F>(handler: F) -> Self
        where
            F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
        {
            let handler = Arc::new(handler);
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let request_log = requests.clone();
            std::thread::spawn(move || {
                'connections: for stream in listener.incoming() {
                    let mut stream = match stream {
                        Ok(stream) => stream,
                        Err(_) => break,
                    };
                    let handler = handler.clone();
                    let request_log = request_log.clone();
                    let mut buffer = Vec::new();
                    let mut byte = [0u8; 1];
                    loop {
                        use std::io::Read;
                        if stream.read_exact(&mut byte).is_err() {
                            continue 'connections;
                        }
                        buffer.push(byte[0]);
                        if buffer.ends_with(b"\r\n\r\n") {
                            break;
                        }
                    }
                    let head = String::from_utf8_lossy(&buffer).to_string();
                    let content_length = head
                        .to_ascii_lowercase()
                        .split("content-length:")
                        .nth(1)
                        .and_then(|rest| rest.split("\r\n").next())
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    let mut body_bytes = vec![0u8; content_length];
                    if content_length > 0 {
                        use std::io::Read;
                        if stream.read_exact(&mut body_bytes).is_err() {
                            continue;
                        }
                    }
                    let body = String::from_utf8_lossy(&body_bytes).to_string();
                    request_log
                        .lock()
                        .unwrap()
                        .push((head.clone(), body.clone()));

                    let (status, response_body) = handler(&body);
                    let response = format!(
                        "HTTP/1.1 {status} MOCK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                        response_body.len()
                    );
                    use std::io::Write;
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.flush();
                }
            });
            Self { addr, requests }
        }

        fn last_request(&self) -> (String, String) {
            self.requests.lock().unwrap().last().cloned().unwrap()
        }

        fn request_count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }
    }

    fn build_output(config: Value) -> Arc<dyn Output> {
        QdrantOutputBuilder
            .build(None, &Some(config), None, &test_resource())
            .unwrap()
    }

    fn sample_batch() -> MessageBatchRef {
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let flat = Float32Array::from(vec![1.0f32, 2.0, 3.0, 4.0]);
        let vectors = Arc::new(FixedSizeListArray::new(
            item_field,
            dim,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                true,
            ),
            Field::new("text", DataType::Utf8, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10i64, 20])),
            vectors,
            Arc::new(StringArray::from(vec![Some("hello"), Some("world")])),
        ];
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, columns).unwrap(),
        ))
    }

    fn base_config(addr: std::net::SocketAddr, extra: Value) -> Value {
        let mut config = serde_json::json!({
            "url": format!("http://{addr}"),
            "collection": "docs",
            "api_key": "secret-key",
        });
        let obj = config.as_object_mut().unwrap();
        for (key, value) in extra.as_object().unwrap() {
            obj.insert(key.clone(), value.clone());
        }
        config
    }

    #[tokio::test]
    async fn upserts_points_with_vector_payload_and_id() {
        let mock = MockQdrant::spawn(|_body| (200, "{\"result\":{}}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        output.connect().await.unwrap();
        output.write(sample_batch()).await.unwrap();

        let (head, body) = mock.last_request();
        assert!(
            head.starts_with("PUT /collections/docs/points?wait=true "),
            "{head}"
        );
        assert!(head.contains("authorization: Bearer secret-key"), "{head}");
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let points = parsed["points"].as_array().unwrap();
        assert_eq!(points.len(), 2);
        assert_eq!(points[0]["id"], 10);
        assert_eq!(points[0]["vector"], serde_json::json!([1.0, 2.0]));
        assert_eq!(points[0]["payload"]["text"], "hello");
        assert_eq!(points[1]["id"], 20);
        assert_eq!(points[1]["payload"]["text"], "world");
        // vector/id columns must not leak into the payload
        assert!(points[0]["payload"].get("embedding").is_none());
        assert!(points[0]["payload"].get("doc_id").is_none());
    }

    #[tokio::test]
    async fn generates_deterministic_uuid_ids_when_id_field_not_configured() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        output.write(sample_batch()).await.unwrap();
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        for point in parsed["points"].as_array().unwrap() {
            let id = point["id"].as_str().expect("uuid string id");
            assert_eq!(id.len(), 36, "uuid shape: {id}");
            assert_eq!(id.as_bytes()[14], b'5', "deterministic uuid v5: {id}");
        }
    }

    #[tokio::test]
    async fn string_id_column_is_supported() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "text"}),
        ));
        output.write(sample_batch()).await.unwrap();
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["points"][0]["id"], "hello");
    }

    #[tokio::test]
    async fn missing_id_field_errors() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "nope"}),
        ));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.contains("'nope'"), "{err}");
    }

    #[tokio::test]
    async fn payload_fields_subset_is_respected() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"payload_fields": ["text"]}),
        ));
        output.write(sample_batch()).await.unwrap();
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let payload = parsed["points"][0]["payload"].as_object().unwrap();
        assert_eq!(payload.len(), 1);
        assert_eq!(payload.get("text"), Some(&json!("hello")));
    }

    #[tokio::test]
    async fn no_api_key_sends_no_auth_header() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = QdrantOutputBuilder
            .build(
                None,
                &Some(serde_json::json!({
                    "url": format!("http://{}", mock.addr),
                    "collection": "docs",
                })),
                None,
                &test_resource(),
            )
            .unwrap();
        output.write(sample_batch()).await.unwrap();
        let (head, _) = mock.last_request();
        assert!(
            !head.to_ascii_lowercase().contains("authorization:"),
            "{head}"
        );
    }

    #[tokio::test]
    async fn client_errors_fail_without_retry() {
        let mock = MockQdrant::spawn(|_body| (400, "{\"error\":\"bad dim\"}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.contains("400"), "{err}");
        assert!(err.contains("bad dim"), "{err}");
        assert_eq!(mock.request_count(), 1, "4xx must not retry");
    }

    #[tokio::test]
    async fn server_errors_retry_then_fail() {
        let mock = MockQdrant::spawn(|_body| (500, "boom".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"retry_count": 2}),
        ));
        let start = std::time::Instant::now();
        let result = output.write(sample_batch()).await;
        assert!(result.is_err());
        assert!(start.elapsed() >= Duration::from_millis(100 + 200));
        assert_eq!(mock.request_count(), 3, "1 initial + 2 retries");
    }

    #[tokio::test]
    async fn empty_batch_writes_nothing() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(Vec::<Option<&str>>::new()))],
            )
            .unwrap(),
        ));
        output.write(batch).await.unwrap();
        assert_eq!(mock.request_count(), 0);
    }

    /// Builds a `rows`-row batch: an id column, a 2-dim vector column, and a
    /// text column packed into the payload.
    fn sample_batch_rows(rows: usize) -> MessageBatchRef {
        use datafusion::arrow::array::Int64Array;
        let ids = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
        let flat = Float32Array::from(
            (0..rows as i64)
                .flat_map(|i| vec![i as f32, 1.0])
                .collect::<Vec<_>>(),
        );
        let vectors = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
            Field::new("text", DataType::Utf8, false),
        ]));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(ids),
                    vectors,
                    Arc::new(StringArray::from(vec!["t"; rows])),
                ],
            )
            .unwrap(),
        ))
    }

    fn point_ids(body: &str) -> Vec<Value> {
        let parsed: Value = serde_json::from_str(body).unwrap();
        parsed["points"]
            .as_array()
            .unwrap()
            .iter()
            .map(|point| point["id"].clone())
            .collect()
    }

    #[tokio::test]
    async fn write_batch_merges_small_messages_into_one_request() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        output
            .write_batch(&[
                sample_batch_rows(100),
                sample_batch_rows(100),
                sample_batch_rows(100),
            ])
            .await
            .unwrap();

        assert_eq!(
            mock.request_count(),
            1,
            "300 points must merge into a single PUT"
        );
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let points = parsed["points"].as_array().unwrap();
        assert_eq!(points.len(), 300);
        // Slices preserve message and row order (every helper message numbers
        // its rows 0..99, so each message boundary restarts the ids).
        assert_eq!(points[0]["id"], 0);
        assert_eq!(points[100]["id"], 0, "second message starts here");
        assert_eq!(points[299]["id"], 99);
    }

    #[tokio::test]
    async fn write_batch_validation_error_in_second_message_sends_nothing() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        let dim = 2i32;
        let with_null = FixedSizeListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(vec![Some(vec![Some(1.0), Some(2.0)]), None], dim);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        )]));
        let bad = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![Arc::new(with_null)]).unwrap(),
        ));
        let err = output
            .write_batch(&[sample_batch(), bad])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Process(_)), "{err:?}");
        assert!(err.to_string().contains("null vector at row 1"), "{err}");
        assert_eq!(
            mock.request_count(),
            0,
            "a data error in any message must fail before any HTTP request"
        );
    }

    #[tokio::test]
    async fn write_batch_mid_chunk_failure_stops_and_reports_partial_progress() {
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let mock = MockQdrant::spawn(move |_body| {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                (200, "{}".to_string())
            } else {
                (500, "boom".to_string())
            }
        });
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"retry_count": 0}),
        ));
        // A TCP readiness probe is not an upsert and must not consume the first reply.
        drop(std::net::TcpStream::connect(mock.addr).unwrap());
        // 2,500 rows -> chunks 1,000/1,000/500; chunk 2 fails after retries
        // are exhausted, so chunk 3 must never be sent.
        let error = output
            .write_batch(&[sample_batch_rows(2500)])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Process(_)), "{error:?}");
        let text = error.to_string();
        assert!(text.contains("partial batch written"), "{text}");
        assert!(text.contains("1000 of 2500 points"), "{text}");
        assert!(text.contains("chunks 1..=1 of 3"), "{text}");
        assert!(text.contains("safe to replay idempotently"), "{text}");
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "chunk 3 must not be sent after chunk 2 failed"
        );
    }

    #[tokio::test]
    async fn write_batch_replay_sends_identical_point_ids() {
        // With id_field: the column keys every replay identically.
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        let first = point_ids(&body);
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        assert_eq!(first, point_ids(&body), "id_field replay must be identical");
        assert_eq!(first, vec![serde_json::json!(10), serde_json::json!(20)]);

        // Without id_field: content-derived ids must repeat across replays.
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        let first = point_ids(&body);
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        assert_eq!(first, point_ids(&body), "replay must not mint new ids");
        for id in &first {
            let id = id.as_str().expect("deterministic uuid string id");
            assert_eq!(id.len(), 36, "{id}");
            assert_eq!(id.as_bytes()[14], b'5', "version 5 nibble: {id}");
        }
    }

    #[tokio::test]
    async fn sql_md5_arrow_cast_utf8_chunk_id_upserts_cleanly_to_qdrant() {
        use datafusion::arrow::array::UInt32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use std::cell::RefCell;

        crate::processor::init().unwrap();
        let resource = Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        };
        let sql_proc = arkflow_core::processor::ProcessorConfig {
            processor_type: "sql".to_string(),
            name: None,
            config: Some(serde_json::json!({
                "query": "SELECT *, arrow_cast(md5(concat(doc_id, '#', cast(chunk_index as varchar))), 'Utf8') AS chunk_id FROM flow"
            })),
            on_error: None,
        }
        .build(&resource)
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Utf8, false),
            Field::new("chunk_index", DataType::UInt32, false),
            Field::new("chunk", DataType::Utf8, false),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["doc-1", "doc-1"])),
                    Arc::new(UInt32Array::from(vec![0, 1])),
                    Arc::new(StringArray::from(vec!["chunk a", "chunk b"])),
                ],
            )
            .unwrap(),
        ));

        let arkflow_core::ProcessResult::Single(hashed) = sql_proc.process(batch).await.unwrap()
        else {
            panic!("expected Single batch from sql");
        };
        assert_eq!(
            hashed
                .schema()
                .field_with_name("chunk_id")
                .unwrap()
                .data_type(),
            &DataType::Utf8,
            "arrow_cast(..., 'Utf8') must produce Utf8 for qdrant extract_ids"
        );

        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "chunk_id", "vector_field": "embedding"}),
        ));
        let list = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
            None,
        ));
        let mut fields: Vec<Arc<Field>> = hashed.schema().fields().iter().cloned().collect();
        let mut cols: Vec<ArrayRef> = hashed.record_batch().columns().to_vec();
        fields.push(Arc::new(Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
            true,
        )));
        cols.push(list);
        let with_vec = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap(),
        ));

        output.write_batch(&[with_vec]).await.unwrap();
        let (_, body) = mock.last_request();
        let ids = point_ids(&body);
        assert_eq!(ids.len(), 2);
        for id in &ids {
            let hex = id.as_str().expect("32-hex-char UUID string");
            assert_eq!(hex.len(), 32, "{hex}");
            assert!(
                hex.chars().all(|c| c.is_ascii_hexdigit()),
                "expected hex UUID string, got {hex}"
            );
        }
        assert_ne!(ids[0], ids[1]);
    }

    #[test]
    fn invalid_configs_rejected() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        for bad in [
            serde_json::json!({"collection": "c"}),
            serde_json::json!({"url": format!("http://{}", mock.addr)}),
            serde_json::json!({"url": " ", "collection": "c"}),
        ] {
            assert!(
                QdrantOutputBuilder
                    .build(None, &Some(bad), None, &test_resource())
                    .is_err(),
                "config must be rejected"
            );
        }
    }

    /// A 2-row batch with a 2-dim vector column plus the id column of the
    /// caller's choosing.
    fn vector_batch_with_id(name: &str, id_array: ArrayRef, id_type: DataType) -> MessageBatchRef {
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let flat = Float32Array::from(vec![1.0f32, 2.0, 3.0, 4.0]);
        let vectors = Arc::new(FixedSizeListArray::new(
            item_field,
            dim,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new(name, id_type, true),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                true,
            ),
        ]));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![id_array, vectors]).unwrap(),
        ))
    }

    fn last_body(mock: &MockQdrant) -> Value {
        let (_, body) = mock.last_request();
        serde_json::from_str(&body).unwrap()
    }

    #[tokio::test]
    async fn connect_and_close_are_no_ops() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));
        output.connect().await.unwrap();
        output.close().await.unwrap();
    }

    #[tokio::test]
    async fn custom_headers_are_sent() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"headers": {"x-trace-id": "abc123"}}),
        ));
        output.write(sample_batch()).await.unwrap();
        let (head, _) = mock.last_request();
        assert!(
            head.to_ascii_lowercase().contains("x-trace-id: abc123"),
            "{head}"
        );
    }

    #[tokio::test]
    async fn unreachable_server_maps_to_connection_error_without_retry() {
        let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let output = build_output(base_config(addr, serde_json::json!({"retry_count": 0})));
        let error = output.write(sample_batch()).await.unwrap_err();
        assert!(
            error.to_string().contains("Qdrant request failed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn int32_and_large_utf8_ids_are_supported() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));

        let int32 = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        int32
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![7, 8])),
                DataType::Int32,
            ))
            .await
            .unwrap();
        let body = last_body(&mock);
        assert_eq!(body["points"][0]["id"], 7);
        assert_eq!(body["points"][1]["id"], 8);

        let large = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        large
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(LargeStringArray::from(vec![Some("x"), Some("y")])),
                DataType::LargeUtf8,
            ))
            .await
            .unwrap();
        let body = last_body(&mock);
        assert_eq!(body["points"][0]["id"], "x");
        assert_eq!(body["points"][1]["id"], "y");
    }

    #[tokio::test]
    async fn null_and_negative_ids_error() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));

        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        let error = output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(Int64Array::from(vec![Some(1), None])),
                DataType::Int64,
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("null value at row 1"), "{error}");

        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        let error = output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(Int64Array::from(vec![-5, 2])),
                DataType::Int64,
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("negative value"), "{error}");

        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        let error = output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![-5, 2])),
                DataType::Int32,
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("negative value"), "{error}");
    }

    #[tokio::test]
    async fn unsupported_id_type_errors() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"id_field": "doc_id"}),
        ));
        let error = output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![1.0, 2.0])),
                DataType::Float64,
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("must be Int64/Int32 or Utf8"), "{error}");
    }

    #[tokio::test]
    async fn payload_fields_referencing_missing_column_errors() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(
            mock.addr,
            serde_json::json!({"payload_fields": ["nope"]}),
        ));
        let error = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(error.contains("payload column 'nope' not found"), "{error}");
    }

    #[tokio::test]
    async fn payload_defaults_to_empty_object_without_payload_columns() {
        let mock = MockQdrant::spawn(|_body| (200, "{}".to_string()));
        let output = build_output(base_config(mock.addr, serde_json::json!({})));

        // Vector-only batch: no id and no payload columns remain, so every
        // point carries an empty payload object and a generated UUID id.
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let flat = Float32Array::from(vec![1.0f32, 2.0, 3.0, 4.0]);
        let vectors = Arc::new(FixedSizeListArray::new(
            item_field,
            dim,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        )]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![vectors]).unwrap(),
        ));

        output.write(batch).await.unwrap();
        let body = last_body(&mock);
        for point in body["points"].as_array().unwrap() {
            assert_eq!(point["payload"], serde_json::json!({}));
            assert!(point["vector"].is_array());
            assert!(point["id"].is_string(), "generated UUID id expected");
        }
    }

    #[test]
    fn derived_point_ids_are_stable_uuid_v5_strings() {
        // The deterministic derivation itself is pinned in vector_util; here
        // the id-less write path must produce RFC 4122 v5-shaped ids that
        // repeat across calls for the same content.
        let first = crate::vector_util::deterministic_point_uuid(
            &[1.0f32, 2.0],
            &serde_json::json!({"text": "hello"}),
        );
        let second = crate::vector_util::deterministic_point_uuid(
            &[1.0f32, 2.0],
            &serde_json::json!({"text": "hello"}),
        );
        assert_eq!(first, second, "{first}");
        assert_eq!(first.len(), 36, "{first}");
        assert_eq!(first.as_bytes()[14], b'5', "version 5 nibble: {first}");
        assert!(
            matches!(first.as_bytes()[19], b'8' | b'9' | b'a' | b'b'),
            "RFC 4122 variant nibble: {first}"
        );
        assert_ne!(
            first,
            crate::vector_util::deterministic_point_uuid(
                &[3.0f32, 4.0],
                &serde_json::json!({"text": "hello"}),
            ),
            "different content must map to a different id"
        );
    }
}
