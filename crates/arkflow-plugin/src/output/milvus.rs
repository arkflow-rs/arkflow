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

//! Milvus output component
//!
//! Upserts each batch's rows into a Milvus collection over the REST v2
//! vectordb API (`POST /v2/vectordb/entities/upsert`, Milvus 2.4+): a
//! Float32 list column becomes the vector, every remaining column packs
//! into a JSON payload field, and the required id column keys the row
//! (the upsert API needs a primary key per row). Milvus reports failures
//! as HTTP 200 with a non-zero `code` — that is treated as an error here.
//! `api_key` supports secret references (`${env:...}`); Milvus REST
//! convention is `Authorization: Bearer <user>:<password>`.

use std::collections::HashMap;
use std::sync::Arc;

use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, Int32Array, Int64Array, LargeStringArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::json::LineDelimitedWriter;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tracing::error;

pub fn init() -> Result<(), Error> {
    register_output_builder("milvus", Arc::new(MilvusOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "milvus",
        "Upserts batch rows into a Milvus collection over the REST v2 vectordb API: a Float32 list column becomes the vector, other columns pack into a JSON payload field, and a required id column keys the row.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "url": {"type": "string", "description": "Milvus base URL, e.g. http://localhost:19530."},
                "collection": {"type": "string", "description": "Target collection name (schema must already exist)."},
                "vector_field": {"type": "string", "description": "Name of the vector field (FixedSizeList/List of Float32). Defaults to 'embedding'."},
                "id_field": {"type": "string", "description": "Field carrying the row id (integer or string). Required: the upsert API needs a primary key per row (auto-id collections are not supported)."},
                "payload_field": {"type": "string", "description": "JSON field receiving every remaining column as a per-row object. Defaults to 'payload'; set to an empty string to disable."},
                "api_key": {"type": "string", "description": "Sent as 'Authorization: Bearer' (Milvus convention: <user>:<password>); supports secret references."},
                "timeout_ms": {"type": "integer", "description": "HTTP request timeout in milliseconds. Defaults to 30000."},
                "retry_count": {"type": "integer", "description": "Retry attempts for connection errors and 5xx responses. Defaults to 0."},
                "headers": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra HTTP headers."}
            },
            "required": ["url", "collection", "id_field"]
        }),
    )
    .with_example(serde_json::json!({
        "url": "http://localhost:19530",
        "collection": "documents",
        "vector_field": "embedding",
        "id_field": "doc_id",
        "api_key": "${env:MILVUS_CREDENTIALS}"
    })))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MilvusOutputConfig {
    url: String,
    collection: String,
    #[serde(default = "default_vector_field")]
    vector_field: String,
    #[serde(default)]
    id_field: Option<String>,
    #[serde(default = "default_payload_field")]
    payload_field: String,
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
fn default_payload_field() -> String {
    "payload".to_string()
}
fn default_timeout_ms() -> u64 {
    30000
}
fn default_retry_count() -> u32 {
    0
}

/// Rows per upsert request: keeps each JSON body well below REST request
/// size limits. Batches at or below this size stay a single request.
const MILVUS_ROWS_PER_REQUEST: usize = 1000;

struct MilvusOutput {
    config: MilvusOutputConfig,
    client: Client,
}

#[async_trait]
impl Output for MilvusOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        self.write_batch(std::slice::from_ref(&msg)).await
    }

    /// All messages of one ack range in one merged, fail-fast flush: the
    /// kernel settles the source acknowledgements only after this returns
    /// `Ok`. At most 1,000 rows per request; Milvus applies requests
    /// per-shard, so a failed request can leave partial effects — replaying
    /// the flush converges through the primary-key upsert.
    async fn write_batch(&self, msgs: &[MessageBatchRef]) -> Result<(), Error> {
        if msgs.iter().all(|msg| msg.num_rows() == 0) {
            return Ok(());
        }
        // Extract and validate EVERY message before any HTTP request: a data
        // error in any message must fail the batch with zero requests sent.
        let mut data: Vec<Value> = Vec::new();
        for msg in msgs {
            let rows = msg.num_rows();
            if rows == 0 {
                continue;
            }
            let vectors = crate::vector_util::extract_vectors(
                "milvus output",
                msg,
                &self.config.vector_field,
            )?;
            let ids = extract_ids(msg, &self.config.id_field)?;
            let payloads = extract_payloads(msg, &self.config)?;
            for (row, vector) in vectors.iter().enumerate() {
                let mut object = Map::new();
                if let Some(Some(id)) = ids.as_ref().map(|ids| ids.get(row)) {
                    object.insert(
                        self.config.id_field.clone().expect("ids imply id_field"),
                        id.clone(),
                    );
                }
                object.insert(self.config.vector_field.clone(), json!(vector));
                if let Some(payload) = payloads.as_ref().and_then(|payloads| payloads.get(row)) {
                    object.insert(self.config.payload_field.clone(), payload.clone());
                }
                data.push(Value::Object(object));
            }
        }

        // Milvus rejects duplicate primary keys inside ONE upsert request
        // (and older servers may keep the stale row), so cross-message
        // duplicates must not survive the merge. Keep only the LAST row per
        // id — separate per-message requests used to apply both in order,
        // so later rows already won — preserving the relative order of the
        // retained rows.
        let data = dedup_last_row_wins(
            data,
            self.config
                .id_field
                .as_deref()
                .expect("builder enforces id_field"),
        );

        // Large batches are split into bounded requests so a single JSON
        // body cannot exceed the REST request size limits; slices preserve
        // row order. Any chunk failure aborts immediately — no
        // continue-on-error — and a failure after chunk 1 reports how much
        // of the batch is already visible remotely.
        let total_chunks = data.len().div_ceil(MILVUS_ROWS_PER_REQUEST);
        for (chunk_idx, chunk) in data.chunks(MILVUS_ROWS_PER_REQUEST).enumerate() {
            if let Err(error) = self.upsert(chunk).await {
                return Err(if chunk_idx == 0 {
                    error
                } else {
                    // chunk_idx (0-based) is also the count of committed
                    // prefix chunks: chunks 1..=chunk_idx are visible.
                    crate::vector_util::partial_batch_error(
                        error,
                        chunk_idx * MILVUS_ROWS_PER_REQUEST,
                        data.len(),
                        chunk_idx,
                        total_chunks,
                        "rows",
                        "safe to replay idempotently via the id_field primary-key upsert",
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

impl MilvusOutput {
    async fn upsert(&self, data: &[Value]) -> Result<(), Error> {
        let url = crate::http_util::join_url_base(&self.config.url, "v2/vectordb/entities/upsert");
        let mut request = self
            .client
            .post(&url)
            .json(&json!({"collectionName": self.config.collection, "data": data}));
        if let Some(key) = &self.config.api_key {
            request = request.bearer_auth(key);
        }
        let request = crate::http_util::apply_headers(request, self.config.headers.as_ref());
        // Materialize construction errors (e.g. an invalid header value)
        // before the retry loop: try_clone on an error-state builder
        // returns None, which would mask the real reason.
        let built = request
            .build()
            .map_err(|e| Error::Connection(format!("Milvus request failed: {e}")))?;

        // `retry_count` names the RETRIES (default 0 = single attempt), so
        // max_attempts is one more than it.
        let retry_config = crate::retry::RetryConfig {
            max_attempts: self.config.retry_count.saturating_add(1),
            ..Default::default()
        };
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
                                        error!("Milvus upsert body read failed: {e}");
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
                                // Milvus reports failures as HTTP 200 with a
                                // non-zero `code`; those are deterministic, so
                                // no retry.
                                let parsed: Value = serde_json::from_str(&body).map_err(|e| {
                                    crate::retry::OperationError {
                                        error: Fail::Status(
                                            status.as_u16(),
                                            format!("response parse failed: {e}"),
                                        ),
                                        retryable: false,
                                    }
                                })?;
                                match parsed.get("code") {
                                    // A response without the confirmation code
                                    // is not proof of a write: proxies/error
                                    // routes return generic JSON too. Require
                                    // the explicit success code.
                                    None => Err(crate::retry::OperationError {
                                        error: Fail::Status(
                                            status.as_u16(),
                                            "response lacks a confirmation code".into(),
                                        ),
                                        retryable: false,
                                    }),
                                    Some(code) if code.as_i64() == Some(0) => Ok(()),
                                    Some(code) => {
                                        let message = parsed
                                            .get("message")
                                            .and_then(Value::as_str)
                                            .unwrap_or("<no message>");
                                        error!(
                                            "Milvus upsert failed with code {}: {}",
                                            code,
                                            crate::http_util::truncate_body(message)
                                        );
                                        Err(crate::retry::OperationError {
                                            error: Fail::Status(
                                                status.as_u16(),
                                                format!("upsert code {code}: {message}"),
                                            ),
                                            retryable: false,
                                        })
                                    }
                                }
                            } else {
                                let body = crate::http_util::truncate_body(&body).to_string();
                                // Shared classifier (connector-resilience
                                // contract): 429/5xx transient, other 4xx
                                // deterministic.
                                let retryable = crate::retry::is_retryable_status(status.as_u16());
                                if retryable {
                                    error!("Milvus upsert attempt failed: {status} {body}");
                                }
                                Err(crate::retry::OperationError {
                                    error: Fail::Status(status.as_u16(), body),
                                    retryable,
                                })
                            }
                        }
                        Err(e) => {
                            error!("Milvus request failed: {}", e);
                            Err(crate::retry::OperationError {
                                error: Fail::Transport(e.to_string()),
                                retryable: true,
                            })
                        }
                    }
                }
            },
            &retry_config,
            "milvus upsert",
        )
        .await
        .map_err(|fail| match fail {
            Fail::Transport(e) => Error::Connection(format!("Milvus request failed: {}", e)),
            Fail::Status(code, body) => {
                Error::Process(format!("Milvus returned {}: {}", code, body))
            }
        })
    }
}

/// Keeps only the LAST row per `id_field` value, preserving the relative
/// order of the retained rows. Milvus rejects duplicate primary keys inside
/// one upsert request, so rows merged from different messages must collapse
/// by id before chunking; the upsert-overwrites semantics make the last row
/// the winner either way.
fn dedup_last_row_wins(data: Vec<Value>, id_field: &str) -> Vec<Value> {
    let mut last_index: HashMap<Value, usize> = HashMap::new();
    for (index, object) in data.iter().enumerate() {
        if let Some(id) = object.get(id_field) {
            last_index.insert(id.clone(), index);
        }
    }
    let keep: std::collections::HashSet<usize> = last_index.into_values().collect();
    data.into_iter()
        .enumerate()
        .filter(|(index, object)| object.get(id_field).is_none() || keep.contains(index))
        .map(|(_, object)| object)
        .collect()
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
            let array = column.as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                ids.push(json!(array.value(row)));
            }
        }
        DataType::Int32 => {
            let array = column.as_any().downcast_ref::<Int32Array>().unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                ids.push(json!(array.value(row)));
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            for row in 0..column.len() {
                if column.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                ids.push(json!(downcast_string_value(column, row)?));
            }
        }
        other => {
            return Err(Error::Process(format!(
                "milvus output: id column '{}' must be Int64/Int32 or Utf8, got {:?}",
                field, other
            )));
        }
    }
    Ok(Some(ids))
}

fn null_id_error(field: &str, row: usize) -> Error {
    Error::Process(format!(
        "milvus output: id column '{field}' has a null value at row {row}"
    ))
}

fn downcast_string_value(column: &Arc<dyn Array>, row: usize) -> Result<&str, Error> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Ok(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        Ok(array.value(row))
    } else {
        Err(Error::Process(
            "milvus output: unexpected string array type".to_string(),
        ))
    }
}

fn extract_payloads(
    batch: &MessageBatchRef,
    config: &MilvusOutputConfig,
) -> Result<Option<Vec<Value>>, Error> {
    if config.payload_field.is_empty() {
        return Ok(None);
    }
    let excluded: Vec<String> = vec![Some(config.vector_field.clone()), config.id_field.clone()]
        .into_iter()
        .flatten()
        .collect();
    let payload_columns: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| !excluded.contains(name))
        .collect();

    if payload_columns.is_empty() {
        return Ok(Some(vec![json!({}); batch.num_rows()]));
    }

    let filtered = batch.filter_columns(
        &payload_columns
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>(),
    )?;
    let mut buffer = Vec::new();
    let mut writer = LineDelimitedWriter::new(&mut buffer);
    writer.write(&filtered).map_err(|e| {
        Error::Process(format!(
            "milvus output: payload serialization failed: {}",
            e
        ))
    })?;
    writer.finish().map_err(|e| {
        Error::Process(format!(
            "milvus output: payload serialization failed: {}",
            e
        ))
    })?;
    let text = String::from_utf8(buffer)
        .map_err(|e| Error::Process(format!("milvus output: payload is not UTF-8: {}", e)))?;
    text.lines()
        .map(|line| {
            serde_json::from_str(line)
                .map_err(|e| Error::Process(format!("milvus output: payload parse failed: {}", e)))
        })
        .collect::<Result<Vec<Value>, Error>>()
        .map(Some)
}

fn find_column<'a>(batch: &'a MessageBatchRef, field: &str) -> Result<&'a Arc<dyn Array>, Error> {
    batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| Error::Process(format!("milvus output: column '{}' not found", field)))
}

struct MilvusOutputBuilder;
impl OutputBuilder for MilvusOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        let mut config: MilvusOutputConfig = parse_config(config, "milvus output")?;
        if config.url.trim().is_empty() {
            return Err(Error::Config(
                "milvus output: 'url' must not be empty".to_string(),
            ));
        }
        if config.collection.trim().is_empty() {
            return Err(Error::Config(
                "milvus output: 'collection' must not be empty".to_string(),
            ));
        }
        config.id_field = config.id_field.filter(|field| !field.trim().is_empty());
        // The REST v2 upsert contract requires a primary key on every row,
        // so a missing id_field produces requests Milvus rejects — fail at
        // build time instead.
        if config.id_field.is_none() {
            return Err(Error::Config(
                "milvus output: 'id_field' is required (the upsert API needs a primary key per row; auto-id collections are not supported)"
                    .to_string(),
            ));
        }
        // The write assembles id, vector, and payload into one JSON object;
        // equal field names would overwrite the primary key or the vector.
        let mut fields = vec![
            config.id_field.clone().unwrap_or_default(),
            config.vector_field.clone(),
        ];
        if !config.payload_field.is_empty() {
            fields.push(config.payload_field.clone());
        }
        let unique: std::collections::BTreeSet<_> = fields.iter().collect();
        if unique.len() != fields.len() {
            return Err(Error::Config(
                "milvus output: id_field, vector_field, and payload_field must be distinct"
                    .to_string(),
            ));
        }
        let client = crate::http_util::build_http_client(config.timeout_ms, &config.url)?;
        Ok(Arc::new(MilvusOutput { config, client }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector_util::test_support::MockApi as MockMilvus;
    use arkflow_core::MessageBatch;
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::array::{FixedSizeListArray, Float32Array};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::cell::RefCell;

    fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    fn build_output(config: Value) -> Arc<dyn Output> {
        MilvusOutputBuilder
            .build(None, &Some(config), None, &test_resource())
            .unwrap()
    }

    fn sample_batch() -> MessageBatchRef {
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let flat = Float32Array::from(vec![1.5f32, 2.0, -3.0, 4.25]);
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

    fn base_config(addr: std::net::SocketAddr, mut extra: Value) -> Value {
        let mut config = serde_json::json!({
            "url": format!("http://{addr}"),
            "collection": "docs",
            "id_field": "doc_id",
            "api_key": "root:Milvus-pw",
        });
        let obj = config.as_object_mut().unwrap();
        for (key, value) in extra.as_object_mut().unwrap() {
            obj.insert(key.clone(), value.clone());
        }
        config
    }

    #[tokio::test]
    async fn upserts_rows_with_vector_payload_and_id() {
        let mock =
            MockMilvus::spawn(|_body| (200, r#"{"code":0,"data":{"upsertCount":2}}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output.write(sample_batch()).await.unwrap();

        let (head, body) = mock.last_request();
        assert!(
            head.starts_with("POST /v2/vectordb/entities/upsert "),
            "{head}"
        );
        assert!(
            head.contains("authorization: Bearer root:Milvus-pw"),
            "{head}"
        );
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["collectionName"], "docs");
        let data = parsed["data"].as_array().unwrap();
        assert_eq!(data.len(), 2, "one request carries the whole batch");
        assert_eq!(data[0]["doc_id"], 10);
        assert_eq!(data[0]["embedding"], serde_json::json!([1.5, 2.0]));
        assert_eq!(data[0]["payload"]["text"], "hello");
        assert_eq!(data[1]["embedding"], serde_json::json!([-3.0, 4.25]));
        // id and vector must not leak into the payload
        assert!(data[0]["payload"].get("doc_id").is_none());
        assert!(data[0]["payload"].get("embedding").is_none());
    }

    #[test]
    fn missing_id_field_fails_at_build() {
        // The REST v2 upsert contract needs a primary key per row; a missing
        // id_field must fail at build time instead of sending id-less rows.
        let addr: std::net::SocketAddr = "127.0.0.1:1".parse().unwrap();
        let error = MilvusOutputBuilder
            .build(
                None,
                &Some(base_config(addr, serde_json::json!({"id_field": ""}))),
                None,
                &test_resource(),
            )
            .err()
            .expect("missing id_field must be rejected");
        assert!(
            error.to_string().contains("'id_field' is required"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn payload_field_can_be_disabled() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(
            mock.addr(),
            serde_json::json!({"payload_field": ""}),
        ));
        output.write(sample_batch()).await.unwrap();
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        for row in parsed["data"].as_array().unwrap() {
            assert!(row.get("payload").is_none());
            assert!(row.get("embedding").is_some());
        }
    }

    #[tokio::test]
    async fn http_200_with_nonzero_code_fails() {
        let mock = MockMilvus::spawn(|_body| {
            (
                200,
                r#"{"code":100,"message":"collection not found"}"#.to_string(),
            )
        });
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.contains("100"), "{err}");
        assert!(err.contains("collection not found"), "{err}");
    }

    #[tokio::test]
    async fn http_200_with_zero_code_succeeds() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0,"data":{}}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        assert!(output.write(sample_batch()).await.is_ok());
    }

    #[tokio::test]
    async fn http_200_without_code_is_not_treated_as_success() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"status":"ok"}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        let error = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(error.contains("confirmation code"), "{error}");
    }

    #[tokio::test]
    async fn non_2xx_is_surfaced_with_status_and_body() {
        let mock = MockMilvus::spawn(|_body| (401, "unauthorized".to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.contains("401"), "{err}");
        assert!(err.contains("unauthorized"), "{err}");
    }

    #[tokio::test]
    async fn no_api_key_sends_no_auth_header() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(serde_json::json!({
            "url": format!("http://{}", mock.addr()),
            "collection": "docs",
            "id_field": "doc_id",
        }));
        output.write(sample_batch()).await.unwrap();
        let (head, _) = mock.last_request();
        assert!(
            !head.to_ascii_lowercase().contains("authorization:"),
            "{head}"
        );
    }

    #[tokio::test]
    async fn null_vector_row_errors_without_request() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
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
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![Arc::new(with_null)]).unwrap(),
        ));
        let err = output.write(batch).await.unwrap_err().to_string();
        assert!(err.contains("null vector at row 1"), "{err}");
    }

    #[tokio::test]
    async fn empty_batch_short_circuits_without_request() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(Vec::<Option<&str>>::new()))],
            )
            .unwrap(),
        ));
        output.write(batch).await.unwrap();
    }

    #[test]
    fn invalid_configs_rejected() {
        for bad in [
            serde_json::json!({"collection": "c"}),
            serde_json::json!({"url": "http://localhost"}),
            serde_json::json!({"url": " ", "collection": "c"}),
        ] {
            assert!(
                MilvusOutputBuilder
                    .build(None, &Some(bad), None, &test_resource())
                    .is_err(),
                "config must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn transient_5xx_is_retried_with_backoff() {
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = attempts.clone();
        let mock = MockMilvus::spawn(move |_body| {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 2 {
                (503, r#"{"message":"overloaded"}"#.to_string())
            } else {
                (200, r#"{"code":0,"data":{"upsertCount":1}}"#.to_string())
            }
        });
        let output = build_output(base_config(
            mock.addr(),
            serde_json::json!({"retry_count": 2}),
        ));
        output.write(sample_batch()).await.unwrap();
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "two 503s then success"
        );
    }

    #[tokio::test]
    async fn client_errors_are_not_retried() {
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = attempts.clone();
        let mock = MockMilvus::spawn(move |_body| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (400, r#"{"message":"bad request"}"#.to_string())
        });
        let output = build_output(base_config(
            mock.addr(),
            serde_json::json!({"retry_count": 3}),
        ));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.contains("400"), "{err}");
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn large_batches_are_split_into_bounded_requests() {
        let mock =
            MockMilvus::spawn(|_body| (200, r#"{"code":0,"data":{"upsertCount":1}}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output.write(sample_batch_rows(2500)).await.unwrap();

        let requests = mock.requests();
        assert_eq!(requests.len(), 3, "2500 rows -> 3 requests");
        let sizes: Vec<usize> = requests
            .iter()
            .map(|(_, body)| {
                let parsed: Value = serde_json::from_str(body).unwrap();
                parsed["data"].as_array().unwrap().len()
            })
            .collect();
        assert_eq!(
            sizes,
            vec![1000, 1000, 500],
            "slices must preserve row order"
        );
    }

    fn row_ids(body: &str) -> Vec<Value> {
        let parsed: Value = serde_json::from_str(body).unwrap();
        parsed["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["doc_id"].clone())
            .collect()
    }

    #[tokio::test]
    async fn write_batch_merges_small_messages_into_one_request() {
        let mock =
            MockMilvus::spawn(|_body| (200, r#"{"code":0,"data":{"upsertCount":1}}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output
            .write_batch(&[
                sample_batch_rows_from(0, 100),
                sample_batch_rows_from(100, 100),
                sample_batch_rows_from(200, 100),
            ])
            .await
            .unwrap();

        assert_eq!(
            mock.requests().len(),
            1,
            "300 rows must merge into a single upsert"
        );
        let (_, body) = mock.last_request();
        assert_eq!(row_ids(&body).len(), 300);
        assert_eq!(row_ids(&body)[0], serde_json::json!(0));
        assert_eq!(row_ids(&body)[100], serde_json::json!(100));
        assert_eq!(row_ids(&body)[299], serde_json::json!(299));
    }

    #[tokio::test]
    async fn write_batch_dedups_cross_message_primary_keys_keeping_last_row() {
        // Two messages both carrying doc_id=7: merging must not put the two
        // rows into one upsert request (Milvus rejects duplicate primary
        // keys in a single batch); the last row wins, as separate
        // per-message upserts always did.
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output
            .write_batch(&[
                vector_batch_with_id(
                    "doc_id",
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![7, 7])),
                    DataType::Int64,
                ),
                vector_batch_with_id(
                    "doc_id",
                    Arc::new(datafusion::arrow::array::Int64Array::from(vec![7, 7])),
                    DataType::Int64,
                ),
            ])
            .await
            .unwrap();

        assert_eq!(mock.requests().len(), 1);
        let (_, body) = mock.last_request();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let data = parsed["data"].as_array().unwrap();
        assert_eq!(data.len(), 1, "duplicate ids must collapse to one row");
        assert_eq!(data[0]["doc_id"], 7);
        assert_eq!(
            data[0]["embedding"],
            serde_json::json!([3.0, 4.0]),
            "the LAST row's vector must win"
        );
    }

    #[tokio::test]
    async fn write_batch_validation_error_in_second_message_sends_nothing() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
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
            mock.requests().len(),
            0,
            "a data error in any message must fail before any HTTP request"
        );

        // A missing id column in any message fails the same way.
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(
            mock.addr(),
            serde_json::json!({"id_field": "nope"}),
        ));
        let err = output
            .write_batch(&[sample_batch(), sample_batch()])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Process(_)), "{err:?}");
        assert!(err.to_string().contains("'nope' not found"), "{err}");
        assert_eq!(mock.requests().len(), 0);
    }

    #[tokio::test]
    async fn write_batch_mid_chunk_failure_stops_and_reports_partial_progress() {
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = requests.clone();
        let mock = MockMilvus::spawn(move |_body| {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                (200, r#"{"code":0,"data":{"upsertCount":1000}}"#.to_string())
            } else {
                // Milvus reports failures as HTTP 200 with a non-zero code.
                (200, r#"{"code":100,"message":"failed"}"#.to_string())
            }
        });
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        // 2,500 rows -> chunks 1,000/1,000/500; chunk 2 fails, so chunk 3
        // must never be sent.
        let error = output
            .write_batch(&[sample_batch_rows(2500)])
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Process(_)), "{error:?}");
        let text = error.to_string();
        assert!(text.contains("partial batch written"), "{text}");
        assert!(text.contains("1000 of 2500 rows"), "{text}");
        assert!(text.contains("chunks 1..=1 of 3"), "{text}");
        assert!(
            text.contains("id_field primary-key upsert"),
            "replay hint must name the id_field contract: {text}"
        );
        assert_eq!(
            requests.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "chunk 3 must not be sent after chunk 2 failed"
        );
    }

    #[tokio::test]
    async fn write_batch_replay_sends_identical_primary_keys() {
        let mock =
            MockMilvus::spawn(|_body| (200, r#"{"code":0,"data":{"upsertCount":1}}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        let first = row_ids(&body);
        output.write_batch(&[sample_batch()]).await.unwrap();
        let (_, body) = mock.last_request();
        assert_eq!(first, row_ids(&body), "replay must carry the same keys");
        assert_eq!(first, vec![serde_json::json!(10), serde_json::json!(20)]);
    }

    /// Builds a batch with `rows` rows: an id column, a 2-dim vector column,
    /// and a text column packed into the payload.
    fn sample_batch_rows(rows: usize) -> MessageBatchRef {
        sample_batch_rows_from(0, rows)
    }

    /// Same as `sample_batch_rows` but ids run from `start`, so merged
    /// messages can carry distinct primary keys.
    fn sample_batch_rows_from(start: i64, rows: usize) -> MessageBatchRef {
        use datafusion::arrow::array::{FixedSizeListArray, Float32Array, Int64Array};
        use datafusion::arrow::datatypes::{DataType, Field as F};
        let ids = Int64Array::from((start..start + rows as i64).collect::<Vec<_>>());
        let flat = Float32Array::from(
            (start..start + rows as i64)
                .flat_map(|i| vec![i as f32, 1.0])
                .collect::<Vec<_>>(),
        );
        let item_field = Arc::new(F::new("item", DataType::Float32, true));
        let vectors = FixedSizeListArray::new(item_field, 2, Arc::new(flat), None);
        let texts = StringArray::from(vec!["t"; rows]);
        let schema = Arc::new(Schema::new(vec![
            F::new("doc_id", DataType::Int64, false),
            F::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(F::new("item", DataType::Float32, true)), 2),
                false,
            ),
            F::new("text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(ids), Arc::new(vectors), Arc::new(texts)],
        )
        .unwrap();
        Arc::new(MessageBatch::new_arrow(batch))
    }

    /// A 2-row batch with a 2-dim vector column and the id column of the
    /// caller's choosing (added by `id_array`).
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

    fn last_body(mock: &MockMilvus) -> Value {
        let (_, body) = mock.last_request();
        serde_json::from_str(&body).unwrap()
    }

    #[tokio::test]
    async fn connect_and_close_are_no_ops() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output.connect().await.unwrap();
        output.close().await.unwrap();
    }

    #[tokio::test]
    async fn custom_headers_are_sent() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(
            mock.addr(),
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
            error.to_string().contains("Milvus request failed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn int32_and_utf8_id_columns_are_supported() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));

        let int32 = build_output(base_config(
            mock.addr(),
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
        assert_eq!(body["data"][0]["doc_id"], 7);
        assert_eq!(body["data"][1]["doc_id"], 8);

        let utf8 = build_output(base_config(
            mock.addr(),
            serde_json::json!({"id_field": "doc_id"}),
        ));
        utf8.write(vector_batch_with_id(
            "doc_id",
            Arc::new(StringArray::from(vec![Some("a"), Some("b")])),
            DataType::Utf8,
        ))
        .await
        .unwrap();
        let body = last_body(&mock);
        assert_eq!(body["data"][0]["doc_id"], "a");
        assert_eq!(body["data"][1]["doc_id"], "b");

        let large = build_output(base_config(
            mock.addr(),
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
        assert_eq!(body["data"][0]["doc_id"], "x");
    }

    #[tokio::test]
    async fn null_id_value_errors() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        let error = output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    Some(1),
                    None,
                ])),
                DataType::Int64,
            ))
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("null value at row 1"), "{error}");
    }

    #[tokio::test]
    async fn missing_and_unsupported_id_columns_error() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        // Missing column.
        let output = build_output(base_config(
            mock.addr(),
            serde_json::json!({"id_field": "nope"}),
        ));
        let error = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(error.contains("column 'nope' not found"), "{error}");

        // Unsupported id type.
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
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
    async fn payload_is_an_empty_object_without_payload_columns() {
        let mock = MockMilvus::spawn(|_body| (200, r#"{"code":0}"#.to_string()));
        let output = build_output(base_config(mock.addr(), serde_json::json!({})));
        output
            .write(vector_batch_with_id(
                "doc_id",
                Arc::new(datafusion::arrow::array::Int64Array::from(vec![1, 2])),
                DataType::Int64,
            ))
            .await
            .unwrap();
        let body = last_body(&mock);
        for row in body["data"].as_array().unwrap() {
            assert_eq!(row["payload"], serde_json::json!({}));
            assert!(row.get("embedding").is_some());
        }
    }
}
