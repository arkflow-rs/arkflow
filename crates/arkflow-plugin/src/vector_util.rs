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

//! Shared helpers for the AI/vector components (Qdrant/Milvus/pgvector
//! processors and outputs). Every helper takes the component name so error
//! messages keep their per-component prefix.

use std::sync::Arc;

use arkflow_core::{Error, MessageBatch, MessageBatchRef};
use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, ListArray, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Reads a Float32 vector column (FixedSizeList(Float32) or List(Float32))
/// into per-row vectors. Null rows and null inner elements are rejected with
/// errors that name the column, the row, and (for inner nulls) the slot.
pub(crate) fn extract_vectors(
    component: &str,
    batch: &MessageBatchRef,
    field: &str,
) -> Result<Vec<Vec<f32>>, Error> {
    let column = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| Error::Process(format!("{component}: input column '{field}' not found")))?;
    let rows = column.len();
    let mut vectors: Vec<Vec<f32>> = Vec::with_capacity(rows);
    match column.data_type() {
        DataType::FixedSizeList(_, dim) => {
            let list = column
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| not_a_vector_error(component, field))?;
            let values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| not_a_vector_error(component, field))?;
            for row in 0..rows {
                if list.is_null(row) {
                    return Err(null_vector_error(component, field, row));
                }
                let start = row as i64 * *dim as i64;
                vectors.push(
                    (start..start + *dim as i64)
                        .map(|slot| {
                            if values.is_null(slot as usize) {
                                return Err(null_vector_element_error(
                                    component,
                                    field,
                                    row,
                                    slot as usize,
                                ));
                            }
                            let value = values.value(slot as usize);
                            if !value.is_finite() {
                                return Err(non_finite_vector_element_error(
                                    component,
                                    field,
                                    row,
                                    slot as usize,
                                    value,
                                ));
                            }
                            Ok(value)
                        })
                        .collect::<Result<Vec<f32>, Error>>()?,
                );
            }
        }
        DataType::List(_) => {
            let list = column
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| not_a_vector_error(component, field))?;
            let values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| not_a_vector_error(component, field))?;
            for row in 0..rows {
                if list.is_null(row) {
                    return Err(null_vector_error(component, field, row));
                }
                let offsets = list.value_offsets();
                vectors.push(
                    (offsets[row]..offsets[row + 1])
                        .map(|slot| {
                            let slot = slot as usize;
                            if values.is_null(slot) {
                                return Err(null_vector_element_error(component, field, row, slot));
                            }
                            let value = values.value(slot);
                            if !value.is_finite() {
                                return Err(non_finite_vector_element_error(
                                    component, field, row, slot, value,
                                ));
                            }
                            Ok(value)
                        })
                        .collect::<Result<Vec<f32>, Error>>()?,
                );
            }
        }
        other => {
            return Err(Error::Process(format!(
                "{component}: column '{field}' must be FixedSizeList(Float32) or List(Float32), got {other:?}"
            )));
        }
    }
    if let Some((row, _)) = vectors.iter().enumerate().find(|(_, v)| v.is_empty()) {
        return Err(Error::Process(format!(
            "{component}: column '{field}' has an empty vector at row {row}"
        )));
    }
    Ok(vectors)
}

fn not_a_vector_error(component: &str, field: &str) -> Error {
    Error::Process(format!(
        "{component}: column '{field}' is not a Float32 vector list"
    ))
}

fn null_vector_error(component: &str, field: &str, row: usize) -> Error {
    Error::Process(format!(
        "{component}: column '{field}' has a null vector at row {row}"
    ))
}

fn null_vector_element_error(component: &str, field: &str, row: usize, slot: usize) -> Error {
    Error::Process(format!(
        "{component}: column '{field}' has a null vector element at row {row}, slot {slot}"
    ))
}

/// JSON has no NaN/Infinity: serde_json silently turns non-finite floats
/// into `null`, which a remote service rejects (or worse, stores) without
/// pointing back at the input row. Reject them here instead.
fn non_finite_vector_element_error(
    component: &str,
    field: &str,
    row: usize,
    slot: usize,
    value: f32,
) -> Error {
    Error::Process(format!(
        "{component}: column '{field}' has a non-finite vector element ({value}) at row {row}, slot {slot}"
    ))
}

/// Appends a UTF-8 column of `values` to a copy of `batch`.
pub(crate) fn append_column(
    component: &str,
    batch: &MessageBatch,
    target_field: &str,
    values: &[String],
) -> Result<MessageBatch, Error> {
    let schema = batch.schema();
    if schema.column_with_name(target_field).is_some() {
        return Err(Error::Process(format!(
            "{component}: target field '{target_field}' already exists; a duplicate Arrow \
             column would make name lookup read the stale input"
        )));
    }
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(target_field, DataType::Utf8, true)));
    let mut columns: Vec<ArrayRef> = (0..batch.num_columns())
        .map(|index| batch.column(index).clone())
        .collect();
    columns.push(Arc::new(StringArray::from(values.to_vec())));

    let record_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| Error::Process(format!("{component}: batch rebuild failed: {e}")))?;
    Ok(MessageBatch::new_arrow(record_batch))
}

/// Quotes a SQL identifier and escapes embedded double quotes (`"` → `""`)
/// so identifiers cannot break out of the quoting.
pub(crate) fn escape_identifier(name: &str) -> String {
    crate::sql_ident::QuoteStyle::DoubleQuote.quote(name)
}

/// Domain separator locking the point-id encoding to this format. If the
/// encoding ever evolves, move to a `v2` prefix — never change what `v1`
/// produces.
const QDRANT_POINT_ID_DOMAIN: &[u8] = b"arkflow:qdrant:point-id:v1\0";

/// Derives a stable Qdrant point id (RFC 4122 v5-shaped UUID string) from
/// the row content: SHA-256 over a versioned domain prefix, the
/// `-0.0`-normalized little-endian vector bytes, and a recursively
/// key-sorted compact payload JSON. The same row content hashes identically
/// across retries, restarts, and at-least-once replays, so id-less writes no
/// longer insert duplicate points. Two rows with fully identical vector and
/// payload intentionally share one id (content-addressed dedup); configure
/// `id_field` to keep such rows distinct.
pub(crate) fn deterministic_point_uuid(vector: &[f32], payload: &Value) -> String {
    let mut hasher = Sha256::new();
    hasher.update(QDRANT_POINT_ID_DOMAIN);
    hasher.update((vector.len() as u64).to_le_bytes());
    for value in vector {
        // Normalize -0.0 to +0.0: they compare equal but hash differently.
        let normalized = if *value == 0.0 { 0.0f32 } else { *value };
        hasher.update(normalized.to_le_bytes());
    }
    hasher.update([0xFFu8]);
    let payload_json = canonical_json(payload).to_string();
    hasher.update((payload_json.len() as u64).to_le_bytes());
    hasher.update(payload_json.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50; // RFC 4122 version 5
    bytes[8] = (bytes[8] & 0x3f) | 0x80; // RFC 4122 variant
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Recursively rebuilds `value` with object keys in ascending order.
/// `serde_json::Map` preserves insertion order (`preserve_order`), so rows
/// carrying the same payload under different column orders must be
/// canonicalized explicitly to hash identically. Array order is kept:
/// element position is semantic.
fn canonical_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut canonical = serde_json::Map::new();
            for key in keys {
                canonical.insert(key.clone(), canonical_json(&map[key]));
            }
            Value::Object(canonical)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_json).collect()),
        other => other.clone(),
    }
}

/// Wraps a mid-batch failure (chunk 2+) of a chunked REST upsert so the
/// error keeps its variant classification (`structured-dlq` routing is
/// unchanged) but names how much of the batch is already visible remotely
/// and how a replay converges. Qdrant/Milvus REST APIs have no
/// cross-request transaction: the committed prefix cannot be rolled back
/// client-side, so idempotent upsert replay is the honest contract.
pub(crate) fn partial_batch_error(
    error: Error,
    written: usize,
    total: usize,
    chunks_done: usize,
    total_chunks: usize,
    unit: &str,
    replay_hint: &str,
) -> Error {
    let context = format!(
        "partial batch written ({written} of {total} {unit} in chunks 1..={chunks_done} of {total_chunks} already committed; {replay_hint})"
    );
    match error {
        Error::Process(message) => Error::Process(format!("{context}: {message}")),
        Error::Connection(message) => Error::Connection(format!("{context}: {message}")),
        // Variant carries no message payload to extend (e.g. Disconnection).
        other => other,
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    /// Byte-at-a-time HTTP/1.1 mock server shared by the vector-component
    /// tests. Logs `(head, body)` per request and tracks the maximum
    /// observed in-flight request count.
    pub(crate) struct MockApi {
        addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<(String, String)>>>,
        max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MockApi {
        pub(crate) fn spawn<F>(handler: F) -> Self
        where
            F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
        {
            let handler = Arc::new(handler);
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let tracker_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let request_log = requests.clone();
            let tracker_max = max_in_flight.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = match stream {
                        Ok(stream) => stream,
                        Err(_) => break,
                    };
                    let handler = handler.clone();
                    let request_log = request_log.clone();
                    let tracker_in_flight = tracker_in_flight.clone();
                    let tracker_max = tracker_max.clone();
                    std::thread::spawn(move || {
                        let now =
                            tracker_in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        tracker_max.fetch_max(now, std::sync::atomic::Ordering::SeqCst);

                        let mut buffer = Vec::new();
                        let mut byte = [0u8; 1];
                        loop {
                            use std::io::Read;
                            if stream.read_exact(&mut byte).is_err() {
                                break;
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
                            let _ = stream.read_exact(&mut body_bytes);
                        }
                        let body = String::from_utf8_lossy(&body_bytes).to_string();
                        request_log
                            .lock()
                            .unwrap()
                            .push((head.clone(), body.clone()));

                        let (status, response_body) = handler(&body);
                        // Decrement before the response is written: with
                        // `Connection: close` the client opens its next
                        // request's connection as soon as it sees the bytes,
                        // and that handler's `fetch_add` could otherwise race
                        // this thread's `fetch_sub`, inflating the observed
                        // in-flight count past the real client-side cap.
                        tracker_in_flight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        let response = format!(
                            "HTTP/1.1 {status} MOCK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                            response_body.len()
                        );
                        use std::io::Write;
                        let _ = stream.write_all(response.as_bytes());
                        let _ = stream.flush();
                    });
                }
            });
            Self {
                addr,
                requests,
                max_in_flight,
            }
        }

        pub(crate) fn addr(&self) -> std::net::SocketAddr {
            self.addr
        }

        pub(crate) fn requests(&self) -> Vec<(String, String)> {
            self.requests.lock().unwrap().clone()
        }

        pub(crate) fn last_request(&self) -> (String, String) {
            self.requests
                .lock()
                .unwrap()
                .last()
                .cloned()
                .expect("at least one request recorded")
        }

        pub(crate) fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_size_vector_batch(values: Vec<Vec<f32>>) -> MessageBatchRef {
        let dim = values.first().map(Vec::len).unwrap_or(0) as i32;
        let flat: Vec<f32> = values.into_iter().flatten().collect();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let list = FixedSizeListArray::new(
            Arc::clone(&item),
            dim,
            Arc::new(Float32Array::from(flat)),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "embedding",
                DataType::FixedSizeList(item, dim),
                true,
            )])),
            vec![Arc::new(list)],
        )
        .unwrap();
        MessageBatch::new_arrow(batch).into_arc()
    }

    #[test]
    fn non_finite_vector_elements_are_rejected_before_json() {
        let batch = fixed_size_vector_batch(vec![vec![1.0, f32::NAN], vec![f32::INFINITY, 0.0]]);
        let error = extract_vectors("test", &batch, "embedding")
            .expect_err("NaN/Infinity must not reach JSON serialization")
            .to_string();
        assert!(error.contains("non-finite vector element"), "{error}");
        assert!(error.contains("row 0, slot 1"), "{error}");
    }

    #[test]
    fn finite_vector_elements_round_trip() {
        let batch = fixed_size_vector_batch(vec![vec![1.0, -2.5]]);
        assert_eq!(
            extract_vectors("test", &batch, "embedding").unwrap(),
            vec![vec![1.0, -2.5]]
        );
    }

    // ---- deterministic point ids ----

    fn assert_uuid_v5_shape(uuid: &str) {
        assert_eq!(uuid.len(), 36, "{uuid}");
        let parts: Vec<&str> = uuid.split('-').collect();
        assert_eq!(
            parts.iter().map(|part| part.len()).collect::<Vec<_>>(),
            vec![8, 4, 4, 4, 12],
            "{uuid}"
        );
        assert!(
            uuid.chars().all(|c| c.is_ascii_hexdigit() || c == '-'),
            "{uuid}"
        );
        assert!(uuid.chars().all(|c| !c.is_ascii_uppercase()), "{uuid}");
        // version 5 nibble
        assert_eq!(uuid.as_bytes()[14], b'5', "{uuid}");
        // RFC 4122 variant nibble
        assert!(
            matches!(uuid.as_bytes()[19], b'8' | b'9' | b'a' | b'b'),
            "{uuid}"
        );
    }

    #[test]
    fn deterministic_uuid_is_stable_and_v5_shaped() {
        let vector = vec![1.5f32, -2.0, 3.25];
        let payload: Value = serde_json::from_str(r#"{"text":"hello","score":1}"#).unwrap();
        let first = deterministic_point_uuid(&vector, &payload);
        let second = deterministic_point_uuid(&vector, &payload);
        assert_eq!(first, second, "same content must hash identically");
        assert_uuid_v5_shape(&first);
    }

    #[test]
    fn deterministic_uuid_ignores_payload_key_order() {
        let vector = vec![1.0f32, 2.0];
        let a: Value =
            serde_json::from_str(r#"{"text":"hi","lang":"en","nested":{"x":1,"y":2}}"#).unwrap();
        let b: Value =
            serde_json::from_str(r#"{"lang":"en","text":"hi","nested":{"y":2,"x":1}}"#).unwrap();
        assert_eq!(
            deterministic_point_uuid(&vector, &a),
            deterministic_point_uuid(&vector, &b),
            "column order must not change the derived id"
        );
    }

    #[test]
    fn deterministic_uuid_distinguishes_content() {
        let payload: Value = serde_json::from_str(r#"{"text":"hi"}"#).unwrap();
        let other_payload: Value = serde_json::from_str(r#"{"text":"bye"}"#).unwrap();
        assert_ne!(
            deterministic_point_uuid(&[1.0, 2.0], &payload),
            deterministic_point_uuid(&[2.0, 1.0], &payload),
            "different vectors must map to different ids"
        );
        assert_ne!(
            deterministic_point_uuid(&[1.0, 2.0], &payload),
            deterministic_point_uuid(&[1.0, 2.0], &other_payload),
            "different payloads must map to different ids"
        );
    }

    #[test]
    fn deterministic_uuid_normalizes_negative_zero() {
        let payload: Value = serde_json::from_str(r#"{"text":"hi"}"#).unwrap();
        assert_eq!(
            deterministic_point_uuid(&[0.0, -0.0], &payload),
            deterministic_point_uuid(&[-0.0, 0.0], &payload),
            "-0.0 and +0.0 must hash identically"
        );
    }

    #[test]
    fn partial_batch_error_keeps_variant_and_adds_progress() {
        let wrapped = partial_batch_error(
            Error::Process("Qdrant returned 500: boom".to_string()),
            1000,
            2500,
            1,
            3,
            "points",
            "safe to replay idempotently",
        );
        assert!(matches!(wrapped, Error::Process(_)), "{wrapped:?}");
        let text = wrapped.to_string();
        assert!(text.contains("partial batch written"), "{text}");
        assert!(text.contains("1000 of 2500 points"), "{text}");
        assert!(text.contains("chunks 1..=1 of 3"), "{text}");
        assert!(text.contains("Qdrant returned 500: boom"), "{text}");

        let wrapped = partial_batch_error(
            Error::Connection("transport down".to_string()),
            2000,
            3000,
            2,
            3,
            "rows",
            "replay converges",
        );
        assert!(matches!(wrapped, Error::Connection(_)), "{wrapped:?}");
        assert!(wrapped.to_string().contains("2000 of 3000 rows"));

        // Variants without a message payload pass through untouched.
        let wrapped = partial_batch_error(Error::Disconnection, 1, 2, 1, 2, "points", "hint");
        assert!(matches!(wrapped, Error::Disconnection), "{wrapped:?}");
    }
}
