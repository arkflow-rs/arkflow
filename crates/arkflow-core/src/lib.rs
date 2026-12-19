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

//! Rust stream processing engine

// The engine-config JSON Schema literal (component/mod.rs) nests deep enough
// to exceed serde_json's default macro recursion.
#![recursion_limit = "512"]
// The wasm build keeps the native-only modules (TCP/TLS data plane, signal
// watchers, OTLP export) type-checked but not linked: their call sites sit
// behind `cfg` gates and stay unreachable, which produces exactly the lint
// classes allowed below. Native builds are unaffected; the wasm CI gate is
// compile+smoke+budget, not lint.
#![cfg_attr(
    target_family = "wasm",
    allow(unused_variables, unused_mut, unreachable_code, dead_code)
)]

use crate::temporary::Temporary;
use datafusion::arrow::array::{Array, ArrayRef, BinaryArray, MapArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use serde::Serialize;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::SystemTime;
use thiserror::Error;

pub mod batch_merge;
pub mod buffer;
pub mod checkpoint;
pub mod cli;
pub mod codec;
pub mod component;
pub mod config;
pub mod configuration;
pub mod control;
pub mod control_plane;
pub mod engine;
pub mod error_helpers;
pub mod event_time;
pub mod executor;
pub mod input;
pub mod job;
pub mod output;
pub mod pipeline;
pub mod processor;
pub mod runtime;
pub mod secret;
pub mod state;
pub mod stream;
pub mod temporary;
pub mod wal;

#[cfg(test)]
mod message_batch_tests;

pub const DEFAULT_BINARY_VALUE_FIELD: &str = "__value__";
pub(crate) const DEFAULT_RECORD_BATCH: usize = 8192;

/// Standard metadata column names for SQL-accessible metadata
pub mod meta_columns {
    pub const SOURCE: &str = "__meta_source";
    pub const PARTITION: &str = "__meta_partition";
    pub const OFFSET: &str = "__meta_offset";
    pub const KEY: &str = "__meta_key";
    pub const TIMESTAMP: &str = "__meta_timestamp";
    pub const INGEST_TIME: &str = "__meta_ingest_time";

    /// Extended metadata column using MapArray for flexible key-value pairs
    pub const EXT: &str = "__meta_ext";
}

/// Error in the stream processing engine
#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Read error: {0}")]
    Read(String),

    #[error("Process errors: {0}")]
    Process(String),

    #[error("Connection error: {0}")]
    Connection(String),

    /// An established session's receive failed and reconnecting can help.
    ///
    /// Contract (see `openspec/specs/connector-recovery-contract`): on the
    /// source read path this is the only variant the kernel reconnects on
    /// (`Input::connect` is called again). On the sink path every error is
    /// fatal by default, so an output's `Disconnection` is
    /// documentation-grade: it means a transient transport failure where a
    /// fresh connection could succeed. The structured-DLQ `on_error`
    /// policies are the one exception: under an explicit output `on_error:
    /// dlq`/`drop`, outage-class variants (`Disconnection`, `Connection`,
    /// authentication, the kernel sink-write timeout) are never routed —
    /// they fail the operator — while deterministic and rate-limit classes,
    /// once the connector's own retries are exhausted, are routed to
    /// `error_output`. See the `structured-dlq` spec. Source receive-path "not connected" guards also stay
    /// `Disconnection`; build/connect-time and output guards use
    /// [`Error::Connection`].
    #[error("Connection lost")]
    Disconnection,

    #[error("Timeout error")]
    Timeout,

    #[error("Unknown error: {0}")]
    Unknown(String),

    /// A bounded source exhausted naturally — graceful end of stream.
    ///
    /// Contract (see `openspec/specs/connector-recovery-contract`): legal
    /// only for bounded inputs (file/sql/memory/multiple) completing their
    /// dataset. Unbounded (subscription) sources MUST surface abnormal
    /// stream end as [`Error::Disconnection`] instead; outputs MUST NOT
    /// return `EOF` at all. Teardown paths (receiver closed / cancelled) in
    /// unbounded sources may use `EOF` but must carry a
    /// `// contract-eof: teardown` source marker pinned by the
    /// connector consistency test.
    #[error("EOF")]
    EOF,

    #[error("Authentication error: {0}")]
    Authentication(String),

    #[error("Rate limit exceeded: {0}")]
    RateLimit(String),

    /// An upstream input channel closed while a chain was still reading it.
    /// Dedicated variant so flow control matches structurally instead of
    /// comparing `Process` message strings.
    #[error("input channel closed")]
    InputChannelClosed,
}

#[derive(Clone)]
pub struct Resource {
    pub temporary: HashMap<String, Arc<dyn Temporary>>,
    pub input_names: RefCell<Vec<String>>,
}

pub type Bytes = Vec<u8>;

/// Shared reference to a message batch (zero-copy)
///
/// This type alias enables zero-copy message passing by wrapping MessageBatch in Arc.
/// Multiple components can share the same message batch without cloning the underlying data.
///
/// # Example
/// ```rust,no_run
/// use arkflow_core::{MessageBatch, MessageBatchRef};
/// use std::sync::Arc;
///
/// // Create a message batch
/// let batch = MessageBatch::new_binary(vec![b"data".to_vec()]).unwrap();
///
/// // Convert to shared reference
/// let shared: MessageBatchRef = Arc::new(batch);
///
/// // Clone is cheap (just increments reference count)
/// let another_ref = shared.clone();
/// ```
pub type MessageBatchRef = Arc<MessageBatch>;

/// Result of processing a message batch
///
/// This enum represents the output of processor operations, supporting
/// single output, multiple outputs, or filtering (no output).
///
/// # Variants
///
/// * `Single` - Processor produces a single message batch
/// * `Multiple` - Processor splits/produces multiple message batches
/// * `None` - Processor filters out the message
///
/// # Example
/// ```rust,no_run
/// use arkflow_core::{MessageBatch, MessageBatchRef, ProcessResult};
/// use std::sync::Arc;
///
/// // Pass-through processor
/// fn passthrough(batch: MessageBatchRef) -> ProcessResult {
///     ProcessResult::Single(batch)
/// }
///
/// // Filter processor
/// fn filter(batch: MessageBatchRef) -> ProcessResult {
///     let should_keep = |_batch: &MessageBatchRef| true;
///     if should_keep(&batch) {
///         ProcessResult::Single(batch)
///     } else {
///         ProcessResult::None
///     }
/// }
///
/// // Split processor
/// fn split(batch: MessageBatchRef) -> ProcessResult {
///     fn split_batch(_: &MessageBatchRef, _: usize) -> Vec<MessageBatchRef> { vec![] };
///     let chunks = split_batch(&batch, 100);
///     ProcessResult::Multiple(chunks)
/// }
/// ```
pub enum ProcessResult {
    /// Single message batch output
    Single(MessageBatchRef),
    /// Multiple message batches output
    Multiple(Vec<MessageBatchRef>),
    /// A single output with an acknowledgement that represents the input
    /// batches consumed to produce it. Stateful processors such as windows
    /// use this when an output is emitted after buffering input.
    SingleWithAck(MessageBatchRef, Arc<dyn crate::input::Ack>),
    /// Multiple outputs with one acknowledgement per output branch.
    MultipleWithAck(Vec<(MessageBatchRef, Arc<dyn crate::input::Ack>)>),
    /// The processor consumed the input but is retaining its acknowledgement
    /// until a later call emits the resulting batch.
    Deferred,
    /// No output (filtered)
    None,
}

impl std::fmt::Debug for ProcessResult {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Single(_) => formatter.write_str("ProcessResult::Single(..)"),
            Self::Multiple(outputs) => formatter
                .debug_struct("ProcessResult::Multiple")
                .field("len", &outputs.len())
                .finish(),
            Self::SingleWithAck(_, _) => formatter.write_str("ProcessResult::SingleWithAck(..)"),
            Self::MultipleWithAck(outputs) => formatter
                .debug_struct("ProcessResult::MultipleWithAck")
                .field("len", &outputs.len())
                .finish(),
            Self::Deferred => formatter.write_str("ProcessResult::Deferred"),
            Self::None => formatter.write_str("ProcessResult::None"),
        }
    }
}

impl ProcessResult {
    /// Convert to Vec<MessageBatch> for backward compatibility
    ///
    /// This method consumes the ProcessResult and converts it to a vector
    /// of owned MessageBatch instances. This may involve cloning Arc contents
    /// if the Arc is shared.
    ///
    /// # Performance Note
    /// Prefer working with ProcessResult directly to avoid unnecessary conversions.
    pub fn into_vec(self) -> Vec<MessageBatch> {
        match self {
            ProcessResult::Single(msg) => {
                vec![Arc::try_unwrap(msg).unwrap_or_else(|m| (*m).clone())]
            }
            ProcessResult::Multiple(msgs) => msgs
                .into_iter()
                .map(|m| Arc::try_unwrap(m).unwrap_or_else(|m| (*m).clone()))
                .collect(),
            ProcessResult::SingleWithAck(msg, _) => {
                vec![Arc::try_unwrap(msg).unwrap_or_else(|m| (*m).clone())]
            }
            ProcessResult::MultipleWithAck(msgs) => msgs
                .into_iter()
                .map(|(msg, _)| Arc::try_unwrap(msg).unwrap_or_else(|m| (*m).clone()))
                .collect(),
            ProcessResult::Deferred => vec![],
            ProcessResult::None => vec![],
        }
    }

    /// Create ProcessResult from Vec<MessageBatch> for backward compatibility
    pub fn from_vec(vec: Vec<MessageBatch>) -> Self {
        match vec.len() {
            0 => ProcessResult::None,
            1 => ProcessResult::Single(Arc::new(vec.into_iter().next().unwrap())),
            _ => ProcessResult::Multiple(vec.into_iter().map(Arc::new).collect()),
        }
    }

    /// Check if result is empty (filtered out)
    pub fn is_empty(&self) -> bool {
        matches!(self, ProcessResult::None | ProcessResult::Deferred)
    }

    /// Get the number of output batches
    pub fn len(&self) -> usize {
        match self {
            ProcessResult::Single(_) => 1,
            ProcessResult::Multiple(vec) => vec.len(),
            ProcessResult::SingleWithAck(_, _) => 1,
            ProcessResult::MultipleWithAck(vec) => vec.len(),
            ProcessResult::Deferred => 0,
            ProcessResult::None => 0,
        }
    }
}

/// Represents a message in a stream processing engine.
#[derive(Clone, Debug)]
pub struct MessageBatch {
    record_batch: RecordBatch,
    input_name: Option<String>,
}

impl MessageBatch {
    pub fn record_batch(&self) -> &RecordBatch {
        &self.record_batch
    }
    pub fn new_binary(content: Vec<Bytes>) -> Result<Self, Error> {
        Self::new_binary_with_field_name(content, None)
    }
    pub fn new_binary_with_field_name(
        content: Vec<Bytes>,
        field_name: Option<&str>,
    ) -> Result<Self, Error> {
        let fields = vec![Field::new(
            field_name.unwrap_or(DEFAULT_BINARY_VALUE_FIELD),
            DataType::Binary,
            false,
        )];
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(content.len());

        let bytes: Vec<_> = content.iter().map(|x| x.as_ref()).collect();

        let array = BinaryArray::from_vec(bytes);
        columns.push(Arc::new(array));

        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Creating an Arrow record batch failed: {}", e)))?;

        Ok(Self {
            record_batch: batch,
            input_name: None,
        })
    }

    pub fn set_input_name(&mut self, input_name: Option<String>) {
        self.input_name = input_name;
    }

    pub fn get_input_name(&self) -> Option<String> {
        self.input_name.clone()
    }

    pub fn new_binary_with_origin(&self, content: Vec<Bytes>) -> Result<Self, Error> {
        let schema = self.schema();
        let mut fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len() + 1);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 1);
        for (index, field) in schema.fields().iter().enumerate() {
            // A batch that already carries `__value__` must not end up with a
            // second column of the same name: `to_binary` resolves the FIRST
            // match, so downstream would keep reading the stale payload.
            if field.name() == DEFAULT_BINARY_VALUE_FIELD {
                continue;
            }
            fields.push(field.clone());
            columns.push(self.column(index).clone());
        }

        fields.push(Arc::new(Field::new(
            DEFAULT_BINARY_VALUE_FIELD,
            DataType::Binary,
            false,
        )));
        let new_schema = Arc::new(Schema::new(fields));

        let binary_data: Vec<&[u8]> = content.iter().map(|v| v.as_slice()).collect();
        columns.push(Arc::new(BinaryArray::from(binary_data)));

        let new_msg = RecordBatch::try_new(new_schema, columns)
            .map_err(|e| Error::Process(format!("Creating an Arrow record batch failed: {}", e)))?;
        // Preserve the origin (see filter_columns).
        let mut result = MessageBatch::new_arrow(new_msg);
        result.set_input_name(self.input_name.clone());
        Ok(result)
    }

    pub fn filter_columns(
        &self,
        field_names_to_include: &HashSet<String>,
    ) -> Result<MessageBatch, Error> {
        let schema = self.schema();

        let cap = field_names_to_include.len();
        let mut new_columns = Vec::with_capacity(cap);
        let mut fields = Vec::with_capacity(cap);

        for (i, col) in self.columns().iter().enumerate() {
            let field = schema.field(i);
            let name = field.name();

            if field_names_to_include.contains(name.as_str()) {
                new_columns.push(col.clone());
                fields.push(field.clone());
            }
        }

        let new_schema: SchemaRef = SchemaRef::new(Schema::new(fields));
        // Zero selected columns is a valid projection (e.g. a dynamic batch
        // with none of the whitelisted fields): Arrow needs an explicit row
        // count when there are no columns to infer it from.
        let batch = RecordBatch::try_new_with_options(
            new_schema,
            new_columns,
            &datafusion::arrow::record_batch::RecordBatchOptions::new()
                .with_row_count(Some(self.num_rows())),
        )
        .map_err(|e| Error::Process(format!("Creating an Arrow record batch failed: {}", e)))?;
        // Preserve the origin: a column filter is a transformation of THIS
        // batch, and the input_name is the cross-component contract (the
        // join buffer registers data by it) — dropping it silently empties
        // downstream joins.
        let mut result: MessageBatch = batch.into();
        result.set_input_name(self.input_name.clone());
        Ok(result)
    }

    pub fn from_json<T: Serialize>(value: &T) -> Result<Self, Error> {
        let content = serde_json::to_vec(value)?;
        Self::new_binary(vec![content])
    }

    pub fn new_arrow(content: RecordBatch) -> Self {
        Self {
            record_batch: content,
            input_name: None,
        }
    }

    /// Create a message from a string.
    pub fn from_string(content: &str) -> Result<Self, Error> {
        Self::new_binary(vec![content.as_bytes().to_vec()])
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        self.record_batch.num_rows()
    }

    pub fn to_binary(&self, name: &str) -> Result<Vec<&[u8]>, Error> {
        let Some(array_ref) = self.record_batch.column_by_name(name) else {
            return Err(Error::Process("not found column".to_string()));
        };

        let data = array_ref.to_data();

        if *data.data_type() != DataType::Binary {
            return Err(Error::Process("not support data type".to_string()));
        }

        let Some(v) = array_ref.as_any().downcast_ref::<BinaryArray>() else {
            return Err(Error::Process("not support data type".to_string()));
        };
        let vec_bytes: Vec<&[u8]> = v.iter().flatten().collect();
        Ok(vec_bytes)
    }

    /// Convert this batch into a shared reference (Arc) for zero-copy passing
    pub fn into_arc(self) -> MessageBatchRef {
        Arc::new(self)
    }
}

impl Deref for MessageBatch {
    type Target = RecordBatch;

    fn deref(&self) -> &Self::Target {
        &self.record_batch
    }
}

impl From<RecordBatch> for MessageBatch {
    fn from(batch: RecordBatch) -> Self {
        Self {
            record_batch: batch,
            input_name: None,
        }
    }
}

impl From<MessageBatch> for RecordBatch {
    fn from(batch: MessageBatch) -> Self {
        batch.record_batch
    }
}

impl TryFrom<Vec<Bytes>> for MessageBatch {
    type Error = Error;

    fn try_from(value: Vec<Bytes>) -> Result<Self, Self::Error> {
        Self::new_binary(value)
    }
}

impl TryFrom<Vec<String>> for MessageBatch {
    type Error = Error;

    fn try_from(value: Vec<String>) -> Result<Self, Self::Error> {
        Self::new_binary(value.into_iter().map(|s| s.into_bytes()).collect())
    }
}

impl TryFrom<Vec<&str>> for MessageBatch {
    type Error = Error;

    fn try_from(value: Vec<&str>) -> Result<Self, Self::Error> {
        Self::new_binary(value.into_iter().map(|s| s.as_bytes().to_vec()).collect())
    }
}

impl DerefMut for MessageBatch {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.record_batch
    }
}

pub fn split_batch(batch_to_split: RecordBatch, size: usize) -> Vec<RecordBatch> {
    let size = size.max(1);
    let total_rows = batch_to_split.num_rows();
    if total_rows <= DEFAULT_RECORD_BATCH {
        return vec![batch_to_split];
    }

    let (chunk_size, capacity) = if size * DEFAULT_RECORD_BATCH < total_rows {
        (total_rows.div_ceil(size), size)
    } else {
        (
            DEFAULT_RECORD_BATCH,
            total_rows.div_ceil(DEFAULT_RECORD_BATCH),
        )
    };

    let mut chunks = Vec::with_capacity(capacity);
    let mut offset = 0;
    while offset < total_rows {
        let length = std::cmp::min(chunk_size, total_rows - offset);
        let slice = batch_to_split.slice(offset, length);
        chunks.push(slice);
        offset += length;
    }

    chunks
}

/// Metadata utilities for adding metadata columns to RecordBatch
///
/// This module provides helper functions to add metadata columns (with __meta_ prefix)
/// to RecordBatch instances. These columns can be accessed directly in SQL queries.
pub mod metadata {
    use super::*;
    use datafusion::arrow::array::{
        BinaryArray, StringArray, TimestampNanosecondArray, UInt32Array, UInt64Array,
    };

    /// Add source column to RecordBatch
    pub fn with_source(batch: RecordBatch, source: &str) -> Result<RecordBatch, Error> {
        add_string_column(batch, meta_columns::SOURCE, source)
    }

    /// Add partition column to RecordBatch
    pub fn with_partition(batch: RecordBatch, partition: u32) -> Result<RecordBatch, Error> {
        add_uint32_column(batch, meta_columns::PARTITION, partition)
    }

    /// Add offset column to RecordBatch
    pub fn with_offset(batch: RecordBatch, offset: u64) -> Result<RecordBatch, Error> {
        add_uint64_column(batch, meta_columns::OFFSET, offset)
    }

    /// Add key column to RecordBatch
    pub fn with_key(batch: RecordBatch, key: &[u8]) -> Result<RecordBatch, Error> {
        add_binary_column(batch, meta_columns::KEY, key)
    }

    /// Add timestamp column to RecordBatch
    pub fn with_timestamp(batch: RecordBatch, timestamp: SystemTime) -> Result<RecordBatch, Error> {
        let nanos = timestamp
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0);
        add_timestamp_column(batch, meta_columns::TIMESTAMP, nanos)
    }

    /// Add ingest_time column to RecordBatch
    pub fn with_ingest_time(
        batch: RecordBatch,
        ingest_time: SystemTime,
    ) -> Result<RecordBatch, Error> {
        let nanos = ingest_time
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0);
        add_timestamp_column(batch, meta_columns::INGEST_TIME, nanos)
    }

    // Helper functions to add scalar columns

    fn add_string_column(
        batch: RecordBatch,
        column_name: &str,
        value: &str,
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(column_name, DataType::Utf8, false)));
        columns.push(Arc::new(StringArray::from(vec![value; row_count])));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }

    fn add_uint32_column(
        batch: RecordBatch,
        column_name: &str,
        value: u32,
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(column_name, DataType::UInt32, false)));
        columns.push(Arc::new(UInt32Array::from(vec![value; row_count])));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }

    fn add_uint64_column(
        batch: RecordBatch,
        column_name: &str,
        value: u64,
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(column_name, DataType::UInt64, false)));
        columns.push(Arc::new(UInt64Array::from(vec![value; row_count])));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }

    fn add_binary_column(
        batch: RecordBatch,
        column_name: &str,
        value: &[u8],
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(column_name, DataType::Binary, false)));
        let binary_vec: Vec<&[u8]> = vec![value; row_count];
        columns.push(Arc::new(BinaryArray::from(binary_vec)));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }

    fn add_timestamp_column(
        batch: RecordBatch,
        column_name: &str,
        value_nanos: i64,
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(
            column_name,
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None),
            false,
        )));
        columns.push(Arc::new(TimestampNanosecondArray::from(vec![
            value_nanos;
            row_count
        ])));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }

    /// Add extended metadata column (MapArray) to RecordBatch
    ///
    /// This adds a `__meta_ext` column containing a Map<String, String> with custom metadata.
    /// All rows will have the same metadata values (scalar metadata).
    ///
    /// # Example
    /// ```rust,no_run
    /// use arkflow_core::{metadata, meta_columns, MessageBatch};
    /// use std::collections::HashMap;
    ///
    /// // Create a message batch
    /// let batch = MessageBatch::new_binary(vec![b"data".to_vec()]).unwrap().into();
    ///
    /// // Create extended metadata
    /// let mut ext_meta = HashMap::new();
    /// ext_meta.insert("tag".to_string(), "production".to_string());
    /// ext_meta.insert("version".to_string(), "1.0".to_string());
    ///
    /// // Add extended metadata to batch
    /// let batch_with_ext = metadata::with_ext_metadata(batch, &ext_meta)?;
    /// # Ok::<(), arkflow_core::Error>(())
    /// ```
    pub fn with_ext_metadata(
        batch: RecordBatch,
        metadata: &HashMap<String, String>,
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        if row_count == 0 {
            return Ok(batch);
        }

        // Create MapArray with the same metadata for all rows
        // Collect items to maintain key-value pairing
        let items: Vec<(&str, &str)> = metadata
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let keys: Vec<&str> = items.iter().map(|(k, _)| *k).collect();
        let values: Vec<&str> = items.iter().map(|(_, v)| *v).collect();
        let entries_per_row = keys.len();

        // Build keys and values arrays (repeated for each row)
        let mut all_keys = Vec::with_capacity(row_count * entries_per_row);
        let mut all_values = Vec::with_capacity(row_count * entries_per_row);
        let mut offsets = vec![0i32];

        for row in 0..row_count {
            for &key in &keys {
                all_keys.push(key);
            }
            for &value in &values {
                all_values.push(value);
            }
            offsets.push(((row + 1) * entries_per_row) as i32);
        }

        let keys_array = StringArray::from(all_keys);
        let values_array = StringArray::from(all_values);

        // Create StructArray for map entries
        let struct_array = datafusion::arrow::array::StructArray::from(vec![
            (
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(keys_array) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", DataType::Utf8, false)),
                Arc::new(values_array) as ArrayRef,
            ),
        ]);

        // Create the map field
        let map_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, false)),
                ]
                .into(),
            ),
            false,
        ));

        // Convert offsets to OffsetBuffer
        let offsets_buffer = datafusion::arrow::buffer::OffsetBuffer::new(offsets.into());

        let map_array = MapArray::new(map_field, offsets_buffer, struct_array, None, false);

        // Add the map column to the batch
        add_map_column(batch, meta_columns::EXT, map_array)
    }

    /// Add extended metadata column with different metadata per row
    ///
    /// Each row can have different metadata keys and values.
    pub fn with_ext_metadata_per_row(
        batch: RecordBatch,
        metadata_list: &[HashMap<String, String>],
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        if row_count == 0 || metadata_list.is_empty() {
            return Ok(batch);
        }

        if metadata_list.len() != row_count {
            return Err(Error::Process(format!(
                "Metadata list length ({}) must match batch row count ({})",
                metadata_list.len(),
                row_count
            )));
        }

        // Build keys and values arrays
        let mut all_keys = Vec::new();
        let mut all_values = Vec::new();
        let mut offsets = vec![0i32];

        for metadata in metadata_list {
            for (key, value) in metadata {
                all_keys.push(key.as_str());
                all_values.push(value.as_str());
            }
            offsets.push(all_keys.len() as i32);
        }

        let keys_array = StringArray::from(all_keys);
        let values_array = StringArray::from(all_values);

        let struct_array = datafusion::arrow::array::StructArray::from(vec![
            (
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(keys_array) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", DataType::Utf8, false)),
                Arc::new(values_array) as ArrayRef,
            ),
        ]);

        // Create the map field
        let map_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, false)),
                ]
                .into(),
            ),
            false,
        ));

        // Convert offsets to OffsetBuffer
        let offsets_buffer = datafusion::arrow::buffer::OffsetBuffer::new(offsets.into());

        let map_array = MapArray::new(map_field, offsets_buffer, struct_array, None, false);

        add_map_column(batch, meta_columns::EXT, map_array)
    }

    /// Per-row source metadata for [`attach_row_source_metadata`].
    pub struct RowSourceMetadata<'a> {
        /// Source partition of the record this row was decoded from.
        pub partition: u32,
        /// Source offset of the record this row was decoded from.
        pub offset: u64,
        /// Message key, when the source record carried one.
        pub key: Option<&'a [u8]>,
        /// Source event timestamp, when the record carried one.
        pub timestamp: Option<SystemTime>,
        /// Ordered extended-metadata entries for this row (e.g. `topic` plus
        /// `header_<key>` pairs).
        pub ext: &'a [(String, String)],
    }

    fn systemtime_to_nanos(timestamp: SystemTime) -> i64 {
        timestamp
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0)
    }

    fn build_row_ext_map_array(entries: &[&[(String, String)]]) -> MapArray {
        let mut all_keys = Vec::new();
        let mut all_values = Vec::new();
        let mut offsets = vec![0i32];

        for row_entries in entries {
            for (key, value) in *row_entries {
                all_keys.push(key.as_str());
                all_values.push(value.as_str());
            }
            offsets.push(all_keys.len() as i32);
        }

        let keys_array = StringArray::from(all_keys);
        let values_array = StringArray::from(all_values);

        let struct_array = datafusion::arrow::array::StructArray::from(vec![
            (
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(keys_array) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", DataType::Utf8, false)),
                Arc::new(values_array) as ArrayRef,
            ),
        ]);

        let map_field = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, false)),
                ]
                .into(),
            ),
            false,
        ));

        let offsets_buffer = datafusion::arrow::buffer::OffsetBuffer::new(offsets.into());
        MapArray::new(map_field, offsets_buffer, struct_array, None, false)
    }

    /// Attach every source metadata column for a multi-row source batch in a
    /// single RecordBatch rebuild (the per-message `with_*` chain would
    /// rebuild the batch once per column).
    ///
    /// Column shape mirrors the per-message helpers: `__meta_source` (Utf8),
    /// `__meta_partition` (UInt32), `__meta_offset` (UInt64) and
    /// `__meta_ingest_time` (Timestamp(ns)) are always attached with one
    /// `ingest_time` for the whole batch; `__meta_key` (Binary) and
    /// `__meta_timestamp` (Timestamp(ns)) are attached — as nullable columns,
    /// null for rows without a value — only when at least one row carries
    /// one, so an all-absent batch keeps the same schema shape as the
    /// per-message path. `__meta_ext` is built per row from the ordered
    /// `ext` entries.
    pub fn attach_row_source_metadata(
        batch: RecordBatch,
        source: &str,
        ingest_time: SystemTime,
        rows: &[RowSourceMetadata<'_>],
    ) -> Result<RecordBatch, Error> {
        let row_count = batch.num_rows();
        if row_count == 0 || rows.is_empty() {
            return Ok(batch);
        }
        if rows.len() != row_count {
            return Err(Error::Process(format!(
                "Row metadata length ({}) must match batch row count ({})",
                rows.len(),
                row_count
            )));
        }

        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        fields.push(Arc::new(Field::new(
            meta_columns::SOURCE,
            DataType::Utf8,
            false,
        )));
        columns.push(Arc::new(StringArray::from(vec![source; row_count])));

        fields.push(Arc::new(Field::new(
            meta_columns::PARTITION,
            DataType::UInt32,
            false,
        )));
        columns.push(Arc::new(UInt32Array::from(
            rows.iter().map(|row| row.partition).collect::<Vec<_>>(),
        )));

        fields.push(Arc::new(Field::new(
            meta_columns::OFFSET,
            DataType::UInt64,
            false,
        )));
        columns.push(Arc::new(UInt64Array::from(
            rows.iter().map(|row| row.offset).collect::<Vec<_>>(),
        )));

        if rows.iter().any(|row| row.key.is_some()) {
            fields.push(Arc::new(Field::new(
                meta_columns::KEY,
                DataType::Binary,
                true,
            )));
            columns.push(Arc::new(BinaryArray::from(
                rows.iter()
                    .map(|row| row.key)
                    .collect::<Vec<Option<&[u8]>>>(),
            )));
        }

        if rows.iter().any(|row| row.timestamp.is_some()) {
            fields.push(Arc::new(Field::new(
                meta_columns::TIMESTAMP,
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None),
                true,
            )));
            columns.push(Arc::new(TimestampNanosecondArray::from(
                rows.iter()
                    .map(|row| row.timestamp.map(systemtime_to_nanos))
                    .collect::<Vec<Option<i64>>>(),
            )));
        }

        fields.push(Arc::new(Field::new(
            meta_columns::INGEST_TIME,
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, None),
            false,
        )));
        columns.push(Arc::new(TimestampNanosecondArray::from(vec![
            systemtime_to_nanos(ingest_time);
            row_count
        ])));

        let ext_entries: Vec<&[(String, String)]> = rows.iter().map(|row| row.ext).collect();
        let map_array = build_row_ext_map_array(&ext_entries);
        fields.push(Arc::new(Field::new(
            meta_columns::EXT,
            map_array.data_type().clone(),
            false,
        )));
        columns.push(Arc::new(map_array));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to attach row source metadata: {}", e)))
    }

    /// Add a MapArray column to the batch
    fn add_map_column(
        batch: RecordBatch,
        column_name: &str,
        map_array: MapArray,
    ) -> Result<RecordBatch, Error> {
        let mut fields = batch.schema().fields().iter().cloned().collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();

        // Add the map field
        fields.push(Arc::new(Field::new(
            column_name,
            map_array.data_type().clone(),
            false,
        )));
        columns.push(Arc::new(map_array));

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .map_err(|e| Error::Process(format!("Failed to add column {}: {}", column_name, e)))
    }
}

#[cfg(test)]
mod metadata_tests;

#[cfg(test)]
mod process_result_tests;
