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

//! Streaming text chunking processor (`text_chunk`).
//!
//! Splits each row of a Utf8/LargeUtf8 text column into one or more chunks and
//! expands the batch into one output row per chunk while copying every input
//! column (including `__meta_*`) verbatim. Supports `fixed` character-window
//! chunking and `recursive` separator-priority chunking (default), with
//! Unicode scalar value boundaries, configurable overlap, empty-row filtering,
//! per-row upper bounds, and the structured-DLQ row-error protocol
//! (`__arkflow_row_error`).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use arkflow_core::codec::{ROW_ERROR_COLUMN, ROW_INDEX_COLUMN};
use arkflow_core::component::{register_processor_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, LargeStringArray, StringArray, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use serde_json::json;

const MAX_CHUNK_SIZE: usize = 100_000;
const MAX_CHUNKS_LIMIT: usize = 100_000;

const DEFAULT_CHUNK_FIELD: &str = "chunk";
const DEFAULT_INDEX_FIELD: &str = "chunk_index";
const DEFAULT_COUNT_FIELD: &str = "chunk_count";
const DEFAULT_CHUNK_SIZE: usize = 1000;
const DEFAULT_CHUNK_OVERLAP: usize = 100;
const DEFAULT_TRIM: bool = true;
const DEFAULT_MAX_CHUNKS_PER_ROW: usize = 1024;
const DEFAULT_SEPARATORS: &[&str] = &["\n\n", "\n", "。", ". ", " "];

pub fn init() -> Result<(), Error> {
    register_processor_builder("text_chunk", Arc::new(TextChunkProcessorBuilder))?;
    register_processor_metadata(ComponentMetadata::with_schema(
        "text_chunk",
        "Splits a UTF-8 text column into chunks and expands each input row into one row per chunk, preserving all input columns and appending chunk, chunk_index, and chunk_count columns.",
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "field": {"type": "string", "description": "Name of the input UTF-8 text column to split."},
                "chunk_field": {"type": "string", "description": "Name of the appended chunk text column. Defaults to 'chunk'."},
                "index_field": {"type": "string", "description": "Name of the appended 0-based UInt32 chunk index column. Defaults to 'chunk_index'."},
                "count_field": {"type": "string", "description": "Name of the appended UInt32 total chunk count column for the source row. Defaults to 'chunk_count'."},
                "chunk_size": {"type": "integer", "minimum": 1, "maximum": MAX_CHUNK_SIZE, "default": DEFAULT_CHUNK_SIZE, "description": "Maximum characters (Unicode scalar values) per chunk, 1..=100000. Defaults to 1000."},
                "chunk_overlap": {"type": "integer", "minimum": 0, "default": DEFAULT_CHUNK_OVERLAP, "description": "Number of overlapping characters between adjacent chunks; must be strictly less than chunk_size. Defaults to 100."},
                "strategy": {"type": "string", "enum": ["fixed", "recursive"], "description": "Chunking strategy: 'fixed' (character window) or 'recursive' (separator-priority recursive split). Defaults to 'recursive'."},
                "separators": {"type": "array", "items": {"type": "string", "minLength": 1}, "minItems": 1, "description": "Ordered separator priority list used by the 'recursive' strategy. Defaults to [\"\\n\\n\", \"\\n\", \"。\", \". \", \" \"]."},
                "trim": {"type": "boolean", "default": DEFAULT_TRIM, "description": "Trim leading/trailing whitespace on chunks and drop chunks that become empty. Defaults to true."},
                "max_chunks_per_row": {"type": "integer", "minimum": 1, "maximum": MAX_CHUNKS_LIMIT, "default": DEFAULT_MAX_CHUNKS_PER_ROW, "description": "Maximum number of chunks a single input row may emit before triggering a row-level error, 1..=100000. Defaults to 1024."}
            },
            "required": ["field"]
        }),
    )
    .with_example(json!({
        "field": "text",
        "chunk_size": 800,
        "chunk_overlap": 80,
        "strategy": "recursive"
    })))?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextChunkStrategy {
    Fixed,
    Recursive,
}

fn default_chunk_field() -> String {
    DEFAULT_CHUNK_FIELD.to_string()
}
fn default_index_field() -> String {
    DEFAULT_INDEX_FIELD.to_string()
}
fn default_count_field() -> String {
    DEFAULT_COUNT_FIELD.to_string()
}
fn default_chunk_size() -> usize {
    DEFAULT_CHUNK_SIZE
}
fn default_chunk_overlap() -> usize {
    DEFAULT_CHUNK_OVERLAP
}
fn default_strategy() -> TextChunkStrategy {
    TextChunkStrategy::Recursive
}
fn default_trim() -> bool {
    DEFAULT_TRIM
}
fn default_max_chunks_per_row() -> usize {
    DEFAULT_MAX_CHUNKS_PER_ROW
}

/// Configuration for the `text_chunk` processor. `on_error` is injected by the
/// kernel via [`Processor::set_error_policy`] (same contract as `llm`).
/// Internal compiler markers (such as `__arkflow_operator_label` in structured
/// DLQ streams) are ignored by serde, matching the other processors; the
/// registered metadata JSON Schema enforces `additionalProperties: false`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextChunkProcessorConfig {
    pub field: String,
    #[serde(default = "default_chunk_field")]
    pub chunk_field: String,
    #[serde(default = "default_index_field")]
    pub index_field: String,
    #[serde(default = "default_count_field")]
    pub count_field: String,
    #[serde(default = "default_chunk_size")]
    pub chunk_size: usize,
    #[serde(default = "default_chunk_overlap")]
    pub chunk_overlap: usize,
    #[serde(default = "default_strategy")]
    pub strategy: TextChunkStrategy,
    #[serde(default)]
    pub separators: Option<Vec<String>>,
    #[serde(default = "default_trim")]
    pub trim: bool,
    #[serde(default = "default_max_chunks_per_row")]
    pub max_chunks_per_row: usize,
}

struct TextChunkProcessor {
    config: TextChunkProcessorConfig,
    separators: Vec<Vec<char>>,
    /// Structured-DLQ error policy injected by the kernel after build:
    /// 0 = fail, 1 = dlq, 2 = drop, 3 = error_column.
    error_policy: AtomicU8,
}

#[async_trait]
impl Processor for TextChunkProcessor {
    fn standalone_row_errors(&self, input: &MessageBatchRef) -> Result<bool, Error> {
        if input.column_by_name(ROW_ERROR_COLUMN).is_some()
            || input.column_by_name(ROW_INDEX_COLUMN).is_some()
            || self.config.chunk_field == ROW_ERROR_COLUMN
            || self.config.index_field == ROW_ERROR_COLUMN
            || self.config.count_field == ROW_ERROR_COLUMN
            || self.config.chunk_field == ROW_INDEX_COLUMN
            || self.config.index_field == ROW_INDEX_COLUMN
            || self.config.count_field == ROW_INDEX_COLUMN
        {
            return Err(Error::Config(format!(
                "text_chunk processor: '{ROW_ERROR_COLUMN}' and '{ROW_INDEX_COLUMN}' are reserved for row errors"
            )));
        }
        Ok(true)
    }

    async fn process(&self, msg_batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        let rows = msg_batch.num_rows();
        if rows == 0 {
            return Ok(ProcessResult::None);
        }

        self.reject_column_collisions(&msg_batch)?;
        let texts = extract_string_column_lenient(&msg_batch, &self.config.field)?;
        let fail_fast = self.error_policy.load(Ordering::SeqCst) == 0;

        let mut row_indices: Vec<u32> = Vec::with_capacity(rows);
        let mut chunk_values: Vec<Option<String>> = Vec::with_capacity(rows);
        let mut index_values: Vec<Option<u32>> = Vec::with_capacity(rows);
        let mut count_values: Vec<Option<u32>> = Vec::with_capacity(rows);
        let mut row_errors: Vec<Option<String>> = Vec::with_capacity(rows);
        let mut any_error = false;

        for (row, maybe_text) in texts.into_iter().enumerate() {
            let Some(text) = maybe_text else {
                let reason = format!(
                    "text_chunk processor: column '{}' has a null value at row {row}; \
                     text_chunk requires non-null text",
                    self.config.field
                );
                if fail_fast {
                    return Err(Error::Process(reason));
                }
                row_indices.push(row as u32);
                chunk_values.push(None);
                index_values.push(None);
                count_values.push(None);
                row_errors.push(Some(reason));
                any_error = true;
                continue;
            };

            let maybe_chunks = match self.config.strategy {
                TextChunkStrategy::Fixed => split_fixed(
                    text,
                    self.config.chunk_size,
                    self.config.chunk_overlap,
                    self.config.trim,
                    self.config.max_chunks_per_row,
                ),
                TextChunkStrategy::Recursive => split_recursive(
                    text,
                    self.config.chunk_size,
                    self.config.chunk_overlap,
                    &self.separators,
                    self.config.trim,
                    self.config.max_chunks_per_row,
                ),
            };

            let Some(chunks) = maybe_chunks else {
                let reason = format!(
                    "text_chunk processor: row {row} exceeded max_chunks_per_row ({})",
                    self.config.max_chunks_per_row
                );
                if fail_fast {
                    return Err(Error::Process(reason));
                }
                row_indices.push(row as u32);
                chunk_values.push(None);
                index_values.push(None);
                count_values.push(None);
                row_errors.push(Some(reason));
                any_error = true;
                continue;
            };

            let chunk_count = chunks.len() as u32;
            for (chunk_index, chunk) in chunks.into_iter().enumerate() {
                row_indices.push(row as u32);
                chunk_values.push(Some(chunk));
                index_values.push(Some(chunk_index as u32));
                count_values.push(Some(chunk_count));
                row_errors.push(None);
            }
        }

        let batch = build_expanded_batch(
            &msg_batch,
            &self.config,
            &row_indices,
            &chunk_values,
            &index_values,
            &count_values,
            &row_errors,
            any_error,
        )?;
        Ok(ProcessResult::Single(Arc::new(batch)))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }

    fn set_error_policy(
        &self,
        policy: arkflow_core::processor::ProcessorOnError,
    ) -> Result<(), Error> {
        let value = match policy {
            arkflow_core::processor::ProcessorOnError::Fail => 0u8,
            arkflow_core::processor::ProcessorOnError::Dlq => 1,
            arkflow_core::processor::ProcessorOnError::Drop => 2,
            arkflow_core::processor::ProcessorOnError::ErrorColumn => 3,
        };
        self.error_policy.store(value, Ordering::SeqCst);
        Ok(())
    }
}

impl TextChunkProcessor {
    fn reject_column_collisions(&self, batch: &MessageBatch) -> Result<(), Error> {
        let schema = batch.schema();
        for name in [
            self.config.chunk_field.as_str(),
            self.config.index_field.as_str(),
            self.config.count_field.as_str(),
        ] {
            if schema.column_with_name(name).is_some() {
                return Err(Error::Process(format!(
                    "text_chunk processor: output column '{name}' already exists"
                )));
            }
            if name == ROW_ERROR_COLUMN || name == ROW_INDEX_COLUMN {
                return Err(Error::Process(format!(
                    "text_chunk processor: '{name}' is reserved for row errors"
                )));
            }
        }
        Ok(())
    }
}

struct Piece {
    chars: Vec<char>,
    overlapped_with_prev: bool,
}

/// Fixed character-window chunking (Unicode scalar values).
///
/// Returns `None` if the row would emit more than `max_chunks` non-empty
/// chunks (stops immediately to bound memory on pathological inputs).
fn split_fixed(
    text: &str,
    chunk_size: usize,
    chunk_overlap: usize,
    trim: bool,
    max_chunks: usize,
) -> Option<Vec<String>> {
    let input = if trim { text.trim() } else { text };
    if input.is_empty() {
        return Some(Vec::new());
    }
    let chars: Vec<char> = input.chars().collect();
    if chars.len() <= chunk_size {
        return Some(vec![input.to_string()]);
    }

    let step = chunk_size - chunk_overlap;
    let mut start = 0usize;
    let mut chunks = Vec::new();
    while start < chars.len() {
        let end = (start + chunk_size).min(chars.len());
        let raw: String = chars[start..end].iter().collect();
        let piece = if trim {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                String::new()
            } else {
                trimmed.to_string()
            }
        } else {
            raw
        };
        if !piece.is_empty() {
            chunks.push(piece);
            if chunks.len() > max_chunks {
                return None;
            }
        }
        if end == chars.len() {
            break;
        }
        start += step;
    }
    Some(chunks)
}

/// Recursive separator-priority chunking with greedy merging and overlap.
///
/// Returns `None` as soon as incremental generation would exceed `max_chunks`
/// non-empty chunks, bounding memory even on pathological configurations such
/// as `chunk_size = 100_000, chunk_overlap = 99_999, max_chunks_per_row = 1`.
fn split_recursive(
    text: &str,
    chunk_size: usize,
    chunk_overlap: usize,
    separators: &[Vec<char>],
    trim: bool,
    max_chunks: usize,
) -> Option<Vec<String>> {
    let input = if trim { text.trim() } else { text };
    if input.is_empty() {
        return Some(Vec::new());
    }
    let chars: Vec<char> = input.chars().collect();
    if chars.len() <= chunk_size {
        return Some(vec![input.to_string()]);
    }

    let mut state = RecursiveState {
        chunk_size,
        chunk_overlap,
        separators,
        trim,
        max_chunks,
        merged: Vec::new(),
        non_empty_merged: 0,
    };
    state.split(&chars)?;

    // Finalize (optional trim + drop empty) and apply overlap incrementally,
    // checking `max_chunks` at each step.
    let mut chunks: Vec<Vec<char>> = Vec::with_capacity(state.merged.len().min(max_chunks + 1));
    for piece in state.merged {
        let piece_chars: Vec<char> = if trim {
            let s: String = piece.chars.into_iter().collect();
            let trimmed = s.trim();
            if trimmed.is_empty() {
                continue;
            }
            trimmed.chars().collect()
        } else {
            piece.chars
        };

        let mut next = Vec::with_capacity(piece_chars.len() + chunk_overlap);
        if chunk_overlap > 0 && !piece.overlapped_with_prev {
            if let Some(prev) = chunks.last() {
                let max_prefix = chunk_overlap.min(chunk_size.saturating_sub(piece_chars.len()));
                if max_prefix > 0 {
                    let prefix_start = prev.len().saturating_sub(max_prefix);
                    next.extend_from_slice(&prev[prefix_start..]);
                }
            }
        }
        next.extend(piece_chars);
        chunks.push(next);
        if chunks.len() > max_chunks {
            return None;
        }
    }

    Some(chunks.into_iter().map(String::from_iter).collect())
}

struct RecursiveState<'a> {
    chunk_size: usize,
    chunk_overlap: usize,
    separators: &'a [Vec<char>],
    trim: bool,
    max_chunks: usize,
    merged: Vec<Piece>,
    non_empty_merged: usize,
}

impl RecursiveState<'_> {
    fn push_merge_piece(&mut self, piece: Piece) -> bool {
        if !piece.overlapped_with_prev {
            if let Some(last) = self.merged.last_mut() {
                if last.chars.len() + piece.chars.len() <= self.chunk_size {
                    last.chars.extend(piece.chars);
                    return true;
                }
            }
        }
        let has_content = !self.trim || piece.chars.iter().any(|c| !c.is_whitespace());
        if !has_content {
            // Under `trim: true`, whitespace-only pieces are discarded before
            // overlap and never count toward `max_chunks_per_row`. Collapse
            // consecutive whitespace-only pieces into a single placeholder so
            // arbitrarily long whitespace runs use O(1) memory and never cause
            // false chunk-limit rejections.
            if self
                .merged
                .last()
                .is_some_and(|last| !last.chars.iter().any(|c| !c.is_whitespace()))
            {
                return true;
            }
            self.merged.push(piece);
            return true;
        }
        self.merged.push(piece);
        self.non_empty_merged += 1;
        self.non_empty_merged <= self.max_chunks
    }

    fn split(&mut self, chars: &[char]) -> Option<()> {
        if chars.is_empty() {
            return Some(());
        }
        if chars.len() <= self.chunk_size {
            let piece = Piece {
                chars: chars.to_vec(),
                overlapped_with_prev: false,
            };
            return self.push_merge_piece(piece).then_some(());
        }

        let Some((sep, rest)) = self.separators.split_first() else {
            // Separator list exhausted: hard-split with fixed character window
            // carrying overlap between consecutive windows, checking the chunk
            // budget on every generated window to avoid unbounded allocations.
            let step = self.chunk_size - self.chunk_overlap;
            let mut start = 0usize;
            while start < chars.len() {
                let end = (start + self.chunk_size).min(chars.len());
                let piece = Piece {
                    chars: chars[start..end].to_vec(),
                    overlapped_with_prev: start > 0,
                };
                if !self.push_merge_piece(piece) {
                    return None;
                }
                if end == chars.len() {
                    break;
                }
                start += step;
            }
            return Some(());
        };

        let ranges = split_keeping_separator_ranges(chars, sep);
        if ranges.len() <= 1 {
            // Separator did not match anywhere in this slice: descend immediately.
            let saved = self.separators;
            self.separators = rest;
            let result = self.split(chars);
            self.separators = saved;
            return result;
        }

        let saved = self.separators;
        self.separators = rest;
        for (seg_start, seg_end) in ranges {
            let seg = &chars[seg_start..seg_end];
            if seg.len() <= self.chunk_size {
                let piece = Piece {
                    chars: seg.to_vec(),
                    overlapped_with_prev: false,
                };
                if !self.push_merge_piece(piece) {
                    self.separators = saved;
                    return None;
                }
            } else if self.split(seg).is_none() {
                self.separators = saved;
                return None;
            }
        }
        self.separators = saved;
        Some(())
    }
}

/// Split `chars` on `sep` into `(start, end)` index ranges, retaining each
/// matched separator at the tail of its preceding segment without allocating
/// intermediate character buffers.
fn split_keeping_separator_ranges(chars: &[char], sep: &[char]) -> Vec<(usize, usize)> {
    let sep_len = sep.len();
    if sep_len == 0 || chars.len() < sep_len {
        return vec![(0, chars.len())];
    }
    let mut ranges = Vec::new();
    let mut seg_start = 0usize;
    let mut i = 0usize;
    while i + sep_len <= chars.len() {
        if chars[i..i + sep_len] == sep[..] {
            let end = i + sep_len;
            ranges.push((seg_start, end));
            seg_start = end;
            i = end;
        } else {
            i += 1;
        }
    }
    if seg_start < chars.len() {
        ranges.push((seg_start, chars.len()));
    }
    ranges
}

fn extract_string_column_lenient<'a>(
    batch: &'a MessageBatch,
    field: &str,
) -> Result<Vec<Option<&'a str>>, Error> {
    let column = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| {
            Error::Process(format!(
                "text_chunk processor: input column '{field}' not found"
            ))
        })?;
    if column.data_type() != &DataType::Utf8 && column.data_type() != &DataType::LargeUtf8 {
        return Err(Error::Process(format!(
            "text_chunk processor: column '{field}' must be Utf8, got {:?}",
            column.data_type()
        )));
    }

    let mut texts = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        if column.is_null(row) {
            texts.push(None);
        } else {
            texts.push(Some(downcast_value(column, row)?));
        }
    }
    Ok(texts)
}

fn downcast_value(column: &Arc<dyn Array>, row: usize) -> Result<&str, Error> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Ok(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        Ok(array.value(row))
    } else {
        Err(Error::Process(
            "text_chunk processor: unexpected string array type".to_string(),
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn build_expanded_batch(
    input: &MessageBatch,
    config: &TextChunkProcessorConfig,
    row_indices: &[u32],
    chunk_values: &[Option<String>],
    index_values: &[Option<u32>],
    count_values: &[Option<u32>],
    row_errors: &[Option<String>],
    any_error: bool,
) -> Result<MessageBatch, Error> {
    let schema = input.schema();
    let indices = UInt32Array::from(row_indices.to_vec());

    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 4);
    for col_idx in 0..schema.fields().len() {
        let taken = take(input.column(col_idx).as_ref(), &indices, None).map_err(|e| {
            Error::Process(format!(
                "text_chunk processor: failed to replicate column '{}': {e}",
                schema.field(col_idx).name()
            ))
        })?;
        columns.push(taken);
    }

    fields.push(Field::new(&config.chunk_field, DataType::Utf8, true));
    columns.push(Arc::new(StringArray::from_iter(
        chunk_values.iter().map(|v| v.as_deref()),
    )));

    fields.push(Field::new(&config.index_field, DataType::UInt32, true));
    columns.push(Arc::new(UInt32Array::from(index_values.to_vec())));

    fields.push(Field::new(&config.count_field, DataType::UInt32, true));
    columns.push(Arc::new(UInt32Array::from(count_values.to_vec())));

    if any_error {
        fields.push(Field::new(ROW_ERROR_COLUMN, DataType::Utf8, true));
        columns.push(Arc::new(StringArray::from_iter(
            row_errors.iter().map(|r| r.as_deref()),
        )));
        fields.push(Field::new(ROW_INDEX_COLUMN, DataType::UInt32, false));
        columns.push(Arc::new(UInt32Array::from(row_indices.to_vec())));
    }

    let new_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let record = RecordBatch::try_new(new_schema, columns)
        .map_err(|e| Error::Process(format!("text_chunk processor: {e}")))?;
    let mut batch = MessageBatch::new_arrow(record);
    if let Some(input_name) = input.get_input_name() {
        batch.set_input_name(Some(input_name));
    }
    Ok(batch)
}

struct TextChunkProcessorBuilder;

impl ProcessorBuilder for TextChunkProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        let config: TextChunkProcessorConfig = parse_config(config, "text_chunk processor")?;
        if config.field.trim().is_empty() {
            return Err(Error::Config(
                "text_chunk processor: 'field' must not be empty".to_string(),
            ));
        }
        for (name, value) in [
            ("chunk_field", config.chunk_field.as_str()),
            ("index_field", config.index_field.as_str()),
            ("count_field", config.count_field.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(Error::Config(format!(
                    "text_chunk processor: '{name}' must not be empty"
                )));
            }
            if value == ROW_ERROR_COLUMN || value == ROW_INDEX_COLUMN {
                return Err(Error::Config(format!(
                    "text_chunk processor: '{name}' must not be reserved column '{value}'"
                )));
            }
        }
        let unique_names: BTreeSet<&str> = [
            config.chunk_field.as_str(),
            config.index_field.as_str(),
            config.count_field.as_str(),
        ]
        .into_iter()
        .collect();
        if unique_names.len() < 3 {
            return Err(Error::Config(
                "text_chunk processor: 'chunk_field', 'index_field', and 'count_field' must be distinct"
                    .to_string(),
            ));
        }
        if config.chunk_size == 0 || config.chunk_size > MAX_CHUNK_SIZE {
            return Err(Error::Config(format!(
                "text_chunk processor: 'chunk_size' must be between 1 and {MAX_CHUNK_SIZE}, got {}",
                config.chunk_size
            )));
        }
        if config.chunk_overlap >= config.chunk_size {
            return Err(Error::Config(format!(
                "text_chunk processor: 'chunk_overlap' ({}) must be strictly less than 'chunk_size' ({})",
                config.chunk_overlap, config.chunk_size
            )));
        }
        if config.max_chunks_per_row == 0 || config.max_chunks_per_row > MAX_CHUNKS_LIMIT {
            return Err(Error::Config(format!(
                "text_chunk processor: 'max_chunks_per_row' must be between 1 and {MAX_CHUNKS_LIMIT}, got {}",
                config.max_chunks_per_row
            )));
        }

        let separators: Vec<Vec<char>> = match &config.separators {
            Some(list) => {
                if list.is_empty() {
                    return Err(Error::Config(
                        "text_chunk processor: 'separators' must not be empty".to_string(),
                    ));
                }
                let mut parsed = Vec::with_capacity(list.len());
                for sep in list {
                    if sep.is_empty() {
                        return Err(Error::Config(
                            "text_chunk processor: 'separators' must not contain empty strings"
                                .to_string(),
                        ));
                    }
                    parsed.push(sep.chars().collect());
                }
                parsed
            }
            None => DEFAULT_SEPARATORS
                .iter()
                .map(|s| s.chars().collect())
                .collect(),
        };

        Ok(Arc::new(TextChunkProcessor {
            config,
            separators,
            error_policy: AtomicU8::new(0),
        }))
    }
}

#[cfg(test)]
#[path = "text_chunk_tests.rs"]
mod tests;
