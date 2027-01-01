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

//! Arrow PyCapsule interchange (`python-arrow-interop`): SDK batches expose
//! both `__arrow_c_array__` and `__arrow_c_stream__` — DuckDB's replacement
//! scan consumes the stream form — with zero-copy on the yield path, and
//! import works from any PyCapsule producer. `pyarrow` is never imported at
//! runtime.
//!
//! Engine-internal `__meta_*` columns are projected away by default
//! (`include_meta` opts back in); the projection clones column `Arc`s, so it
//! stays zero-copy.

use std::ffi::CString;
use std::sync::Arc;

use arkflow_core::{Error, MessageBatch};
use arrow_array::ffi::{from_ffi, to_ffi};
use arrow_array::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use arrow_array::{Array, RecordBatch, RecordBatchOptions, RecordBatchReader, StructArray};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict, PyList};

/// Per-column inference result for the `list[dict]` ingestion path.
#[derive(Clone, Copy, PartialEq)]
enum ColumnKind {
    Boolean,
    Integer,
    Float,
    Str,
    Json,
}

fn kind_name(kind: ColumnKind) -> &'static str {
    match kind {
        ColumnKind::Boolean => "bool",
        ColumnKind::Integer => "int",
        ColumnKind::Float => "float",
        ColumnKind::Str => "str",
        ColumnKind::Json => "json",
    }
}

fn data_type_of(kind: ColumnKind) -> DataType {
    match kind {
        ColumnKind::Boolean => DataType::Boolean,
        ColumnKind::Integer => DataType::Int64,
        ColumnKind::Float => DataType::Float64,
        ColumnKind::Str | ColumnKind::Json => DataType::Utf8,
    }
}

const META_PREFIX: &str = "__meta_";
const SCHEMA_CAPSULE_NAME: &str = "arrow_schema";
const ARRAY_CAPSULE_NAME: &str = "arrow_array";
// The Arrow PyCapsule spec names the stream capsule `arrow_c_stream`, but
// real consumers (DuckDB) look for the legacy `arrow_array_stream` — the
// name pyarrow itself produces. Match the ecosystem.
const STREAM_CAPSULE_NAME: &str = "arrow_array_stream";

fn config_err(message: impl Into<String>) -> PyErr {
    crate::errors::raise(&Error::Config(message.into()))
}

fn arrow_err(message: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(format!("arkflow arrow interchange failed: {message}"))
}

// ---------------------------------------------------------------------------
// Yield path (Rust → Python)
// ---------------------------------------------------------------------------

/// The value handed to `__arrow_c_stream__` consumers. `FFI_ArrowArrayStream`
/// is not `Send` by construction, but the Arrow C stream ABI explicitly
/// moves it to arbitrary consumer threads; only the consumer's `release`
/// callback touches it.
struct StreamCapsule {
    #[allow(dead_code)] // read by the FFI release callback at capsule teardown
    stream: FFI_ArrowArrayStream,
}
unsafe impl Send for StreamCapsule {}

/// Single-batch reader backing the exported stream capsule.
struct SingleBatchReader {
    schema: SchemaRef,
    remaining: Option<RecordBatch>,
}

impl Iterator for SingleBatchReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.remaining.take().map(Ok)
    }
}

impl RecordBatchReader for SingleBatchReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// A batch yielded to Python. Exposes the Arrow PyCapsule Interface on both
/// forms; capsules own the exported FFI structs, so data stays valid after
/// the wrapper is dropped.
#[pyclass]
pub(crate) struct PyArrowBatch {
    batch: RecordBatch,
}

impl PyArrowBatch {
    pub(crate) fn from_message(batch: &MessageBatch) -> Self {
        Self {
            batch: batch.record_batch().clone(),
        }
    }

    pub(crate) fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    pub(crate) fn from_record_batch(batch: RecordBatch) -> Self {
        Self { batch }
    }
}

#[pymethods]
impl PyArrowBatch {
    /// Arrow PyCapsule array interface: `(schema_capsule, array_capsule)`.
    /// Consumers may pass optional hints (`args`/`kwargs` tolerated, ignored).
    #[pyo3(signature = (*args, **kwargs))]
    #[allow(unused_variables)]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        args: &Bound<'_, pyo3::types::PyTuple>,
        kwargs: Option<&Bound<'_, pyo3::types::PyDict>>,
    ) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
        let (ffi_array, ffi_schema) =
            to_ffi(&StructArray::from(self.batch.clone()).into_data()).map_err(arrow_err)?;
        let schema_capsule = PyCapsule::new(
            py,
            ffi_schema,
            Some(CString::new(SCHEMA_CAPSULE_NAME).unwrap()),
        )
        .map_err(arrow_err)?;
        let array_capsule = PyCapsule::new(
            py,
            ffi_array,
            Some(CString::new(ARRAY_CAPSULE_NAME).unwrap()),
        )
        .map_err(arrow_err)?;
        Ok((schema_capsule, array_capsule))
    }

    /// Arrow PyCapsule stream interface (a single-batch stream). This is the
    /// form DuckDB's replacement scan consumes: `duckdb.sql("... FROM batch")`.
    /// `requested_schema` is accepted per the interface spec and ignored.
    #[pyo3(signature = (requested_schema=None))]
    #[allow(unused_variables)]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let reader = SingleBatchReader {
            schema: self.batch.schema(),
            remaining: Some(self.batch.clone()),
        };
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new(
            py,
            StreamCapsule { stream },
            Some(CString::new(STREAM_CAPSULE_NAME).unwrap()),
        )
        .map_err(arrow_err)
    }
}

// ---------------------------------------------------------------------------
// Import path (Python → Rust)
// ---------------------------------------------------------------------------

/// Import a `RecordBatch` from a `(schema_capsule, array_capsule)` pair
/// returned by any `__arrow_c_array__` producer (pyarrow included). The FFI
/// values are moved out of the producer capsules and the originals' release
/// callbacks are neutralized, so ownership transfers exactly once.
pub(crate) fn batch_from_capsules(
    schema_capsule: &Bound<'_, PyAny>,
    array_capsule: &Bound<'_, PyAny>,
) -> PyResult<RecordBatch> {
    let schema_cap = schema_capsule
        .cast::<PyCapsule>()
        .map_err(|_| PyValueError::new_err("expected a schema PyCapsule from __arrow_c_array__"))?;
    let array_cap = array_capsule
        .cast::<PyCapsule>()
        .map_err(|_| PyValueError::new_err("expected an array PyCapsule from __arrow_c_array__"))?;
    for (capsule, expected) in [
        (schema_cap, SCHEMA_CAPSULE_NAME),
        (array_cap, ARRAY_CAPSULE_NAME),
    ] {
        let name = capsule
            .name()
            .map_err(arrow_err)?
            .map(|name| unsafe { name.as_cstr() }.to_string_lossy().to_string());
        match name {
            Some(name) => {
                if !name.starts_with("arrow_") {
                    return Err(PyValueError::new_err(format!(
                        "capsule name must start with 'arrow_', got '{name}'"
                    )));
                }
            }
            None => {
                return Err(PyValueError::new_err(format!(
                    "capsule must be named '{expected}' per the Arrow PyCapsule Interface"
                )))
            }
        }
    }

    let schema_ptr = schema_cap
        .pointer_checked(Some(CString::new(SCHEMA_CAPSULE_NAME).unwrap().as_c_str()))
        .map_err(arrow_err)?
        .as_ptr() as *mut arrow_schema::ffi::FFI_ArrowSchema;
    let array_ptr = array_cap
        .pointer_checked(Some(CString::new(ARRAY_CAPSULE_NAME).unwrap().as_c_str()))
        .map_err(arrow_err)?
        .as_ptr() as *mut arrow_array::ffi::FFI_ArrowArray;
    if schema_ptr.is_null() || array_ptr.is_null() {
        return Err(arrow_err("capsule pointer is null"));
    }

    // Move the schema out (its `empty()` + `from_raw` are provided by
    // arrow-schema) and neutralize the original so the producer's capsule
    // destructor cannot release it again.
    let ffi_schema = unsafe { arrow_schema::ffi::FFI_ArrowSchema::from_raw(schema_ptr) };
    unsafe { std::ptr::replace(schema_ptr, arrow_schema::ffi::FFI_ArrowSchema::empty()) };

    // The array struct has no `empty()`; copy it and clear the original's
    // release callback instead (same ownership-transfer semantics).
    let ffi_array = unsafe { std::ptr::read(array_ptr) };
    unsafe { (*array_ptr).release = None };

    let data: ArrayData = unsafe { from_ffi(ffi_array, &ffi_schema) }.map_err(arrow_err)?;
    let struct_array = StructArray::from(data);
    Ok(RecordBatch::from(struct_array))
}

// ---------------------------------------------------------------------------
// Dict ingestion (`from_iter`'s `list[dict]` path)
// ---------------------------------------------------------------------------

/// Build a `RecordBatch` from flat Python mappings. Inference rules per the
/// `python-embedded-sdk` spec: `bool` → Boolean, `int` → Int64,
/// `float` (or int+float mix) → Float64, `str` → Utf8, nested `dict`/`list`
/// → JSON text; `None` is nullable everywhere. An all-`None` column, an
/// incompatible mixture, or a ragged key set raises `arkflow.ConfigError`
/// naming the column.
pub(crate) fn batch_from_dicts(py: Python<'_>, rows: &Bound<'_, PyList>) -> PyResult<RecordBatch> {
    if rows.is_empty() {
        return Err(config_err(
            "from_iter requires at least one mapping to infer a schema",
        ));
    }

    // Column order from the first row; every row must carry the same set.
    let first = rows.get_item(0)?;
    let first_dict = first
        .cast::<PyDict>()
        .map_err(|_| config_err("from_iter expects a list of dicts (mappings)"))?;
    let columns: Vec<String> = first_dict
        .keys()
        .iter()
        .map(|k| k.to_string())
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return Err(config_err(
            "from_iter mappings must contain at least one key",
        ));
    }
    for (index, row) in rows.iter().enumerate() {
        let dict = row
            .cast::<PyDict>()
            .map_err(|_| config_err(format!("row {index} is not a mapping")))?;
        let keys: std::collections::HashSet<String> =
            dict.keys().iter().map(|k| k.to_string()).collect();
        for column in &columns {
            if !keys.contains(column) {
                return Err(config_err(format!(
                    "ragged key set: row {index} is missing column '{column}'"
                )));
            }
        }
        if keys.len() != columns.len() {
            let extra: Vec<String> = keys
                .iter()
                .filter(|k| !columns.contains(k))
                .cloned()
                .collect();
            return Err(config_err(format!(
                "ragged key set: row {index} has unexpected column(s) {extra:?}"
            )));
        }
    }

    // Classify each column.
    let mut kinds: Vec<Option<ColumnKind>> = vec![None; columns.len()];
    let mut all_none = vec![true; columns.len()];
    let positions: std::collections::HashMap<String, usize> = columns
        .iter()
        .enumerate()
        .map(|(i, name)| (name.clone(), i))
        .collect();
    for (row_index, row) in rows.iter().enumerate() {
        let dict = row.cast::<PyDict>().expect("checked above");
        for column in &columns {
            let value = dict.get_item(column)?.expect("checked above");
            let position = positions[column];
            if value.is_none() {
                continue;
            }
            all_none[position] = false;
            // NB: check bool first — in Python, `True` is an `int`.
            let kind = if value.is_instance_of::<pyo3::types::PyBool>() {
                ColumnKind::Boolean
            } else if value.is_instance_of::<pyo3::types::PyInt>() {
                ColumnKind::Integer
            } else if value.is_instance_of::<pyo3::types::PyFloat>() {
                ColumnKind::Float
            } else if value.is_instance_of::<pyo3::types::PyString>() {
                ColumnKind::Str
            } else if value.cast::<PyDict>().is_ok() || value.cast::<PyList>().is_ok() {
                ColumnKind::Json
            } else {
                let type_name = value
                    .get_type()
                    .name()
                    .map(|name| name.to_string_lossy().to_string())
                    .unwrap_or_else(|_| "<unknown>".to_string());
                return Err(config_err(format!(
                    "column '{column}' has an unsupported value type at row {row_index}: {type_name}"
                )));
            };
            let current = &mut kinds[position];
            match (*current, kind) {
                (None, kind) => *current = Some(kind),
                (Some(existing), kind) if existing == kind => {}
                (Some(ColumnKind::Integer), ColumnKind::Float)
                | (Some(ColumnKind::Float), ColumnKind::Integer) => {
                    *current = Some(ColumnKind::Float)
                }
                (Some(existing), kind) => {
                    return Err(config_err(format!(
                        "column '{column}' mixes incompatible types: {} vs {}",
                        kind_name(existing),
                        kind_name(kind)
                    )));
                }
            }
        }
    }
    for (position, column) in columns.iter().enumerate() {
        if all_none[position] {
            return Err(config_err(format!(
                "column '{column}' is entirely None; no type can be inferred"
            )));
        }
    }

    // Materialize the columns.
    use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
    let row_count = rows.len();
    let mut fields: Vec<Field> = Vec::with_capacity(columns.len());
    let mut arrays: Vec<Arc<dyn arrow_array::Array>> = Vec::with_capacity(columns.len());
    for (position, column) in columns.iter().enumerate() {
        let kind = kinds[position].expect("all-None columns were rejected above");
        fields.push(Field::new(column.clone(), data_type_of(kind), true));
        match kind {
            ColumnKind::Boolean => {
                let mut builder = BooleanBuilder::with_capacity(row_count);
                for row in rows.iter() {
                    let value = row
                        .cast::<PyDict>()
                        .expect("checked")
                        .get_item(column)?
                        .expect("checked above");
                    if value.is_none() {
                        builder.append_null();
                    } else {
                        builder.append_value(value.extract::<bool>().expect("classified"));
                    }
                }
                arrays.push(Arc::new(builder.finish()));
            }
            ColumnKind::Integer => {
                let mut builder = Int64Builder::with_capacity(row_count);
                for row in rows.iter() {
                    let value = row
                        .cast::<PyDict>()
                        .expect("checked")
                        .get_item(column)?
                        .expect("checked above");
                    if value.is_none() {
                        builder.append_null();
                    } else {
                        builder.append_value(value.extract::<i64>().expect("classified"));
                    }
                }
                arrays.push(Arc::new(builder.finish()));
            }
            ColumnKind::Float => {
                let mut builder = Float64Builder::with_capacity(row_count);
                for row in rows.iter() {
                    let value = row
                        .cast::<PyDict>()
                        .expect("checked")
                        .get_item(column)?
                        .expect("checked above");
                    if value.is_none() {
                        builder.append_null();
                    } else {
                        builder.append_value(value.extract::<f64>().expect("classified"));
                    }
                }
                arrays.push(Arc::new(builder.finish()));
            }
            ColumnKind::Str | ColumnKind::Json => {
                let mut builder = StringBuilder::with_capacity(row_count, 0);
                for row in rows.iter() {
                    let value = row
                        .cast::<PyDict>()
                        .expect("checked")
                        .get_item(column)?
                        .expect("checked above");
                    if value.is_none() {
                        builder.append_null();
                    } else if kind == ColumnKind::Str {
                        builder.append_value(value.extract::<String>().expect("classified"));
                    } else {
                        let json = py
                            .import("json")?
                            .call_method1("dumps", (value,))?
                            .extract::<String>()?;
                        builder.append_value(json);
                    }
                }
                arrays.push(Arc::new(builder.finish()));
            }
        }
    }
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays).map_err(arrow_err)
}

// ---------------------------------------------------------------------------
// Meta-column projection
// ---------------------------------------------------------------------------

/// Project away the engine's internal `__meta_*` columns. Clones column
/// `Arc`s (zero-copy); passes the batch through unchanged when there is
/// nothing to strip.
pub(crate) fn strip_meta(batch: &MessageBatch) -> Result<MessageBatch, Error> {
    let record_batch = batch.record_batch();
    let keep: Vec<usize> = record_batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !field.name().starts_with(META_PREFIX))
        .map(|(index, _)| index)
        .collect();
    if keep.len() == record_batch.num_columns() {
        return Ok(batch.clone());
    }
    let fields: Vec<Arc<Field>> = keep
        .iter()
        .map(|&index| record_batch.schema().field(index).clone())
        .collect::<Vec<_>>()
        .into_iter()
        .map(Arc::new)
        .collect();
    let arrays: Vec<Arc<dyn arrow_array::Array>> = keep
        .iter()
        .map(|&index| record_batch.column(index).clone())
        .collect();
    // A valid batch may contain only metadata columns. Arrow needs the
    // explicit row count when the default projection leaves zero columns.
    let projected = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(record_batch.num_rows())),
    )
    .map_err(|e| Error::Process(format!("__meta_ projection failed: {e}")))?;
    let mut result = MessageBatch::new_arrow(projected);
    result.set_input_name(batch.get_input_name());
    Ok(result)
}

#[cfg(test)]
mod projection_tests {
    use super::*;

    #[test]
    fn metadata_only_projection_preserves_rows() {
        let source = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "__meta_offset",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let result = strip_meta(&MessageBatch::new_arrow(source)).unwrap();
        assert_eq!(result.record_batch().num_columns(), 0);
        assert_eq!(result.record_batch().num_rows(), 3);
    }
}

// ---------------------------------------------------------------------------
// Underscore-private test/inspection hooks (pytest surface for this module;
// the public Pipeline API composes these internally from tasks 5/6).
// ---------------------------------------------------------------------------

/// Build a batch from flat `list[dict]` (meta-stripped) - test hook.
#[pyfunction]
#[pyo3(name = "_dicts_to_batch")]
pub(crate) fn py_dicts_to_batch(
    py: Python<'_>,
    rows: &Bound<'_, PyList>,
) -> PyResult<PyArrowBatch> {
    let batch = batch_from_dicts(py, rows)?;
    let stripped = strip_meta(&MessageBatch::new_arrow(batch))
        .map_err(|error| crate::errors::raise(&error))?;
    Ok(PyArrowBatch::from_message(&stripped))
}

/// Import a batch from a `(schema_capsule, array_capsule)` pair - test hook.
#[pyfunction]
#[pyo3(name = "_capsules_to_batch")]
pub(crate) fn py_capsules_to_batch(
    schema_capsule: &Bound<'_, PyAny>,
    array_capsule: &Bound<'_, PyAny>,
) -> PyResult<PyArrowBatch> {
    Ok(PyArrowBatch::from_record_batch(batch_from_capsules(
        schema_capsule,
        array_capsule,
    )?))
}

/// Re-export a batch's capsules - used by the round-trip tests.
#[pyfunction]
#[pyo3(name = "_batch_capsules")]
pub(crate) fn py_batch_capsules<'py>(
    py: Python<'py>,
    batch: &PyArrowBatch,
) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
    PyArrowBatch::__arrow_c_array__(batch, py, &pyo3::types::PyTuple::empty(py), None)
}

// ---------------------------------------------------------------------------
// Item conversion (shared by `py_iter` source and `py_udf` processor)
// ---------------------------------------------------------------------------

/// Import a RecordBatch from a stream capsule (an object's
/// `__arrow_c_stream__()` return value). The capsule may be owned by the
/// producer; we move the FFI stream out the same way as the array path.
pub(crate) fn batch_from_stream_capsule(
    stream_capsule: &Bound<'_, PyAny>,
) -> PyResult<RecordBatch> {
    let cap = stream_capsule.cast::<PyCapsule>().map_err(|_| {
        PyValueError::new_err("expected a stream PyCapsule from __arrow_c_stream__")
    })?;
    let name = cap
        .name()
        .map_err(arrow_err)?
        .map(|name| unsafe { name.as_cstr() }.to_string_lossy().to_string());
    match name {
        Some(name) if name.starts_with("arrow_") => {}
        _ => {
            return Err(PyValueError::new_err(
                "stream capsule must be named 'arrow_*' per the Arrow PyCapsule Interface",
            ))
        }
    }
    let ptr = cap
        .pointer_checked(Some(CString::new(STREAM_CAPSULE_NAME).unwrap().as_c_str()))
        .map_err(arrow_err)?
        .as_ptr() as *mut FFI_ArrowArrayStream;
    if ptr.is_null() {
        return Err(arrow_err("stream capsule pointer is null"));
    }
    // Take ownership; the producer capsule's destructor then sees the
    // moved-out (empty) stream.
    let ffi_stream = unsafe { FFI_ArrowArrayStream::from_raw(ptr) };
    let reader = ArrowArrayStreamReader::try_new(ffi_stream).map_err(arrow_err)?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.map_err(arrow_err)?);
    }
    match batches.len() {
        // A single-item conversion must yield one batch; multi-batch streams
        // arrive through `from_iter` item-by-item, so a longer stream
        // indicates a producer yielding concatenated batches per item.
        1 => Ok(batches.pop().expect("checked single batch")),
        0 => Err(arrow_err("stream produced no batches")),
        count => Err(arrow_err(format!(
            "expected one batch from the stream capsule, got {count}"
        ))),
    }
}

/// Convert ONE Python object into a RecordBatch: capsule-protocol objects
/// (pyarrow / SDK batches) go through their stream/array interface; dicts
/// become single-row batches; lists of dicts become multi-row batches.
pub(crate) fn convert_item(py: Python<'_>, item: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    if item.cast::<PyDict>().is_ok() {
        let list = PyList::new(py, [item])?;
        return batch_from_dicts(py, &list);
    }
    if item.cast::<PyList>().is_ok() || item.cast::<pyo3::types::PyTuple>().is_ok() {
        let list = match item.cast::<PyList>() {
            Ok(list) => list.clone(),
            Err(_) => {
                let tuple = item.cast::<pyo3::types::PyTuple>().expect("checked");
                let elements: Vec<Bound<'_, PyAny>> = tuple
                    .iter()
                    .map(|element| element.clone().into_any())
                    .collect();
                PyList::new(py, elements)?
            }
        };
        return batch_from_dicts(py, &list);
    }
    if item.cast::<PyArrowBatch>().is_ok() {
        let wrapper = item.cast::<PyArrowBatch>().expect("checked").borrow();
        return Ok(wrapper.batch().clone());
    }
    if item.call_method0("__arrow_c_stream__").is_ok() {
        let capsule = item.call_method0("__arrow_c_stream__")?;
        return batch_from_stream_capsule(&capsule);
    }
    if item.call_method0("__arrow_c_array__").is_ok() {
        let pair = item.call_method0("__arrow_c_array__")?;
        let tuple = pair.cast::<pyo3::types::PyTuple>().map_err(|_| {
            PyValueError::new_err("__arrow_c_array__ must return a (schema, array) tuple")
        })?;
        let (schema, array) = (tuple.get_item(0)?, tuple.get_item(1)?);
        return batch_from_capsules(&schema, &array);
    }
    Err(PyValueError::new_err(format!(
        "unsupported iterator item type: {} (expected Arrow PyCapsule objects, dicts, or lists of dicts)",
        item.get_type().name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default()
    )))
}
