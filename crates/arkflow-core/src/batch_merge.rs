//! Schema-union merge for record batches coming from different sources
//! (schema-registry multi-version decoding, window buffers fanning in
//! heterogeneous inputs, isolated codec decoding). Batches are projected
//! onto the field-name union schema — missing columns are null-filled —
//! and then concatenated. A column name carrying two different types is
//! an error rather than a guessed cast.

use crate::Error;
use datafusion::arrow::array::{new_null_array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{Field, Schema};
use std::collections::HashMap;
use std::sync::Arc;

/// Project each batch onto the union schema (first-seen column order,
/// missing columns null-filled) and concatenate.
pub fn normalize_and_concat(batches: &[RecordBatch]) -> Result<RecordBatch, Error> {
    if batches.is_empty() {
        return Err(Error::Process(
            "batch merge: no batches to merge".to_string(),
        ));
    }
    if batches.len() == 1 {
        // Even without a merge, a duplicate column name makes every later
        // by-name lookup resolve to the first copy — the same stale-value
        // failure the multi-batch path rejects.
        if let Some(name) = duplicate_column_name(batches[0].schema().as_ref()) {
            return Err(Error::Process(format!(
                "batch merge: a batch has duplicate column `{name}`; merging by name would \
                 silently drop one of them"
            )));
        }
        return Ok(batches[0].clone());
    }

    let (schema, projected) = normalize_to_union(batches)?;
    concat_batches(&schema, &projected).map_err(|e| Error::Process(format!("batch merge: {}", e)))
}

/// First column name that appears more than once in `schema`. Arrow permits
/// duplicate field names; a by-name projection would silently pick one.
fn duplicate_column_name(schema: &Schema) -> Option<String> {
    let mut seen = std::collections::HashSet::new();
    schema
        .fields()
        .iter()
        .map(|field| field.name())
        .find(|name| !seen.insert(*name))
        .cloned()
}

/// Project each batch onto the union schema (first-seen column order,
/// missing columns null-filled) WITHOUT concatenating, returning the union
/// schema and the projected batches so a caller can reassemble rows in a
/// custom order (schema-registry message-order interleaving). A column name
/// carrying two different types is an error rather than a guessed cast.
pub fn normalize_to_union(
    batches: &[RecordBatch],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), Error> {
    let mut fields: Vec<Field> = Vec::new();
    let mut positions: HashMap<String, usize> = HashMap::new();
    for batch in batches {
        if let Some(name) = duplicate_column_name(batch.schema().as_ref()) {
            return Err(Error::Process(format!(
                "batch merge: a batch has duplicate column `{name}`; merging by name would \
                 silently drop one of them"
            )));
        }
        for field in batch.schema().fields() {
            match positions.get(field.name()) {
                None => {
                    positions.insert(field.name().to_string(), fields.len());
                    fields.push(field.as_ref().clone().with_nullable(true));
                }
                Some(&i) => {
                    let existing = &fields[i];
                    if existing.data_type() != field.data_type() {
                        return Err(Error::Process(format!(
                            "batch merge: column `{}` has conflicting types: {} vs {}",
                            field.name(),
                            existing.data_type(),
                            field.data_type()
                        )));
                    }
                    // A column nullable in some batches must stay nullable in the union.
                    if !existing.is_nullable() {
                        fields[i] = existing.clone().with_nullable(true);
                    }
                }
            }
        }
    }

    let schema = Arc::new(Schema::new(fields));
    let mut projected: Vec<RecordBatch> = Vec::with_capacity(batches.len());
    for batch in batches {
        projected.push(project_to_schema(batch, &schema)?);
    }
    Ok((schema, projected))
}

/// Rebuild `batch` with exactly `schema`'s columns: existing columns pass
/// through (type equality was already checked), absent columns become
/// null arrays.
fn project_to_schema(batch: &RecordBatch, schema: &Schema) -> Result<RecordBatch, Error> {
    if batch.schema().as_ref() == schema {
        return Ok(batch.clone());
    }
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        match batch.schema().index_of(field.name()) {
            Ok(i) => columns.push(batch.column(i).clone()),
            Err(_) => columns.push(new_null_array(field.data_type(), batch.num_rows())),
        }
    }
    RecordBatch::try_new(Arc::new(schema.clone()), columns)
        .map_err(|e| Error::Process(format!("batch merge: {e}")))
}
