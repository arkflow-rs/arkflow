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
use datafusion::arrow::record_batch::RecordBatchOptions;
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
        ensure_unique_column_names(batches[0].schema_ref())?;
        return Ok(batches[0].clone());
    }

    let (schema, projected) = normalize_to_union(batches)?;
    concat_batches(&schema, &projected).map_err(|e| Error::Process(format!("batch merge: {}", e)))
}

/// Arrow permits duplicate field names; a by-name projection would silently pick one.
fn ensure_unique_column_names(schema: &Schema) -> Result<(), Error> {
    let mut seen = std::collections::HashSet::new();
    for field in schema.fields() {
        let name = field.name();
        if !seen.insert(name) {
            return Err(Error::Process(format!(
                "batch merge: a batch has duplicate column `{name}`; merging by name would \
                 silently drop one of them"
            )));
        }
    }
    Ok(())
}

/// Project each batch onto the union schema (first-seen column order,
/// missing columns null-filled) WITHOUT concatenating, returning the union
/// schema and the projected batches so a caller can reassemble rows in a
/// custom order (schema-registry message-order interleaving). A column name
/// carrying two different types is an error rather than a guessed cast.
pub fn normalize_to_union(
    batches: &[RecordBatch],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), Error> {
    // When there is nothing to reconcile, preserve metadata and nullability.
    // The result must not change schema just because rows span several batches.
    if let Some(first) = batches.first() {
        let schema = first.schema_ref();
        if batches[1..].iter().all(|b| b.schema_ref() == schema) {
            ensure_unique_column_names(schema)?;
            return Ok((Arc::clone(schema), batches.to_vec()));
        }
    }
    // Count presence as well as tracking declared nullability: only missing
    // fields need widening for null-filled projections.
    let mut fields: Vec<(Field, usize)> = Vec::new();
    let mut positions: HashMap<String, usize> = HashMap::new();
    for batch in batches {
        ensure_unique_column_names(batch.schema_ref())?;
        for field in batch.schema().fields() {
            match positions.get(field.name()) {
                None => {
                    positions.insert(field.name().to_string(), fields.len());
                    fields.push((field.as_ref().clone(), 1));
                }
                Some(&i) => {
                    let (existing, present) = &mut fields[i];
                    if existing.data_type() != field.data_type() {
                        return Err(Error::Process(format!(
                            "batch merge: column `{}` has conflicting types: {} vs {}",
                            field.name(),
                            existing.data_type(),
                            field.data_type()
                        )));
                    }
                    // A column nullable in some batches must stay nullable in the union.
                    if field.is_nullable() && !existing.is_nullable() {
                        *existing = existing.clone().with_nullable(true);
                    }
                    *present += 1;
                }
            }
        }
    }

    let fields = fields
        .into_iter()
        .map(|(field, present)| {
            if present < batches.len() {
                field.with_nullable(true)
            } else {
                field
            }
        })
        .collect::<Vec<_>>();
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
    // A zero-column projection still has rows; Arrow cannot infer them from arrays.
    RecordBatch::try_new_with_options(
        Arc::new(schema.clone()),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| Error::Process(format!("batch merge: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::DataType;

    #[test]
    fn batching_does_not_rewrite_identical_schemas() {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("id", DataType::Int64, false)],
            HashMap::from([("unit".into(), "orders".into())]),
        ));
        let batch = |id| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![id]))])
                .unwrap()
        };
        let merged = normalize_and_concat(&[batch(1_i64), batch(2_i64)]).unwrap();
        assert_eq!(merged.schema(), schema);
        assert_eq!(merged.num_rows(), 2);
    }

    #[test]
    fn schema_union_only_widens_fields_that_can_be_missing_or_null() {
        let batch = |fields: &[(&str, bool)]| {
            let schema = Arc::new(Schema::new(
                fields
                    .iter()
                    .map(|(name, nullable)| Field::new(*name, DataType::Int64, *nullable))
                    .collect::<Vec<_>>(),
            ));
            let columns = fields
                .iter()
                .map(|_| Arc::new(Int64Array::from(vec![7])) as ArrayRef)
                .collect();
            RecordBatch::try_new(schema, columns).unwrap()
        };
        // Differences in order or optional fields must not weaken the ID contract.
        let a = batch(&[("id", false), ("score", false), ("old", false)]);
        let b = batch(&[("new", false), ("score", true), ("id", false)]);
        for batches in [[a.clone(), b.clone()], [b, a]] {
            let merged = normalize_and_concat(&batches).unwrap();
            assert_eq!(merged.num_rows(), 2);
            let schema = merged.schema();
            assert!(!schema.field_with_name("id").unwrap().is_nullable());
            for optional in ["score", "old", "new"] {
                assert!(
                    schema.field_with_name(optional).unwrap().is_nullable(),
                    "{optional}"
                );
            }
        }
    }

    #[test]
    fn projecting_zero_column_batches_keeps_their_rows() {
        let batch = |source: &str, rows| {
            let schema = Schema::new_with_metadata(
                Vec::<Field>::new(),
                HashMap::from([("source".into(), source.to_string())]),
            );
            RecordBatch::try_new_with_options(
                Arc::new(schema),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
            .unwrap()
        };
        let merged = normalize_and_concat(&[batch("first", 2), batch("second", 3)]).unwrap();
        assert_eq!(merged.num_rows(), 5);
        assert_eq!(merged.num_columns(), 0);
    }

    #[test]
    fn identical_schemas_with_duplicate_columns_are_still_rejected() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false);
            2
        ]));
        let batch = RecordBatch::new_empty(schema);
        assert!(matches!(
            normalize_and_concat(&[batch.clone(), batch]),
            Err(Error::Process(msg)) if msg.contains("duplicate column `id`")
        ));
    }

    #[test]
    fn different_schemas_still_fill_missing_columns_with_nulls() {
        let batch = |name: &str, value: i64| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)])),
                vec![Arc::new(Int64Array::from(vec![value]))],
            )
            .unwrap()
        };
        let merged = normalize_and_concat(&[batch("id", 7), batch("amount", 15)]).unwrap();
        assert_eq!(merged.num_rows(), 2);
        assert_eq!(merged.schema().fields().len(), 2);
        let values = |i| {
            merged
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(values(0), vec![Some(7), None]);
        assert_eq!(values(1), vec![None, Some(15)]);
    }
}
