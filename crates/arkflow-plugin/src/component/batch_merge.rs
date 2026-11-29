//! Schema-union merge for record batches coming from different sources.
//! The implementation moved to `arkflow_core::batch_merge` so the engine's
//! codec wrapper can reuse it; this module keeps the plugin-internal call
//! sites and their tests on the same behavior.

use arkflow_core::Error;
use datafusion::arrow::array::RecordBatch;

#[cfg(test)]
use datafusion::arrow::array::ArrayRef;
#[cfg(test)]
use datafusion::arrow::datatypes::Field;
#[cfg(test)]
use std::sync::Arc;

pub(crate) fn normalize_and_concat(batches: &[RecordBatch]) -> Result<RecordBatch, Error> {
    arkflow_core::batch_merge::normalize_and_concat(batches)
}

pub(crate) fn normalize_to_union(
    batches: &[RecordBatch],
) -> Result<(std::sync::Arc<Schema>, Vec<RecordBatch>), Error> {
    arkflow_core::batch_merge::normalize_to_union(batches)
}

use datafusion::arrow::datatypes::Schema;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::DataType;

    fn batch(schema_fields: Vec<Field>, columns: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_new(Arc::new(Schema::new(schema_fields)), columns).unwrap()
    }

    fn utf8(name: &str, vals: Vec<Option<&str>>) -> (Field, ArrayRef) {
        (
            Field::new(name, DataType::Utf8, true),
            Arc::new(StringArray::from(vals)),
        )
    }

    fn i64(name: &str, vals: Vec<Option<i64>>) -> (Field, ArrayRef) {
        (
            Field::new(name, DataType::Int64, true),
            Arc::new(Int64Array::from(vals)),
        )
    }

    #[test]
    fn same_schema_passes_through_concat() {
        let (fa, ca) = utf8("id", vec![Some("a")]);
        let (fb, cb) = utf8("v", vec![Some("1")]);
        let b1 = batch(vec![fa, fb], vec![ca, cb]);
        let (fa2, ca2) = utf8("id", vec![Some("b")]);
        let (fb2, cb2) = utf8("v", vec![None]);
        let b2 = batch(vec![fa2, fb2], vec![ca2, cb2]);

        let merged = normalize_and_concat(&[b1, b2]).unwrap();
        assert_eq!(merged.num_rows(), 2);
        assert_eq!(merged.num_columns(), 2);
    }

    #[test]
    fn missing_column_is_null_filled() {
        let (fa, ca) = utf8("id", vec![Some("a")]);
        let (fb, cb) = i64("extra", vec![Some(1)]);
        let b1 = batch(vec![fa, fb], vec![ca, cb]);
        let (fa2, ca2) = utf8("id", vec![Some("b")]);
        let b2 = batch(vec![fa2], vec![ca2]);

        let merged = normalize_and_concat(&[b1, b2]).unwrap();
        assert_eq!(merged.num_columns(), 2);
        let extra = merged
            .column(merged.schema().index_of("extra").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(extra.value(0), 1);
        assert!(extra.is_null(1));
        // the union column must be nullable even though batch 1 declared it non-null
        assert!(merged
            .schema()
            .field(merged.schema().index_of("extra").unwrap())
            .is_nullable());
    }

    #[test]
    fn conflicting_types_error_names_column_and_types() {
        let (fa, ca) = utf8("id", vec![Some("a")]);
        let b1 = batch(vec![fa], vec![ca]);
        let (fb, cb) = i64("id", vec![Some(1)]);
        let b2 = batch(vec![fb], vec![cb]);

        let err = normalize_and_concat(&[b1, b2]).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("`id`"),
            "message should name the column: {msg}"
        );
        assert!(
            msg.contains("Utf8") && msg.contains("Int64"),
            "message should name both types: {msg}"
        );
    }

    #[test]
    fn duplicate_columns_within_one_batch_are_rejected() {
        let (fa, ca) = utf8("id", vec![Some("a")]);
        let (fb, cb) = utf8("id", vec![Some("shadowed")]);
        let duplicated = batch(vec![fa, fb], vec![ca, cb]);

        let err = normalize_and_concat(&[duplicated]).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("duplicate column `id`"), "{msg}");
    }

    #[test]
    fn empty_input_errors() {
        assert!(normalize_and_concat(&[]).is_err());
    }

    #[test]
    fn single_batch_returns_clone() {
        let (fa, ca) = utf8("id", vec![Some("a")]);
        let b1 = batch(vec![fa], vec![ca]);
        let merged = normalize_and_concat(std::slice::from_ref(&b1)).unwrap();
        assert_eq!(merged, b1);
    }
}
