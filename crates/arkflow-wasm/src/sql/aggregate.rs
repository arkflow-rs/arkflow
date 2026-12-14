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

//! Batch-local SQL aggregates. No accumulator crosses a native delivery.
//! Form a bounded set of row indices, then let Arrow kernels handle nulls,
//! checked integer sums, type conversion and reductions.
use super::{ArrowError, DataType, Projection, RecordBatch, Schema};
use datafusion::arrow::{
    array::{Array, ArrayRef, AsArray, Float64Array, Int64Array, UInt32Array},
    compute::{cast, max, min, sum_checked, take},
    datatypes::Field,
};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Aggregate {
    Count,
    Min,
    Max,
    Sum,
    Avg,
}

impl Aggregate {
    pub(super) fn parse(name: &str) -> Option<Self> {
        match name {
            "count" => Some(Self::Count),
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "sum" => Some(Self::Sum),
            "avg" => Some(Self::Avg),
            _ => None,
        }
    }
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
pub(super) enum Key<'a> {
    Null,
    Text(&'a str),
    Integer(i64),
    Boolean(bool),
}

pub(super) fn key(column: &dyn Array, row: usize) -> Result<Key<'_>, ArrowError> {
    if column.is_null(row) || column.data_type() == &DataType::Null {
        return Ok(Key::Null);
    }
    Ok(match column.data_type() {
        DataType::Int64 => Key::Integer(
            column
                .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                .value(row),
        ),
        DataType::Utf8 => Key::Text(column.as_string::<i32>().value(row)),
        DataType::Boolean => Key::Boolean(column.as_boolean().value(row)),
        _ => {
            return Err(ArrowError::ComputeError(
                "sql: grouping and join keys must be Int64, Utf8 or Boolean".into(),
            ))
        }
    })
}

fn group_rows(batch: &RecordBatch, group_by: Option<&str>) -> Result<Vec<UInt32Array>, ArrowError> {
    if batch.num_rows() > crate::execute::MAX_INPUT_ROWS
        || batch.get_array_memory_size() > crate::execute::MAX_PAYLOAD_BYTES as usize
    {
        return Err(ArrowError::ComputeError(
            "sql: aggregation exceeds the in-flight batch budget".into(),
        ));
    }
    let Some(group_by) = group_by else {
        return Ok(vec![UInt32Array::from_iter_values(
            0..batch.num_rows() as u32,
        )]);
    };
    let keys = batch.column(batch.schema().index_of(group_by)?);
    let mut indices = BTreeMap::new();
    let mut groups: Vec<Vec<u32>> = Vec::new();
    for row in 0..batch.num_rows() {
        let group = indices.entry(key(keys.as_ref(), row)?).or_insert_with(|| {
            groups.push(vec![]);
            groups.len() - 1
        });
        groups[*group].push(row as u32);
    }
    Ok(groups.into_iter().map(UInt32Array::from).collect())
}

fn reduce(
    function: Aggregate,
    col: &ArrayRef,
    groups: &[UInt32Array],
) -> Result<ArrayRef, ArrowError> {
    if function == Aggregate::Count {
        return Ok(Arc::new(Int64Array::from_iter_values(groups.iter().map(
            |g| {
                g.values()
                    .iter()
                    .filter(|&&row| {
                        col.is_valid(row as usize) && col.data_type() != &DataType::Null
                    })
                    .count() as i64
            },
        ))));
    }
    // Averaging Int64 uses floating-point accumulation, as in DataFusion.
    let column = match (function, col.data_type()) {
        (Aggregate::Avg, DataType::Int64) => cast(col, &DataType::Float64)?,
        (_, DataType::Float64 | DataType::Int64) => Arc::clone(col),
        _ => {
            return Err(ArrowError::ComputeError(
                "sql: numeric aggregates require Int64 or Float64 columns".into(),
            ))
        }
    };
    macro_rules! reduce_numeric {
        ($array:ty, $native:ty) => {{
            let values = groups
                .iter()
                .map(|group| {
                    let selected = take(column.as_ref(), group, None)?;
                    let values = selected.as_any().downcast_ref::<$array>().ok_or_else(|| {
                        ArrowError::ComputeError("sql: unexpected aggregate input type".into())
                    })?;
                    Ok(match function {
                        Aggregate::Min => min(values),
                        Aggregate::Max => max(values),
                        Aggregate::Sum => sum_checked(values)?,
                        Aggregate::Avg => sum_checked(values)?
                            .map(|total| total / ((values.len() - values.null_count()) as $native)),
                        Aggregate::Count => unreachable!("count uses the validity bitmap"),
                    })
                })
                .collect::<Result<Vec<_>, ArrowError>>()?;
            Ok(Arc::new(<$array>::from(values)) as ArrayRef)
        }};
    }
    if column.data_type() == &DataType::Int64 {
        reduce_numeric!(Int64Array, i64)
    } else {
        reduce_numeric!(Float64Array, f64)
    }
}

pub(super) fn run(
    batch: &RecordBatch,
    columns: &[Projection],
    group_by: Option<&str>,
) -> Result<RecordBatch, ArrowError> {
    let groups = group_rows(batch, group_by)?;
    let heads = UInt32Array::from_iter_values(
        groups
            .iter()
            .filter(|rows| !rows.is_empty())
            .map(|rows| rows.value(0)),
    );
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    for projected in columns {
        let array: ArrayRef =
            if projected.aggregate == Some(Aggregate::Count) && projected.name == "*" {
                Arc::new(Int64Array::from_iter_values(
                    groups.iter().map(|g| g.len() as i64),
                ))
            } else {
                let col = batch.column(batch.schema().index_of(&projected.name)?);
                match projected.aggregate {
                    Some(function) => reduce(function, col, &groups)?,
                    None => take(col.as_ref(), &heads, None)?,
                }
            };
        fields.push(Field::new(
            &projected.alias,
            array.data_type().clone(),
            match projected.aggregate {
                None => batch
                    .schema()
                    .field_with_name(&projected.name)?
                    .is_nullable(),
                Some(Aggregate::Count) => false,
                Some(_) => true,
            },
        ));
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
}
