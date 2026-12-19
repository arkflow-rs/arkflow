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

//! A bounded inner equijoin over two explicit aliases of the current
//! batch. Size and work limits are checked *before* building output pairs.
use super::{
    aggregate::{key, Key},
    identifier, ArrowError, DataType, Keyword, Parser, Projection, RecordBatch, Schema, Token,
};
use datafusion::arrow::{
    array::{Array, AsArray, UInt32Array},
    compute::take,
};
use std::{collections::BTreeMap, sync::Arc};

pub(super) struct SelfJoin {
    left: String,
    left_key: String,
    right_key: String,
}

fn limit() -> ArrowError {
    ArrowError::ComputeError(
        "sql: self join exceeds 1024 input rows, 10000 result pairs or 8 MiB".into(),
    )
}

fn qualified(parser: &mut Parser<'_>, side: &str) -> Option<String> {
    if identifier(parser)? != side {
        return None;
    }
    parser.expect_token(&Token::Period).ok()?;
    identifier(parser)
}

impl SelfJoin {
    pub(super) fn parse(
        parser: &mut Parser<'_>,
        table: &str,
        columns: &[Projection],
    ) -> Option<Self> {
        let left = identifier(parser)?;
        let _ = parser.parse_keyword(Keyword::INNER);
        parser.expect_keyword(Keyword::JOIN).ok()?;
        if identifier(parser)? != table.to_ascii_lowercase() {
            return None;
        }
        parser.expect_keyword(Keyword::AS).ok()?;
        let right = identifier(parser)?;
        if left == right
            || columns.is_empty()
            || columns.len() > 16
            || columns.iter().any(|column| {
                column.aggregate.is_some()
                    || !matches!(&column.qualifier,Some(q) if q == &left || q == &right)
            })
        {
            return None;
        }
        parser.expect_keyword(Keyword::ON).ok()?;
        let left_key = qualified(parser, &left)?;
        parser.expect_token(&Token::Eq).ok()?;
        let right_key = qualified(parser, &right)?;
        Some(Self {
            left,
            left_key,
            right_key,
        })
    }

    pub(super) fn run(
        &self,
        batch: &RecordBatch,
        columns: &[Projection],
    ) -> Result<RecordBatch, ArrowError> {
        let rows = batch.num_rows();
        let bytes = crate::execute::MAX_PAYLOAD_BYTES as usize;
        if rows > 1024 || batch.get_array_memory_size() > bytes {
            return Err(limit());
        }
        let schema = batch.schema();
        let lhs = batch.column(schema.index_of(&self.left_key)?);
        let rhs = batch.column(schema.index_of(&self.right_key)?);
        if lhs.data_type() != rhs.data_type() {
            return Err(ArrowError::ComputeError(
                "sql: join key types must match".into(),
            ));
        }
        let mut right: BTreeMap<Key<'_>, Vec<u32>> = BTreeMap::new();
        for row in 0..rows {
            let v = key(rhs.as_ref(), row)?;
            if v != Key::Null {
                right.entry(v).or_default().push(row as u32);
            }
        }
        // Keep only one slice reference per input row. Count all duplicate
        // matches up front; a many-to-many join can expand quadratically.
        let mut matches = Vec::with_capacity(rows);
        let mut pairs = 0usize;
        for row in 0..rows {
            if let Some(group) = right.get(&key(lhs.as_ref(), row)?) {
                pairs = pairs.saturating_add(group.len());
                if pairs > crate::execute::MAX_INPUT_ROWS {
                    return Err(limit());
                }
                matches.push((row as u32, group));
            }
        }
        // Conservative per-pair bound: include validity, offsets, both
        // index vectors, and the widest projected UTF-8 value.
        let mut width = 8usize;
        for col in columns {
            let array = batch.column(schema.index_of(&col.name)?);
            width = width.saturating_add(match array.data_type() {
                DataType::Utf8 => {
                    array
                        .as_string::<i32>()
                        .iter()
                        .flatten()
                        .map(str::len)
                        .max()
                        .unwrap_or(0)
                        + 8
                }
                DataType::Int64 | DataType::Float64 | DataType::Boolean => 9,
                _ => {
                    return Err(ArrowError::ComputeError(
                        "sql: unsupported self-join projection type".into(),
                    ))
                }
            });
        }
        if width.saturating_mul(pairs) > bytes {
            return Err(limit());
        }
        let mut a = Vec::with_capacity(pairs);
        let mut b = Vec::with_capacity(pairs);
        for (left, group) in matches {
            a.extend(std::iter::repeat_n(left, group.len()));
            b.extend_from_slice(group);
        }
        let (a, b) = (UInt32Array::from(a), UInt32Array::from(b));
        let mut arrays = Vec::new();
        let mut fields = Vec::new();
        for col in columns {
            let i = schema.index_of(&col.name)?;
            let indices = if col.qualifier.as_ref() == Some(&self.left) {
                &a
            } else {
                &b
            };
            arrays.push(take(batch.column(i).as_ref(), indices, None)?);
            fields.push(schema.field(i).clone().with_name(&col.alias));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::Select;
    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;

    #[test]
    fn duplicate_join_keys_and_wide_columns_are_bounded_before_take() {
        let plan = Select::compile(Some(
            &json!({"query":"SELECT a.label FROM flow AS a JOIN flow AS b ON a.k = b.k"}),
        ))
        .unwrap();
        for (n, width) in [(101, 1), (100, 1024), (1025, 1)] {
            let input = RecordBatch::try_from_iter([
                ("k", Arc::new(Int64Array::from(vec![1; n])) as ArrayRef),
                (
                    "label",
                    Arc::new(StringArray::from(vec!["x".repeat(width); n])) as ArrayRef,
                ),
            ])
            .unwrap();
            assert!(plan
                .run(&input)
                .unwrap_err()
                .to_string()
                .contains("exceeds"));
        }
    }
}
