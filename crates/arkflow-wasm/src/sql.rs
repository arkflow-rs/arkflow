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

//! A bounded, single-batch SQL physical plan. Use the *same* sqlparser
//! lexer/parser primitives and Arrow compute kernels as DataFusion, not
//! string matching or a JS query evaluator. The general SessionContext
//! planner, file providers, UDFs and async executor stay in native ArkFlow.
//! A query is admitted only after the entire token stream is consumed.

mod aggregate;
mod join;

use aggregate::Aggregate;
use std::sync::Arc;

use arkflow_core::{processor::Processor, Error, MessageBatch, MessageBatchRef, ProcessResult};
use datafusion::arrow::{
    array::{BooleanArray, Datum, Float64Array, Int64Array, StringArray},
    compute::{cast, filter_record_batch, is_not_null, is_null, kernels::cmp},
    datatypes::{DataType, Schema},
    error::ArrowError,
    record_batch::RecordBatch,
};
use datafusion::sql::sqlparser::{
    ast::Value, dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token,
};

const LIMIT: &str = "sql: replay supports batch-local SELECT, simple WHERE, numeric aggregates, one grouping column, and qualified same-batch equijoins. Use native ArkFlow for other queries.";

struct Projection {
    qualifier: Option<String>,
    name: String,
    alias: String,
    aggregate: Option<Aggregate>,
}

pub(crate) struct Select {
    columns: Vec<Projection>,
    group_by: Option<String>,
    join: Option<join::SelfJoin>,
    filter: Option<(String, Predicate)>,
}

enum Predicate {
    Null(bool),
    Compare(Token, Value),
}

fn identifier(parser: &mut Parser<'_>) -> Option<String> {
    if !matches!(parser.peek_token().token, Token::Word(_)) {
        return None;
    }
    let id = parser.parse_identifier().ok()?;
    match id.quote_style {
        Some('"') => Some(id.value),
        None => Some(id.value.to_ascii_lowercase()),
        _ => None,
    }
}

impl Select {
    pub(crate) fn compile(config: Option<&serde_json::Value>) -> Result<Self, String> {
        config.and_then(Self::parse).ok_or_else(|| LIMIT.to_owned())
    }

    fn parse(config: &serde_json::Value) -> Option<Self> {
        let query = config.get("query")?.as_str()?;
        if query.len() > 4096 || !config["temporary_list"].is_null() {
            return None;
        }
        let table = if config["table_name"].is_null() {
            "flow"
        } else {
            config["table_name"].as_str()?
        };
        let mut parser = Parser::new(&GenericDialect).try_with_sql(query).ok()?;
        parser.expect_keyword(Keyword::SELECT).ok()?;
        if parser.peek_keyword(Keyword::DISTINCT) || parser.peek_keyword(Keyword::ALL) {
            return None;
        }
        let mut columns = Vec::new();
        if !parser.consume_token(&Token::Mul) {
            loop {
                let quoted =
                    matches!(parser.peek_token().token, Token::Word(w) if w.quote_style.is_some());
                let mut first = identifier(&mut parser)?;
                let qualifier = if parser.consume_token(&Token::Period) {
                    let col = identifier(&mut parser)?;
                    Some(std::mem::replace(&mut first, col))
                } else {
                    None
                };
                let (name, aggregate, default_alias) = if !quoted
                    && parser.consume_token(&Token::LParen)
                {
                    if qualifier.is_some() {
                        return None;
                    }
                    let func = Aggregate::parse(&first)?;
                    let name = if func == Aggregate::Count && parser.consume_token(&Token::Mul) {
                        "*".to_owned()
                    } else {
                        let column = identifier(&mut parser)?;
                        if column == "*" {
                            return None;
                        }
                        column
                    };
                    parser.expect_token(&Token::RParen).ok()?;
                    let label = if name == "*" {
                        "count(*)".to_owned()
                    } else {
                        format!("{first}({table}.{name})")
                    };
                    (name, Some(func), label)
                } else {
                    (first.clone(), None, first)
                };
                let alias = if parser.parse_keyword(Keyword::AS) {
                    identifier(&mut parser)?
                } else {
                    default_alias
                };
                if columns.len() >= 64 || columns.iter().any(|col: &Projection| col.alias == alias)
                {
                    return None;
                }
                columns.push(Projection {
                    qualifier,
                    name,
                    alias,
                    aggregate,
                });
                if !parser.consume_token(&Token::Comma) {
                    break;
                }
            }
        }
        parser.expect_keyword(Keyword::FROM).ok()?;
        if identifier(&mut parser)? != table.to_ascii_lowercase() {
            return None;
        }
        // Two aliases refer to the same current Arrow batch. They are
        // never implicitly bound to multiple_inputs children or host tables.
        if parser.parse_keyword(Keyword::AS) {
            let join = join::SelfJoin::parse(&mut parser, table, &columns)?;
            let _ = parser.consume_token(&Token::SemiColon);
            parser.expect_token(&Token::EOF).ok()?;
            return Some(Self {
                columns,
                group_by: None,
                join: Some(join),
                filter: None,
            });
        }
        if columns.iter().any(|c| c.qualifier.is_some()) {
            return None;
        }
        let filter = if parser.parse_keyword(Keyword::WHERE) {
            let name = identifier(&mut parser)?;
            let predicate = if parser.parse_keyword(Keyword::IS) {
                let negated = parser.parse_keyword(Keyword::NOT);
                parser.expect_keyword(Keyword::NULL).ok()?;
                Predicate::Null(negated)
            } else {
                let op = parser.next_token().token;
                if !matches!(
                    op,
                    Token::Eq | Token::Neq | Token::Lt | Token::LtEq | Token::Gt | Token::GtEq
                ) {
                    return None;
                }
                let negative = parser.consume_token(&Token::Minus);
                let mut literal = parser.parse_value().ok()?.value;
                match &mut literal {
                    Value::Number(number, false) => {
                        if negative {
                            number.insert(0, '-');
                        }
                        if !number.parse::<f64>().ok()?.is_finite() {
                            return None;
                        }
                    }
                    Value::SingleQuotedString(_) | Value::Boolean(_) if !negative => {}
                    _ => return None,
                }
                Predicate::Compare(op, literal)
            };
            Some((name, predicate))
        } else {
            None
        };
        let group_by = if parser.parse_keyword(Keyword::GROUP) {
            parser.expect_keyword(Keyword::BY).ok()?;
            Some(identifier(&mut parser)?)
        } else {
            None
        };
        let aggregating = columns.iter().any(|col| col.aggregate.is_some());
        if group_by.is_some() && !aggregating {
            return None;
        }
        if aggregating
            && (columns.len() > 16
                || columns
                    .iter()
                    .any(|c| c.aggregate.is_none() && Some(&c.name) != group_by.as_ref()))
        {
            return None;
        }
        let _ = parser.consume_token(&Token::SemiColon);
        parser.expect_token(&Token::EOF).ok()?;
        Some(Self {
            columns,
            group_by,
            join: None,
            filter,
        })
    }

    fn run(&self, batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        if let Some(join) = &self.join {
            return join.run(batch, &self.columns);
        }
        let mut result = if let Some((column, predicate)) = &self.filter {
            let lhs = batch.column(batch.schema().index_of(column)?);
            let mask = match predicate {
                Predicate::Null(false) => is_null(lhs.as_ref())?,
                Predicate::Null(true) => is_not_null(lhs.as_ref())?,
                Predicate::Compare(_, _) if lhs.data_type() == &DataType::Null => {
                    BooleanArray::from(vec![false; batch.num_rows()])
                }
                Predicate::Compare(op, literal) => {
                    // Align numeric comparisons with DataFusion: comparing
                    // an integer column to a floating literal promotes it.
                    let promoted;
                    let lhs = if lhs.data_type() == &DataType::Int64
                        && matches!(literal, Value::Number(n, _) if n.contains(['.', 'e', 'E']))
                    {
                        promoted = cast(lhs, &DataType::Float64)?;
                        &promoted
                    } else {
                        lhs
                    };
                    let mismatch = || {
                        ArrowError::ComputeError(format!(
                            "sql: incompatible literal for {column} ({}) in browser replay",
                            lhs.data_type()
                        ))
                    };
                    let rhs: Box<dyn Datum> = match (lhs.data_type(), literal) {
                        (DataType::Int64, Value::Number(n, _)) => Box::new(Int64Array::new_scalar(
                            n.parse::<i64>().map_err(|_| mismatch())?,
                        )),
                        (DataType::Float64, Value::Number(n, _)) => Box::new(
                            Float64Array::new_scalar(n.parse::<f64>().map_err(|_| mismatch())?),
                        ),
                        (DataType::Utf8, Value::SingleQuotedString(s)) => {
                            Box::new(StringArray::new_scalar(s))
                        }
                        (DataType::Boolean, Value::Boolean(b)) => {
                            Box::new(BooleanArray::new_scalar(*b))
                        }
                        _ => return Err(mismatch()),
                    };
                    let compare = match op {
                        Token::Eq => cmp::eq,
                        Token::Neq => cmp::neq,
                        Token::Lt => cmp::lt,
                        Token::LtEq => cmp::lt_eq,
                        Token::Gt => cmp::gt,
                        Token::GtEq => cmp::gt_eq,
                        _ => return Err(mismatch()),
                    };
                    compare(lhs, rhs.as_ref())?
                }
            };
            filter_record_batch(batch, &mask)?
        } else {
            batch.clone()
        };
        if self.columns.iter().any(|col| col.aggregate.is_some()) {
            return aggregate::run(&result, &self.columns, self.group_by.as_deref());
        }
        if !self.columns.is_empty() {
            let schema = result.schema();
            let mut fields = Vec::new();
            let mut arrays = Vec::new();
            for Projection { name, alias, .. } in &self.columns {
                let index = schema.index_of(name)?;
                fields.push(schema.field(index).clone().with_name(alias));
                arrays.push(Arc::clone(result.column(index)));
            }
            result = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        }
        Ok(result)
    }
}

#[async_trait::async_trait]
impl Processor for Select {
    async fn process(&self, msg: MessageBatchRef) -> Result<ProcessResult, Error> {
        let output = self
            .run(msg.record_batch())
            .map_err(|e| Error::Process(e.to_string()))?;
        if output.num_rows() == 0 {
            return Ok(ProcessResult::None);
        }
        Ok(ProcessResult::Single(Arc::new(MessageBatch::new_arrow(
            output,
        ))))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use datafusion::arrow::{array::ArrayRef, compute::concat_batches};
    use datafusion::prelude::SessionContext;
    use serde_json::json;

    // Use the native DataFusion planner as the oracle, not hard-coded
    // expectations that could bless a parser/Arrow type mismatch.
    #[tokio::test]
    async fn selected_rows_and_columns_match_native_datafusion() {
        let batch = RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int64Array::from(vec![Some(-3), Some(2), None, Some(4)])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(Float64Array::from(vec![1.5, 10.0, 14.2, -8.0])) as ArrayRef,
            ),
            (
                "device",
                Arc::new(StringArray::from(vec!["alpha", "beta", "alpha", "don't"])) as ArrayRef,
            ),
            (
                "ok",
                Arc::new(BooleanArray::from(vec![true, false, true, false])) as ArrayRef,
            ),
        ])
        .unwrap();
        let native = SessionContext::new();
        native.register_batch("flow", batch.clone()).unwrap();
        for query in [
            "SELECT * FROM flow",
            "SELECT count(*) FROM flow",
            "SELECT count(n) FROM flow",
            "SELECT min(n) AS lo, max(value) AS hi, sum(n) AS total, avg(value) AS mean FROM flow",
            "SELECT sum(n) AS s, avg(n) AS a, count(*) AS n FROM flow WHERE n > 100",
            "select device, value AS reading FROM flow WHERE value >= 10;",
            "SELECT n FROM flow WHERE n <= -3",
            "SELECT n FROM flow WHERE n > 1.75",
            "SELECT n, ok FROM flow WHERE n <> 2",
            "SELECT n FROM flow WHERE n IS NOT NULL",
            "SELECT device FROM flow WHERE n IS NULL",
            "SELECT device FROM flow WHERE device = 'don''t'",
            "SELECT ok, device FROM flow WHERE ok = true",
            "SELECT device FROM flow WHERE value < -0.25",
            "SELECT n FROM flow WHERE n > 100",
            r#"SELECT "n" AS "Key" FROM flow WHERE n > 0"#,
        ] {
            let plan = Select::compile(Some(&json!({"query":query}))).unwrap();
            let result = plan.run(&batch).unwrap();
            let data_frame = native.sql(query).await.unwrap();
            let schema = Arc::new(data_frame.schema().as_arrow().clone());
            let native_rows = data_frame.collect().await.unwrap();
            let native_result = concat_batches(&schema, &native_rows).unwrap();
            assert_eq!(
                result.schema().fields(),
                native_result.schema().fields(),
                "{query}"
            );
            assert_eq!(result.columns(), native_result.columns(), "{query}");
            let names = |b: &RecordBatch| {
                b.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect::<Vec<_>>()
            };
            assert_eq!(names(&result), names(&native_result), "{query}");
        }
    }

    #[tokio::test]
    async fn aggregates_match_native_schemas_nulls_and_large_integers() {
        use datafusion::arrow::array::{Array, UInt64Array};
        let batch = RecordBatch::try_from_iter([
            (
                "k",
                Arc::new(StringArray::from(vec![Some("A"), None, Some("A"), None])) as ArrayRef,
            ),
            (
                "n",
                Arc::new(Int64Array::from(vec![
                    Some(9_007_199_254_740_992),
                    None,
                    Some(1),
                    None,
                ])) as ArrayRef,
            ),
            (
                "v",
                Arc::new(Float64Array::from(vec![Some(12.0), None, Some(16.0), None])) as ArrayRef,
            ),
        ])
        .unwrap();
        let native = SessionContext::new();
        native.register_batch("flow", batch.clone()).unwrap();
        for query in [
            "SELECT sum(n) AS total, count(*) AS rows, count(n) AS present FROM flow",
            "SELECT a.n AS x, b.n AS y FROM flow AS a INNER JOIN flow AS b ON a.k = b.k",
            "SELECT k, count(*) AS rows, count(n) AS present, sum(n) AS s, avg(v) AS mean, min(v) AS lo, max(v) AS hi FROM flow GROUP BY k",
            "SELECT k, count(*) AS n FROM flow WHERE v > 100 GROUP BY k",
            "SELECT sum(n) AS s, min(v) AS lo, max(n) AS hi, avg(v) AS mean, count(n) AS n FROM flow WHERE k IS NULL",
            "SELECT count(*) AS n, avg(v) AS mean FROM flow WHERE v > 100",
        ] {
            let plan = Select::compile(Some(&json!({"query":query}))).unwrap();
            let result = plan.run(&batch).unwrap();
            let data_frame = native.sql(query).await.unwrap();
            let schema = Arc::new(data_frame.schema().as_arrow().clone());
            let native_rows = data_frame.collect().await.unwrap();
            let expected = concat_batches(&schema, &native_rows).unwrap();
            assert_eq!(result.schema().fields(), expected.schema().fields(), "{query}");
            let sorted = |b:&RecordBatch| {
                let mut rows = (0..b.num_rows()).map(|i| {
                    b.columns().iter().map(|a| if a.is_null(i) { None } else {
                        Some(datafusion::arrow::util::display::array_value_to_string(a,i).unwrap())
                    }).collect::<Vec<_>>()
                }).collect::<Vec<_>>();
                rows.sort();
                rows
            };
            assert_eq!(sorted(&result),sorted(&expected),"{query}");
        }
        let plan = Select::compile(Some(&json!({"query":"SELECT sum(n) FROM flow"}))).unwrap();
        let overflow = RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int64Array::from(vec![i64::MAX, 1])) as ArrayRef,
        )])
        .unwrap();
        let unsigned = RecordBatch::try_from_iter([(
            "n",
            Arc::new(UInt64Array::from(vec![1u64])) as ArrayRef,
        )])
        .unwrap();
        assert!(plan.run(&overflow).is_err());
        assert!(plan.run(&unsigned).is_err());
    }

    #[test]
    fn never_accept_extra_clauses_or_other_sources() {
        for query in [
            "SELECT * FROM flow; SELECT * FROM flow",
            "SELECT * FROM flow ORDER BY n",
            "SELECT * FROM flow WHERE n > 1 OR n IS NULL",
            "SELECT * FROM flow JOIN second ON flow.id = second.id",
            "SELECT a.n FROM flow AS a JOIN second AS b ON a.n = b.n",
            "SELECT a.n FROM flow AS a LEFT JOIN flow AS b ON a.n = b.n",
            "SELECT a.n FROM flow AS a JOIN flow AS b ON a.n > b.n",
            "SELECT a.n FROM flow AS a JOIN flow AS b ON a.n = b.n WHERE a.n = 1",
            "SELECT COUNT(DISTINCT device) FROM flow",
            "SELECT DISTINCT n FROM flow",
            "SELECT * FROM other",
            "SELECT a, a FROM flow",
            "DELETE FROM flow",
        ] {
            assert!(
                Select::compile(Some(&json!({"query":query}))).is_err(),
                "{query}"
            );
        }
        assert!(Select::compile(Some(
            &json!({"query":"SELECT * FROM flow","temporary_list":[{}]})
        ))
        .is_err());
    }
}
