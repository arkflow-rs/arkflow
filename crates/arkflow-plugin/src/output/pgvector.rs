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

//! pgvector output component
//!
//! Upserts each batch's rows into a PostgreSQL table with the pgvector
//! extension: a Float32 list column is written as the vector (text bind
//! with an explicit `::vector` cast), every remaining column is packed
//! per-row into a jsonb payload column, and an optional id column keys
//! `ON CONFLICT ... DO UPDATE`. No new dependencies: values travel as
//! bound text parameters. `url` supports secret references.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;

use super::codec_helper::classify_sqlx_error_ctx;
use datafusion::arrow::array::{
    Array, FixedSizeListArray, Float32Array, Int32Array, Int64Array, LargeStringArray, ListArray,
    StringArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::json::LineDelimitedWriter;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use sqlx::QueryBuilder;
use tokio::sync::Mutex;

pub fn init() -> Result<(), Error> {
    register_output_builder("pgvector", Arc::new(PgVectorOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "pgvector",
        "Upserts batch rows into a PostgreSQL table with the pgvector extension: a Float32 list column becomes the vector, other columns are packed into a jsonb payload, and an optional id column keys ON CONFLICT upserts.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "url": {"type": "string", "description": "Postgres connection string, e.g. postgres://user:pass@host:5432/db; supports secret references."},
                "table": {"type": "string", "description": "Target table (must already exist with a matching vector column)."},
                "vector_field": {"type": "string", "description": "Name of the vector column (FixedSizeList/List of Float32). Defaults to 'embedding'."},
                "id_field": {"type": "string", "description": "Column used as the upsert conflict key (integer or string). When omitted, plain INSERTs are written."},
                "payload_field": {"type": "string", "description": "jsonb column receiving every remaining column as a per-row JSON object. Defaults to 'payload'; set to an empty string to disable."},
                "max_connections": {"type": "integer", "description": "Connection pool size. Defaults to 4."},
                "timeout_ms": {"type": "integer", "description": "Pool acquire/connect timeout in milliseconds. Defaults to 30000."}
            },
            "required": ["url", "table"]
        }),
    )
    .with_example(serde_json::json!({
        "url": "postgres://postgres:postgres@localhost:5432/vectors",
        "table": "documents",
        "vector_field": "embedding",
        "id_field": "doc_id"
    })))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PgVectorOutputConfig {
    url: String,
    table: String,
    #[serde(default = "default_vector_field")]
    vector_field: String,
    #[serde(default)]
    id_field: Option<String>,
    #[serde(default = "default_payload_field")]
    payload_field: String,
    #[serde(default = "default_max_connections")]
    max_connections: u32,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
}

fn default_vector_field() -> String {
    "embedding".to_string()
}
fn default_payload_field() -> String {
    "payload".to_string()
}
fn default_max_connections() -> u32 {
    4
}
fn default_timeout_ms() -> u64 {
    30000
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum IdValue {
    Int(i64),
    Text(String),
}

struct PointRow {
    id: Option<IdValue>,
    vector: String,
    payload: Option<String>,
}

struct PgVectorOutput {
    config: PgVectorOutputConfig,
    pool: Mutex<Option<sqlx::PgPool>>,
    connected: AtomicBool,
}

#[async_trait]
impl Output for PgVectorOutput {
    async fn connect(&self) -> Result<(), Error> {
        let pool = PgPoolOptions::new()
            .max_connections(self.config.max_connections)
            .acquire_timeout(Duration::from_millis(self.config.timeout_ms))
            .connect(&self.config.url)
            .await
            .map_err(|e| Error::Connection(format!("Unable to connect to Postgres: {}", e)))?;
        *self.pool.lock().await = Some(pool);
        self.connected.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        self.write_batch(std::slice::from_ref(&msg)).await
    }

    /// One call, ONE Postgres transaction across every message: the kernel
    /// settles the source acknowledgements only after this returns `Ok`. A
    /// failure before the commit leaves the batch fully invisible; an error
    /// during the commit step leaves the outcome unknown (the transaction
    /// may have committed — the replay is at-least-once).
    async fn write_batch(&self, msgs: &[MessageBatchRef]) -> Result<(), Error> {
        if msgs.iter().all(|msg| msg.num_rows() == 0) {
            return Ok(());
        }
        // Extract and validate EVERY message before any database
        // interaction: a data error in any message must fail the batch with
        // zero SQL executed and zero rows visible.
        let mut point_rows: Vec<PointRow> = Vec::new();
        for msg in msgs {
            let rows = msg.num_rows();
            if rows == 0 {
                continue;
            }
            let vectors = extract_vectors(msg, &self.config.vector_field)?;
            let ids = extract_ids(msg, &self.config.id_field)?;
            let payloads = extract_payloads(msg, &self.config)?;
            point_rows.extend((0..rows).map(|row| PointRow {
                id: ids.as_ref().map(|ids| ids[row].clone()),
                vector: vectors[row].clone(),
                payload: payloads.as_ref().map(|payloads| payloads[row].clone()),
            }));
        }

        if !self.connected.load(Ordering::SeqCst) {
            return Err(Error::Connection("The output is not connected".to_string()));
        }
        // Hold the pool lock from the connectivity check through the commit:
        // releasing between the two would let a concurrent `close()` swap the
        // pool to `None` and turn the lookup below into a panic instead of a
        // retryable connection error.
        let pool = self.pool.lock().await;
        let Some(pool) = pool.as_ref() else {
            return Err(Error::Connection("The output is not connected".to_string()));
        };

        let point_rows = if self.config.id_field.is_some() {
            dedup_last_row_wins(point_rows)
        } else {
            point_rows
        };

        // Postgres caps a statement at 65,535 bind parameters; chunk the rows
        // so each INSERT stays under it. All chunks of ALL messages run in ONE
        // transaction: a mid-batch failure rolls the committed prefix back, so
        // the at-least-once replay re-writes the whole batch instead of
        // duplicating (plain INSERT) or conflicting (upsert) with rows a
        // failed chunk left behind.
        let mut transaction = pool
            .begin()
            .await
            .map_err(|e| classify_sqlx_error_ctx(&e, "pgvector output: begin failed"))?;
        let binds_per_row = usize::from(self.config.id_field.is_some())
            + 1
            + usize::from(!self.config.payload_field.is_empty());
        let rows_per_chunk = (65_000 / binds_per_row).max(1);
        for chunk in point_rows.chunks(rows_per_chunk) {
            build_insert(&self.config, chunk)
                .build()
                .execute(&mut *transaction)
                .await
                .map_err(|e| classify_sqlx_error_ctx(&e, "pgvector output: insert failed"))?;
        }
        transaction
            .commit()
            .await
            .map_err(|e| classify_sqlx_error_ctx(&e, "pgvector output: commit failed"))?;
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.connected.store(false, Ordering::SeqCst);
        *self.pool.lock().await = None;
        Ok(())
    }
}

/// Keeps only the LAST row per id — the upsert already makes later rows win
/// on replay — and lets id-less rows through unchanged (NULLs never
/// conflict). A repeated id INSIDE one INSERT statement trips PostgreSQL's
/// "cannot affect row a second time" (ON CONFLICT cardinality violation);
/// dedup runs over the WHOLE merged batch, so duplicates spread across
/// messages of one `write_batch` collapse too.
fn dedup_last_row_wins(point_rows: Vec<PointRow>) -> Vec<PointRow> {
    let mut last_index: std::collections::HashMap<IdValue, usize> =
        std::collections::HashMap::new();
    for (index, row) in point_rows.iter().enumerate() {
        if let Some(id) = &row.id {
            last_index.insert(id.clone(), index);
        }
    }
    let keep: std::collections::HashSet<usize> = last_index.into_values().collect();
    point_rows
        .into_iter()
        .enumerate()
        .filter(|(index, row)| row.id.is_none() || keep.contains(index))
        .map(|(_, row)| row)
        .collect()
}

/// Builds the parameterized INSERT (with the optional upsert clause).
/// Returned as a `QueryBuilder` so tests can assert the generated SQL
/// text via `.build().sql()`.
fn build_insert(config: &PgVectorOutputConfig, rows: &[PointRow]) -> QueryBuilder<sqlx::Postgres> {
    let mut columns: Vec<String> = Vec::with_capacity(3);
    if config.id_field.is_some() {
        columns.push(config.id_field.clone().unwrap());
    }
    columns.push(config.vector_field.clone());
    let payload_enabled = !config.payload_field.is_empty();
    if payload_enabled {
        columns.push(config.payload_field.clone());
    }
    let column_list: Vec<String> = columns
        .iter()
        .map(|column| crate::vector_util::escape_identifier(column))
        .collect();

    let mut query_builder = QueryBuilder::<sqlx::Postgres>::new(format!(
        "INSERT INTO {} ({})",
        crate::vector_util::escape_identifier(&config.table),
        column_list.join(", ")
    ));
    query_builder.push(" VALUES ");
    let mut first_row = true;
    for row in rows {
        if first_row {
            query_builder.push("(");
            first_row = false;
        } else {
            query_builder.push(", (");
        }
        {
            // Fresh per-row separator: first value unseparated, the rest after ", ".
            let mut values = query_builder.separated(", ");
            if let Some(id) = &row.id {
                match id {
                    IdValue::Int(value) => values.push_bind(*value),
                    IdValue::Text(value) => values.push_bind(value.clone()),
                };
            }
            values.push_bind(row.vector.clone());
            values.push_unseparated("::vector");
            if let Some(payload) = &row.payload {
                values.push_bind(payload.clone());
                values.push_unseparated("::jsonb");
            }
        }
        query_builder.push(")");
    }

    if let Some(id_field) = &config.id_field {
        let excluded = |column: &str| {
            let quoted = crate::vector_util::escape_identifier(column);
            format!("{quoted} = EXCLUDED.{quoted}")
        };
        let mut assignments = vec![excluded(&config.vector_field)];
        if payload_enabled {
            assignments.push(excluded(&config.payload_field));
        }
        query_builder.push(format!(
            " ON CONFLICT ({}) DO UPDATE SET {}",
            crate::vector_util::escape_identifier(id_field),
            assignments.join(", ")
        ));
    }
    query_builder
}

fn extract_vectors(batch: &MessageBatchRef, field: &str) -> Result<Vec<String>, Error> {
    let column = find_column(batch, field)?;
    let rows = column.len();
    let mut floats: Vec<Vec<f32>> = Vec::with_capacity(rows);
    match column.data_type() {
        DataType::FixedSizeList(_, dim) => {
            let list = column
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| not_a_vector_error(field))?;
            let values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| not_a_vector_error(field))?;
            for row in 0..rows {
                if list.is_null(row) {
                    return Err(null_vector_error(field, row));
                }
                let start = row as i64 * *dim as i64;
                floats.push(
                    (start..start + *dim as i64)
                        .map(|i| values.value(i as usize))
                        .collect(),
                );
            }
        }
        DataType::List(_) => {
            let list = column
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| not_a_vector_error(field))?;
            let values = list
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| not_a_vector_error(field))?;
            for row in 0..rows {
                if list.is_null(row) {
                    return Err(null_vector_error(field, row));
                }
                let offsets = list.value_offsets();
                floats.push(
                    (offsets[row]..offsets[row + 1])
                        .map(|i| values.value(i as usize))
                        .collect(),
                );
            }
        }
        other => {
            return Err(Error::Process(format!(
                "pgvector output: column '{}' must be FixedSizeList(Float32) or List(Float32), got {:?}",
                field, other
            )));
        }
    }

    let mut texts = Vec::with_capacity(floats.len());
    for (row, vector) in floats.iter().enumerate() {
        if vector.is_empty() {
            return Err(Error::Process(format!(
                "pgvector output: column '{}' has an empty vector at row {row}",
                field
            )));
        }
        // pgvector text format: [1.0,2.0]
        let parts: Vec<String> = vector
            .iter()
            .map(|value| {
                let mut formatted = format!("{value}");
                if !formatted.contains('.') && !formatted.contains('e') && !formatted.contains('E')
                {
                    formatted.push_str(".0");
                }
                formatted
            })
            .collect();
        texts.push(format!("[{}]", parts.join(",")));
    }
    Ok(texts)
}

fn not_a_vector_error(field: &str) -> Error {
    Error::Process(format!(
        "pgvector output: column '{}' is not a Float32 vector list",
        field
    ))
}

fn null_vector_error(field: &str, row: usize) -> Error {
    Error::Process(format!(
        "pgvector output: column '{}' has a null vector at row {row}",
        field
    ))
}

fn extract_ids(
    batch: &MessageBatchRef,
    field: &Option<String>,
) -> Result<Option<Vec<IdValue>>, Error> {
    let field = match field {
        Some(field) if !field.trim().is_empty() => field.clone(),
        _ => return Ok(None),
    };
    let column = find_column(batch, &field)?;
    let mut ids = Vec::with_capacity(column.len());
    match column.data_type() {
        DataType::Int64 => {
            let array = column.as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                let value = array.value(row);
                let id = u64::try_from(value).map_err(|_| {
                    Error::Process(format!(
                        "pgvector output: id column '{field}' has a negative value {value} at row {row}"
                    ))
                })?;
                ids.push(IdValue::Int(id as i64));
            }
        }
        DataType::Int32 => {
            let array = column.as_any().downcast_ref::<Int32Array>().unwrap();
            for row in 0..array.len() {
                if array.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                if array.value(row) < 0 {
                    return Err(Error::Process(format!(
                        "pgvector output: id column '{field}' has a negative value at row {row}"
                    )));
                }
                ids.push(IdValue::Int(array.value(row) as i64));
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            for row in 0..column.len() {
                if column.is_null(row) {
                    return Err(null_id_error(&field, row));
                }
                ids.push(IdValue::Text(
                    downcast_string_value(column, row)?.to_string(),
                ));
            }
        }
        other => {
            return Err(Error::Process(format!(
                "pgvector output: id column '{}' must be Int64/Int32 or Utf8, got {:?}",
                field, other
            )));
        }
    }
    Ok(Some(ids))
}

fn null_id_error(field: &str, row: usize) -> Error {
    Error::Process(format!(
        "pgvector output: id column '{field}' has a null value at row {row}"
    ))
}

fn downcast_string_value(column: &Arc<dyn Array>, row: usize) -> Result<&str, Error> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Ok(array.value(row))
    } else if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        Ok(array.value(row))
    } else {
        Err(Error::Process(
            "pgvector output: unexpected string array type".to_string(),
        ))
    }
}

fn extract_payloads(
    batch: &MessageBatchRef,
    config: &PgVectorOutputConfig,
) -> Result<Option<Vec<String>>, Error> {
    if config.payload_field.is_empty() {
        return Ok(None);
    }
    let excluded: Vec<String> = vec![Some(config.vector_field.clone()), config.id_field.clone()]
        .into_iter()
        .flatten()
        .collect();
    let payload_columns: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| !excluded.contains(name))
        .collect();

    if payload_columns.is_empty() {
        let empty = json!({}).to_string();
        return Ok(Some(vec![empty; batch.num_rows()]));
    }

    let filtered = batch.filter_columns(
        &payload_columns
            .iter()
            .cloned()
            .collect::<std::collections::HashSet<_>>(),
    )?;
    let mut buffer = Vec::new();
    let mut writer = LineDelimitedWriter::new(&mut buffer);
    writer.write(&filtered).map_err(|e| {
        Error::Process(format!(
            "pgvector output: payload serialization failed: {}",
            e
        ))
    })?;
    writer.finish().map_err(|e| {
        Error::Process(format!(
            "pgvector output: payload serialization failed: {}",
            e
        ))
    })?;
    let text = String::from_utf8(buffer)
        .map_err(|e| Error::Process(format!("pgvector output: payload is not UTF-8: {}", e)))?;
    text.lines()
        .map(|line| {
            // Re-serialize compactly so each payload is one JSON object text.
            let value: Value = serde_json::from_str(line).map_err(|e| {
                Error::Process(format!("pgvector output: payload parse failed: {}", e))
            })?;
            Ok(value.to_string())
        })
        .collect::<Result<Vec<String>, Error>>()
        .map(Some)
}

fn find_column<'a>(batch: &'a MessageBatchRef, field: &str) -> Result<&'a Arc<dyn Array>, Error> {
    batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| Error::Process(format!("pgvector output: column '{}' not found", field)))
}

struct PgVectorOutputBuilder;
impl OutputBuilder for PgVectorOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        let mut config: PgVectorOutputConfig = parse_config(config, "pgvector output")?;
        config.id_field = config.id_field.filter(|field| !field.trim().is_empty());
        if config.url.trim().is_empty() {
            return Err(Error::Config(
                "pgvector output: 'url' must not be empty".to_string(),
            ));
        }
        if config.table.trim().is_empty() {
            return Err(Error::Config(
                "pgvector output: 'table' must not be empty".to_string(),
            ));
        }
        if config.max_connections == 0 {
            return Err(Error::Config(
                "pgvector output: 'max_connections' must be at least 1".to_string(),
            ));
        }
        // Touch the URL so a malformed connection string fails at build time.
        Url::parse(&config.url)
            .map_err(|e| Error::Config(format!("pgvector output: invalid 'url': {e}")))?;
        Ok(Arc::new(PgVectorOutput {
            config,
            pool: Mutex::new(None),
            connected: AtomicBool::new(false),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::MessageBatch;
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::cell::RefCell;

    fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    fn build_output(config: Value) -> Arc<dyn Output> {
        PgVectorOutputBuilder
            .build(None, &Some(config), None, &test_resource())
            .unwrap()
    }

    fn config_with(extra: Value) -> PgVectorOutputConfig {
        let mut config = serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/vectors",
            "table": "documents",
            "id_field": "doc_id",
        });
        let obj = config.as_object_mut().unwrap();
        for (key, value) in extra.as_object().unwrap() {
            obj.insert(key.clone(), value.clone());
        }
        let mut parsed: PgVectorOutputConfig =
            parse_config(&Some(config), "pgvector output").unwrap();
        parsed.id_field = parsed.id_field.filter(|field| !field.trim().is_empty());
        parsed
    }

    fn sample_batch() -> MessageBatchRef {
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let flat = Float32Array::from(vec![1.5f32, 2.0, -3.0, 4.25]);
        let vectors = Arc::new(FixedSizeListArray::new(
            item_field,
            dim,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                true,
            ),
            Field::new("text", DataType::Utf8, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![10i64, 20])),
            vectors,
            Arc::new(StringArray::from(vec![Some("hello"), Some("world")])),
        ];
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, columns).unwrap(),
        ))
    }

    fn row_of(id: i64, vector: &str, payload: &str) -> PointRow {
        PointRow {
            id: Some(IdValue::Int(id)),
            vector: vector.to_string(),
            payload: Some(payload.to_string()),
        }
    }

    #[test]
    fn insert_sql_shape_with_all_columns() {
        let config = config_with(serde_json::json!({}));
        let sql = build_insert(
            &config,
            &[
                row_of(1, "[1.0,2.0]", r#"{"text":"a"}"#),
                row_of(2, "[3.0,4.0]", r#"{"text":"b"}"#),
            ],
        )
        .sql()
        .as_str()
        .to_string();
        assert_eq!(
            sql,
            "INSERT INTO \"documents\" (\"doc_id\", \"embedding\", \"payload\") VALUES ($1, $2::vector, $3::jsonb), ($4, $5::vector, $6::jsonb) ON CONFLICT (\"doc_id\") DO UPDATE SET \"embedding\" = EXCLUDED.\"embedding\", \"payload\" = EXCLUDED.\"payload\""
        );
    }

    #[test]
    fn insert_sql_without_id_is_plain_insert() {
        let config = config_with(serde_json::json!({"id_field": ""}));
        let rows = vec![PointRow {
            id: None,
            vector: "[1.0,2.0]".to_string(),
            payload: Some(r#"{"text":"a"}"#.to_string()),
        }];
        let sql = build_insert(&config, &rows).sql().as_str().to_string();
        assert_eq!(
            sql,
            "INSERT INTO \"documents\" (\"embedding\", \"payload\") VALUES ($1::vector, $2::jsonb)"
        );
    }

    #[test]
    fn insert_sql_with_payload_disabled() {
        let config = config_with(serde_json::json!({"payload_field": ""}));
        let rows = vec![PointRow {
            id: Some(IdValue::Text("doc-1".to_string())),
            vector: "[1.0,2.0]".to_string(),
            payload: None,
        }];
        let sql = build_insert(&config, &rows).sql().as_str().to_string();
        assert_eq!(
            sql,
            "INSERT INTO \"documents\" (\"doc_id\", \"embedding\") VALUES ($1, $2::vector) ON CONFLICT (\"doc_id\") DO UPDATE SET \"embedding\" = EXCLUDED.\"embedding\""
        );
    }

    #[test]
    fn identifiers_with_embedded_quotes_are_escaped() {
        let config = config_with(serde_json::json!({
            "table": "odd\"table",
            "vector_field": "em\"bedding",
            "id_field": "odd\"id",
        }));
        let rows = vec![PointRow {
            id: Some(IdValue::Int(1)),
            vector: "[1.0,2.0]".to_string(),
            payload: None,
        }];
        let sql = build_insert(&config, &rows).sql().as_str().to_string();
        assert!(sql.contains(r#"INSERT INTO "odd""table""#), "{sql}");
        assert!(sql.contains(r#""em""bedding""#), "{sql}");
        // The conflict target escapes quotes like every other identifier.
        assert!(sql.contains(r#"ON CONFLICT ("odd""id")"#), "{sql}");
    }

    #[test]
    fn chunking_keeps_statements_under_the_bind_parameter_limit() {
        // 3 binds per row (id + vector + payload): 30,000 rows must split
        // into chunks of at most 65_000/3 = 21,666 rows.
        let config = config_with(serde_json::json!({}));
        let binds_per_row = 3usize;
        let rows_per_chunk = (65_000 / binds_per_row).max(1);
        let rows: Vec<PointRow> = (0..30_000usize)
            .map(|index| PointRow {
                id: Some(IdValue::Int(index as i64)),
                vector: "[1.0,2.0]".to_string(),
                payload: Some(r#"{"text":"a"}"#.to_string()),
            })
            .collect();
        let mut statement_binds = Vec::new();
        for chunk in rows.chunks(rows_per_chunk) {
            let sql = build_insert(&config, chunk).sql().as_str().to_string();
            let placeholders = sql.matches('$').count();
            statement_binds.push(placeholders);
            assert!(
                placeholders <= 65_535,
                "statement exceeded the bind limit: {placeholders}"
            );
        }
        assert!(statement_binds.len() >= 2, "30k rows must split");
        assert_eq!(statement_binds[0], rows_per_chunk * binds_per_row);
    }

    #[test]
    fn vector_text_format_roundtrip() {
        let batch = sample_batch();
        let vectors = extract_vectors(&batch, "embedding").unwrap();
        assert_eq!(vectors, vec!["[1.5,2.0]", "[-3.0,4.25]"]);
    }

    #[tokio::test]
    async fn payload_packs_remaining_columns() {
        let config = config_with(serde_json::json!({}));
        let payloads = extract_payloads(&sample_batch(), &config).unwrap().unwrap();
        let parsed: Vec<Value> = payloads
            .iter()
            .map(|payload| serde_json::from_str(payload).unwrap())
            .collect();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0]["text"], "hello");
        assert_eq!(parsed[1]["text"], "world");
        assert!(
            parsed[0].get("doc_id").is_none(),
            "id must not leak into payload"
        );
        assert!(
            parsed[0].get("embedding").is_none(),
            "vector must not leak into payload"
        );
    }

    #[tokio::test]
    async fn payload_disabled_yields_none() {
        let config = config_with(serde_json::json!({"payload_field": ""}));
        assert!(extract_payloads(&sample_batch(), &config)
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn null_vector_row_errors() {
        let dim = 2i32;
        let with_null = FixedSizeListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(vec![Some(vec![Some(1.0), Some(2.0)]), None], dim);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        )]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![Arc::new(with_null)]).unwrap(),
        ));
        let err = extract_vectors(&batch, "embedding")
            .unwrap_err()
            .to_string();
        assert!(err.contains("null vector at row 1"), "{err}");
    }

    #[tokio::test]
    async fn connect_to_unreachable_address_yields_connection_error() {
        // Bind then drop a listener to get a guaranteed-closed port.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = probe.local_addr().unwrap().port();
        drop(probe);
        let output = build_output(serde_json::json!({
            "url": format!("postgres://postgres:postgres@127.0.0.1:{closed_port}/vectors"),
            "table": "documents",
            "timeout_ms": 500,
        }));
        let err = output.connect().await.unwrap_err().to_string();
        assert!(err.to_lowercase().contains("unable to connect"), "{err}");
    }

    #[tokio::test]
    async fn missing_vector_column_errors() {
        let config = config_with(serde_json::json!({"vector_field": "nope"}));
        let err = extract_vectors(&sample_batch(), &config.vector_field)
            .unwrap_err()
            .to_string();
        assert!(err.contains("'nope'"), "{err}");
    }

    #[tokio::test]
    async fn empty_batch_succeeds_without_sql() {
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/vectors",
            "table": "documents",
        }));
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(Vec::<Option<&str>>::new()))],
            )
            .unwrap(),
        ));
        // Not connected: an empty batch must short-circuit before the
        // connection check produces an error.
        let result = output.write(batch).await;
        assert!(result.is_ok(), "empty batch must short-circuit: {result:?}");
    }

    #[tokio::test]
    async fn write_batch_fails_fast_on_late_message_without_sql() {
        // Not connected: reaching the connection path would yield
        // Error::Connection, so observing Error::Process proves validation
        // rejected the second message before any database interaction.
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/vectors",
            "table": "documents",
        }));
        let dim = 2i32;
        let with_null = FixedSizeListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(vec![Some(vec![Some(1.0), Some(2.0)]), None], dim);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            true,
        )]));
        let bad = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![Arc::new(with_null)]).unwrap(),
        ));
        let err = output
            .write_batch(&[sample_batch(), bad])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Process(_)), "{err:?}");
        assert!(err.to_string().contains("null vector at row 1"), "{err}");
    }

    #[test]
    fn cross_message_duplicate_ids_keep_only_the_last_row() {
        // Rows merged from two messages (a..e mark the original order): the
        // duplicate ids 42/43 must keep only their last occurrence while the
        // id-less row passes through and relative order is preserved.
        let rows = vec![
            row_of(42, "[1.0,2.0]", r#"{"v":"a"}"#),
            row_of(43, "[3.0,4.0]", r#"{"v":"b"}"#),
            row_of(42, "[5.0,6.0]", r#"{"v":"c"}"#),
            PointRow {
                id: None,
                vector: "[7.0,8.0]".to_string(),
                payload: Some(r#"{"v":"d"}"#.to_string()),
            },
            row_of(43, "[9.0,1.5]", r#"{"v":"e"}"#),
        ];
        let kept = dedup_last_row_wins(rows);
        let payloads: Vec<&str> = kept
            .iter()
            .map(|row| row.payload.as_deref().unwrap())
            .collect();
        assert_eq!(
            payloads,
            vec![r#"{"v":"c"}"#, r#"{"v":"d"}"#, r#"{"v":"e"}"#]
        );
        assert!(matches!(kept[0].id, Some(IdValue::Int(42))));
        assert_eq!(kept[0].vector, "[5.0,6.0]", "the LAST id-42 row must win");
        assert!(matches!(kept[2].id, Some(IdValue::Int(43))));
    }

    #[tokio::test]
    async fn write_before_connect_errors() {
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/vectors",
            "table": "documents",
        }));
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.to_lowercase().contains("not connected"), "{err}");
    }

    #[test]
    fn invalid_configs_rejected() {
        for bad in [
            serde_json::json!({"table": "t"}),
            serde_json::json!({"url": "postgres://localhost/db"}),
            serde_json::json!({"url": "not a url at all", "table": "t"}),
            serde_json::json!({
                "url": "postgres://localhost/db",
                "table": "t",
                "max_connections": 0
            }),
        ] {
            assert!(
                PgVectorOutputBuilder
                    .build(None, &Some(bad), None, &test_resource())
                    .is_err(),
                "config must be rejected"
            );
        }
    }

    #[test]
    fn blank_url_and_table_rejected_with_specific_errors() {
        // Missing keys fail serde; present-but-blank values must hit the
        // dedicated build-time checks.
        let err = PgVectorOutputBuilder
            .build(
                None,
                &Some(serde_json::json!({"url": "   ", "table": "t"})),
                None,
                &test_resource(),
            )
            .err()
            .expect("blank url must be rejected");
        assert!(
            format!("{err}").contains("'url' must not be empty"),
            "{err}"
        );

        let err = PgVectorOutputBuilder
            .build(
                None,
                &Some(serde_json::json!({"url": "postgres://localhost/db", "table": "  "})),
                None,
                &test_resource(),
            )
            .err()
            .expect("blank table must be rejected");
        assert!(
            format!("{err}").contains("'table' must not be empty"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn close_without_connect_is_ok_and_resets_state() {
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/vectors",
            "table": "documents",
        }));
        assert!(output.close().await.is_ok());
        // A write after close still reports the connection error.
        let err = output.write(sample_batch()).await.unwrap_err().to_string();
        assert!(err.to_lowercase().contains("not connected"), "{err}");
    }

    /// A `rows`-row batch with an id column, a 2-dim vector column, and a
    /// text column packed into the payload.
    fn sample_batch_rows(rows: usize) -> MessageBatchRef {
        let ids = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
        let flat = Float32Array::from(
            (0..rows as i64)
                .flat_map(|i| vec![i as f32, 1.0])
                .collect::<Vec<_>>(),
        );
        let vectors = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            2,
            Arc::new(flat),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 2),
                false,
            ),
            Field::new("text", DataType::Utf8, false),
        ]));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(ids),
                    vectors,
                    Arc::new(StringArray::from(vec!["t"; rows])),
                ],
            )
            .unwrap(),
        ))
    }

    /// A single row whose vector dimension (3) does not match the table's
    /// `vector(2)` column: deterministic server-side INSERT failure.
    fn dim3_batch() -> MessageBatchRef {
        let vectors = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            3,
            Arc::new(Float32Array::from(vec![1.0f32, 2.0, 3.0])),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 3),
                false,
            ),
            Field::new("text", DataType::Utf8, false),
        ]));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    // An id outside sample_batch_rows' 0..n range: a collision
                    // would be deduped away, shrinking the batch to one chunk
                    // and defeating the mid-chunk rollback scenario.
                    Arc::new(Int64Array::from(vec![999_999_i64])),
                    vectors,
                    Arc::new(StringArray::from(vec!["poison"])),
                ],
            )
            .unwrap(),
        ))
    }

    /// Live fault injection against a real Postgres with pgvector. Run with:
    /// `docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg16`
    /// then `cargo test -p arkflow-plugin --lib output::pgvector -- --ignored`
    #[tokio::test]
    #[ignore = "requires a live Postgres with the pgvector extension"]
    async fn live_write_batch_rolls_back_mid_chunk_failures_and_replays_idempotently() {
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/postgres",
            "table": "arkflow_pgvector_batch_test",
            "id_field": "doc_id",
        }));
        output.connect().await.unwrap();
        let pool = sqlx::PgPool::connect("postgres://postgres:postgres@localhost:5432/postgres")
            .await
            .unwrap();
        sqlx::query("DROP TABLE IF EXISTS arkflow_pgvector_batch_test")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE arkflow_pgvector_batch_test (doc_id BIGINT PRIMARY KEY, embedding vector(2), payload jsonb)",
        )
        .execute(&pool)
        .await
        .unwrap();

        // 3 binds per row: 65_000 / 3 = 21,666 rows fill exactly one chunk,
        // so the one-row second message lands in chunk 2 and its dimension
        // mismatch fails mid-transaction.
        let rows_per_chunk = 65_000 / 3;
        let error = output
            .write_batch(&[sample_batch_rows(rows_per_chunk), dim3_batch()])
            .await
            .expect_err("a mid-chunk dimension mismatch must fail the batch");
        assert!(error.to_string().contains("insert failed"), "{error}");
        let (count,) =
            sqlx::query_as::<_, (i64,)>("SELECT COUNT(*) FROM arkflow_pgvector_batch_test")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 0, "the committed chunk-1 prefix must roll back");

        // The same batch without the poison row: replaying it twice through
        // write_batch must converge (upsert, no duplicates).
        output
            .write_batch(&[sample_batch_rows(rows_per_chunk)])
            .await
            .unwrap();
        output
            .write_batch(&[sample_batch_rows(rows_per_chunk)])
            .await
            .unwrap();
        let (count,) =
            sqlx::query_as::<_, (i64,)>("SELECT COUNT(*) FROM arkflow_pgvector_batch_test")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, rows_per_chunk as i64, "replay must stay idempotent");
        sqlx::query("DROP TABLE arkflow_pgvector_batch_test")
            .execute(&pool)
            .await
            .unwrap();
    }

    // ---- id extraction matrix ----

    fn single_column_batch(field: &str, array: ArrayRef) -> MessageBatchRef {
        let schema = Arc::new(Schema::new(vec![Field::new(
            field,
            array.data_type().clone(),
            true,
        )]));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ))
    }

    #[tokio::test]
    async fn extract_ids_supports_int32_int64_utf8_and_large_utf8() {
        let i64s = single_column_batch(
            "doc_id",
            Arc::new(Int64Array::from(vec![Some(7i64), Some(0)])),
        );
        let ids = extract_ids(&i64s, &Some("doc_id".to_string()))
            .unwrap()
            .unwrap();
        assert!(matches!(ids[0], IdValue::Int(7)));
        assert!(matches!(ids[1], IdValue::Int(0)));

        let i32s = single_column_batch("doc_id", Arc::new(Int32Array::from(vec![Some(42i32)])));
        let ids = extract_ids(&i32s, &Some("doc_id".to_string()))
            .unwrap()
            .unwrap();
        assert!(matches!(ids[0], IdValue::Int(42)));

        let utf8 = single_column_batch("doc_id", Arc::new(StringArray::from(vec![Some("doc-1")])));
        let ids = extract_ids(&utf8, &Some("doc_id".to_string()))
            .unwrap()
            .unwrap();
        assert!(matches!(&ids[0], IdValue::Text(t) if t == "doc-1"));

        let large = single_column_batch(
            "doc_id",
            Arc::new(LargeStringArray::from(vec![Some("doc-2")])),
        );
        let ids = extract_ids(&large, &Some("doc_id".to_string()))
            .unwrap()
            .unwrap();
        assert!(matches!(&ids[0], IdValue::Text(t) if t == "doc-2"));
    }

    #[tokio::test]
    async fn extract_ids_rejects_nulls_and_negative_values() {
        let null_i64 =
            single_column_batch("doc_id", Arc::new(Int64Array::from(vec![Some(1), None])));
        let err = extract_ids(&null_i64, &Some("doc_id".to_string()))
            .err()
            .expect("null id must be rejected")
            .to_string();
        assert!(err.contains("null value at row 1"), "{err}");

        let negative_i64 = single_column_batch("doc_id", Arc::new(Int64Array::from(vec![-1])));
        let err = extract_ids(&negative_i64, &Some("doc_id".to_string()))
            .err()
            .expect("negative id must be rejected")
            .to_string();
        assert!(err.contains("negative value"), "{err}");

        let null_i32 = single_column_batch("doc_id", Arc::new(Int32Array::from(vec![None::<i32>])));
        let err = extract_ids(&null_i32, &Some("doc_id".to_string()))
            .err()
            .expect("null int32 id must be rejected")
            .to_string();
        assert!(err.contains("null value at row 0"), "{err}");

        let negative_i32 = single_column_batch("doc_id", Arc::new(Int32Array::from(vec![-5])));
        let err = extract_ids(&negative_i32, &Some("doc_id".to_string()))
            .err()
            .expect("negative int32 id must be rejected")
            .to_string();
        assert!(err.contains("negative value"), "{err}");

        let null_text =
            single_column_batch("doc_id", Arc::new(StringArray::from(vec![None::<&str>])));
        let err = extract_ids(&null_text, &Some("doc_id".to_string()))
            .err()
            .expect("null text id must be rejected")
            .to_string();
        assert!(err.contains("null value at row 0"), "{err}");
    }

    #[tokio::test]
    async fn extract_ids_rejects_unsupported_types_and_missing_columns() {
        let floats = single_column_batch(
            "doc_id",
            Arc::new(datafusion::arrow::array::Float64Array::from(vec![1.5])),
        );
        let err = extract_ids(&floats, &Some("doc_id".to_string()))
            .err()
            .expect("float id column must be rejected")
            .to_string();
        assert!(
            err.contains("must be Int64/Int32 or Utf8") && err.contains("Float64"),
            "{err}"
        );

        let err = extract_ids(&sample_batch(), &Some("absent".to_string()))
            .err()
            .expect("missing id column must be rejected")
            .to_string();
        assert!(err.contains("'absent' not found"), "{err}");
    }

    #[tokio::test]
    async fn extract_ids_blank_or_missing_field_yields_none() {
        assert!(extract_ids(&sample_batch(), &None).unwrap().is_none());
        assert!(extract_ids(&sample_batch(), &Some("   ".to_string()))
            .unwrap()
            .is_none());
    }

    // ---- vector extraction edge cases ----

    #[tokio::test]
    async fn variable_length_list_vectors_are_extracted() {
        let list = Arc::new(ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(-3.5)]),
        ]));
        let batch = single_column_batch("embedding", list);
        let vectors = extract_vectors(&batch, "embedding").unwrap();
        assert_eq!(vectors, vec!["[1.0,2.0]", "[-3.5]"]);
    }

    #[tokio::test]
    async fn empty_list_vector_errors() {
        let list = Arc::new(ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Float32Type,
            _,
            _,
        >(vec![Some(vec![])]));
        let batch = single_column_batch("embedding", list);
        let err = extract_vectors(&batch, "embedding")
            .unwrap_err()
            .to_string();
        assert!(err.contains("empty vector at row 0"), "{err}");
    }

    #[tokio::test]
    async fn non_float32_list_values_error() {
        let list = Arc::new(ListArray::from_iter_primitive::<
            datafusion::arrow::datatypes::Int32Type,
            _,
            _,
        >(vec![Some(vec![Some(1)])]));
        let batch = single_column_batch("embedding", list);
        let err = extract_vectors(&batch, "embedding")
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a Float32 vector list"), "{err}");
    }

    #[tokio::test]
    async fn non_float32_fixed_size_list_values_error() {
        let dim = 1i32;
        let values = Arc::new(datafusion::arrow::array::Float64Array::from(vec![1.0]));
        let list = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float64, true)),
            dim,
            values,
            None,
        ));
        let batch = single_column_batch("embedding", list);
        let err = extract_vectors(&batch, "embedding")
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a Float32 vector list"), "{err}");
    }

    #[tokio::test]
    async fn scalar_vector_column_errors() {
        let batch = single_column_batch("embedding", Arc::new(StringArray::from(vec!["x"])));
        let err = extract_vectors(&batch, "embedding")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("must be FixedSizeList(Float32) or List(Float32)"),
            "{err}"
        );
    }

    // ---- payload extraction edge cases ----

    #[tokio::test]
    async fn payload_without_remaining_columns_is_empty_object_per_row() {
        // Only the id and vector columns exist: every row packs to `{}`.
        let dim = 2i32;
        let item_field = Arc::new(Field::new("item", DataType::Float32, true));
        let vectors = Arc::new(FixedSizeListArray::new(
            item_field,
            dim,
            Arc::new(Float32Array::from(vec![1.0f32, 2.0, 3.0, 4.0])),
            None,
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("doc_id", DataType::Int64, false),
            Field::new(
                "embedding",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                true,
            ),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![Arc::new(Int64Array::from(vec![1i64, 2])), vectors],
            )
            .unwrap(),
        ));
        let config = config_with(serde_json::json!({}));
        let payloads = extract_payloads(&batch, &config).unwrap().unwrap();
        assert_eq!(payloads.len(), 2);
        for payload in payloads {
            assert_eq!(payload, "{}");
        }
    }

    /// Live round-trip against a real Postgres with pgvector. Run with:
    /// `docker run --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg16`
    /// then `cargo test -p arkflow-plugin --lib output::pgvector -- --ignored`
    #[tokio::test]
    #[ignore = "requires a live Postgres with the pgvector extension"]
    async fn live_pgvector_insert_then_upsert() {
        let output = build_output(serde_json::json!({
            "url": "postgres://postgres:postgres@localhost:5432/postgres",
            "table": "arkflow_pgvector_test",
            "id_field": "doc_id",
        }));
        output.connect().await.unwrap();
        let pool = sqlx::PgPool::connect("postgres://postgres:postgres@localhost:5432/postgres")
            .await
            .unwrap();
        sqlx::query("DROP TABLE IF EXISTS arkflow_pgvector_test")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE arkflow_pgvector_test (doc_id BIGINT PRIMARY KEY, embedding vector(2), payload jsonb)",
        )
        .execute(&pool)
        .await
        .unwrap();

        output.write(sample_batch()).await.unwrap();
        let first = sqlx::query_as::<_, (String, String)>(
            "SELECT embedding::text, payload::text FROM arkflow_pgvector_test ORDER BY doc_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            first,
            vec![
                ("[1.5,2]".to_string(), r#"{"text": "hello"}"#.to_string()),
                ("[-3,4.25]".to_string(), r#"{"text": "world"}"#.to_string())
            ]
        );

        // Same ids again: the upsert must overwrite, not duplicate.
        output.write(sample_batch()).await.unwrap();
        let count = sqlx::query_as::<_, (i64,)>("SELECT COUNT(*) FROM arkflow_pgvector_test")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count.0, 2);
        sqlx::query("DROP TABLE arkflow_pgvector_test")
            .execute(&pool)
            .await
            .unwrap();
    }
}
