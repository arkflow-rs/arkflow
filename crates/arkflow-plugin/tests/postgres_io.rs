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

//! Integration tests for the SQL output (`sql`) and the pgvector components
//! (`pgvector` output, `pgvector_search` processor) against real PostgreSQL
//! servers, following the probe-and-skip discipline of `pulsar_io.rs` /
//! `redis_input.rs`: every test first connects with a bounded timeout and
//! returns Ok (printing a skip note) when the server is unavailable.
//!
//! Default targets are the local Docker test containers; override with
//! `ARKFLOW_TEST_PG_URI` / `ARKFLOW_TEST_PGVECTOR_URI`:
//!
//! - plain Postgres 16:    postgres://arkflow:arkflow@localhost:5433/arkflow_test
//!   (container `arkflow-test-pg`)
//! - pgvector Postgres 16: postgres://arkflow:arkflow@localhost:5434/arkflow_test
//!   (container `arkflow-test-pgvector`; the `vector` extension is created
//!   by the test itself with `CREATE EXTENSION IF NOT EXISTS`)

use arkflow_core::output::{Output, OutputConfig};
use arkflow_core::processor::ProcessorConfig;
use arkflow_core::{MessageBatch, MessageBatchRef, ProcessResult, Resource};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use sqlx::{Connection, PgConnection};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

fn pg_uri() -> String {
    std::env::var("ARKFLOW_TEST_PG_URI")
        .unwrap_or_else(|_| "postgres://arkflow:arkflow@localhost:5433/arkflow_test".to_string())
}

fn pgvector_uri() -> String {
    std::env::var("ARKFLOW_TEST_PGVECTOR_URI")
        .unwrap_or_else(|_| "postgres://arkflow:arkflow@localhost:5434/arkflow_test".to_string())
}

static INIT: Once = Once::new();
static UNIQUE: AtomicUsize = AtomicUsize::new(0);

fn ensure_init() {
    INIT.call_once(|| {
        arkflow_plugin::output::init().expect("plugin output init");
        arkflow_plugin::processor::init().expect("plugin processor init");
    });
}

fn resource() -> Resource {
    Resource {
        temporary: HashMap::new(),
        input_names: RefCell::new(vec![]),
    }
}

/// Fresh table name per run and per use, so repeated runs and parallel
/// tests never collide; `DROP TABLE IF EXISTS` keeps leftovers harmless.
fn unique_table(prefix: &str) -> String {
    format!(
        "{}_{}_{}",
        prefix,
        std::process::id(),
        UNIQUE.fetch_add(1, Ordering::SeqCst)
    )
}

/// Connection strings carry the password; skip notes must not echo it.
fn redacted_uri(uri: &str) -> String {
    let Some((scheme, rest)) = uri.split_once("://") else {
        return "<redacted connection string>".to_string();
    };
    match rest.split_once('@') {
        Some((userinfo, host)) => {
            let user = userinfo.split(':').next().unwrap_or_default();
            format!("{scheme}://{user}:***@{host}")
        }
        None => uri.to_string(),
    }
}

/// Connect with a bounded timeout; `None` means "skip this test". Set
/// `ARKFLOW_REQUIRE_POSTGRES=1` where the database is expected to be
/// reachable (a CI job with a Postgres service): an unavailable server then
/// fails the test instead of reporting success without running any
/// assertion.
async fn try_connect(uri: &str, case: &str) -> Option<PgConnection> {
    match tokio::time::timeout(Duration::from_secs(5), PgConnection::connect(uri)).await {
        Ok(Ok(conn)) => Some(conn),
        Ok(Err(e)) => {
            if std::env::var_os("ARKFLOW_REQUIRE_POSTGRES").is_some() {
                panic!(
                    "{case}: Postgres is required (ARKFLOW_REQUIRE_POSTGRES is set) but {} \
                     refused a connection: {e}",
                    redacted_uri(uri)
                );
            }
            eprintln!(
                "--- SKIPPED {case}: Postgres at {} refused a connection: {e} ---",
                redacted_uri(uri)
            );
            None
        }
        Err(_) => {
            if std::env::var_os("ARKFLOW_REQUIRE_POSTGRES").is_some() {
                panic!(
                    "{case}: Postgres is required (ARKFLOW_REQUIRE_POSTGRES is set) but {} did \
                     not answer within 5s",
                    redacted_uri(uri)
                );
            }
            eprintln!(
                "--- SKIPPED {case}: Postgres at {} did not answer within 5s ---",
                redacted_uri(uri)
            );
            None
        }
    }
}

async fn exec(admin: &mut PgConnection, sql: &str) {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(admin)
        .await
        .unwrap_or_else(|e| panic!("admin statement failed ({sql}): {e}"));
}

fn build_output(output_type: &str, config: serde_json::Value) -> Arc<dyn Output> {
    OutputConfig {
        on_error: None,
        output_type: output_type.to_string(),
        name: None,
        codec: None,
        config: Some(config),
    }
    .build(&resource())
    .unwrap_or_else(|e| panic!("build {output_type} output: {e}"))
}

/// (id, name, score, active, note) rows; `note` carries NULLs.
fn events_batch(rows: Vec<(i64, &str, f64, bool, Option<&str>)>) -> MessageBatchRef {
    let ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let names: Vec<Option<&str>> = rows.iter().map(|r| Some(r.1)).collect();
    let scores: Vec<Option<f64>> = rows.iter().map(|r| Some(r.2)).collect();
    let actives: Vec<Option<bool>> = rows.iter().map(|r| Some(r.3)).collect();
    let notes: Vec<Option<&str>> = rows.iter().map(|r| r.4).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("active", DataType::Boolean, true),
        Field::new("note", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(StringArray::from(names)),
        Arc::new(Float64Array::from(scores)),
        Arc::new(BooleanArray::from(actives)),
        Arc::new(StringArray::from(notes)),
    ];
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, columns).unwrap(),
    ))
}

/// A two-column batch whose `extra` column does not exist in the target
/// table — used to force a mid-transaction failure.
fn bad_batch(id: i64, name: &str) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("extra", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![id])),
        Arc::new(StringArray::from(vec![Some(name)])),
        Arc::new(StringArray::from(vec![Some("not a table column")])),
    ];
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, columns).unwrap(),
    ))
}

/// (doc_id, [f32; 2], text) rows in the shape the pgvector output expects.
fn vector_doc_batch(rows: Vec<(i64, [f32; 2], &str)>) -> MessageBatchRef {
    let dim = 2i32;
    let flat: Vec<f32> = rows.iter().flat_map(|r| r.1).collect();
    let vectors = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        dim,
        Arc::new(Float32Array::from(flat)),
        None,
    ));
    let ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let texts: Vec<Option<&str>> = rows.iter().map(|r| Some(r.2)).collect();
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
        Arc::new(Int64Array::from(ids)),
        vectors,
        Arc::new(StringArray::from(texts)),
    ];
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, columns).unwrap(),
    ))
}

/// Query batch for the search processor: only the `embedding` column.
fn query_vector_batch(vectors: Vec<Vec<f32>>) -> MessageBatchRef {
    let dim = vectors[0].len() as i32;
    let flat: Vec<f32> = vectors.iter().flatten().copied().collect();
    let list = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        dim,
        Arc::new(Float32Array::from(flat)),
        None,
    ));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "embedding",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
        true,
    )]));
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![list]).unwrap(),
    ))
}

async fn count(admin: &mut PgConnection, table: &str) -> i64 {
    let (count,): (i64,) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(admin)
            .await
            .unwrap();
    count
}

// ---------------------------------------------------------------------
// sql output against plain Postgres
// ---------------------------------------------------------------------

#[tokio::test]
async fn sql_output_pg_write_upsert_and_readback() {
    ensure_init();
    let case = "sql_output_pg_write_upsert_and_readback";
    let uri = pg_uri();
    let Some(mut admin) = try_connect(&uri, case).await else {
        return;
    };
    let table = unique_table("arkflow_sql_out");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    exec(
        &mut admin,
        &format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, name TEXT, score DOUBLE PRECISION, active BOOLEAN, note TEXT)"
        ),
    )
    .await;

    let output = build_output(
        "sql",
        serde_json::json!({
            "output_type": {"type": "postgres", "uri": uri},
            "table_name": table,
            "upsert": true,
            "upsert_keys": ["id"]
        }),
    );
    output.connect().await.expect("connect sql output");

    // Plain write of two rows, one with a NULL note.
    output
        .write(events_batch(vec![
            (1, "alpha", 1.5, true, None),
            (2, "beta", -2.25, false, Some("hi")),
        ]))
        .await
        .expect("write");
    let rows: Vec<(i64, String, f64, bool, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
        format!("SELECT id, name, score, active, note FROM {table} ORDER BY id"),
    ))
    .fetch_all(&mut admin)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "both rows must be inserted");
    assert_eq!(rows[0], (1, "alpha".to_string(), 1.5, true, None));
    assert_eq!(
        rows[1],
        (2, "beta".to_string(), -2.25, false, Some("hi".to_string()))
    );

    // Upsert: rewriting id=1 updates in place instead of duplicating.
    output
        .write(events_batch(vec![(1, "alpha2", 9.5, false, Some("upd"))]))
        .await
        .expect("upsert write");
    assert_eq!(
        count(&mut admin, &table).await,
        2,
        "upsert must not duplicate"
    );
    let (name, note): (String, Option<String>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT name, note FROM {table} WHERE id = 1"
    )))
    .fetch_one(&mut admin)
    .await
    .unwrap();
    assert_eq!(name, "alpha2");
    assert_eq!(note.as_deref(), Some("upd"));

    // write_batch commits the whole ack range atomically.
    output
        .write_batch(&[
            events_batch(vec![(3, "gamma", 0.0, true, None)]),
            events_batch(vec![(4, "delta", 3.75, false, Some("batch"))]),
        ])
        .await
        .expect("write_batch");
    assert_eq!(count(&mut admin, &table).await, 4);

    // Close is idempotent-ish: closing twice stays Ok, writing after close
    // reports the not-connected guard instead of silently dropping data.
    // The guard is `Connection` (connector-resilience contract: a not-
    // connected output has nothing to disconnect from).
    output.close().await.expect("close");
    assert!(output.close().await.is_ok(), "second close must succeed");
    let err = output
        .write(events_batch(vec![(5, "epsilon", 1.0, true, None)]))
        .await
        .expect_err("write after close must fail");
    assert!(matches!(err, arkflow_core::Error::Connection(_)), "{err:?}");

    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
}

#[tokio::test]
async fn sql_output_pg_batch_rolls_back_on_failure() {
    ensure_init();
    let case = "sql_output_pg_batch_rolls_back_on_failure";
    let uri = pg_uri();
    let Some(mut admin) = try_connect(&uri, case).await else {
        return;
    };
    let table = unique_table("arkflow_sql_tx");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    exec(
        &mut admin,
        &format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, name TEXT)"),
    )
    .await;

    let output = build_output(
        "sql",
        serde_json::json!({
            "output_type": {"type": "postgres", "uri": uri},
            "table_name": table
        }),
    );
    output.connect().await.expect("connect sql output");

    // First message fits the table, second carries an unknown column: the
    // whole transaction must roll back, leaving the table empty.
    let err = output
        .write_batch(&[
            events_batch(vec![(1, "alpha", 1.5, true, None)]),
            bad_batch(2, "beta"),
        ])
        .await
        .expect_err("write_batch with an invalid column must fail");
    assert!(
        format!("{err}").contains("Failed to execute"),
        "expected the SQL execution error, got: {err}"
    );
    assert_eq!(
        count(&mut admin, &table).await,
        0,
        "the earlier insert must be rolled back with its batch"
    );

    // A single write against a table without the batch's columns errors too.
    let err = output
        .write(bad_batch(3, "gamma"))
        .await
        .expect_err("write with an invalid column must fail");
    assert!(
        format!("{err}").contains("Failed to execute"),
        "expected the SQL execution error, got: {err}"
    );

    // Upsert keys missing from the schema are rejected before any SQL runs.
    let upsert_output = build_output(
        "sql",
        serde_json::json!({
            "output_type": {"type": "postgres", "uri": uri},
            "table_name": table,
            "upsert": true,
            "upsert_keys": ["absent_key"]
        }),
    );
    upsert_output
        .connect()
        .await
        .expect("connect upsert output");
    let err = upsert_output
        .write(events_batch(vec![(4, "delta", 1.0, true, None)]))
        .await
        .expect_err("missing upsert key must be rejected");
    assert!(
        format!("{err}").contains("absent_key"),
        "error must name the missing upsert key: {err}"
    );
    assert_eq!(count(&mut admin, &table).await, 0);

    output.close().await.expect("close");
    upsert_output.close().await.expect("close upsert output");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
}

/// Quotes `name` as one PostgreSQL identifier.
fn pg_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// One row `(key, quoted, backticked, value)` under column names that would
/// end the column list or open a string if they were interpolated raw.
fn hostile_identifier_batch(
    key: &str,
    quoted: &str,
    backticked: &str,
    k: i64,
    value: i64,
) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new(key, DataType::Int64, false),
        Field::new(quoted, DataType::Int64, false),
        Field::new(backticked, DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![k])),
        Arc::new(Int64Array::from(vec![k + 1])),
        Arc::new(Int64Array::from(vec![k + 2])),
        Arc::new(Int64Array::from(vec![value])),
    ];
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, columns).unwrap(),
    ))
}

/// A one-column `v` batch holding a single row.
fn value_batch(value: i64) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))]).unwrap(),
    ))
}

/// Spec "标识符 SHALL 按方言加引号转义" (sql-output): a table and columns whose
/// names carry quotes, backticks, and semicolons are written as single
/// identifiers, an upsert replay stays idempotent, a schema-qualified table
/// resolves one part at a time, a malformed name fails the build, and
/// nothing else in the database moves.
#[tokio::test]
async fn sql_output_pg_quotes_hostile_identifiers() {
    ensure_init();
    let case = "sql_output_pg_quotes_hostile_identifiers";
    let uri = pg_uri();
    let Some(mut admin) = try_connect(&uri, case).await else {
        return;
    };
    let tag = unique_table("ident");
    let bystander = format!("{tag}_bystander");
    // The table name carries a complete second statement.
    let table = format!("{tag}; DROP TABLE {bystander}; --");
    // A bare PostgreSQL part folds to lower case: that is the table the
    // generated statement addresses.
    let table_sql = pg_ident(&table.to_lowercase());
    let (key, quoted, backticked) = ("k\"ey", "a\"b", "a`b");

    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table_sql}")).await;
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {bystander}")).await;
    exec(&mut admin, &format!("CREATE TABLE {bystander} (n BIGINT)")).await;
    exec(&mut admin, &format!("INSERT INTO {bystander} VALUES (7)")).await;
    exec(
        &mut admin,
        &format!(
            "CREATE TABLE {table_sql} ({} BIGINT PRIMARY KEY, {} BIGINT, {} BIGINT, v BIGINT)",
            pg_ident(key),
            pg_ident(quoted),
            pg_ident(backticked)
        ),
    )
    .await;

    let output = build_output(
        "sql",
        serde_json::json!({
            "output_type": {"type": "postgres", "uri": uri},
            "table_name": table,
            "upsert": true,
            "upsert_keys": [key]
        }),
    );
    output.connect().await.expect("connect sql output");
    output
        .write(hostile_identifier_batch(key, quoted, backticked, 1, 10))
        .await
        .expect("write hostile identifiers");
    output
        .write(hostile_identifier_batch(key, quoted, backticked, 1, 20))
        .await
        .expect("upsert replay");
    output.close().await.expect("close");

    assert_eq!(
        count(&mut admin, &table_sql).await,
        1,
        "the replay upserts instead of duplicating"
    );
    let (stored,): (i64,) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT v FROM {table_sql}")))
            .fetch_one(&mut admin)
            .await
            .unwrap();
    assert_eq!(stored, 20);
    let (stored_key, stored_quoted, stored_backticked): (i64, i64, i64) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {}, {}, {} FROM {table_sql}",
            pg_ident(key),
            pg_ident(quoted),
            pg_ident(backticked)
        )))
        .fetch_one(&mut admin)
        .await
        .unwrap();
    assert_eq!((stored_key, stored_quoted, stored_backticked), (1, 2, 3));
    // The statement smuggled into the table name never ran.
    assert_eq!(count(&mut admin, &bystander).await, 1);

    // Schema-qualified names resolve one part at a time: a quoted part keeps
    // its case, a bare part folds the way the unquoted identifier did.
    let schema = format!("{tag}_schema");
    exec(
        &mut admin,
        &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
    exec(&mut admin, &format!("CREATE SCHEMA {schema}")).await;
    exec(
        &mut admin,
        &format!("CREATE TABLE {schema}.\"Events\" (v BIGINT)"),
    )
    .await;
    exec(
        &mut admin,
        &format!("CREATE TABLE {schema}.events (v BIGINT)"),
    )
    .await;
    for (configured, lands_in) in [
        (
            format!("{schema}.\"Events\""),
            format!("{schema}.\"Events\""),
        ),
        (format!("{schema}.Events"), format!("{schema}.events")),
    ] {
        let output = build_output(
            "sql",
            serde_json::json!({
                "output_type": {"type": "postgres", "uri": uri},
                "table_name": configured
            }),
        );
        output.connect().await.expect("connect sql output");
        output.write(value_batch(1)).await.expect("qualified write");
        output.close().await.expect("close");
        assert_eq!(count(&mut admin, &lands_in).await, 1, "{configured}");
    }
    assert_eq!(count(&mut admin, &format!("{schema}.\"Events\"")).await, 1);
    assert_eq!(count(&mut admin, &format!("{schema}.events")).await, 1);

    // A malformed name is a build error, never a statement.
    for malformed in ["a..b", "\"events", "\"events\"x", "a\0b"] {
        let error = OutputConfig {
            on_error: None,
            output_type: "sql".to_string(),
            name: None,
            codec: None,
            config: Some(serde_json::json!({
                "output_type": {"type": "postgres", "uri": uri},
                "table_name": malformed
            })),
        }
        .build(&resource())
        .err()
        .unwrap_or_else(|| panic!("{malformed:?} must fail the build"));
        assert!(
            error.to_string().contains("invalid `table_name`"),
            "{malformed:?}: {error}"
        );
    }

    exec(
        &mut admin,
        &format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table_sql}")).await;
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {bystander}")).await;
}

// ---------------------------------------------------------------------
// pgvector output and search processor against pgvector Postgres
// ---------------------------------------------------------------------

#[tokio::test]
async fn pgvector_output_roundtrip_and_upsert() {
    ensure_init();
    let case = "pgvector_output_roundtrip_and_upsert";
    let uri = pgvector_uri();
    let Some(mut admin) = try_connect(&uri, case).await else {
        return;
    };
    if sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&mut admin)
        .await
        .is_err()
    {
        eprintln!(
            "--- SKIPPED {case}: cannot CREATE EXTENSION vector on {} ---",
            redacted_uri(&uri)
        );
        return;
    }
    let table = unique_table("arkflow_pgvec_out");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    exec(
        &mut admin,
        &format!(
            "CREATE TABLE {table} (doc_id BIGINT PRIMARY KEY, embedding vector(2), payload jsonb)"
        ),
    )
    .await;

    let output = build_output(
        "pgvector",
        serde_json::json!({
            "url": uri,
            "table": table,
            "id_field": "doc_id",
        }),
    );
    output.connect().await.expect("connect pgvector output");

    let batch = vector_doc_batch(vec![(10, [1.5, 2.0], "hello"), (20, [-3.0, 4.25], "world")]);
    output.write(batch.clone()).await.expect("write vectors");

    let rows: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT doc_id, embedding::text, payload::text FROM {table} ORDER BY doc_id"
    )))
    .fetch_all(&mut admin)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, 10);
    assert_eq!(rows[0].1, "[1.5,2]", "vector text must round-trip");
    assert_eq!(rows[1].1, "[-3,4.25]");
    let payload: serde_json::Value = serde_json::from_str(&rows[0].2).unwrap();
    assert_eq!(
        payload["text"], "hello",
        "payload must pack the text column"
    );

    // Upsert: writing the same ids again overwrites, never duplicates.
    output.write(batch).await.expect("rewrite same ids");
    assert_eq!(count(&mut admin, &table).await, 2);

    // write_batch (trait default: per-message writes) adds the new ids.
    output
        .write_batch(&[
            vector_doc_batch(vec![(30, [0.0, 1.0], "third")]),
            vector_doc_batch(vec![(40, [1.0, 0.0], "fourth")]),
        ])
        .await
        .expect("write_batch vectors");
    assert_eq!(count(&mut admin, &table).await, 4);

    output.close().await.expect("close pgvector output");
    let err = output
        .write(vector_doc_batch(vec![(50, [0.0, 0.0], "closed")]))
        .await
        .expect_err("write after close must fail");
    assert!(
        format!("{err}").to_lowercase().contains("not connected"),
        "{err}"
    );

    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
}

#[tokio::test]
async fn pgvector_search_processor_returns_nearest_neighbors() {
    ensure_init();
    let case = "pgvector_search_processor_returns_nearest_neighbors";
    let uri = pgvector_uri();
    let Some(mut admin) = try_connect(&uri, case).await else {
        return;
    };
    if sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&mut admin)
        .await
        .is_err()
    {
        eprintln!(
            "--- SKIPPED {case}: cannot CREATE EXTENSION vector on {} ---",
            redacted_uri(&uri)
        );
        return;
    }
    let table = unique_table("arkflow_pgvec_search");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    exec(
        &mut admin,
        &format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, embedding vector(2), payload jsonb)"
        ),
    )
    .await;
    for (id, vector, text) in [
        (1i64, "[1.0,0.0]", "near"),
        (2, "[0.9,0.1]", "also near"),
        (3, "[0.0,1.0]", "far"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} (id, embedding, payload) VALUES ($1, $2::vector, $3::jsonb)"
        )))
        .bind(id)
        .bind(vector)
        .bind(serde_json::json!({"text": text}).to_string())
        .execute(&mut admin)
        .await
        .unwrap();
    }

    let processor = ProcessorConfig {
        on_error: None,
        processor_type: "pgvector_search".to_string(),
        name: None,
        config: Some(serde_json::json!({
            "url": uri,
            "table": table,
            "top_k": 2,
        })),
    }
    .build(&resource())
    .expect("build pgvector_search processor");

    let result = processor
        .process(query_vector_batch(vec![vec![1.0, 0.0], vec![0.0, 1.0]]))
        .await
        .expect("search must succeed");
    let ProcessResult::Single(output) = result else {
        panic!("expected a single output batch");
    };
    let matches = output
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("matches column is Utf8");

    let row0: serde_json::Value = serde_json::from_str(matches.value(0)).unwrap();
    assert_eq!(row0.as_array().unwrap().len(), 2, "top_k = 2");
    assert_eq!(row0[0]["id"], "1", "nearest neighbor comes first");
    assert_eq!(row0[0]["payload"]["text"], "near");
    assert!(
        row0[0]["distance"].as_f64().unwrap() < row0[1]["distance"].as_f64().unwrap(),
        "distances must be ascending: {row0}"
    );

    let row1: serde_json::Value = serde_json::from_str(matches.value(1)).unwrap();
    assert_eq!(row1[0]["id"], "3", "order follows the input rows");
    assert_eq!(row1[0]["payload"]["text"], "far");

    // Payload disabled: the matches carry no payload key at all.
    let no_payload = ProcessorConfig {
        on_error: None,
        processor_type: "pgvector_search".to_string(),
        name: None,
        config: Some(serde_json::json!({
            "url": uri,
            "table": table,
            "top_k": 1,
            "payload_column": "",
        })),
    }
    .build(&resource())
    .expect("build payload-less processor");
    let result = no_payload
        .process(query_vector_batch(vec![vec![1.0, 0.0]]))
        .await
        .expect("payload-less search must succeed");
    let ProcessResult::Single(output) = result else {
        panic!("expected a single output batch");
    };
    let matches = output
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("matches column is Utf8");
    let parsed: serde_json::Value = serde_json::from_str(matches.value(0)).unwrap();
    assert!(parsed[0].get("payload").is_none(), "{parsed}");
    assert_eq!(parsed[0]["id"], "1");

    // A missing table surfaces the Postgres error, not a panic.
    let failing = ProcessorConfig {
        on_error: None,
        processor_type: "pgvector_search".to_string(),
        name: None,
        config: Some(serde_json::json!({
            "url": uri,
            "table": "arkflow_pgvector_missing_table",
            "timeout_ms": 5000,
        })),
    }
    .build(&resource())
    .expect("build failing processor");
    let err = failing
        .process(query_vector_batch(vec![vec![1.0, 0.0]]))
        .await
        .expect_err("missing table must fail");
    let msg = format!("{err}");
    assert!(msg.contains("query failed"), "{msg}");

    processor.close().await.expect("close processor");
    no_payload
        .close()
        .await
        .expect("close payload-less processor");
    failing.close().await.expect("close failing processor");
    exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
}

// --- SQL input: real-provider mid-stream failure classification ---
// (CodeRabbit review on #1367: the classifier's Disconnection/Process arms
// must be exercised through the ACTUAL postgres provider after the first
// 4,000-row chunk, not only via injected error strings. The provider
// buffers rows in 4,000-row chunks (datafusion-table-providers-postgres
// 0.13.1 conn.rs:458) and wraps post-first-chunk failures as
// DataFusionError::Execution("Failed to fetch batch: ..."), which is
// exactly what the classifier sees.)

static INPUT_INIT: Once = Once::new();

fn ensure_input_init() {
    INPUT_INIT.call_once(|| {
        arkflow_plugin::input::init().expect("plugin input init");
    });
}

/// The sql input's provider parses its URI as a libpq keyword DSN
/// (`host=... user=... ...`), not a `postgres://` URL — build one from the
/// test URL so both forms stay derived from ARKFLOW_TEST_PG_URI.
fn pg_dsn() -> String {
    let url = pg_uri();
    let rest = url.strip_prefix("postgres://").unwrap_or(&url);
    let userinfo_path = rest;
    let (userinfo, hostpart) = userinfo_path
        .split_once('@')
        .unwrap_or(("arkflow:arkflow", "localhost:5433"));
    let (host, port_db) = hostpart.split_once(':').unwrap_or((hostpart, "5432"));
    let (port, db) = port_db.split_once('/').unwrap_or((port_db, "arkflow_test"));
    let (user, password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
    format!("host={host} port={port} user={user} password={password} dbname={db}")
}

async fn build_pg_input(
    select_sql: &str,
    app_name: &str,
) -> Result<Arc<dyn arkflow_core::input::Input>, arkflow_core::Error> {
    ensure_input_init();
    // Tag the input's backend so the connection-loss test can terminate
    // exactly THIS connection (the provider forwards application_name
    // verbatim; its DSN parser splits on whitespace). A per-test name keeps
    // parallel tests from terminating each other's backends.
    let dsn = format!("{} application_name={}", pg_dsn(), app_name);
    let config = Some(serde_json::json!({
        "select_sql": select_sql,
        "input_type": {
            "type": "postgres",
            "uri": dsn,
            "ssl": {"ssl_mode": "disable", "root_cert": null}
        }
    }));
    arkflow_core::input::InputConfig {
        input_type: "sql".to_string(),
        name: None,
        codec: None,
        config,
    }
    .build(&resource())
}

async fn read_with_timeout(
    input: &Arc<dyn arkflow_core::input::Input>,
    case: &str,
) -> Result<
    (
        arkflow_core::MessageBatchRef,
        Arc<dyn arkflow_core::input::Ack>,
    ),
    arkflow_core::Error,
> {
    tokio::time::timeout(Duration::from_secs(15), input.read())
        .await
        .unwrap_or_else(|_| panic!("{case}: read must not hang"))
}

/// Deterministic server error AFTER the first chunk: rows 1..=4000 divide
/// safely, rows past 4000 divide by zero (SQLSTATE 22012). The provider
/// consumes the first chunk at connect() and wraps chunk 2's server error
/// as `Failed to fetch batch: ... SQLSTATE: 22012` — the classifier must
/// treat it as terminal `Error::Process`: reconnecting would replay the
/// same 4,000-row prefix into the same division by zero forever.
#[tokio::test]
async fn sql_input_pg_midstream_server_error_is_process() {
    let uri = pg_uri();
    let Some(mut admin) = try_connect(&uri, "sql-input-midstream-server-error").await else {
        return;
    };
    let table = unique_table("midstream_err");
    exec(
        &mut admin,
        &format!("CREATE TABLE {table} AS SELECT i FROM generate_series(1, 1000000) AS t(i)"),
    )
    .await;

    let input = build_pg_input(
        &format!(
            "SELECT i, 1 / CASE WHEN i <= 4000 THEN 1 ELSE 0 END AS d FROM flow.public.{table}"
        ),
        "arkflow_midstream_server_error",
    )
    .await
    .expect("input config must build");
    input
        .connect()
        .await
        .expect("connect must succeed (the first chunk is clean)");

    // DataFusion's execution pipeline may prefetch past the provider's
    // first chunk, so the division-by-zero can surface on ANY read from
    // here on. Read until it does: it must classify as terminal Process
    // (an ArrowError without SQLSTATE — deterministic), never as
    // Disconnection (which would loop reconnect + prefix replay).
    let mut terminal = None;
    for attempt in 0..6 {
        match read_with_timeout(&input, "midstream-server-error").await {
            Err(arkflow_core::Error::Process(message)) => {
                assert!(
                    message.contains("deterministically"),
                    "the terminal error must explain why it is not a reconnect: {message}"
                );
                terminal = Some(message);
                break;
            }
            Err(arkflow_core::Error::Disconnection) => {
                panic!("a deterministic server error must not trigger reconnect + prefix replay")
            }
            Err(other) => panic!("attempt {attempt}: unexpected error: {other:?}"),
            Ok((batch, _)) => {
                assert!(
                    batch.num_rows() <= 4000,
                    "attempt {attempt}: chunk exceeded the provider's 4,000-row bound"
                );
            }
        }
    }
    let message = terminal.expect("the mid-stream division by zero must surface within 6 reads");
    println!("server error classified terminal: {message}");

    let _ = exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    input.close().await.expect("close input");
}

/// Transport failure AFTER the first chunk: the input's backend is
/// terminated once the clean first chunk has been delivered. The provider's
/// next fetch fails on the dead connection (the server sends 57P01 /
/// connection loss before closing) — the classifier must return
/// `Error::Disconnection` so the engine reconnects, never `Process`.
#[tokio::test]
async fn sql_input_pg_midstream_connection_loss_is_disconnection() {
    let uri = pg_uri();
    let Some(mut admin) = try_connect(&uri, "sql-input-midstream-connection-loss").await else {
        return;
    };
    let table = unique_table("midstream_drop");
    exec(
        &mut admin,
        &format!("CREATE TABLE {table} AS SELECT i FROM generate_series(1, 1000000) AS t(i)"),
    )
    .await;

    let input = build_pg_input(
        &format!("SELECT i FROM flow.public.{table}"),
        "arkflow_midstream_connection_loss",
    )
    .await
    .expect("input config must build");
    input
        .connect()
        .await
        .expect("connect must succeed (the first chunk is clean)");

    // First read delivers the clean first chunk (4,000 rows).
    let (batch, _) = read_with_timeout(&input, "midstream-connection-loss/first")
        .await
        .expect("the first chunk must read cleanly");
    assert_eq!(batch.num_rows(), 4000, "first chunk must carry 4,000 rows");

    // Kill the input's backend by its dedicated application_name.
    let terminated = sqlx::query_scalar::<_, bool>(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE application_name = 'arkflow_midstream_connection_loss' \
         AND pid <> pg_backend_pid()",
    )
    .fetch_all(&mut admin)
    .await
    .expect("admin terminate query");
    assert!(
        terminated.iter().any(|ok| *ok),
        "must have terminated at least one input backend (got {:?})",
        terminated
    );
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The pipeline may have buffered prefetch chunks, so reads can keep
    // returning data for a while — but the loss itself MUST classify as
    // Disconnection (the server sent 57P01 / the socket died), never as
    // terminal Process. Read until the loss surfaces (bounded).
    let mut loss = None;
    // Postgres streams results eagerly, so a small result can sit entirely in
    // client-side buffers — killing the backend only bites once the reads
    // catch up to the wire. 1M rows = 250 chunks; read until the dead
    // connection is hit (buffered chunks may precede it).
    for attempt in 0..400 {
        match read_with_timeout(&input, "midstream-connection-loss").await {
            Err(arkflow_core::Error::Disconnection) => {
                loss = Some(attempt);
                break;
            }
            Err(other) => {
                panic!("attempt {attempt}: a dead connection must be Disconnection, got: {other:?}")
            }
            Ok((batch, _)) => {
                assert!(
                    batch.num_rows() <= 4000,
                    "attempt {attempt}: chunk exceeded the provider's 4,000-row bound"
                );
            }
        }
    }
    assert!(
        loss.is_some(),
        "the terminated backend must surface a Disconnection within 400 reads"
    );
    println!(
        "connection loss surfaced as Disconnection at read {:?}",
        loss
    );

    let _ = exec(&mut admin, &format!("DROP TABLE IF EXISTS {table}")).await;
    input.close().await.expect("close input");
}
