//! The JSON API behind the web console.
//!
//! `POST /api/query` with `{"sql": "..."}` runs the query like `POST /query`, but answers
//! with JSON a browser can read directly: the column names and SQL types and the rows,
//! every value as text (`null` for NULL), or the EXPLAIN text, and how long the query took. At most
//! [`MAX_ROWS`] rows are sent; `row_count` is the full count. A failed query answers with
//! an error status and `{"error": "..."}`.
//!
//! `GET /api/tables` lists the tables queries can read, with their row counts and columns,
//! for the console's schema browser.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::Array;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use axum::extract::{Json, State};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use adapters::Catalog;

use crate::error::{CoordinatorError, Result};
use crate::schedule::{Coordinator, QueryResult};
use crate::server::{QueryRequest, error_status};

/// The most rows sent to the browser for one query.
pub const MAX_ROWS: usize = 1000;

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ConsoleReply {
    Rows {
        #[serde(flatten)]
        table: Table,
        elapsed_ms: f64,
    },
    Explain {
        text: String,
        elapsed_ms: f64,
    },
}

/// The body of a failed query's answer.
#[derive(Debug, Serialize)]
pub struct ErrorReply {
    pub error: String,
}

/// A query result as text, ready to show.
#[derive(Debug, PartialEq, Serialize)]
pub struct Table {
    pub columns: Vec<String>,
    /// Each column's SQL type, such as `BIGINT` or `VARCHAR`.
    pub types: Vec<String>,
    /// The first [`MAX_ROWS`] rows; `None` is NULL.
    pub rows: Vec<Vec<Option<String>>>,
    /// How many rows the query returned, including those not sent.
    pub row_count: usize,
}

/// One table in the schema browser.
#[derive(Debug, PartialEq, Serialize)]
pub struct TableInfo {
    pub name: String,
    /// The row count the planner estimates with.
    pub rows: u64,
    pub columns: Vec<ColumnInfo>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct ColumnInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

pub async fn tables(State(coordinator): State<Arc<Coordinator>>) -> Json<Vec<TableInfo>> {
    Json(table_list(coordinator.catalog()))
}

/// Every table in the catalog, sorted by name.
pub fn table_list(catalog: &Catalog) -> Vec<TableInfo> {
    catalog
        .table_names()
        .into_iter()
        .filter_map(|name| catalog.get(name).ok())
        .map(|table| TableInfo {
            name: table.name().to_string(),
            rows: table.statistics().row_count,
            columns: table
                .schema()
                .fields()
                .iter()
                .map(|field| ColumnInfo {
                    name: field.name.clone(),
                    data_type: field.data_type.to_string(),
                })
                .collect(),
        })
        .collect()
}

pub async fn query(
    State(coordinator): State<Arc<Coordinator>>,
    Json(request): Json<QueryRequest>,
) -> Response {
    let start = Instant::now();
    let result = coordinator.query(&request.sql).await;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let reply = result.and_then(|result| match result {
        QueryResult::Rows(output) => Ok(ConsoleReply::Rows {
            table: table(&output.ipc)?,
            elapsed_ms,
        }),
        QueryResult::Explain(text) => Ok(ConsoleReply::Explain { text, elapsed_ms }),
    });
    match reply {
        Ok(reply) => Json(reply).into_response(),
        Err(e) => {
            let body = ErrorReply {
                error: e.to_string(),
            };
            (error_status(&e), Json(body)).into_response()
        }
    }
}

/// Reads a query result, an Arrow IPC stream, into text.
pub fn table(ipc: &[u8]) -> Result<Table> {
    let unreadable = |e: arrow::error::ArrowError| CoordinatorError::Result(e.to_string());
    let reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(unreadable)?;
    let schema = reader.schema();
    let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
    let types = schema
        .fields()
        .iter()
        .map(|f| match common::DataType::from_arrow(f.data_type()) {
            Ok(data_type) => data_type.to_string(),
            Err(_) => f.data_type().to_string(),
        })
        .collect();
    let mut rows = Vec::new();
    let mut row_count = 0;
    for batch in reader {
        let batch = batch.map_err(unreadable)?;
        row_count += batch.num_rows();
        let room = MAX_ROWS - rows.len();
        if room > 0 {
            let shown = batch.slice(0, room.min(batch.num_rows()));
            rows.extend(format_rows(&shown).map_err(unreadable)?);
        }
    }
    Ok(Table {
        columns,
        types,
        rows,
        row_count,
    })
}

fn format_rows(batch: &RecordBatch) -> Result<Vec<Vec<Option<String>>>, arrow::error::ArrowError> {
    let options = FormatOptions::default();
    let formatters = batch
        .columns()
        .iter()
        .map(|column| ArrayFormatter::try_new(column.as_ref(), &options))
        .collect::<Result<Vec<_>, _>>()?;
    let rows = (0..batch.num_rows())
        .map(|row| {
            batch
                .columns()
                .iter()
                .zip(&formatters)
                .map(|(column, formatter)| {
                    (!column.is_null(row)).then(|| formatter.value(row).to_string())
                })
                .collect()
        })
        .collect();
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::ipc::writer::StreamWriter;
    use serde_json::json;

    use super::*;

    fn ipc(batches: &[RecordBatch]) -> Vec<u8> {
        let mut writer = StreamWriter::try_new(Vec::new(), &batches[0].schema()).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn batch(ids: Vec<i64>, names: Vec<Option<&str>>, prices: Vec<f64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("price", DataType::Float64, false),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(prices)),
        ];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    #[test]
    fn rows_become_text_with_nulls_kept() {
        let table = table(&ipc(&[batch(
            vec![1, 2],
            vec![Some("a"), None],
            vec![1.5, 2.0],
        )]))
        .unwrap();
        assert_eq!(table.columns, ["id", "name", "price"]);
        assert_eq!(table.types, ["BIGINT", "VARCHAR", "DOUBLE"]);
        let text = |s: &str| Some(s.to_string());
        assert_eq!(
            table.rows,
            [
                vec![text("1"), text("a"), text("1.5")],
                vec![text("2"), None, text("2.0")]
            ]
        );
        assert_eq!(table.row_count, 2);
    }

    #[test]
    fn at_most_max_rows_are_sent_but_all_are_counted() {
        let big = |start: i64| {
            let ids: Vec<i64> = (start..start + 700).collect();
            batch(ids, vec![None; 700], vec![0.0; 700])
        };
        let table = table(&ipc(&[big(0), big(700)])).unwrap();
        assert_eq!(table.rows.len(), MAX_ROWS);
        assert_eq!(table.row_count, 1400);
        assert_eq!(table.rows[MAX_ROWS - 1][0].as_deref(), Some("999"));
    }

    #[test]
    fn tables_are_listed_with_rows_and_columns() {
        let mut catalog = Catalog::new();
        let schema = common::Schema::new(vec![
            common::Field::qualified("orders", "o_id", common::DataType::Int64),
            common::Field::qualified("orders", "o_note", common::DataType::Utf8),
        ]);
        let rows = batch(vec![1, 2, 3], vec![None; 3], vec![0.0; 3])
            .project(&[0, 1])
            .unwrap();
        catalog.register(Arc::new(
            adapters::MemTable::try_new("orders", schema.clone(), vec![vec![rows]]).unwrap(),
        ));
        catalog.register(Arc::new(
            adapters::MemTable::try_new("empty", schema, vec![vec![]]).unwrap(),
        ));
        let list = table_list(&catalog);
        assert_eq!(
            list.iter()
                .map(|t| (t.name.as_str(), t.rows))
                .collect::<Vec<_>>(),
            [("empty", 0), ("orders", 3)]
        );
        assert_eq!(
            serde_json::to_value(&list[1].columns).unwrap(),
            json!([
                { "name": "o_id", "type": "BIGINT" },
                { "name": "o_note", "type": "VARCHAR" }
            ])
        );
    }

    #[test]
    fn replies_are_tagged_by_kind() {
        let reply = ConsoleReply::Explain {
            text: "plan".into(),
            elapsed_ms: 1.0,
        };
        assert_eq!(
            serde_json::to_value(&reply).unwrap(),
            json!({ "kind": "explain", "text": "plan", "elapsed_ms": 1.0 })
        );
    }
}
