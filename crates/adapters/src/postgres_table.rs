//! PostgreSQL table source. Each scan reads a single table through a fresh connection.
//!
//! Supported single-table filters, projections and aggregates run in PostgreSQL.
//! Other operators fall back to the local engine. Results are materialized in memory.
//! Pushdown covers column references, non-floating comparisons and boolean expressions,
//! COUNT, and MIN/MAX on integers, dates and strings. Arithmetic, casts, SUM, AVG and
//! floating-point grouping are evaluated locally.

use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use chrono::NaiveDate;
use common::{Convention, DataType, PhysicalPlan, Schema};
use postgres::{NoTls, Row, types::Type};

use crate::error::{AdapterError, Result};
use crate::source::{
    BATCH_SIZE, BatchIter, Statistics, TableSource, check_partition, check_projection,
};

pub struct PostgresTable {
    name: String,
    namespace: String,
    relation: String,
    schema: Schema,
    config: postgres::Config,
    statistics: Statistics,
}

impl fmt::Debug for PostgresTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresTable")
            .field("name", &self.name)
            .field("namespace", &self.namespace)
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

impl PostgresTable {
    /// Open a table and validate its columns. The connection string is never logged.
    pub fn try_new(
        name: &str,
        namespace: &str,
        relation: &str,
        schema: Schema,
        connection: &str,
    ) -> Result<Self> {
        let config: postgres::Config = connection.parse()?;
        let mut client = config.connect(NoTls)?;
        let qualified = qualified_name(namespace, relation);
        let columns = schema
            .fields()
            .iter()
            .map(|field| quote(&field.name))
            .collect::<Vec<_>>();
        let select = if columns.is_empty() {
            "1".into()
        } else {
            columns.join(", ")
        };
        let statement = client.prepare(&format!("SELECT {select} FROM {qualified} LIMIT 0"))?;
        for (field, column) in schema.fields().iter().zip(statement.columns()) {
            let supported = match field.data_type {
                DataType::Int64 => *column.type_() == Type::INT8,
                DataType::Float64 => *column.type_() == Type::FLOAT8,
                DataType::Utf8 => *column.type_() == Type::VARCHAR || *column.type_() == Type::TEXT,
                DataType::Date32 => *column.type_() == Type::DATE,
                DataType::Boolean => *column.type_() == Type::BOOL,
            };
            if !supported {
                return Err(AdapterError::invalid_source(
                    name,
                    format!(
                        "column {} has PostgreSQL type {}, expected {}",
                        field.name,
                        column.type_(),
                        field.data_type
                    ),
                ));
            }
        }
        let row = client.query_one(
            "SELECT c.reltuples FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p', 'v', 'm')",
            &[&namespace, &relation],
        )?;
        let estimate: f32 = row.try_get(0)?;
        // An unanalyzed table (or a view) reports -1; count it rather than inventing stats.
        let row_count = if estimate.is_finite() && estimate >= 0.0 {
            estimate as u64
        } else {
            let row = client.query_one(&format!("SELECT COUNT(*) FROM {qualified}"), &[])?;
            let count: i64 = row.try_get(0)?;
            u64::try_from(count)
                .map_err(|_| AdapterError::invalid_source(name, "negative row count"))?
        };
        Ok(Self {
            name: name.to_string(),
            namespace: namespace.to_string(),
            relation: relation.to_string(),
            schema,
            config,
            statistics: Statistics { row_count },
        })
    }
}

impl TableSource for PostgresTable {
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn statistics(&self) -> Statistics {
        self.statistics
    }
    fn convention(&self) -> Convention {
        Convention::Postgres
    }
    fn partitions(&self) -> usize {
        1
    }

    fn scan(&self, partition: usize, projection: Option<&[usize]>) -> Result<BatchIter> {
        check_partition(&self.name, partition, 1)?;
        let indices: Vec<usize> = match projection {
            Some(indices) => {
                check_projection(&self.name, &self.schema, indices)?;
                indices.to_vec()
            }
            None => (0..self.schema.len()).collect(),
        };
        let columns = indices
            .iter()
            .map(|&i| quote(&self.schema.fields()[i].name))
            .collect::<Vec<_>>();
        let select = if columns.is_empty() {
            "1".into()
        } else {
            columns.join(", ")
        };
        let query = format!(
            "SELECT {select} FROM {}",
            qualified_name(&self.namespace, &self.relation)
        );
        let mut client = self.config.connect(NoTls)?;
        let rows = client.query(&query, &[])?;
        let fields = indices
            .iter()
            .map(|&i| self.schema.fields()[i].clone())
            .collect();
        let projected = Schema::new(fields);
        let batches = rows
            .chunks(BATCH_SIZE)
            .map(|chunk| make_batch(chunk, &projected))
            .collect::<Result<Vec<_>>>()?;
        Ok(Box::new(batches.into_iter().map(Ok)))
    }

    fn try_execute_plan(&self, partition: usize, plan: &PhysicalPlan) -> Result<Option<BatchIter>> {
        check_partition(&self.name, partition, 1)?;
        let schema = plan.schema()?;
        let Some(query) = pushdown::translate(self, plan)? else {
            return Ok(None);
        };
        let parameters = query
            .parameters
            .iter()
            .map(|value| value.as_ref())
            .collect::<Vec<_>>();
        let mut client = self.config.connect(NoTls)?;
        let rows = client.query(&query.sql, &parameters)?;
        let batches = rows
            .chunks(BATCH_SIZE)
            .map(|chunk| make_batch(chunk, &schema))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(Box::new(batches.into_iter().map(Ok))))
    }
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn qualified_name(namespace: &str, relation: &str) -> String {
    format!("{}.{}", quote(namespace), quote(relation))
}

fn make_batch(rows: &[Row], schema: &Schema) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| -> Result<ArrayRef> {
            Ok(match field.data_type {
                DataType::Int64 => Arc::new(Int64Array::from(
                    rows.iter()
                        .map(|r| r.try_get::<_, Option<i64>>(index))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                )),
                DataType::Float64 => Arc::new(Float64Array::from(
                    rows.iter()
                        .map(|r| r.try_get::<_, Option<f64>>(index))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                )),
                DataType::Boolean => Arc::new(BooleanArray::from(
                    rows.iter()
                        .map(|r| r.try_get::<_, Option<bool>>(index))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                )),
                DataType::Utf8 => Arc::new(StringArray::from(
                    rows.iter()
                        .map(|r| r.try_get::<_, Option<String>>(index))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                )),
                DataType::Date32 => {
                    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch");
                    let dates = rows
                        .iter()
                        .map(|r| -> Result<Option<i32>> {
                            let value: Option<NaiveDate> = r.try_get(index)?;
                            value
                                .map(|date| {
                                    i32::try_from(date.signed_duration_since(epoch).num_days())
                                        .map_err(|_| {
                                            AdapterError::invalid_source(
                                                "postgres",
                                                "date outside Arrow Date32 range",
                                            )
                                        })
                                })
                                .transpose()
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Arc::new(Date32Array::from(dates))
                }
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema.to_arrow(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )?)
}

#[cfg(test)]
mod tests;

mod pushdown;
