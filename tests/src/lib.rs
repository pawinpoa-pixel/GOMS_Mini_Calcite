//! End-to-end TPC-H tests that compare query results with DuckDB golden files.
//!
//! The golden files in `tests/golden/sf<SF>/` are written by `scripts/gen_golden.sh`, which
//! runs the same queries in DuckDB over our own Parquet files.

use std::error::Error;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adapters::Catalog;
use arrow::csv::ReaderBuilder;
use arrow::record_batch::RecordBatch;
use common::{ScalarValue, Schema};
use exec::{ExecContext, collect, scalar::value_at};

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The TPC-H queries we run, by file name in `queries/`.
pub const QUERIES: [&str; 5] = ["q1", "q3", "q5", "q6", "q10"];

/// Floats match if they differ by at most this much, relative to their size. Engines add
/// up floats in different orders, so the last digits of a sum differ.
pub const RELATIVE_TOLERANCE: f64 = 1e-9;

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..")
}

pub fn query_text(name: &str) -> String {
    let path = repo_root().join("queries").join(format!("{name}.sql"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Whether to run the rewrite rules before executing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Planning {
    /// The plan as the SQL frontend built it.
    Naive,
    /// The plan after the default rule program.
    Optimized,
    /// The plan after rewrites and local cost-based search.
    Volcano,
}

/// Plans and runs `sql` locally: parse and validate, optionally optimize, translate to a
/// physical plan, execute. Returns the result and its columns.
pub fn run_sql(sql: &str, catalog: &Catalog) -> Result<(RecordBatch, Schema)> {
    run_sql_with(sql, catalog, Planning::Optimized)
}

pub fn run_sql_with(
    sql: &str,
    catalog: &Catalog,
    planning: Planning,
) -> Result<(RecordBatch, Schema)> {
    let statement = sql::plan_sql(sql, catalog)?;
    let logical = match planning {
        Planning::Naive => statement.plan().clone(),
        Planning::Optimized | Planning::Volcano => optimizer::optimize(statement.plan())?.plan,
    };
    let physical = if planning == Planning::Volcano {
        optimizer::volcano::plan(&logical, &|table| {
            catalog
                .get(table)
                .map(|source| source.statistics().row_count)
                .map_err(|error| common::CommonError::InvalidPlan(error.to_string()))
        })?
        .plan
    } else {
        optimizer::to_physical(&logical)?
    };
    let schema = physical.schema()?;
    let batch = collect(&physical, &ExecContext::new(catalog.clone()))?;
    Ok((batch, schema))
}

/// Reads a golden CSV file, parsing each column with the type in `schema`.
pub fn read_golden(path: &Path, schema: &Schema) -> Result<RecordBatch> {
    let arrow_schema = schema.to_arrow();
    let reader = ReaderBuilder::new(arrow_schema.clone())
        .with_header(true)
        .build(File::open(path)?)?;
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(arrow::compute::concat_batches(
        &Arc::clone(&arrow_schema),
        &batches,
    )?)
}

/// Checks that two results have the same rows in the same order, allowing for float
/// rounding. The error message names the first differing cell.
pub fn compare(actual: &RecordBatch, expected: &RecordBatch) -> std::result::Result<(), String> {
    if actual.num_columns() != expected.num_columns() {
        return Err(format!(
            "{} columns, expected {}",
            actual.num_columns(),
            expected.num_columns()
        ));
    }
    if actual.num_rows() != expected.num_rows() {
        return Err(format!(
            "{} rows, expected {}",
            actual.num_rows(),
            expected.num_rows()
        ));
    }
    let names = expected.schema();
    for row in 0..expected.num_rows() {
        for column in 0..expected.num_columns() {
            let ours = value_at(actual.column(column), row).map_err(|e| e.to_string())?;
            let theirs = value_at(expected.column(column), row).map_err(|e| e.to_string())?;
            if !values_match(&ours, &theirs) {
                return Err(format!(
                    "row {row}, column {}: got {ours}, expected {theirs}",
                    names.field(column).name()
                ));
            }
        }
    }
    Ok(())
}

fn values_match(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
            (x - y).abs() <= RELATIVE_TOLERANCE * x.abs().max(y.abs()).max(1.0)
        }
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ScalarValue::*;

    #[test]
    fn floats_match_within_the_tolerance_only() {
        assert!(values_match(
            &Float64(1193053.2252999998),
            &Float64(1193053.2253000003)
        ));
        assert!(!values_match(&Float64(1193053.22), &Float64(1193053.23)));
        assert!(values_match(&Float64(0.0), &Float64(1e-12)));
        assert!(!values_match(&Int64(1), &Int64(2)));
        assert!(values_match(&Utf8("ASIA".into()), &Utf8("ASIA".into())));
    }

    fn batch(values: &[f64]) -> RecordBatch {
        use arrow::array::{ArrayRef, Float64Array};
        let column: ArrayRef = Arc::new(Float64Array::from(values.to_vec()));
        RecordBatch::try_from_iter([("revenue", column)]).unwrap()
    }

    #[test]
    fn compare_names_the_first_difference() {
        assert_eq!(compare(&batch(&[1.0, 2.0]), &batch(&[1.0, 2.0])), Ok(()));
        assert_eq!(
            compare(&batch(&[1.0, 2.0]), &batch(&[1.0, 2.5])).unwrap_err(),
            "row 1, column revenue: got 2.0, expected 2.5"
        );
        assert_eq!(
            compare(&batch(&[1.0]), &batch(&[1.0, 2.0])).unwrap_err(),
            "1 rows, expected 2"
        );
    }
}
