//! Table scan: reads the columns listed in the Scan node's schema.

use arrow::record_batch::RecordBatch;
use common::Schema;

use crate::context::ExecContext;
use crate::error::{ExecError, Result};
use crate::ops::make_batch;

/// Reads `table` from the catalog.
///
/// Only the columns in `schema` are read, matched to the table's columns by name. This
/// means an optimizer rule can prune a scan just by removing fields from its schema.
pub fn scan(ctx: &ExecContext, table: &str, schema: &Schema) -> Result<Vec<RecordBatch>> {
    let source = ctx.catalog().get(table)?;
    let table_schema = source.schema();

    // Position in the table of each column the plan wants.
    let mut wanted = Vec::with_capacity(schema.len());
    for field in schema.fields() {
        let position = table_schema
            .fields()
            .iter()
            .position(|f| f.name.eq_ignore_ascii_case(&field.name))
            .ok_or_else(|| {
                ExecError::Unsupported(format!("table {table} has no column {}", field.name))
            })?;
        let found = table_schema.fields()[position].data_type;
        if found != field.data_type {
            return Err(ExecError::Unsupported(format!(
                "column {table}.{} is {found} in the table but {} in the plan",
                field.name, field.data_type
            )));
        }
        wanted.push(position);
    }

    // Sources need increasing, distinct indices; read those, then put them in plan order.
    let mut projection = wanted.clone();
    projection.sort_unstable();
    projection.dedup();
    let reorder: Vec<usize> = wanted
        .iter()
        .map(|w| projection.binary_search(w).expect("present"))
        .collect();
    let read_all = projection.len() == table_schema.len();

    let partitions = match ctx.partition() {
        Some(p) => vec![p],
        None => (0..source.partitions()).collect(),
    };
    let arrow_schema = schema.to_arrow();
    let mut output = Vec::new();
    for partition in partitions {
        let batches = source.scan(partition, (!read_all).then_some(projection.as_slice()))?;
        for batch in batches {
            let batch = batch?;
            let columns = reorder.iter().map(|&i| batch.column(i).clone()).collect();
            output.push(make_batch(&arrow_schema, columns, batch.num_rows())?);
        }
    }
    Ok(output)
}
