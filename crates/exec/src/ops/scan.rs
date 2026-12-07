//! Table scan: reads the columns listed in the Scan node's schema. The executor runs a
//! scan as the start of a pipeline (see `execute`).

use std::sync::Arc;

use adapters::TableSource;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use common::Schema;

use crate::context::ExecContext;
use crate::error::{ExecError, Result};
use crate::ops::make_batch;

/// A planned read of some columns of one table.
///
/// Only the columns in the Scan node's schema are read, matched to the table's columns by
/// name. This means an optimizer rule can prune a scan just by removing fields from its
/// schema.
pub struct TableScan {
    source: Arc<dyn TableSource>,
    /// Increasing, distinct table column indices to read, or `None` for all of them.
    projection: Option<Vec<usize>>,
    /// For each output column, its position among the columns read.
    reorder: Vec<usize>,
    schema: SchemaRef,
}

impl TableScan {
    pub fn new(ctx: &ExecContext, table: &str, schema: &Schema) -> Result<Self> {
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
        let reorder = wanted
            .iter()
            .map(|w| projection.binary_search(w).expect("present"))
            .collect();
        let read_all = projection.len() == table_schema.len();
        Ok(TableScan {
            projection: (!read_all).then_some(projection),
            reorder,
            schema: schema.to_arrow(),
            source,
        })
    }

    /// The partitions to read: the context's one, or all of them.
    pub fn partitions(&self, ctx: &ExecContext) -> Vec<usize> {
        match ctx.partition() {
            Some(partition) => vec![partition],
            None => (0..self.source.partitions()).collect(),
        }
    }

    /// The batches of one partition, as they are read.
    pub fn read(&self, partition: usize) -> Result<impl Iterator<Item = Result<RecordBatch>> + '_> {
        let batches = self.source.scan(partition, self.projection.as_deref())?;
        Ok(batches.map(move |batch| {
            let batch = batch?;
            let columns = self
                .reorder
                .iter()
                .map(|&i| batch.column(i).clone())
                .collect();
            make_batch(&self.schema, columns, batch.num_rows())
        }))
    }
}
