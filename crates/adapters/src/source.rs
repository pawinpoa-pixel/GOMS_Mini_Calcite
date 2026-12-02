//! The `TableSource` interface: everything the planner and executor need from a table.

use std::fmt;

use arrow::record_batch::RecordBatch;
use common::{Convention, PhysicalPlan, Schema};

use crate::error::{AdapterError, Result};

/// Number of rows per `RecordBatch` produced by a scan.
pub const BATCH_SIZE: usize = 8192;

/// A stream of record batches produced by a scan. Reading is lazy: each call to `next`
/// reads the next batch from disk.
pub type BatchIter = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// Table statistics, used by the cost model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Statistics {
    pub row_count: u64,
}

/// A table that the engine can read, whatever its storage.
///
/// Tables are split into *partitions* that can be read independently, for example one
/// Parquet file each. A distributed scan runs one task per partition.
pub trait TableSource: Send + Sync + fmt::Debug {
    /// The table name, lower case.
    fn name(&self) -> &str;

    /// The table's columns, each qualified by the table name.
    fn schema(&self) -> &Schema;

    fn statistics(&self) -> Statistics;

    /// Which system reads this table (see [`Convention`]).
    fn convention(&self) -> Convention;

    /// Number of partitions; always at least 1.
    fn partitions(&self) -> usize;

    /// Reads one partition.
    ///
    /// `projection` lists the columns to read, as indices into [`TableSource::schema`] in
    /// strictly increasing order; `None` reads all columns. The batches contain exactly the
    /// requested columns, in that order.
    fn scan(&self, partition: usize, projection: Option<&[usize]>) -> Result<BatchIter>;

    /// Execute a supported single-table plan at the source, or return `None` to use
    /// the local operators. A supported plan that fails must return an error.
    fn try_execute_plan(
        &self,
        _partition: usize,
        _plan: &PhysicalPlan,
    ) -> Result<Option<BatchIter>> {
        Ok(None)
    }
}

/// Checks that `partition` exists for a table with `count` partitions.
pub(crate) fn check_partition(table: &str, partition: usize, count: usize) -> Result<()> {
    if partition < count {
        Ok(())
    } else {
        Err(AdapterError::PartitionOutOfRange {
            table: table.to_string(),
            partition,
            count,
        })
    }
}

/// Checks that a projection is strictly increasing and in range for `schema`.
///
/// Requiring increasing order keeps the readers consistent: Parquet always returns columns
/// in file order, whatever order they were requested in.
pub(crate) fn check_projection(table: &str, schema: &Schema, projection: &[usize]) -> Result<()> {
    let error = |reason: &str| AdapterError::InvalidProjection {
        table: table.to_string(),
        projection: projection.to_vec(),
        reason: reason.to_string(),
    };
    if projection.iter().any(|&i| i >= schema.len()) {
        return Err(error(&format!(
            "the table has only {} columns",
            schema.len()
        )));
    }
    if projection.windows(2).any(|w| w[0] >= w[1]) {
        return Err(error("column indices must be strictly increasing"));
    }
    Ok(())
}
