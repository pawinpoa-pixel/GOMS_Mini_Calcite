//! Filter: keeps the rows for which the predicate is true.

use arrow::compute::filter_record_batch;
use arrow::record_batch::RecordBatch;
use common::Expr;

use crate::error::Result;
use crate::eval::evaluate_predicate;

/// Keeps the rows where `predicate` is true (not false or NULL). Empty batches are dropped.
pub fn filter(input: Vec<RecordBatch>, predicate: &Expr) -> Result<Vec<RecordBatch>> {
    let mut output = Vec::with_capacity(input.len());
    for batch in input {
        let kept = filter_batch(&batch, predicate)?;
        if kept.num_rows() > 0 {
            output.push(kept);
        }
    }
    Ok(output)
}

/// The rows of one batch where `predicate` is true.
pub fn filter_batch(batch: &RecordBatch, predicate: &Expr) -> Result<RecordBatch> {
    let keep = evaluate_predicate(predicate, batch)?;
    Ok(filter_record_batch(batch, &keep)?)
}
