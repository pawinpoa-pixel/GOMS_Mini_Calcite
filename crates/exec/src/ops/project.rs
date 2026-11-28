//! Project: computes one output column per expression.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use common::Expr;

use crate::error::Result;
use crate::eval::evaluate;
use crate::ops::make_batch;

pub fn project(
    input: Vec<RecordBatch>,
    exprs: &[Expr],
    schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    input
        .iter()
        .map(|batch| {
            let columns = exprs
                .iter()
                .map(|e| evaluate(e, batch))
                .collect::<Result<_>>()?;
            make_batch(schema, columns, batch.num_rows())
        })
        .collect()
}
