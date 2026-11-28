//! Sort and TopN.

use arrow::compute::{
    SortColumn, SortOptions, concat_batches, lexsort_to_indices, take_record_batch,
};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use common::SortKey;

use crate::error::Result;

/// Sorts all rows. NULLs come last in ascending order and first in descending order, as in
/// PostgreSQL. The sort is stable: rows with equal keys keep their input order.
pub fn sort(
    input: Vec<RecordBatch>,
    keys: &[SortKey],
    schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let all = concat_batches(schema, &input)?;
    Ok(sorted(&all, keys, None)?.into_iter().collect())
}

/// The first `fetch` rows in `keys` order, without sorting the whole input.
///
/// Each batch is cut down to its own best `fetch` rows as it arrives, so the work and
/// memory depend on `fetch` and the batch size, not on the input size. The survivors are
/// sorted once more at the end.
pub fn top_n(
    input: Vec<RecordBatch>,
    keys: &[SortKey],
    fetch: usize,
    schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let mut candidates = Vec::new();
    for batch in input {
        candidates.extend(sorted(&batch, keys, Some(fetch))?);
    }
    let all = concat_batches(schema, &candidates)?;
    Ok(sorted(&all, keys, Some(fetch))?.into_iter().collect())
}

/// `batch` sorted by `keys`, keeping at most `limit` rows. `None` if the result is empty.
fn sorted(
    batch: &RecordBatch,
    keys: &[SortKey],
    limit: Option<usize>,
) -> Result<Option<RecordBatch>> {
    if batch.num_rows() == 0 || limit == Some(0) {
        return Ok(None);
    }
    if keys.is_empty() {
        let rows = limit.unwrap_or(usize::MAX).min(batch.num_rows());
        return Ok(Some(batch.slice(0, rows)));
    }
    let columns: Vec<SortColumn> = keys
        .iter()
        .map(|key| SortColumn {
            values: batch.column(key.column).clone(),
            options: Some(SortOptions {
                descending: !key.ascending,
                nulls_first: !key.ascending,
            }),
        })
        .collect();
    let indices = lexsort_to_indices(&columns, limit)?;
    Ok(Some(take_record_batch(batch, &indices)?))
}
