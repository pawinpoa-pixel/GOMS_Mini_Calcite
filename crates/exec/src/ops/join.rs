//! Hash join (inner equi-join).
//!
//! 1. **Build**: put every row of the right input in a hash table, keyed by its join-key
//!    values.
//! 2. **Probe**: for each left row, look its key up and pair it with every matching right
//!    row.
//!
//! The keys of a row are encoded with Arrow's `RowConverter` into one byte string. That
//! gives a single hashable, comparable key for any number of key columns of any type.
//! Matching rows are gathered with `take`, one column at a time, so the output is built
//! with vectorized copies rather than row by row.

use std::collections::HashMap;

use arrow::array::{ArrayRef, UInt32Array};
use arrow::compute::{concat_batches, filter_record_batch, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use common::Expr;

use crate::error::{ExecError, Result};
use crate::eval::evaluate_predicate;
use crate::ops::make_batch;

pub struct JoinSpec<'a> {
    pub left_keys: &'a [usize],
    pub right_keys: &'a [usize],
    pub filter: Option<&'a Expr>,
    /// The output schema: left columns, then right columns.
    pub schema: &'a SchemaRef,
}

pub fn hash_join(
    left: Vec<RecordBatch>,
    right: Vec<RecordBatch>,
    right_schema: &SchemaRef,
    spec: &JoinSpec,
) -> Result<Vec<RecordBatch>> {
    let build = concat_batches(right_schema, &right)?;
    if build.num_rows() == 0 {
        return Ok(Vec::new());
    }

    let mut output = Vec::new();
    if spec.left_keys.is_empty() {
        // No equality keys: every left row matches every right row (a cross product).
        let right_rows = build.num_rows() as u32;
        for batch in &left {
            let rows = batch.num_rows() as u32;
            let left_idx = (0..rows).flat_map(|l| std::iter::repeat_n(l, right_rows as usize));
            let right_idx = (0..rows).flat_map(|_| 0..right_rows);
            let pairs = (left_idx.collect(), right_idx.collect());
            push_matches(&mut output, batch, &build, pairs, spec)?;
        }
        return Ok(output);
    }

    let converter = key_converter(&left, &build, spec)?;
    let build_keys = converter.convert_columns(&columns(&build, spec.right_keys))?;
    let build_valid = valid_keys(&build, spec.right_keys);

    // Key bytes → the right rows with that key.
    let mut table: HashMap<&[u8], Vec<u32>> = HashMap::new();
    for (row, key) in build_keys.iter().enumerate() {
        if build_valid[row] {
            table.entry(key.data()).or_default().push(row as u32);
        }
    }

    for batch in &left {
        let probe_keys: Rows = converter.convert_columns(&columns(batch, spec.left_keys))?;
        let probe_valid = valid_keys(batch, spec.left_keys);
        let (mut left_idx, mut right_idx) = (Vec::new(), Vec::new());
        for (row, key) in probe_keys.iter().enumerate() {
            if !probe_valid[row] {
                continue;
            }
            if let Some(matches) = table.get(key.data()) {
                left_idx.extend(std::iter::repeat_n(row as u32, matches.len()));
                right_idx.extend_from_slice(matches);
            }
        }
        push_matches(&mut output, batch, &build, (left_idx, right_idx), spec)?;
    }
    Ok(output)
}

/// A converter for the key columns. Both sides must have the same key types, so that equal
/// values get equal byte strings.
fn key_converter(
    left: &[RecordBatch],
    build: &RecordBatch,
    spec: &JoinSpec,
) -> Result<RowConverter> {
    let right_types: Vec<_> = spec
        .right_keys
        .iter()
        .map(|&k| build.schema().field(k).data_type().clone())
        .collect();
    if let Some(batch) = left.first() {
        for (l, r) in spec.left_keys.iter().zip(&right_types) {
            let left_type = batch.schema().field(*l).data_type().clone();
            if &left_type != r {
                return Err(ExecError::Unsupported(format!(
                    "join keys of different types: {left_type} and {r}"
                )));
            }
        }
    }
    let fields = right_types.into_iter().map(SortField::new).collect();
    Ok(RowConverter::new(fields)?)
}

fn columns(batch: &RecordBatch, keys: &[usize]) -> Vec<ArrayRef> {
    keys.iter().map(|&k| batch.column(k).clone()).collect()
}

/// For each row, whether all its key values are non-NULL. In SQL `NULL = NULL` is not true,
/// so a row with a NULL key never matches.
fn valid_keys(batch: &RecordBatch, keys: &[usize]) -> Vec<bool> {
    let mut valid = vec![true; batch.num_rows()];
    for &key in keys {
        let column = batch.column(key);
        if column.null_count() > 0 {
            for (row, ok) in valid.iter_mut().enumerate() {
                *ok &= column.is_valid(row);
            }
        }
    }
    valid
}

/// Builds the output rows for matched `(left row, right row)` pairs and applies the join's
/// extra filter.
fn push_matches(
    output: &mut Vec<RecordBatch>,
    left: &RecordBatch,
    right: &RecordBatch,
    (left_idx, right_idx): (Vec<u32>, Vec<u32>),
    spec: &JoinSpec,
) -> Result<()> {
    if left_idx.is_empty() {
        return Ok(());
    }
    let rows = left_idx.len();
    let (left_idx, right_idx) = (UInt32Array::from(left_idx), UInt32Array::from(right_idx));
    let mut columns = Vec::with_capacity(left.num_columns() + right.num_columns());
    for column in left.columns() {
        columns.push(take(column, &left_idx, None)?);
    }
    for column in right.columns() {
        columns.push(take(column, &right_idx, None)?);
    }
    let mut joined = make_batch(spec.schema, columns, rows)?;
    if let Some(filter) = spec.filter {
        let keep = evaluate_predicate(filter, &joined)?;
        joined = filter_record_batch(&joined, &keep)?;
    }
    if joined.num_rows() > 0 {
        output.push(joined);
    }
    Ok(())
}
