//! Hash join (inner equi-join).
//!
//! 1. **Build**: put every row of one input in a hash table, keyed by its join-key values.
//! 2. **Probe**: for each row of the other input, look its key up and pair it with every
//!    matching build row.
//!
//! Both inputs are already fully computed when the join starts, so the build side is
//! chosen at run time: the input with fewer rows, whatever the plan says. That keeps the
//! hash table small even when the planner's row estimates are wrong. The output columns
//! are always the left input's, then the right input's.
//!
//! The keys of a row are encoded with Arrow's `RowConverter` into one byte string. That
//! gives a single hashable, comparable key for any number of key columns of any type.
//! Matching rows are gathered with `take`, one column at a time, so the output is built
//! with vectorized copies rather than row by row.
//!
//! A join is the one operator whose output can be far larger than its inputs: with no
//! equality keys it pairs every row with every row. So the output is built in chunks, the
//! deadline is checked after each one, and a join that grows past `max_rows` stops with an
//! error instead of filling the memory.

use std::collections::hash_map::Entry;

use arrow::array::{Array, ArrayRef, UInt32Array};
use arrow::buffer::NullBuffer;
use arrow::compute::{concat_batches, filter_record_batch, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use common::Expr;

use crate::context::Deadline;
use crate::error::{ExecError, Result};
use crate::eval::evaluate_predicate;
use crate::hash::KeyMap;
use crate::ops::make_batch;

pub struct JoinSpec<'a> {
    pub left_keys: &'a [usize],
    pub right_keys: &'a [usize],
    pub filter: Option<&'a Expr>,
    /// The output schema: left columns, then right columns.
    pub schema: &'a SchemaRef,
    /// The most rows the join may produce; [`MAX_ROWS`] unless a test wants fewer.
    pub max_rows: usize,
    pub deadline: Deadline,
}

/// The most rows one join may produce. The largest TPC-H join at scale factor 1 produces
/// about 6 million.
pub const MAX_ROWS: usize = 10_000_000;

/// How many row pairs a cross product builds at a time.
const CROSS_CHUNK: usize = 1 << 16;

/// Marks the end of a chain in [`BuildTable::next`].
const NONE: u32 = u32::MAX;

pub fn hash_join(
    left: Vec<RecordBatch>,
    right: Vec<RecordBatch>,
    spec: &JoinSpec,
) -> Result<Vec<RecordBatch>> {
    let rows = |batches: &[RecordBatch]| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let (left_rows, right_rows) = (rows(&left), rows(&right));
    if left_rows == 0 || right_rows == 0 {
        return Ok(Vec::new());
    }
    if u32::try_from(left_rows.max(right_rows)).is_err() {
        return Err(ExecError::Unsupported(
            "a join input with more than 4 billion rows".into(),
        ));
    }

    // Build on the smaller input. On a tie keep the plan's choice, the right input.
    let swapped = left_rows < right_rows;
    let (build, probe, build_keys, probe_keys) = if swapped {
        (left, right, spec.left_keys, spec.right_keys)
    } else {
        (right, left, spec.right_keys, spec.left_keys)
    };
    let build = concat_batches(&build[0].schema(), &build)?;

    let mut output = Vec::new();
    let mut produced = 0;
    let mut emit = |probe: &RecordBatch, probe_idx: Vec<u32>, build_idx: Vec<u32>| {
        let (probe_idx, build_idx) = (UInt32Array::from(probe_idx), UInt32Array::from(build_idx));
        let (left, left_idx, right, right_idx) = if swapped {
            (&build, &build_idx, probe, &probe_idx)
        } else {
            (probe, &probe_idx, &build, &build_idx)
        };
        produced += push_matches(&mut output, (left, left_idx), (right, right_idx), spec)?;
        if produced > spec.max_rows {
            return Err(ExecError::TooManyRows(spec.max_rows));
        }
        spec.deadline.check()
    };

    if build_keys.is_empty() {
        // No equality keys: every probe row matches every build row (a cross product). The
        // pairs are made a chunk at a time, so they never all sit in memory.
        let build_rows = build.num_rows() as u32;
        for batch in &probe {
            let (mut probe_idx, mut build_idx) = (Vec::new(), Vec::new());
            for p in 0..batch.num_rows() as u32 {
                for b in 0..build_rows {
                    probe_idx.push(p);
                    build_idx.push(b);
                    if probe_idx.len() == CROSS_CHUNK {
                        emit(
                            batch,
                            std::mem::take(&mut probe_idx),
                            std::mem::take(&mut build_idx),
                        )?;
                    }
                }
            }
            if !probe_idx.is_empty() {
                emit(batch, probe_idx, build_idx)?;
            }
        }
        return Ok(output);
    }

    let converter = key_converter(&build, build_keys, &probe[0], probe_keys)?;
    let encoded = converter.convert_columns(&columns(&build, build_keys))?;
    let table = BuildTable::new(&encoded, key_nulls(&build, build_keys).as_ref());

    for batch in &probe {
        let probe_encoded: Rows = converter.convert_columns(&columns(batch, probe_keys))?;
        let nulls = key_nulls(batch, probe_keys);
        let (mut probe_idx, mut build_idx) = (Vec::new(), Vec::new());
        for (row, key) in probe_encoded.iter().enumerate() {
            if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                continue;
            }
            let mut next = table.first(key.data());
            while next != NONE {
                probe_idx.push(row as u32);
                build_idx.push(next);
                next = table.next[next as usize];
            }
            // Many build rows can share a key, so even one batch's matches can be too many.
            if probe_idx.len() > spec.max_rows {
                return Err(ExecError::TooManyRows(spec.max_rows));
            }
        }
        if !probe_idx.is_empty() {
            emit(batch, probe_idx, build_idx)?;
        }
    }
    Ok(output)
}

/// Build rows grouped by key, without one allocation per key: the map holds the first row
/// with each key, and `next[row]` the following row with the same key (or [`NONE`]). Rows
/// of a key are chained in increasing order, so matches come out in input order.
struct BuildTable<'a> {
    first: KeyMap<&'a [u8], u32>,
    next: Vec<u32>,
}

impl<'a> BuildTable<'a> {
    fn new(keys: &'a Rows, nulls: Option<&NullBuffer>) -> Self {
        let mut first = KeyMap::default();
        first.reserve(keys.num_rows());
        let mut next = vec![NONE; keys.num_rows()];
        // Insert from the last row to the first, so each chain starts at its lowest row.
        for row in (0..keys.num_rows()).rev() {
            // In SQL `NULL = NULL` is not true, so a row with a NULL key never matches.
            if nulls.is_some_and(|n| n.is_null(row)) {
                continue;
            }
            match first.entry(keys.row(row).data()) {
                Entry::Occupied(mut head) => next[row] = head.insert(row as u32),
                Entry::Vacant(slot) => {
                    slot.insert(row as u32);
                }
            }
        }
        BuildTable { first, next }
    }

    /// The first build row with `key`, or [`NONE`].
    fn first(&self, key: &[u8]) -> u32 {
        self.first.get(key).copied().unwrap_or(NONE)
    }
}

/// A converter for the key columns. Both sides must have the same key types, so that equal
/// values get equal byte strings.
fn key_converter(
    build: &RecordBatch,
    build_keys: &[usize],
    probe: &RecordBatch,
    probe_keys: &[usize],
) -> Result<RowConverter> {
    let mut fields = Vec::with_capacity(build_keys.len());
    for (&b, &p) in build_keys.iter().zip(probe_keys) {
        let (build_type, probe_type) = (build.column(b).data_type(), probe.column(p).data_type());
        if build_type != probe_type {
            return Err(ExecError::Unsupported(format!(
                "join keys of different types: {probe_type} and {build_type}"
            )));
        }
        fields.push(SortField::new(build_type.clone()));
    }
    Ok(RowConverter::new(fields)?)
}

fn columns(batch: &RecordBatch, keys: &[usize]) -> Vec<ArrayRef> {
    keys.iter().map(|&k| batch.column(k).clone()).collect()
}

/// The rows where some key is NULL, or `None` if no key column has NULLs.
fn key_nulls(batch: &RecordBatch, keys: &[usize]) -> Option<NullBuffer> {
    keys.iter().fold(None, |nulls, &key| {
        NullBuffer::union(nulls.as_ref(), batch.column(key).logical_nulls().as_ref())
    })
}

/// Builds the output rows for matched `(left row, right row)` pairs, applies the join's
/// extra filter, and returns how many rows are left.
fn push_matches(
    output: &mut Vec<RecordBatch>,
    (left, left_idx): (&RecordBatch, &UInt32Array),
    (right, right_idx): (&RecordBatch, &UInt32Array),
    spec: &JoinSpec,
) -> Result<usize> {
    let rows = left_idx.len();
    let mut columns = Vec::with_capacity(left.num_columns() + right.num_columns());
    for column in left.columns() {
        columns.push(take(column, left_idx, None)?);
    }
    for column in right.columns() {
        columns.push(take(column, right_idx, None)?);
    }
    let mut joined = make_batch(spec.schema, columns, rows)?;
    if let Some(filter) = spec.filter {
        let keep = evaluate_predicate(filter, &joined)?;
        joined = filter_record_batch(&joined, &keep)?;
    }
    let rows = joined.num_rows();
    if rows > 0 {
        output.push(joined);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn column(name: &str, values: impl IntoIterator<Item = i64>) -> RecordBatch {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
        let values: Int64Array = values.into_iter().collect();
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(values)]).unwrap()
    }

    /// A join with no equality keys of `0..left` with `0..right`.
    fn cross(left: i64, right: i64, max_rows: usize, deadline: Deadline) -> Result<usize> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let spec = JoinSpec {
            left_keys: &[],
            right_keys: &[],
            filter: None,
            schema: &schema,
            max_rows,
            deadline,
        };
        let output = hash_join(
            vec![column("a", 0..left)],
            vec![column("b", 0..right)],
            &spec,
        )?;
        Ok(output.iter().map(RecordBatch::num_rows).sum())
    }

    #[test]
    fn a_cross_product_larger_than_a_chunk_keeps_every_pair() {
        assert_eq!(
            cross(300, 300, MAX_ROWS, Deadline::default()).unwrap(),
            90_000
        );
    }

    #[test]
    fn a_join_stops_when_it_grows_past_its_row_limit() {
        let error = cross(300, 300, 50_000, Deadline::default()).unwrap_err();
        assert!(matches!(error, ExecError::TooManyRows(50_000)), "{error}");
    }

    #[test]
    fn a_join_stops_when_its_time_is_up() {
        let past = Deadline(Some(Instant::now() - Duration::from_secs(1)));
        let error = cross(3, 3, MAX_ROWS, past).unwrap_err();
        assert!(matches!(error, ExecError::TimedOut), "{error}");
    }
}
