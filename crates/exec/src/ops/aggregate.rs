//! Hash aggregation: GROUP BY with COUNT, SUM, AVG, MIN and MAX.
//!
//! Each distinct group key gets a small integer id the first time it is seen (the hash
//! table maps encoded key bytes to ids). Every aggregate then keeps one running value per
//! group id in a plain vector, for example one partial sum per group.
//!
//! A large input is cut into chunks of consecutive batches that are aggregated on separate
//! threads, and the chunk results are then merged in chunk order. Groups therefore keep
//! the order in which their keys first appear, as with one thread. Floating-point sums
//! may differ in the last bits, because they are added up in a different order.
//!
//! A split aggregate runs in two steps (see [`AggregateMode`]). `Partial` is the same work
//! as `Single`. `Final` merges partial results: sums of sums, minimum of minimums, and so
//! on. The one function that changes is COUNT: the final step adds up the partial counts.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType as ArrowType, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use common::{AggregateCall, AggregateFunction, AggregateMode, DataType, ScalarValue, Schema};

use crate::error::{ExecError, Result};
use crate::hash::KeyMap;
use crate::ops::make_batch;
use crate::parallel::on_threads;
use crate::scalar::{downcast, from_values, value_at};

/// Inputs smaller than this many rows per thread are not worth splitting.
const ROWS_PER_THREAD: usize = 64 * 1024;

pub struct AggregateSpec<'a> {
    pub group_by: &'a [usize],
    pub aggs: &'a [AggregateCall],
    pub mode: AggregateMode,
    /// The input's columns, to know each argument's type.
    pub input_schema: &'a Schema,
    pub schema: &'a SchemaRef,
}

pub fn hash_aggregate(input: Vec<RecordBatch>, spec: &AggregateSpec) -> Result<Vec<RecordBatch>> {
    let converter = key_converter(spec)?;
    let chunks = split(&input);
    let mut partials = on_threads(chunks, |chunk| State::aggregate(chunk, spec, &converter))?;
    let mut state = partials.remove(0);
    for partial in partials {
        state.merge(partial)?;
    }
    state.finish(spec, &converter)
}

/// Consecutive runs of batches, one per thread, each with at least [`ROWS_PER_THREAD`] rows.
fn split(input: &[RecordBatch]) -> Vec<&[RecordBatch]> {
    let rows: usize = input.iter().map(RecordBatch::num_rows).sum();
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let threads = (rows / ROWS_PER_THREAD)
        .clamp(1, cores)
        .min(input.len().max(1));
    let per_thread = input.len().div_ceil(threads).max(1);
    let mut chunks: Vec<&[RecordBatch]> = input.chunks(per_thread).collect();
    if chunks.is_empty() {
        chunks.push(&[]);
    }
    chunks
}

/// The converter for the group-key columns, or `None` without GROUP BY. All threads share
/// it, so that their encoded keys can be merged.
fn key_converter(spec: &AggregateSpec) -> Result<Option<RowConverter>> {
    if spec.group_by.is_empty() {
        return Ok(None);
    }
    let fields = spec
        .group_by
        .iter()
        .map(|&g| {
            let field = spec.input_schema.field(g).ok_or_else(|| {
                common::CommonError::ColumnOutOfRange {
                    index: g,
                    len: spec.input_schema.len(),
                }
            })?;
            Ok(SortField::new(field.data_type.to_arrow()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(RowConverter::new(fields)?))
}

/// The groups seen so far and the running value of every aggregate for each.
struct State {
    /// `None` without GROUP BY: then there is exactly one group, which exists even if
    /// there are no rows, so that `SELECT count(*) FROM empty` returns one row with 0.
    groups: Option<GroupTable>,
    accumulators: Vec<Accumulator>,
}

impl State {
    fn aggregate(
        input: &[RecordBatch],
        spec: &AggregateSpec,
        converter: &Option<RowConverter>,
    ) -> Result<Self> {
        let mut accumulators = spec
            .aggs
            .iter()
            .map(|call| Accumulator::new(call, spec.mode, spec.input_schema))
            .collect::<Result<Vec<_>>>()?;
        let mut groups = converter.as_ref().map(GroupTable::new);
        if groups.is_none() {
            accumulators.iter_mut().for_each(|acc| acc.resize(1));
        }
        for batch in input {
            let ids = match (&mut groups, converter) {
                (Some(groups), Some(converter)) => {
                    let columns: Vec<ArrayRef> = spec
                        .group_by
                        .iter()
                        .map(|&g| batch.column(g).clone())
                        .collect();
                    groups.assign(&converter.convert_columns(&columns)?)
                }
                _ => vec![0; batch.num_rows()],
            };
            let len = groups.as_ref().map_or(1, GroupTable::len);
            for acc in &mut accumulators {
                acc.resize(len);
                acc.update(batch, &ids)?;
            }
        }
        Ok(State {
            groups,
            accumulators,
        })
    }

    /// Adds `other`'s groups and values to this state's.
    fn merge(&mut self, other: State) -> Result<()> {
        let ids = match (&mut self.groups, &other.groups) {
            (Some(groups), Some(theirs)) => groups.assign(&theirs.keys),
            _ => vec![0],
        };
        let len = self.groups.as_ref().map_or(1, GroupTable::len);
        for (acc, theirs) in self.accumulators.iter_mut().zip(other.accumulators) {
            acc.resize(len);
            acc.merge(theirs, &ids)?;
        }
        Ok(())
    }

    fn finish(
        self,
        spec: &AggregateSpec,
        converter: &Option<RowConverter>,
    ) -> Result<Vec<RecordBatch>> {
        let (rows, mut columns) = match (self.groups, converter) {
            (Some(groups), Some(converter)) => {
                (groups.len(), converter.convert_rows(groups.keys.iter())?)
            }
            _ => (1, Vec::new()),
        };
        if rows == 0 {
            return Ok(Vec::new());
        }
        for acc in self.accumulators {
            columns.push(acc.finish()?);
        }
        Ok(vec![make_batch(spec.schema, columns, rows)?])
    }
}

/// Assigns a dense id to every distinct group key, in order of first appearance.
struct GroupTable {
    /// Encoded key bytes → group id.
    ids: KeyMap<Box<[u8]>, usize>,
    /// The key of each group, by id.
    keys: Rows,
}

impl GroupTable {
    fn new(converter: &RowConverter) -> Self {
        GroupTable {
            ids: KeyMap::default(),
            keys: converter.empty_rows(0, 0),
        }
    }

    fn len(&self) -> usize {
        self.ids.len()
    }

    /// The group id of every encoded key in `keys`, creating groups for new keys. Unlike
    /// a join, NULL keys are fine: all NULLs form one group, as SQL's GROUP BY requires.
    fn assign(&mut self, keys: &Rows) -> Vec<usize> {
        let mut ids = Vec::with_capacity(keys.num_rows());
        for row in keys.iter() {
            let next = self.ids.len();
            let id = match self.ids.get(row.data()) {
                Some(&id) => id,
                None => {
                    self.ids.insert(row.data().into(), next);
                    self.keys.push(row);
                    next
                }
            };
            ids.push(id);
        }
        ids
    }
}

/// The running value of one aggregate, for every group.
enum Accumulator {
    /// `COUNT(*)` (no argument) or `COUNT(x)`, which skips NULLs.
    Count {
        arg: Option<usize>,
        counts: Vec<i64>,
    },
    /// The final step of a split COUNT: adds up the partial counts.
    CountMerge { arg: usize, counts: Vec<i64> },
    /// `seen[g]` says whether group `g` had a non-NULL value; if not, its SUM is NULL.
    SumInt {
        arg: usize,
        sums: Vec<i64>,
        seen: Vec<bool>,
    },
    SumFloat {
        arg: usize,
        sums: Vec<f64>,
        seen: Vec<bool>,
    },
    Avg {
        arg: usize,
        sums: Vec<f64>,
        counts: Vec<i64>,
    },
    MinMax {
        arg: usize,
        max: bool,
        data_type: DataType,
        values: Vec<ScalarValue>,
    },
}

impl Accumulator {
    fn new(call: &AggregateCall, mode: AggregateMode, input: &Schema) -> Result<Self> {
        use AggregateFunction::*;
        let arg = || {
            call.arg.ok_or_else(|| {
                ExecError::Unsupported(format!("{}(*) needs an argument", call.func))
            })
        };
        let arg_type = |index: usize| {
            input
                .field(index)
                .map(|f| f.data_type)
                .ok_or(common::CommonError::ColumnOutOfRange {
                    index,
                    len: input.len(),
                })
        };
        Ok(match (call.func, mode) {
            (Count, AggregateMode::Final) => Accumulator::CountMerge {
                arg: arg()?,
                counts: Vec::new(),
            },
            (Count, _) => Accumulator::Count {
                arg: call.arg,
                counts: Vec::new(),
            },
            (Sum, _) => {
                let arg = arg()?;
                match arg_type(arg)? {
                    DataType::Int64 => Accumulator::SumInt {
                        arg,
                        sums: Vec::new(),
                        seen: Vec::new(),
                    },
                    DataType::Float64 => Accumulator::SumFloat {
                        arg,
                        sums: Vec::new(),
                        seen: Vec::new(),
                    },
                    other => return Err(ExecError::Unsupported(format!("SUM of {other}"))),
                }
            }
            (Avg, AggregateMode::Single) => Accumulator::Avg {
                arg: arg()?,
                sums: Vec::new(),
                counts: Vec::new(),
            },
            (Avg, _) => {
                return Err(ExecError::Unsupported(
                    "AVG in a split aggregate; rewrite it as SUM / COUNT".into(),
                ));
            }
            (Min | Max, _) => {
                let arg = arg()?;
                Accumulator::MinMax {
                    arg,
                    max: call.func == Max,
                    data_type: arg_type(arg)?,
                    values: Vec::new(),
                }
            }
        })
    }

    /// Makes room for `groups` groups.
    fn resize(&mut self, groups: usize) {
        match self {
            Accumulator::Count { counts, .. } | Accumulator::CountMerge { counts, .. } => {
                counts.resize(groups, 0)
            }
            Accumulator::SumInt { sums, seen, .. } => {
                sums.resize(groups, 0);
                seen.resize(groups, false);
            }
            Accumulator::SumFloat { sums, seen, .. } => {
                sums.resize(groups, 0.0);
                seen.resize(groups, false);
            }
            Accumulator::Avg { sums, counts, .. } => {
                sums.resize(groups, 0.0);
                counts.resize(groups, 0);
            }
            Accumulator::MinMax { values, .. } => values.resize(groups, ScalarValue::Null),
        }
    }

    /// Adds the rows of `batch`; row `i` belongs to group `ids[i]`.
    fn update(&mut self, batch: &RecordBatch, ids: &[usize]) -> Result<()> {
        match self {
            Accumulator::Count { arg: None, counts } => {
                for &id in ids {
                    counts[id] += 1;
                }
            }
            Accumulator::Count {
                arg: Some(arg),
                counts,
            } => for_each_valid(batch.column(*arg), ids, |_, id| {
                counts[id] += 1;
                Ok(())
            })?,
            Accumulator::CountMerge { arg, counts } => {
                let column = ints(batch.column(*arg))?;
                let values = column.values();
                for_each_valid(column, ids, |row, id| {
                    counts[id] += values[row];
                    Ok(())
                })?;
            }
            Accumulator::SumInt { arg, sums, seen } => {
                let column = ints(batch.column(*arg))?;
                let values = column.values();
                for_each_valid(column, ids, |row, id| {
                    sums[id] = sums[id].checked_add(values[row]).ok_or_else(|| {
                        ArrowError::ArithmeticOverflow("SUM overflowed BIGINT".into())
                    })?;
                    seen[id] = true;
                    Ok(())
                })?;
            }
            Accumulator::SumFloat { arg, sums, seen } => {
                let column = floats(batch.column(*arg))?;
                let values = column.values();
                for_each_valid(column, ids, |row, id| {
                    sums[id] += values[row];
                    seen[id] = true;
                    Ok(())
                })?;
            }
            Accumulator::Avg { arg, sums, counts } => {
                let column = cast(batch.column(*arg), &ArrowType::Float64)?;
                let column = floats(&column)?;
                let values = column.values();
                for_each_valid(column, ids, |row, id| {
                    sums[id] += values[row];
                    counts[id] += 1;
                    Ok(())
                })?;
            }
            Accumulator::MinMax {
                arg, max, values, ..
            } => {
                let column = batch.column(*arg);
                for_each_valid(column, ids, |row, id| {
                    let value = value_at(column, row)?;
                    let current = &mut values[id];
                    if current.is_null() || is_better(&value, current, *max) {
                        *current = value;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }

    /// Adds the values of `other`, whose group `g` is this accumulator's group `ids[g]`.
    /// Both are the same kind of accumulator, made from the same call.
    fn merge(&mut self, other: Accumulator, ids: &[usize]) -> Result<()> {
        use Accumulator::*;
        match (self, other) {
            (Count { counts, .. }, Count { counts: theirs, .. })
            | (CountMerge { counts, .. }, CountMerge { counts: theirs, .. }) => {
                for (&id, count) in ids.iter().zip(theirs) {
                    counts[id] += count;
                }
            }
            (
                SumInt { sums, seen, .. },
                SumInt {
                    sums: their_sums,
                    seen: their_seen,
                    ..
                },
            ) => {
                for ((&id, sum), saw) in ids.iter().zip(their_sums).zip(their_seen) {
                    sums[id] = sums[id].checked_add(sum).ok_or_else(|| {
                        ArrowError::ArithmeticOverflow("SUM overflowed BIGINT".into())
                    })?;
                    seen[id] |= saw;
                }
            }
            (
                SumFloat { sums, seen, .. },
                SumFloat {
                    sums: their_sums,
                    seen: their_seen,
                    ..
                },
            ) => {
                for ((&id, sum), saw) in ids.iter().zip(their_sums).zip(their_seen) {
                    sums[id] += sum;
                    seen[id] |= saw;
                }
            }
            (
                Avg { sums, counts, .. },
                Avg {
                    sums: their_sums,
                    counts: their_counts,
                    ..
                },
            ) => {
                for ((&id, sum), count) in ids.iter().zip(their_sums).zip(their_counts) {
                    sums[id] += sum;
                    counts[id] += count;
                }
            }
            (MinMax { max, values, .. }, MinMax { values: theirs, .. }) => {
                for (&id, value) in ids.iter().zip(theirs) {
                    let current = &mut values[id];
                    if !value.is_null() && (current.is_null() || is_better(&value, current, *max)) {
                        *current = value;
                    }
                }
            }
            _ => unreachable!("accumulators made from the same call have the same kind"),
        }
        Ok(())
    }

    /// The result column. A group with no non-NULL input gets NULL, except COUNT, which
    /// gets 0.
    fn finish(self) -> Result<ArrayRef> {
        Ok(match self {
            Accumulator::Count { counts, .. } | Accumulator::CountMerge { counts, .. } => {
                Arc::new(Int64Array::from(counts))
            }
            Accumulator::SumInt { sums, seen, .. } => {
                Arc::new(Int64Array::from(with_nulls(sums, &seen)))
            }
            Accumulator::SumFloat { sums, seen, .. } => {
                Arc::new(Float64Array::from(with_nulls(sums, &seen)))
            }
            Accumulator::Avg { sums, counts, .. } => {
                let averages: Vec<Option<f64>> = sums
                    .iter()
                    .zip(&counts)
                    .map(|(&sum, &count)| (count > 0).then(|| sum / count as f64))
                    .collect();
                Arc::new(Float64Array::from(averages))
            }
            Accumulator::MinMax {
                data_type, values, ..
            } => from_values(data_type, &values)?,
        })
    }
}

/// Calls `f(row, group)` for each row of `column` that is not NULL. Columns without NULLs,
/// the usual case, skip the per-row validity check.
fn for_each_valid(
    column: &dyn Array,
    ids: &[usize],
    mut f: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    match column.logical_nulls() {
        Some(nulls) if nulls.null_count() > 0 => {
            for (row, &id) in ids.iter().enumerate() {
                if nulls.is_valid(row) {
                    f(row, id)?;
                }
            }
        }
        _ => {
            for (row, &id) in ids.iter().enumerate() {
                f(row, id)?;
            }
        }
    }
    Ok(())
}

/// `values[g]`, or NULL where `seen[g]` is false.
fn with_nulls<T>(values: Vec<T>, seen: &[bool]) -> Vec<Option<T>> {
    values
        .into_iter()
        .zip(seen)
        .map(|(value, &seen)| seen.then_some(value))
        .collect()
}

/// True if `value` should replace `current` as the minimum (or maximum when `max`).
fn is_better(value: &ScalarValue, current: &ScalarValue, max: bool) -> bool {
    use ScalarValue::*;
    use std::cmp::Ordering;
    let ordering = match (value, current) {
        (Int64(a), Int64(b)) => a.cmp(b),
        (Float64(a), Float64(b)) => a.total_cmp(b),
        (Utf8(a), Utf8(b)) => a.cmp(b),
        (Date32(a), Date32(b)) => a.cmp(b),
        (Boolean(a), Boolean(b)) => a.cmp(b),
        _ => Ordering::Equal,
    };
    if max {
        ordering == Ordering::Greater
    } else {
        ordering == Ordering::Less
    }
}

fn ints(array: &ArrayRef) -> Result<&Int64Array> {
    match array.data_type() {
        ArrowType::Int64 => Ok(downcast::<Int64Array>(array.as_any())),
        other => Err(ExecError::Unsupported(format!(
            "expected a BIGINT column, got {other}"
        ))),
    }
}

fn floats(array: &ArrayRef) -> Result<&Float64Array> {
    match array.data_type() {
        ArrowType::Float64 => Ok(downcast::<Float64Array>(array.as_any())),
        other => Err(ExecError::Unsupported(format!(
            "expected a DOUBLE column, got {other}"
        ))),
    }
}
