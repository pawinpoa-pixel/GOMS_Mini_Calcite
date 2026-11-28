//! Hash aggregation: GROUP BY with COUNT, SUM, AVG, MIN and MAX.
//!
//! Each distinct group key gets a small integer id the first time it is seen (the hash
//! table maps encoded key bytes to ids). Every aggregate then keeps one running value per
//! group id in a plain vector, for example one partial sum per group.
//!
//! A split aggregate runs in two steps (see [`AggregateMode`]). `Partial` is the same work
//! as `Single`. `Final` merges partial results: sums of sums, minimum of minimums, and so
//! on. The one function that changes is COUNT: the final step adds up the partial counts.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow::compute::cast;
use arrow::datatypes::{DataType as ArrowType, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use common::{AggregateCall, AggregateFunction, AggregateMode, DataType, ScalarValue, Schema};

use crate::error::{ExecError, Result};
use crate::ops::make_batch;
use crate::scalar::{downcast, from_values, value_at};

pub struct AggregateSpec<'a> {
    pub group_by: &'a [usize],
    pub aggs: &'a [AggregateCall],
    pub mode: AggregateMode,
    /// The input's columns, to know each argument's type.
    pub input_schema: &'a Schema,
    pub schema: &'a SchemaRef,
}

pub fn hash_aggregate(input: Vec<RecordBatch>, spec: &AggregateSpec) -> Result<Vec<RecordBatch>> {
    let mut accumulators = spec
        .aggs
        .iter()
        .map(|call| Accumulator::new(call, spec.mode, spec.input_schema))
        .collect::<Result<Vec<_>>>()?;

    let groups = if spec.group_by.is_empty() {
        // No GROUP BY: one group, which exists even if there are no rows, so that
        // `SELECT count(*) FROM empty` returns one row with 0.
        for acc in &mut accumulators {
            acc.resize(1);
        }
        for batch in &input {
            let ids = vec![0; batch.num_rows()];
            for acc in &mut accumulators {
                acc.update(batch, &ids)?;
            }
        }
        Groups::Single
    } else {
        let mut groups = GroupTable::new(spec)?;
        for batch in &input {
            let ids = groups.assign(batch, spec.group_by)?;
            for acc in &mut accumulators {
                acc.resize(groups.len());
                acc.update(batch, &ids)?;
            }
        }
        Groups::Keys(groups)
    };

    let (rows, mut columns) = match groups {
        Groups::Single => (1, Vec::new()),
        Groups::Keys(groups) => (groups.len(), groups.finish()?),
    };
    if rows == 0 {
        return Ok(Vec::new());
    }
    for acc in accumulators {
        columns.push(acc.finish()?);
    }
    Ok(vec![make_batch(spec.schema, columns, rows)?])
}

enum Groups {
    Single,
    Keys(GroupTable),
}

/// Assigns a dense id to every distinct group key, in order of first appearance.
struct GroupTable {
    converter: RowConverter,
    /// Encoded key bytes → group id.
    ids: HashMap<Box<[u8]>, usize>,
    /// The key of each group, by id.
    keys: arrow::row::Rows,
}

impl GroupTable {
    fn new(spec: &AggregateSpec) -> Result<Self> {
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
        let converter = RowConverter::new(fields)?;
        let keys = converter.empty_rows(0, 0);
        Ok(GroupTable {
            converter,
            ids: HashMap::new(),
            keys,
        })
    }

    fn len(&self) -> usize {
        self.ids.len()
    }

    /// The group id of every row of `batch`, creating groups for new keys. Unlike a join,
    /// NULL keys are fine: all NULLs form one group, as SQL's GROUP BY requires.
    fn assign(&mut self, batch: &RecordBatch, group_by: &[usize]) -> Result<Vec<usize>> {
        let columns: Vec<ArrayRef> = group_by.iter().map(|&g| batch.column(g).clone()).collect();
        let rows = self.converter.convert_columns(&columns)?;
        let mut ids = Vec::with_capacity(batch.num_rows());
        for row in rows.iter() {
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
        Ok(ids)
    }

    /// The group-key columns, one row per group in id order.
    fn finish(self) -> Result<Vec<ArrayRef>> {
        Ok(self.converter.convert_rows(self.keys.iter())?)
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
    CountMerge {
        arg: usize,
        counts: Vec<i64>,
    },
    SumInt {
        arg: usize,
        sums: Vec<Option<i64>>,
    },
    SumFloat {
        arg: usize,
        sums: Vec<Option<f64>>,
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
                    },
                    DataType::Float64 => Accumulator::SumFloat {
                        arg,
                        sums: Vec::new(),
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
            Accumulator::SumInt { sums, .. } => sums.resize(groups, None),
            Accumulator::SumFloat { sums, .. } => sums.resize(groups, None),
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
            } => {
                let column = batch.column(*arg);
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_valid(row) {
                        counts[id] += 1;
                    }
                }
            }
            Accumulator::CountMerge { arg, counts } => {
                let column = ints(batch.column(*arg))?;
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_valid(row) {
                        counts[id] += column.value(row);
                    }
                }
            }
            Accumulator::SumInt { arg, sums } => {
                let column = ints(batch.column(*arg))?;
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_valid(row) {
                        let value = column.value(row);
                        let sum = sums[id].unwrap_or(0).checked_add(value).ok_or_else(|| {
                            ArrowError::ArithmeticOverflow("SUM overflowed BIGINT".into())
                        })?;
                        sums[id] = Some(sum);
                    }
                }
            }
            Accumulator::SumFloat { arg, sums } => {
                let column = floats(batch.column(*arg))?;
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_valid(row) {
                        *sums[id].get_or_insert(0.0) += column.value(row);
                    }
                }
            }
            Accumulator::Avg { arg, sums, counts } => {
                let column = cast(batch.column(*arg), &ArrowType::Float64)?;
                let column = floats(&column)?;
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_valid(row) {
                        sums[id] += column.value(row);
                        counts[id] += 1;
                    }
                }
            }
            Accumulator::MinMax {
                arg, max, values, ..
            } => {
                let column = batch.column(*arg);
                for (row, &id) in ids.iter().enumerate() {
                    if column.is_null(row) {
                        continue;
                    }
                    let value = value_at(column, row)?;
                    let current = &mut values[id];
                    if current.is_null() || is_better(&value, current, *max) {
                        *current = value;
                    }
                }
            }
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
            Accumulator::SumInt { sums, .. } => Arc::new(Int64Array::from(sums)),
            Accumulator::SumFloat { sums, .. } => Arc::new(Float64Array::from(sums)),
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
