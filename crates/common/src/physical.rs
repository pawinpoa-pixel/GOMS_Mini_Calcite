//! Physical plans: *how* to compute a query, with a concrete algorithm for each operator.
//!
//! The optimizer produces a `PhysicalPlan`; the coordinator cuts it into stages at each
//! [`PhysicalPlan::Exchange`] and sends the pieces to workers as JSON. This enum is the
//! boundary between planning and execution.

use serde::{Deserialize, Serialize};

use crate::error::{CommonError, Result};
use crate::expr::{AggregateCall, AggregateFunction, Expr, SortKey};
use crate::logical::{aggregate_schema, check_sort_keys, project_schema};
use crate::traits::Distribution;
use crate::types::Schema;

/// Which step of a (possibly distributed) aggregation a HashAggregate performs.
///
/// A distributed aggregate is split in two: each worker runs a `Partial` aggregate over its
/// own rows, an Exchange brings the partial results for a group together, and a `Final`
/// aggregate merges them (summing partial counts and sums, taking the min of mins, and so
/// on). `AVG` cannot be merged directly, so it is rewritten as `SUM / COUNT` before the
/// split; `Partial` and `Final` therefore never contain `AVG`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AggregateMode {
    /// The whole aggregation in one step.
    Single,
    /// First step: aggregate the local rows.
    Partial,
    /// Second step: merge partial results. Its `group_by` and aggregate arguments refer to
    /// the columns of the Partial aggregate's output.
    Final,
}

/// A node of a physical plan.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PhysicalPlan {
    /// Reads a table. Which partition a task reads is decided when the plan is split into
    /// tasks, not here.
    Scan { table: String, schema: Schema },

    Filter {
        input: Box<PhysicalPlan>,
        predicate: Expr,
    },

    Project {
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
        names: Vec<String>,
    },

    /// Inner equi-join. The planner puts the input it expects to be smaller on the
    /// **right**, as the hash table's build side; the executor builds on whichever input
    /// turns out smaller. Rows match when `left[left_keys[i]] == right[right_keys[i]]`
    /// for every `i` (indices local to each input) and the optional `filter`, over the
    /// combined row, is true. Output: the left columns followed by the right columns.
    HashJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        filter: Option<Expr>,
    },

    HashAggregate {
        input: Box<PhysicalPlan>,
        group_by: Vec<usize>,
        aggs: Vec<AggregateCall>,
        mode: AggregateMode,
    },

    /// Sorts all rows of its input.
    Sort {
        input: Box<PhysicalPlan>,
        keys: Vec<SortKey>,
    },

    /// The first `fetch` rows in `keys` order, without sorting everything (Sort + Limit).
    TopN {
        input: Box<PhysicalPlan>,
        keys: Vec<SortKey>,
        fetch: usize,
    },

    Limit {
        input: Box<PhysicalPlan>,
        fetch: usize,
    },

    /// Moves rows between workers so that the output has `distribution`.
    /// Execution is cut into stages at every Exchange.
    Exchange {
        input: Box<PhysicalPlan>,
        distribution: Distribution,
    },

    /// The output of an earlier stage, as gathered by the Exchange that the coordinator
    /// cut out of the plan. Only appears in the fragments sent to workers.
    StageInput { stage: usize, schema: Schema },
}

impl PhysicalPlan {
    /// The node's children, left to right.
    pub fn inputs(&self) -> Vec<&PhysicalPlan> {
        match self {
            PhysicalPlan::Scan { .. } | PhysicalPlan::StageInput { .. } => vec![],
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::HashAggregate { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Exchange { input, .. } => vec![input],
            PhysicalPlan::HashJoin { left, right, .. } => vec![left, right],
        }
    }

    /// The columns this node produces. Also checks that every column index is in range.
    pub fn schema(&self) -> Result<Schema> {
        match self {
            PhysicalPlan::Scan { schema, .. } | PhysicalPlan::StageInput { schema, .. } => {
                Ok(schema.clone())
            }
            PhysicalPlan::Filter { input, predicate } => {
                let schema = input.schema()?;
                predicate.data_type(&schema)?;
                Ok(schema)
            }
            PhysicalPlan::Project {
                input,
                exprs,
                names,
            } => project_schema(&input.schema()?, exprs, names),
            PhysicalPlan::HashJoin {
                left,
                right,
                left_keys,
                right_keys,
                filter,
            } => {
                let (left, right) = (left.schema()?, right.schema()?);
                if left_keys.len() != right_keys.len() {
                    return Err(CommonError::InvalidPlan(format!(
                        "hash join has {} left keys but {} right keys",
                        left_keys.len(),
                        right_keys.len()
                    )));
                }
                check_columns(&left, left_keys)?;
                check_columns(&right, right_keys)?;
                let schema = left.concat(&right);
                if let Some(filter) = filter {
                    filter.data_type(&schema)?;
                }
                Ok(schema)
            }
            PhysicalPlan::HashAggregate {
                input,
                group_by,
                aggs,
                mode,
            } => {
                if *mode != AggregateMode::Single
                    && aggs.iter().any(|a| a.func == AggregateFunction::Avg)
                {
                    return Err(CommonError::InvalidPlan(
                        "AVG must be rewritten as SUM / COUNT before splitting an aggregate".into(),
                    ));
                }
                aggregate_schema(&input.schema()?, group_by, aggs)
            }
            PhysicalPlan::Sort { input, keys } | PhysicalPlan::TopN { input, keys, .. } => {
                let schema = input.schema()?;
                check_sort_keys(&schema, keys)?;
                Ok(schema)
            }
            PhysicalPlan::Limit { input, .. } => input.schema(),
            PhysicalPlan::Exchange {
                input,
                distribution,
            } => {
                let schema = input.schema()?;
                if let Distribution::Hash(keys) = distribution {
                    check_columns(&schema, keys)?;
                }
                Ok(schema)
            }
        }
    }
}

fn check_columns(schema: &Schema, columns: &[usize]) -> Result<()> {
    match columns.iter().find(|&&c| c >= schema.len()) {
        Some(&index) => Err(CommonError::ColumnOutOfRange {
            index,
            len: schema.len(),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DataType, Field};

    fn scan() -> Box<PhysicalPlan> {
        let columns = ["a", "b"].map(|name| Field::new(name, DataType::Int64));
        Box::new(PhysicalPlan::Scan {
            table: "t".into(),
            schema: Schema::new(columns.to_vec()),
        })
    }

    #[test]
    fn schema_rejects_bad_column_indices_and_split_avg() {
        let join = |left_keys: Vec<usize>, right_keys: Vec<usize>| PhysicalPlan::HashJoin {
            left: scan(),
            right: scan(),
            left_keys,
            right_keys,
            filter: None,
        };
        assert!(join(vec![1], vec![0]).schema().is_ok());
        assert!(join(vec![0, 1], vec![0]).schema().is_err());
        assert!(join(vec![0], vec![2]).schema().is_err());

        let exchange = PhysicalPlan::Exchange {
            input: scan(),
            distribution: Distribution::Hash(vec![2]),
        };
        assert!(exchange.schema().is_err());

        let split_avg = PhysicalPlan::HashAggregate {
            input: scan(),
            group_by: vec![],
            aggs: vec![AggregateCall::new(AggregateFunction::Avg, Some(0), "a")],
            mode: AggregateMode::Partial,
        };
        assert!(split_avg.schema().is_err());
    }
}
