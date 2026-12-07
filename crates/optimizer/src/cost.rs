//! Estimates the work of local physical plans using table row counts.
//!
//! These estimates are deliberately simple: they are useful for comparing alternatives,
//! not predictions of elapsed time. All alternatives must use the same cost model.

use common::{Expr, PhysicalPlan, Result};

/// Comparable units of estimated work. Network is zero for local plans.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Cost {
    pub cpu: f64,
    pub io: f64,
    pub network: f64,
}

impl Cost {
    pub fn total(self) -> f64 {
        self.cpu + self.io + self.network
    }

    fn cpu(amount: f64) -> Self {
        Self {
            cpu: amount,
            io: 0.0,
            network: 0.0,
        }
    }
}

impl std::ops::Add for Cost {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            cpu: self.cpu + other.cpu,
            io: self.io + other.io,
            network: self.network + other.network,
        }
    }
}

/// Estimated work and output cardinality for a physical subtree.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Estimate {
    pub rows: f64,
    /// An upper bound on the distinct values of a column of the output, standing in for
    /// the distinct-value statistics the catalog does not have: the rows before any
    /// filter. A filter removes rows but leaves most of the key values a later join
    /// matches against.
    pub distinct: f64,
    pub cost: Cost,
}

/// Estimates a local plan. `rows` looks up the row count of a named table.
pub fn estimate(plan: &PhysicalPlan, rows: &impl Fn(&str) -> Result<u64>) -> Result<Estimate> {
    let child = |input: &PhysicalPlan| estimate(input, rows);
    let result = match plan {
        PhysicalPlan::Scan { table, .. } => {
            let n = rows(table)? as f64;
            Estimate {
                rows: n,
                distinct: n,
                cost: Cost {
                    cpu: 0.0,
                    io: n,
                    network: 0.0,
                },
            }
        }
        PhysicalPlan::Filter { input, .. } => {
            let input = child(input)?;
            Estimate {
                rows: input.rows * 0.25,
                cost: input.cost + Cost::cpu(input.rows),
                ..input
            }
        }
        PhysicalPlan::Project { input, exprs, .. } => {
            let input = child(input)?;
            // InputRef projections share Arrow arrays; computed expressions do real work.
            let per_row = if exprs.iter().all(|expr| matches!(expr, Expr::InputRef(_))) {
                0.001
            } else {
                0.1
            };
            Estimate {
                cost: input.cost + Cost::cpu(input.rows * per_row),
                ..input
            }
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            filter,
            ..
        } => {
            let left = child(left)?;
            let right = child(right)?;
            let pairs = if left_keys.is_empty() {
                left.rows * right.rows
            } else {
                // The textbook estimate |L| * |R| / distinct key values. In a key /
                // foreign-key join, the usual kind, the key's distinct values are the rows
                // of the smaller (key) side before filters, so each row of the other side
                // finds about one match, and a filter on the key side keeps its fraction.
                left.rows * right.rows / left.distinct.min(right.distinct).max(1.0)
            };
            let output = if filter.is_some() {
                pairs * 0.25
            } else {
                pairs
            };
            Estimate {
                rows: output,
                distinct: left.distinct.max(right.distinct).max(output),
                cost: left.cost + right.cost + Cost::cpu(left.rows + right.rows * 2.0 + pairs),
            }
        }
        PhysicalPlan::HashAggregate {
            input, group_by, ..
        } => {
            let input = child(input)?;
            let rows = if group_by.is_empty() {
                1.0
            } else {
                input.rows * 0.1
            };
            Estimate {
                rows,
                distinct: rows,
                cost: input.cost + Cost::cpu(input.rows),
            }
        }
        PhysicalPlan::Sort { input, .. } => {
            let input = child(input)?;
            Estimate {
                cost: input.cost + Cost::cpu(input.rows * input.rows.max(2.0).log2()),
                ..input
            }
        }
        PhysicalPlan::TopN { input, fetch, .. } => {
            let input = child(input)?;
            let rows = input.rows.min(*fetch as f64);
            Estimate {
                rows,
                distinct: rows,
                cost: input.cost + Cost::cpu(input.rows * (*fetch as f64).max(2.0).log2()),
            }
        }
        PhysicalPlan::Limit { input, fetch } => {
            let input = child(input)?;
            let rows = input.rows.min(*fetch as f64);
            Estimate {
                rows,
                distinct: rows,
                cost: input.cost,
            }
        }
        PhysicalPlan::Exchange { .. } | PhysicalPlan::StageInput { .. } => {
            return Err(common::CommonError::InvalidPlan(
                "local cost model cannot estimate distributed plans".into(),
            ));
        }
    };
    if !result.rows.is_finite() || !result.cost.total().is_finite() {
        return Err(common::CommonError::InvalidPlan(
            "local cost estimate exceeds the supported range".into(),
        ));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use common::{DataType, Field, LogicalPlan, Schema};

    use super::*;

    #[test]
    fn rejects_nonfinite_estimates() {
        let scan = || {
            LogicalPlan::scan(
                "t",
                Schema::new(vec![Field::qualified("t", "id", DataType::Int64)]),
            )
        };
        let mut logical = scan();
        for _ in 0..20 {
            logical = logical.join(scan(), Expr::lit(true));
        }
        let physical = crate::to_physical(&logical).unwrap();
        let error = estimate(&physical, &|_| Ok(u64::MAX)).unwrap_err();
        assert!(error.to_string().contains("exceeds the supported range"));
    }
}
