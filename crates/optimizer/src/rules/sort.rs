//! Rules for Sort and Limit.

use common::{Expr, LogicalPlan, Result, SortKey};

use crate::rule::Rule;

/// `Limit(Limit(x, a), b)` → `Limit(x, min(a, b))`.
pub struct LimitMerge;

/// Removes a Sort whose order is thrown away: one with no keys, one directly below
/// another Sort, an Aggregate or a Join (SQL gives their output no order).
pub struct SortRemove;

/// `Sort(Project(x))` → `Project(Sort(x))` when every sort key is a plain column of `x`.
/// Moving the Sort down lets `Limit(Sort)` become a top-N directly on `x`, so the Project
/// runs on the few rows that are kept instead of on all of them.
pub struct SortProjectTranspose;

/// `Limit(Project(x))` → `Project(Limit(x))`: a Project changes no row count, so it can
/// run after the Limit, on fewer rows.
pub struct LimitProjectTranspose;

impl Rule for LimitMerge {
    fn name(&self) -> &'static str {
        "LimitMerge"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Limit { input, fetch } = plan
            && let LogicalPlan::Limit {
                input: inner,
                fetch: inner_fetch,
            } = input.as_ref()
        {
            return Ok(Some(inner.as_ref().clone().limit(*fetch.min(inner_fetch))));
        }
        Ok(None)
    }
}

/// The input of `plan` if `plan` is a Sort.
fn unsorted(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::Sort { input, .. } => Some(input),
        _ => None,
    }
}

impl Rule for SortRemove {
    fn name(&self) -> &'static str {
        "SortRemove"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        Ok(match plan {
            LogicalPlan::Sort { input, keys } if keys.is_empty() => Some(input.as_ref().clone()),
            LogicalPlan::Sort { input, keys } => {
                unsorted(input).map(|below| below.clone().sort(keys.clone()))
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                unsorted(input).map(|below| below.clone().aggregate(group_by.clone(), aggs.clone()))
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
            } => {
                let (l, r) = (unsorted(left), unsorted(right));
                (l.is_some() || r.is_some()).then(|| {
                    let l = l.unwrap_or(left).clone();
                    let r = r.unwrap_or(right).clone();
                    l.join(r, condition.clone())
                })
            }
            _ => None,
        })
    }
}

impl Rule for SortProjectTranspose {
    fn name(&self) -> &'static str {
        "SortProjectTranspose"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Sort { input, keys } = plan else {
            return Ok(None);
        };
        let LogicalPlan::Project {
            input: below,
            exprs,
            names,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let Some(keys) = keys
            .iter()
            .map(|key| match exprs.get(key.column) {
                Some(Expr::InputRef(column)) => Some(SortKey {
                    column: *column,
                    ascending: key.ascending,
                }),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let sorted = below.as_ref().clone().sort(keys);
        Ok(Some(sorted.project(exprs.clone(), names.clone())))
    }
}

impl Rule for LimitProjectTranspose {
    fn name(&self) -> &'static str {
        "LimitProjectTranspose"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Limit { input, fetch } = plan
            && let LogicalPlan::Project {
                input: below,
                exprs,
                names,
            } = input.as_ref()
        {
            let limited = below.as_ref().clone().limit(*fetch);
            return Ok(Some(limited.project(exprs.clone(), names.clone())));
        }
        Ok(None)
    }
}
