//! Rules that move filters toward the tables, so fewer rows flow through the plan.

use common::index::{input_refs, remap, shift, substitute};
use common::{Expr, LogicalPlan, Result};

use crate::rule::Rule;

/// `Filter(Filter(x, a), b)` → `Filter(x, a AND b)`.
pub struct FilterMerge;

/// `Filter(Project(x), p)` → `Project(Filter(x, p'))`, where `p'` is `p` with each column
/// replaced by the project expression that computes it.
pub struct FilterProjectTranspose;

/// `Filter(Join(l, r))`: each conjunct of the filter goes as deep as it can. One that only
/// reads left columns becomes a filter on `l`, one that only reads right columns a filter
/// on `r`, and the rest join the join condition.
pub struct FilterIntoJoin;

/// The same split for the conjuncts of a join's own condition: one that only reads one
/// side moves down to that side.
pub struct JoinConditionPush;

/// `Filter(Aggregate(x))`: conjuncts that only read grouping columns move below the
/// Aggregate. Keeping or dropping a whole group gives the same result as dropping its
/// rows before grouping.
pub struct FilterAggregateTranspose;

impl Rule for FilterMerge {
    fn name(&self) -> &'static str {
        "FilterMerge"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Filter { input, predicate } = plan
            && let LogicalPlan::Filter {
                input: inner,
                predicate: inner_predicate,
            } = input.as_ref()
        {
            let merged = Expr::and(inner_predicate.clone(), predicate.clone());
            return Ok(Some(inner.as_ref().clone().filter(merged)));
        }
        Ok(None)
    }
}

impl Rule for FilterProjectTranspose {
    fn name(&self) -> &'static str {
        "FilterProjectTranspose"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        if let LogicalPlan::Filter { input, predicate } = plan
            && let LogicalPlan::Project {
                input: below,
                exprs,
                names,
            } = input.as_ref()
        {
            let pushed = substitute(predicate, exprs)?;
            let filtered = below.as_ref().clone().filter(pushed);
            return Ok(Some(filtered.project(exprs.clone(), names.clone())));
        }
        Ok(None)
    }
}

/// Conjuncts sorted by which side of a join they read.
struct Sides {
    /// Only left columns (or no columns at all).
    left: Vec<Expr>,
    /// Only right columns, renumbered from 0 for the right input.
    right: Vec<Expr>,
    /// Columns from both sides: they must stay at the join.
    both: Vec<Expr>,
}

fn split_by_side<'a>(
    conjuncts: impl IntoIterator<Item = &'a Expr>,
    left_width: usize,
) -> Result<Sides> {
    let mut sides = Sides {
        left: Vec::new(),
        right: Vec::new(),
        both: Vec::new(),
    };
    for part in conjuncts {
        let refs = input_refs(part);
        if refs.iter().all(|&i| i < left_width) {
            sides.left.push(part.clone());
        } else if refs.iter().all(|&i| i >= left_width) {
            sides.right.push(shift(part, -(left_width as isize))?);
        } else {
            sides.both.push(part.clone());
        }
    }
    Ok(sides)
}

/// Adds `conjuncts` as a filter on `plan`, if there are any.
fn filtered(plan: &LogicalPlan, conjuncts: Vec<Expr>) -> LogicalPlan {
    match Expr::conjunction(conjuncts) {
        Some(predicate) => plan.clone().filter(predicate),
        None => plan.clone(),
    }
}

impl Rule for FilterIntoJoin {
    fn name(&self) -> &'static str {
        "FilterIntoJoin"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Filter { input, predicate } = plan else {
            return Ok(None);
        };
        let LogicalPlan::Join {
            left,
            right,
            condition,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let sides = split_by_side(predicate.conjuncts(), left.schema()?.len())?;
        let mut condition_parts = vec![condition.clone()];
        condition_parts.extend(sides.both);
        let condition = Expr::conjunction(condition_parts).expect("not empty");
        Ok(Some(
            filtered(left, sides.left).join(filtered(right, sides.right), condition),
        ))
    }
}

impl Rule for JoinConditionPush {
    fn name(&self) -> &'static str {
        "JoinConditionPush"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Join {
            left,
            right,
            condition,
        } = plan
        else {
            return Ok(None);
        };
        // A conjunct with no columns (a constant) stays where it is.
        let conjuncts: Vec<&Expr> = condition.conjuncts();
        let (constant, columns): (Vec<&Expr>, Vec<&Expr>) = conjuncts
            .into_iter()
            .partition(|e| input_refs(e).is_empty());
        let sides = split_by_side(columns, left.schema()?.len())?;
        if sides.left.is_empty() && sides.right.is_empty() {
            return Ok(None);
        }
        let mut remaining: Vec<Expr> = constant.into_iter().cloned().collect();
        remaining.extend(sides.both);
        let condition = Expr::conjunction(remaining).unwrap_or(Expr::lit(true));
        Ok(Some(
            filtered(left, sides.left).join(filtered(right, sides.right), condition),
        ))
    }
}

impl Rule for FilterAggregateTranspose {
    fn name(&self) -> &'static str {
        "FilterAggregateTranspose"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Filter { input, predicate } = plan else {
            return Ok(None);
        };
        let LogicalPlan::Aggregate {
            input: below,
            group_by,
            aggs,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        // Output column i < group_by.len() is input column group_by[i].
        let mapping: Vec<Option<usize>> = (0..group_by.len() + aggs.len())
            .map(|i| group_by.get(i).copied())
            .collect();
        let (mut pushed, mut kept) = (Vec::new(), Vec::new());
        for part in predicate.conjuncts() {
            let refs = input_refs(part);
            // Constants stay above: without GROUP BY, `FALSE` below the Aggregate would
            // still give one row (COUNT = 0) instead of none.
            if !refs.is_empty() && refs.iter().all(|&i| i < group_by.len()) {
                pushed.push(remap(part, &mapping)?);
            } else {
                kept.push(part.clone());
            }
        }
        if pushed.is_empty() {
            return Ok(None);
        }
        let aggregate = filtered(below, pushed).aggregate(group_by.clone(), aggs.clone());
        Ok(Some(filtered(&aggregate, kept)))
    }
}
