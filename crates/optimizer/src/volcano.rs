//! A local cost-based search over equivalent physical plans.
//!
//! Each memo group contains equivalent logical trees and the cheapest implementation
//! found for each required trait set. Search is bounded and estimates are approximate,
//! so this is not an exhaustive or globally optimal search. It considers join association,
//! connected join subsets, and swapped inputs. A projection restores the original column
//! order after reordering, because expressions above use positional references.
//! Distributed traits and exchange placement are a second pass, in [`plan_distributed`].

use std::collections::{HashMap, HashSet};

use common::index::remap;
use common::{
    AggregateMode, BinaryOp, Collation, Convention, Distribution, Expr, LogicalPlan, PhysicalPlan,
    Result, TraitSet,
};

use crate::cost::{Estimate, estimate};
use crate::naive::split_join_condition;

mod distributed;
mod join_order;

pub use distributed::{plan_distributed, plan_distributed_with_traits};

/// The chosen plan and its estimated cost.
#[derive(Debug, Clone)]
pub struct BestPlan {
    pub plan: PhysicalPlan,
    pub estimate: Estimate,
}

/// Association is limited to small join graphs and a bounded number of expressions.
const MAX_JOIN_INPUTS: usize = 6;
const MAX_EXPRESSIONS: usize = 128;

struct Group {
    expressions: Vec<LogicalPlan>,
    best: HashMap<TraitSet, BestPlan>,
    active: HashSet<TraitSet>,
}

#[derive(Default)]
struct Memo {
    groups: Vec<Group>,
    by_expression: HashMap<LogicalPlan, usize>,
}

/// Search for a local plan using table row counts supplied by the caller.
pub fn plan(logical: &LogicalPlan, rows: &impl Fn(&str) -> Result<u64>) -> Result<BestPlan> {
    let required = TraitSet {
        convention: Convention::Worker,
        distribution: Distribution::Singleton,
        collation: Collation::none(),
    };
    plan_with_traits(logical, rows, &required)
}

/// Search for a local plan with the given requirements.
///
/// supports Worker convention, Singleton or Any distribution, and no required
/// collation. Other requirements are rejected until distributed trait enforcement exists.
pub fn plan_with_traits(
    logical: &LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    required: &TraitSet,
) -> Result<BestPlan> {
    if required.convention != Convention::Worker
        || !matches!(
            required.distribution,
            Distribution::Singleton | Distribution::Any
        )
        || !required.collation.is_none()
    {
        return Err(common::CommonError::InvalidPlan(format!(
            "local planner does not support required traits {required}"
        )));
    }
    logical.schema()?;
    let mut memo = Memo::default();
    best(logical, rows, &mut memo, required)
}

fn best(
    logical: &LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    memo: &mut Memo,
    required: &TraitSet,
) -> Result<BestPlan> {
    let id = if let Some(&group) = memo.by_expression.get(logical) {
        group
    } else {
        let expressions = equivalent_expressions(logical)?;
        let id = memo.groups.len();
        for expr in &expressions {
            memo.by_expression.entry(expr.clone()).or_insert(id);
        }
        memo.groups.push(Group {
            expressions,
            best: HashMap::new(),
            active: HashSet::new(),
        });
        id
    };
    if let Some(found) = memo.groups[id].best.get(required) {
        return Ok(found.clone());
    }
    if !memo.groups[id].active.insert(required.clone()) {
        return Err(common::CommonError::InvalidPlan(
            "cycle in local planner memo".into(),
        ));
    }

    // Always retain the baseline: estimates of equivalent trees can differ because
    // selectivity is approximate, so locally cheapest children need not minimize the
    // estimated cost of their parent.
    let baseline = crate::to_physical(logical)?;
    let mut result = BestPlan {
        estimate: estimate(&baseline, rows)?,
        plan: baseline,
    };
    let expressions = memo.groups[id].expressions.clone();
    for expression in &expressions {
        if let Some(candidate) = implement(
            expression,
            rows,
            memo,
            required,
            result.estimate.cost.total(),
        )? {
            let estimate = estimate(&candidate, rows)?;
            if estimate.cost.total() < result.estimate.cost.total() {
                result = BestPlan {
                    plan: candidate,
                    estimate,
                };
            }
        }
        if let Some(candidate) =
            join_order::search(logical, rows, memo, required, result.estimate.cost.total())?
        {
            result = candidate;
        }
    }
    memo.groups[id].active.remove(required);
    memo.groups[id]
        .best
        .insert(required.clone(), result.clone());
    Ok(result)
}

fn implement(
    logical: &LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    memo: &mut Memo,
    required: &TraitSet,
    bound: f64,
) -> Result<Option<PhysicalPlan>> {
    Ok(Some(match logical {
        LogicalPlan::Scan { table, schema } => PhysicalPlan::Scan {
            table: table.clone(),
            schema: schema.clone(),
        },
        LogicalPlan::Filter { input, predicate } => PhysicalPlan::Filter {
            input: Box::new(best(input, rows, memo, required)?.plan),
            predicate: predicate.clone(),
        },
        LogicalPlan::Project {
            input,
            exprs,
            names,
        } => PhysicalPlan::Project {
            input: Box::new(best(input, rows, memo, required)?.plan),
            exprs: exprs.clone(),
            names: names.clone(),
        },
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggs,
        } => PhysicalPlan::HashAggregate {
            input: Box::new(best(input, rows, memo, required)?.plan),
            group_by: group_by.clone(),
            aggs: aggs.clone(),
            mode: AggregateMode::Single,
        },
        LogicalPlan::Sort { input, keys } => PhysicalPlan::Sort {
            input: Box::new(best(input, rows, memo, required)?.plan),
            keys: keys.clone(),
        },
        LogicalPlan::Limit { input, fetch } => match input.as_ref() {
            LogicalPlan::Sort { input, keys } => PhysicalPlan::TopN {
                input: Box::new(best(input, rows, memo, required)?.plan),
                keys: keys.clone(),
                fetch: *fetch,
            },
            _ => PhysicalPlan::Limit {
                input: Box::new(best(input, rows, memo, required)?.plan),
                fetch: *fetch,
            },
        },
        LogicalPlan::Join {
            left,
            right,
            condition,
        } => {
            let left_schema = left.schema()?;
            let right_schema = right.schema()?;
            let left_best = best(left, rows, memo, required)?;
            let right_best = best(right, rows, memo, required)?;
            // With these chosen children, the join cannot beat the incumbent when
            // their combined cost already exceeds it.
            if left_best.estimate.cost.total() + right_best.estimate.cost.total() >= bound {
                return Ok(None);
            }
            let left_plan = left_best.plan;
            let right_plan = right_best.plan;
            let split = split_join_condition(condition, &left_schema, &right_schema);
            let original = PhysicalPlan::HashJoin {
                left: Box::new(left_plan.clone()),
                right: Box::new(right_plan.clone()),
                left_keys: split.left_keys,
                right_keys: split.right_keys,
                filter: split.filter,
            };

            // Moving a residual expression can change which rows encounter runtime errors.
            if matches!(
                &original,
                PhysicalPlan::HashJoin {
                    filter: Some(_),
                    ..
                }
            ) {
                return Ok(Some(original));
            }
            let l = left_schema.len();
            let r = right_schema.len();
            let mapping: Vec<Option<usize>> = (0..l + r)
                .map(|i| Some(if i < l { r + i } else { i - l }))
                .collect();
            let swapped_condition = remap(condition, &mapping)?;
            let swapped = split_join_condition(&swapped_condition, &right_schema, &left_schema);
            let join = PhysicalPlan::HashJoin {
                left: Box::new(right_plan),
                right: Box::new(left_plan),
                left_keys: swapped.left_keys,
                right_keys: swapped.right_keys,
                filter: swapped.filter,
            };
            let restored = PhysicalPlan::Project {
                input: Box::new(join),
                exprs: mapping
                    .iter()
                    .map(|index| Expr::col(index.expect("complete mapping")))
                    .collect(),
                names: left_schema
                    .fields()
                    .iter()
                    .chain(right_schema.fields())
                    .map(|field| field.name.clone())
                    .collect(),
            };
            if estimate(&restored, rows)?.cost.total() < estimate(&original, rows)?.cost.total() {
                restored
            } else {
                original
            }
        }
    }))
}

fn join_inputs(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Join { left, right, .. } => join_inputs(left) + join_inputs(right),
        _ => 1,
    }
}

fn equivalent_expressions(plan: &LogicalPlan) -> Result<Vec<LogicalPlan>> {
    let mut expressions = vec![plan.clone()];
    if join_inputs(plan) > MAX_JOIN_INPUTS {
        return Ok(expressions);
    }
    let mut seen = HashSet::from([plan.clone()]);
    let mut next = 0;
    while next < expressions.len() && expressions.len() < MAX_EXPRESSIONS {
        for candidate in rotations(&expressions[next])? {
            if seen.insert(candidate.clone()) {
                expressions.push(candidate);
                if expressions.len() == MAX_EXPRESSIONS {
                    break;
                }
            }
        }
        next += 1;
    }
    Ok(expressions)
}

/// One association at any join in this contiguous join tree.
fn rotations(plan: &LogicalPlan) -> Result<Vec<LogicalPlan>> {
    let mut alternatives = Vec::new();
    if let Some(alternative) = associate_right(plan)? {
        alternatives.push(alternative);
    }
    if let Some(alternative) = associate_left(plan)? {
        alternatives.push(alternative);
    }
    if let LogicalPlan::Join { left, right, .. } = plan {
        for alternative in rotations(left)? {
            alternatives.push(plan.with_inputs(vec![alternative, right.as_ref().clone()]));
        }
        for alternative in rotations(right)? {
            alternatives.push(plan.with_inputs(vec![left.as_ref().clone(), alternative]));
        }
    }
    Ok(alternatives)
}

fn simple_equalities(condition: &Expr) -> bool {
    condition.conjuncts().iter().all(|part| {
        matches!(
            part,
            Expr::BinaryOp { op: BinaryOp::Eq, left, right }
                if matches!(left.as_ref(), Expr::InputRef(_))
                    && matches!(right.as_ref(), Expr::InputRef(_))
        )
    })
}

fn join_has_only_keys(plan: &LogicalPlan) -> Result<bool> {
    let LogicalPlan::Join {
        left,
        right,
        condition,
    } = plan
    else {
        return Ok(false);
    };
    let split = split_join_condition(condition, &left.schema()?, &right.schema()?);
    Ok(!split.left_keys.is_empty() && split.filter.is_none())
}

/// Transform `(A join B) join C` into `A join (B join C)` when an upper equijoin
/// connects B to C. Column order stays A, B, C. More complex predicates remain in
/// their original tree rather than changing when potentially failing expressions run.
fn associate_right(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Join {
        left,
        right: c,
        condition: outer,
    } = plan
    else {
        return Ok(None);
    };
    let LogicalPlan::Join {
        left: a,
        right: b,
        condition: inner,
    } = left.as_ref()
    else {
        return Ok(None);
    };
    if !simple_equalities(inner)
        || !simple_equalities(outer)
        || !join_has_only_keys(left)?
        || !join_has_only_keys(plan)?
    {
        return Ok(None);
    }
    let a_width = a.schema()?.len();
    let b_end = a_width + b.schema()?.len();
    let mut lower = Vec::new();
    let mut upper: Vec<Expr> = inner.conjuncts().into_iter().cloned().collect();
    for expr in outer.conjuncts() {
        let refs = common::index::input_refs(expr);
        if refs.iter().any(|&i| i >= a_width && i < b_end)
            && refs.iter().any(|&i| i >= b_end)
            && refs.iter().all(|&i| i >= a_width)
        {
            lower.push(common::index::shift(expr, -(a_width as isize))?);
        } else {
            upper.push(expr.clone());
        }
    }
    let Some(lower_condition) = Expr::conjunction(lower) else {
        return Ok(None);
    };
    let Some(upper_condition) = Expr::conjunction(upper) else {
        return Ok(None);
    };
    let alternative = a.as_ref().clone().join(
        b.as_ref().clone().join(c.as_ref().clone(), lower_condition),
        upper_condition,
    );
    if let LogicalPlan::Join { right, .. } = &alternative
        && join_has_only_keys(right)?
        && join_has_only_keys(&alternative)?
    {
        return Ok(Some(alternative));
    }
    Ok(None)
}

/// Reverse of `associate_right`, keeping the output columns in A, B, C order.
fn associate_left(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Join {
        left: a,
        right,
        condition: outer,
    } = plan
    else {
        return Ok(None);
    };
    let LogicalPlan::Join {
        left: b,
        right: c,
        condition: inner,
    } = right.as_ref()
    else {
        return Ok(None);
    };
    if !simple_equalities(inner)
        || !simple_equalities(outer)
        || !join_has_only_keys(right)?
        || !join_has_only_keys(plan)?
    {
        return Ok(None);
    }
    let a_width = a.schema()?.len();
    let b_end = a_width + b.schema()?.len();
    let mut lower = Vec::new();
    let mut upper = vec![common::index::shift(inner, a_width as isize)?];
    for expr in outer.conjuncts() {
        let refs = common::index::input_refs(expr);
        if refs.iter().any(|&i| i < a_width)
            && refs.iter().any(|&i| i >= a_width && i < b_end)
            && refs.iter().all(|&i| i < b_end)
        {
            lower.push(expr.clone());
        } else {
            upper.push(expr.clone());
        }
    }
    let Some(lower_condition) = Expr::conjunction(lower) else {
        return Ok(None);
    };
    let Some(upper_condition) = Expr::conjunction(upper) else {
        return Ok(None);
    };
    let alternative = a
        .as_ref()
        .clone()
        .join(b.as_ref().clone(), lower_condition)
        .join(c.as_ref().clone(), upper_condition);
    if let LogicalPlan::Join { left, .. } = &alternative
        && join_has_only_keys(left)?
        && join_has_only_keys(&alternative)?
    {
        return Ok(Some(alternative));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use common::{BinaryOp, CommonError, DataType, Field, Schema};

    use super::*;

    fn scan(name: &str) -> LogicalPlan {
        LogicalPlan::scan(
            name,
            Schema::new(vec![Field::qualified(name, "id", DataType::Int64)]),
        )
    }

    /// A scan with a filter: estimated to keep a quarter of its rows, yet still to match
    /// every key value, so joining it early makes the intermediate results smaller.
    fn filtered(name: &str) -> LogicalPlan {
        scan(name).filter(Expr::binary(BinaryOp::Gt, Expr::col(0), Expr::lit(0_i64)))
    }

    #[test]
    fn swaps_build_side_and_restores_column_order() {
        let logical = scan("small").join(
            scan("large"),
            Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(1)),
        );
        let rows = |name: &str| Ok(if name == "small" { 10 } else { 1000 });
        let best = plan(&logical, &rows).unwrap();
        assert_eq!(best.plan.schema().unwrap(), logical.schema().unwrap());
        let PhysicalPlan::Project { input, exprs, .. } = &best.plan else {
            panic!("expected restoring projection");
        };
        assert_eq!(exprs, &[Expr::col(1), Expr::col(0)]);
        let PhysicalPlan::HashJoin { left, right, .. } = input.as_ref() else {
            panic!("expected hash join");
        };
        assert!(matches!(left.as_ref(), PhysicalPlan::Scan { table, .. } if table == "large"));
        assert!(matches!(right.as_ref(), PhysicalPlan::Scan { table, .. } if table == "small"));
        let baseline = crate::to_physical(&logical).unwrap();
        assert!(best.estimate.cost.total() < estimate(&baseline, &rows).unwrap().cost.total());
    }

    #[test]
    fn missing_statistics_are_reported() {
        let err = plan(&scan("missing"), &|name| {
            Err(CommonError::InvalidPlan(format!("missing table {name}")))
        })
        .unwrap_err();
        assert!(err.to_string().contains("missing table missing"));
    }

    #[test]
    fn leaves_joins_with_residual_filters_in_the_original_order() {
        let condition = Expr::and(
            Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(1)),
            Expr::binary(BinaryOp::Gt, Expr::col(1), Expr::lit(0_i64)),
        );
        let logical = scan("small").join(scan("large"), condition);
        let rows = |name: &str| Ok(if name == "small" { 1 } else { 1000 });
        let chosen = plan(&logical, &rows).unwrap();
        let PhysicalPlan::HashJoin { left, .. } = chosen.plan else {
            panic!("expected an unswapped join");
        };
        assert!(matches!(left.as_ref(), PhysicalPlan::Scan { table, .. } if table == "small"));
    }

    #[test]
    fn associates_joins_when_it_reduces_estimated_work() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        let logical = scan("a")
            .join(scan("b"), eq(0, 1))
            .join(filtered("c"), eq(1, 2));
        let rows = |name: &str| Ok(if name == "c" { 100 } else { 1000 });
        let alternative = associate_right(&logical).unwrap().unwrap();
        assert_eq!(alternative.schema().unwrap(), logical.schema().unwrap());
        let chosen = plan(&logical, &rows).unwrap();
        let baseline = estimate(&crate::to_physical(&logical).unwrap(), &rows).unwrap();
        assert!(chosen.estimate.cost.total() < baseline.cost.total());
    }

    #[test]
    fn memo_enumerates_equivalent_join_trees_in_both_directions() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        let logical = scan("a")
            .join(scan("b"), eq(0, 1))
            .join(scan("c"), eq(1, 2))
            .join(scan("d"), eq(2, 3));
        let alternatives = equivalent_expressions(&logical).unwrap();
        assert!(alternatives.len() >= 4, "{alternatives:#?}");
        for alternative in &alternatives {
            assert_eq!(alternative.schema().unwrap(), logical.schema().unwrap());
        }
        let right = associate_right(&logical).unwrap().unwrap();
        let restored = associate_left(&right).unwrap().unwrap();
        assert_eq!(restored, logical);
    }

    #[test]
    fn association_does_not_move_complex_predicates() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        let inner = scan("a").join(scan("b"), eq(0, 1));
        let condition = Expr::and(
            eq(1, 2),
            Expr::binary(BinaryOp::Gt, Expr::col(0), Expr::lit(0_i64)),
        );
        let logical = inner.join(scan("c"), condition);
        assert!(associate_right(&logical).unwrap().is_none());
    }

    #[test]
    fn association_does_not_move_type_mismatched_comparisons() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        let c = LogicalPlan::scan(
            "c",
            Schema::new(vec![Field::qualified("c", "id", DataType::Utf8)]),
        );
        let logical = scan("a").join(scan("b"), eq(0, 1)).join(c, eq(1, 2));
        assert!(associate_right(&logical).unwrap().is_none());
    }

    #[test]
    fn memo_keeps_separate_results_for_local_trait_requirements() {
        let logical = scan("a");
        let singleton = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Singleton,
            collation: Collation::none(),
        };
        let any = TraitSet {
            distribution: Distribution::Any,
            ..singleton.clone()
        };
        let mut memo = Memo::default();
        let first = best(&logical, &|_| Ok(3), &mut memo, &singleton).unwrap();
        let second = best(&logical, &|_| Ok(3), &mut memo, &any).unwrap();
        assert_eq!(first.plan, second.plan);
        assert_eq!(memo.groups[0].best.len(), 2);

        let hash = TraitSet {
            distribution: Distribution::Hash(vec![0]),
            ..singleton.clone()
        };
        assert!(plan_with_traits(&logical, &|_| Ok(3), &hash).is_err());
        let sorted = TraitSet {
            collation: Collation(vec![common::SortKey::asc(0)]),
            ..singleton.clone()
        };
        assert!(plan_with_traits(&logical, &|_| Ok(3), &sorted).is_err());
        let postgres = TraitSet {
            convention: Convention::Postgres,
            ..singleton
        };
        assert!(plan_with_traits(&logical, &|_| Ok(3), &postgres).is_err());
    }

    #[test]
    fn chooses_non_adjacent_join_inputs() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        // The second predicate connects A to C, not B to C, so association alone cannot
        // create the cheaper A-C intermediate result.
        let logical = scan("a")
            .join(scan("b"), eq(0, 1))
            .join(filtered("c"), eq(0, 2));
        assert!(associate_right(&logical).unwrap().is_none());
        let rows = |name: &str| Ok(if name == "c" { 100 } else { 1000 });
        let best = plan(&logical, &rows).unwrap();
        let baseline = estimate(&crate::to_physical(&logical).unwrap(), &rows).unwrap();
        assert!(best.estimate.cost.total() < baseline.cost.total());
        assert_eq!(best.plan.schema().unwrap(), logical.schema().unwrap());

        fn scans(plan: &PhysicalPlan) -> HashSet<&str> {
            match plan {
                PhysicalPlan::Scan { table, .. } => HashSet::from([table.as_str()]),
                _ => plan
                    .inputs()
                    .iter()
                    .flat_map(|child| scans(child))
                    .collect(),
            }
        }
        fn contains_ac_join(plan: &PhysicalPlan) -> bool {
            (matches!(plan, PhysicalPlan::HashJoin { .. })
                && scans(plan) == HashSet::from(["a", "c"]))
                || plan.inputs().iter().any(|child| contains_ac_join(child))
        }
        assert!(contains_ac_join(&best.plan), "{}", best.plan);
    }

    #[test]
    fn bounded_six_table_search_preserves_schema_and_baseline_cost() {
        let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
        let mut logical = scan("a");
        for (index, name) in ["b", "c", "d", "e", "f"].into_iter().enumerate() {
            let input = if name == "c" {
                filtered(name)
            } else {
                scan(name)
            };
            logical = logical.join(input, eq(0, index + 1));
        }
        let rows = |_: &str| Ok(100);
        let best = plan(&logical, &rows).unwrap();
        let baseline = estimate(&crate::to_physical(&logical).unwrap(), &rows).unwrap();
        assert!(best.estimate.cost.total() < baseline.cost.total());
        assert_eq!(best.plan.schema().unwrap(), logical.schema().unwrap());
    }
}
