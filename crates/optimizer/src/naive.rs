//! The simplest possible logical → physical translation: one physical operator per
//! logical operator, no choices and no cost model.
//!
//! It is the baseline. The Volcano planner (stage 7) replaces it with a cost-based search,
//! and its plans should never cost more than this one's.
//!
//! The only decisions made here are mechanical ones:
//! - **Join → HashJoin.** Every `left_col = right_col` conjunct of the join condition
//!   becomes a hash key; whatever is left over is checked as the join's filter. The right
//!   input is the build side, exactly as written in the query.
//! - **Sort + Limit → TopN**, which keeps only the best rows instead of sorting everything.
//! - **Aggregate → HashAggregate** in one step (no partial/final split).

use common::{AggregateMode, BinaryOp};
use common::{Expr, LogicalPlan, PhysicalPlan, Result, Schema};

/// Translates a validated logical plan into a physical plan for local execution.
pub fn to_physical(plan: &LogicalPlan) -> Result<PhysicalPlan> {
    let physical = |input: &LogicalPlan| to_physical(input).map(Box::new);
    Ok(match plan {
        LogicalPlan::Scan { table, schema } => PhysicalPlan::Scan {
            table: table.clone(),
            schema: schema.clone(),
        },
        LogicalPlan::Filter { input, predicate } => PhysicalPlan::Filter {
            input: physical(input)?,
            predicate: predicate.clone(),
        },
        LogicalPlan::Project {
            input,
            exprs,
            names,
        } => PhysicalPlan::Project {
            input: physical(input)?,
            exprs: exprs.clone(),
            names: names.clone(),
        },
        LogicalPlan::Join {
            left,
            right,
            condition,
        } => {
            let split = split_join_condition(condition, &left.schema()?, &right.schema()?);
            PhysicalPlan::HashJoin {
                left: physical(left)?,
                right: physical(right)?,
                left_keys: split.left_keys,
                right_keys: split.right_keys,
                filter: split.filter,
            }
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggs,
        } => PhysicalPlan::HashAggregate {
            input: physical(input)?,
            group_by: group_by.clone(),
            aggs: aggs.clone(),
            mode: AggregateMode::Single,
        },
        LogicalPlan::Limit { input, fetch } => match input.as_ref() {
            LogicalPlan::Sort { input, keys } => PhysicalPlan::TopN {
                input: physical(input)?,
                keys: keys.clone(),
                fetch: *fetch,
            },
            _ => PhysicalPlan::Limit {
                input: physical(input)?,
                fetch: *fetch,
            },
        },
        LogicalPlan::Sort { input, keys } => PhysicalPlan::Sort {
            input: physical(input)?,
            keys: keys.clone(),
        },
    })
}

/// A join condition split into hash keys and a leftover filter.
#[derive(Debug, PartialEq)]
pub struct JoinCondition {
    /// Key columns of the left input.
    pub left_keys: Vec<usize>,
    /// Key columns of the right input, numbered from 0 within the right input.
    pub right_keys: Vec<usize>,
    /// The conjuncts that are not simple key equalities, over the combined row.
    pub filter: Option<Expr>,
}

/// Splits `condition` (over the combined left + right row) into equi-join keys and a
/// filter. A conjunct is a key if it is `$a = $b` with one column from each side and the
/// same type on both; `TRUE` conjuncts are dropped.
pub fn split_join_condition(condition: &Expr, left: &Schema, right: &Schema) -> JoinCondition {
    let width = left.len();
    let combined = left.concat(right);
    let type_of = |i: usize| combined.field(i).map(|f| f.data_type);
    let mut split = JoinCondition {
        left_keys: Vec::new(),
        right_keys: Vec::new(),
        filter: None,
    };
    let mut rest = Vec::new();
    for part in condition.conjuncts() {
        if let Expr::BinaryOp {
            op: BinaryOp::Eq,
            left: a,
            right: b,
        } = part
            && let (Expr::InputRef(a), Expr::InputRef(b)) = (a.as_ref(), b.as_ref())
        {
            let (l, r) = if a < b { (*a, *b) } else { (*b, *a) };
            if l < width && r >= width && r < combined.len() && type_of(l) == type_of(r) {
                split.left_keys.push(l);
                split.right_keys.push(r - width);
                continue;
            }
        }
        if *part != Expr::lit(true) {
            rest.push(part.clone());
        }
    }
    split.filter = Expr::conjunction(rest);
    split
}

#[cfg(test)]
mod tests {
    use common::{DataType, Field, SortKey};

    use super::*;

    fn schema(table: &str, types: &[DataType]) -> Schema {
        Schema::new(
            types
                .iter()
                .enumerate()
                .map(|(i, t)| Field::qualified(table, format!("c{i}"), *t))
                .collect(),
        )
    }

    fn eq(a: usize, b: usize) -> Expr {
        Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b))
    }

    use DataType::{Float64 as F, Int64 as I, Utf8 as S};

    #[test]
    fn equalities_across_the_sides_become_keys() {
        // left: $0 $1 $2 | right: $3 $4
        let (left, right) = (schema("l", &[I, S, F]), schema("r", &[S, I]));
        // $4 = $0 (written right side first) AND $1 = $3
        let condition = Expr::and(eq(4, 0), eq(1, 3));
        let split = split_join_condition(&condition, &left, &right);
        assert_eq!(split.left_keys, [0, 1]);
        assert_eq!(split.right_keys, [1, 0]);
        assert_eq!(split.filter, None);
    }

    #[test]
    fn other_conjuncts_become_the_filter() {
        let (left, right) = (schema("l", &[I, S, F]), schema("r", &[S, I]));
        let same_side = eq(0, 2); // both columns on the left (and types differ)
        let not_equal = Expr::binary(BinaryOp::Lt, Expr::col(0), Expr::col(4));
        let wrong_types = eq(2, 4); // DOUBLE = BIGINT
        let condition = Expr::conjunction([
            same_side.clone(),
            eq(0, 4),
            not_equal.clone(),
            wrong_types.clone(),
        ])
        .unwrap();
        let split = split_join_condition(&condition, &left, &right);
        assert_eq!(split.left_keys, [0]);
        assert_eq!(split.right_keys, [1]);
        assert_eq!(
            split.filter,
            Expr::conjunction([same_side, not_equal, wrong_types])
        );
    }

    #[test]
    fn a_true_condition_is_a_cross_join() {
        let (left, right) = (schema("l", &[I]), schema("r", &[I]));
        let split = split_join_condition(&Expr::lit(true), &left, &right);
        assert!(split.left_keys.is_empty());
        assert_eq!(split.filter, None);
    }

    #[test]
    fn sort_then_limit_becomes_top_n() {
        let scan = LogicalPlan::scan("t", schema("t", &[I, F]));
        let plan = scan.clone().sort(vec![SortKey::desc(1)]).limit(10);
        assert_eq!(
            to_physical(&plan).unwrap().explain(),
            "TopN(keys=[$1 DESC], fetch=[10])\n  Scan(table=[t], columns=[c0, c1])\n"
        );
        let plain = scan.clone().limit(3);
        assert!(matches!(
            to_physical(&plain).unwrap(),
            PhysicalPlan::Limit { fetch: 3, .. }
        ));
        // A Sort with no Limit above it stays a full sort.
        let sorted = scan.sort(vec![SortKey::asc(0)]);
        assert!(matches!(
            to_physical(&sorted).unwrap(),
            PhysicalPlan::Sort { .. }
        ));
    }

    #[test]
    fn the_physical_plan_has_the_same_columns() {
        let scan = LogicalPlan::scan("t", schema("t", &[I, F]));
        let other = LogicalPlan::scan("u", schema("u", &[I]));
        let plan = scan.join(other, eq(0, 2)).filter(Expr::binary(
            BinaryOp::Gt,
            Expr::col(1),
            Expr::lit(1.0),
        ));
        assert_eq!(to_physical(&plan).unwrap().schema(), plan.schema());
    }
}
