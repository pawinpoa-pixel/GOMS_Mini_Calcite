//! One before/after snapshot per rewrite rule.
//!
//! Each test runs a single rule to a fixpoint on a small plan, and the snapshot shows the
//! plan before and after. Plans come from SQL over the TPC-H schemas where SQL can express
//! the pattern, and are built by hand where it cannot (for example a Filter above a
//! Project). Accept intended changes with `INSTA_UPDATE=always cargo test -p optimizer`.

use common::{AggregateCall, AggregateFunction, BinaryOp, Expr, LogicalPlan, SortKey};
use optimizer::rules::*;
use optimizer::{HepPlanner, HepProgram, Phase, Rule};
use sql::{TpchSchemas, plan_sql};

fn sql(text: &str) -> LogicalPlan {
    plan_sql(text, &TpchSchemas)
        .unwrap_or_else(|e| panic!("{text}: {e}"))
        .plan()
        .clone()
}

/// Runs `rule` alone to a fixpoint and shows the plan before and after.
fn rewrite(rule: impl Rule + 'static, plan: &LogicalPlan) -> String {
    let program = HepProgram {
        phases: vec![Phase::new("test", vec![Box::new(rule)])],
    };
    let result = HepPlanner::new(program).optimize(plan).unwrap();
    let fired = result.fired.len();
    assert!(fired > 0, "the rule did not fire on:\n{plan}");
    format!(
        "Before:\n{}\nAfter ({fired} rewrite{}):\n{}",
        plan.explain(),
        if fired == 1 { "" } else { "s" },
        result.plan.explain()
    )
}

/// Asserts that `rule` leaves `plan` alone.
fn unchanged(rule: impl Rule + 'static, plan: &LogicalPlan) {
    let name = rule.name();
    let program = HepProgram {
        phases: vec![Phase::new("test", vec![Box::new(rule)])],
    };
    let result = HepPlanner::new(program).optimize(plan).unwrap();
    assert_eq!(&result.plan, plan, "{name} should not change:\n{plan}");
}

fn gt(column: usize, value: f64) -> Expr {
    Expr::binary(BinaryOp::Gt, Expr::col(column), Expr::lit(value))
}

// ---- Expression simplification --------------------------------------------------------

#[test]
fn reduce_filter_expressions() {
    let plan = sql("SELECT * FROM lineitem \
         WHERE l_discount BETWEEN 0.5 - 0.25 AND 0.5 + 0.25 AND 1 = 1");
    insta::assert_snapshot!(rewrite(ReduceFilterExpressions, &plan));
}

#[test]
fn reduce_filter_expressions_removes_a_true_filter() {
    let plan = sql("SELECT r_name FROM region WHERE 2 > 1");
    insta::assert_snapshot!(rewrite(ReduceFilterExpressions, &plan));
}

#[test]
fn reduce_project_expressions() {
    let plan = sql("SELECT l_extendedprice * (1 - 0.1) AS discounted, 2 * 3 AS six FROM lineitem");
    insta::assert_snapshot!(rewrite(ReduceProjectExpressions, &plan));
}

#[test]
fn reduce_join_expressions() {
    let plan = sql("SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey AND 1 < 2");
    insta::assert_snapshot!(rewrite(ReduceJoinExpressions, &plan));
}

// ---- Filters ---------------------------------------------------------------------------

#[test]
fn filter_merge() {
    let plan = sql("SELECT * FROM part WHERE p_size > 10").filter(gt(7, 1000.0));
    insta::assert_snapshot!(rewrite(FilterMerge, &plan));
}

#[test]
fn filter_project_transpose() {
    // Filter on a computed column: revenue > 1000, where revenue = $5 * (1.0 - $6).
    let plan =
        sql("SELECT l_orderkey, l_extendedprice * (1 - l_discount) AS revenue FROM lineitem")
            .filter(gt(1, 1000.0));
    insta::assert_snapshot!(rewrite(FilterProjectTranspose, &plan));
}

#[test]
fn filter_into_join() {
    // One condition per side and one that compares columns of both sides.
    let plan = sql(
        "SELECT * FROM customer JOIN orders ON c_custkey = o_custkey \
         WHERE c_mktsegment = 'BUILDING' AND o_orderdate < DATE '1995-03-15' \
         AND c_acctbal < o_totalprice",
    );
    insta::assert_snapshot!(rewrite(FilterIntoJoin, &plan));
}

#[test]
fn filter_into_join_reaches_every_join_of_a_chain() {
    let plan = sql(
        "SELECT * FROM customer JOIN orders ON c_custkey = o_custkey \
         JOIN lineitem ON l_orderkey = o_orderkey \
         WHERE c_mktsegment = 'BUILDING' AND o_orderdate < DATE '1995-03-15' \
         AND l_shipdate > DATE '1995-03-15'",
    );
    insta::assert_snapshot!(rewrite(FilterIntoJoin, &plan));
}

#[test]
fn join_condition_push() {
    let plan = sql(
        "SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey AND r_name = 'ASIA' \
         AND n_nationkey > 5",
    );
    insta::assert_snapshot!(rewrite(JoinConditionPush, &plan));
    // Nothing to push: only a key equality.
    unchanged(
        JoinConditionPush,
        &sql("SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey"),
    );
}

#[test]
fn filter_aggregate_transpose() {
    // Filter above GROUP BY: one conjunct on a grouping column, one on an aggregate.
    let aggregate = sql("SELECT * FROM lineitem").aggregate(
        vec![8, 9],
        vec![AggregateCall::new(
            AggregateFunction::Sum,
            Some(4),
            "sum_qty",
        )],
    );
    let on_group = Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::lit("R"));
    let plan = aggregate.filter(Expr::and(on_group, gt(2, 100.0)));
    insta::assert_snapshot!(rewrite(FilterAggregateTranspose, &plan));
    // Without GROUP BY nothing may move: an empty input still gives one row.
    let global = sql("SELECT count(*) AS n FROM region").filter(Expr::lit(false));
    unchanged(FilterAggregateTranspose, &global);
}

// ---- Column pruning and Projects -------------------------------------------------------

#[test]
fn project_merge() {
    let plan =
        sql("SELECT l_orderkey, l_extendedprice * (1 - l_discount) AS revenue FROM lineitem")
            .project(
                vec![Expr::col(1), Expr::col(0)],
                vec!["revenue".into(), "key".into()],
            );
    insta::assert_snapshot!(rewrite(ProjectMerge, &plan));
}

#[test]
fn project_merge_does_not_compute_an_expression_twice() {
    let plan = sql("SELECT l_extendedprice * (1 - l_discount) AS revenue FROM lineitem").project(
        vec![Expr::binary(BinaryOp::Multiply, Expr::col(0), Expr::col(0))],
        vec!["squared".into()],
    );
    unchanged(ProjectMerge, &plan);
}

#[test]
fn project_remove() {
    let identity = sql("SELECT * FROM region WHERE r_regionkey > 1").project(
        vec![Expr::col(0), Expr::col(1), Expr::col(2)],
        vec!["r_regionkey".into(), "r_name".into(), "r_comment".into()],
    );
    insta::assert_snapshot!(rewrite(ProjectRemove, &identity));
    // Renaming or reordering columns is real work.
    unchanged(
        ProjectRemove,
        &sql("SELECT r_name, r_regionkey FROM region"),
    );
    unchanged(
        ProjectRemove,
        &sql("SELECT r_regionkey, r_name AS name, r_comment FROM region"),
    );
}

#[test]
fn project_filter_transpose() {
    let plan = sql("SELECT l_orderkey FROM lineitem WHERE l_shipdate > DATE '1995-03-15'");
    insta::assert_snapshot!(rewrite(ProjectFilterTranspose, &plan));
}

#[test]
fn project_join_transpose() {
    let plan = sql(
        "SELECT c_name, o_totalprice FROM customer JOIN orders ON c_custkey = o_custkey \
         AND c_acctbal < o_totalprice",
    );
    insta::assert_snapshot!(rewrite(ProjectJoinTranspose, &plan));
}

#[test]
fn project_scan() {
    let plan = sql("SELECT l_extendedprice * l_discount AS revenue FROM lineitem");
    insta::assert_snapshot!(rewrite(ProjectScan, &plan));
}

#[test]
fn project_scan_keeps_one_column_for_count_star() {
    let plan = sql("SELECT count(*) AS n FROM orders");
    insta::assert_snapshot!(rewrite(ProjectScan, &plan));
}

// ---- Aggregates ------------------------------------------------------------------------

#[test]
fn aggregate_project_merge() {
    let plan =
        sql("SELECT l_returnflag, sum(l_quantity) AS sum_qty FROM lineitem GROUP BY l_returnflag");
    insta::assert_snapshot!(rewrite(AggregateProjectMerge, &plan));
    // A computed argument needs the Project.
    unchanged(
        AggregateProjectMerge,
        &sql("SELECT sum(l_quantity * 2) AS s FROM lineitem"),
    );
}

#[test]
fn aggregate_remove_unused() {
    let plan = sql(
        "SELECT l_returnflag, sum(l_quantity) AS q, count(*) AS n, max(l_tax) AS t \
         FROM lineitem GROUP BY l_returnflag",
    )
    .project(
        vec![Expr::col(2), Expr::col(0)],
        vec!["n".into(), "flag".into()],
    );
    insta::assert_snapshot!(rewrite(AggregateRemoveUnused, &plan));
}

// ---- Sort and Limit --------------------------------------------------------------------

#[test]
fn limit_merge() {
    let plan = sql("SELECT * FROM region LIMIT 3").limit(5).limit(2);
    insta::assert_snapshot!(rewrite(LimitMerge, &plan));
}

#[test]
fn sort_remove() {
    // A sort below another sort, and a sort below an aggregate.
    let resorted = sql("SELECT * FROM nation ORDER BY n_name").sort(vec![SortKey::desc(0)]);
    insta::assert_snapshot!("sort_remove_below_sort", rewrite(SortRemove, &resorted));
    let grouped = sql("SELECT * FROM nation ORDER BY n_name").aggregate(
        vec![2],
        vec![AggregateCall::new(AggregateFunction::Count, None, "n")],
    );
    insta::assert_snapshot!("sort_remove_below_aggregate", rewrite(SortRemove, &grouped));
    // A sort under a limit decides which rows are kept, so it stays.
    unchanged(
        SortRemove,
        &sql("SELECT * FROM nation ORDER BY n_name LIMIT 3"),
    );
}

#[test]
fn sort_project_transpose() {
    let plan =
        sql("SELECT o_orderkey, o_totalprice * 2 AS doubled FROM orders ORDER BY o_orderkey DESC");
    insta::assert_snapshot!(rewrite(SortProjectTranspose, &plan));
    // Sorting by a computed column needs the Project first.
    unchanged(
        SortProjectTranspose,
        &sql("SELECT o_totalprice * 2 AS doubled FROM orders ORDER BY doubled"),
    );
}

#[test]
fn limit_project_transpose() {
    let plan = sql("SELECT o_totalprice * 2 AS doubled FROM orders LIMIT 5");
    insta::assert_snapshot!(rewrite(LimitProjectTranspose, &plan));
}
