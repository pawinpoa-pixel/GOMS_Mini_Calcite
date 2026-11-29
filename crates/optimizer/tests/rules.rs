//! A before/after example for every rewrite rule, kept in one snapshot.
//!
//! Each example runs a single rule to a fixpoint on a small plan. The snapshot,
//! `snapshots/integration__rules__before_and_after.snap`, shows every plan before and after
//! and reads as a catalog of what each rule does. Plans come from SQL over the TPC-H schemas
//! where SQL can express the pattern, and are built by hand where it cannot (for example a
//! Filter above a Project). Accept intended changes with
//! `INSTA_UPDATE=always cargo test -p optimizer`.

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

fn run(rule: impl Rule + 'static, plan: &LogicalPlan) -> optimizer::Optimized {
    let program = HepProgram {
        phases: vec![Phase::new("test", vec![Box::new(rule)])],
    };
    HepPlanner::new(program).optimize(plan).unwrap()
}

/// Runs `rule` alone to a fixpoint and shows the plan before and after, under a heading
/// with the rule's name and what the example shows.
fn example(rule: impl Rule + 'static, what: &str, plan: &LogicalPlan) -> String {
    let name = rule.name();
    let result = run(rule, plan);
    let fired = result.fired.len();
    assert!(fired > 0, "{name} did not fire on:\n{plan}");
    format!(
        "## {name}: {what}\nBefore:\n{}\nAfter ({fired} rewrite{}):\n{}\n",
        plan.explain(),
        if fired == 1 { "" } else { "s" },
        result.plan.explain()
    )
}

/// Asserts that `rule` leaves `plan` alone.
fn unchanged(rule: impl Rule + 'static, plan: &LogicalPlan) {
    let name = rule.name();
    assert_eq!(
        &run(rule, plan).plan,
        plan,
        "{name} should not change:\n{plan}"
    );
}

fn gt(column: usize, value: f64) -> Expr {
    Expr::binary(BinaryOp::Gt, Expr::col(column), Expr::lit(value))
}

#[test]
fn before_and_after() {
    let examples = [
        // ---- Expression simplification ----
        example(
            ReduceFilterExpressions,
            "constant arithmetic and a TRUE conjunct",
            &sql("SELECT * FROM lineitem \
                  WHERE l_discount BETWEEN 0.5 - 0.25 AND 0.5 + 0.25 AND 1 = 1"),
        ),
        example(
            ReduceFilterExpressions,
            "a filter that is always TRUE disappears",
            &sql("SELECT r_name FROM region WHERE 2 > 1"),
        ),
        example(
            ReduceProjectExpressions,
            "constant arithmetic in the select list",
            &sql("SELECT l_extendedprice * (1 - 0.1) AS discounted, 2 * 3 AS six FROM lineitem"),
        ),
        example(
            ReduceJoinExpressions,
            "a TRUE conjunct in the join condition",
            &sql("SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey AND 1 < 2"),
        ),
        // ---- Filters ----
        example(
            FilterMerge,
            "two stacked filters",
            &sql("SELECT * FROM part WHERE p_size > 10").filter(gt(7, 1000.0)),
        ),
        example(
            FilterProjectTranspose,
            "a filter on a computed column, revenue = $5 * (1.0 - $6)",
            &sql("SELECT l_orderkey, l_extendedprice * (1 - l_discount) AS revenue FROM lineitem")
                .filter(gt(1, 1000.0)),
        ),
        example(
            FilterIntoJoin,
            "one condition per side and one across both",
            &sql(
                "SELECT * FROM customer JOIN orders ON c_custkey = o_custkey \
                  WHERE c_mktsegment = 'BUILDING' AND o_orderdate < DATE '1995-03-15' \
                  AND c_acctbal < o_totalprice",
            ),
        ),
        example(
            FilterIntoJoin,
            "conditions reach every join of a chain",
            &sql(
                "SELECT * FROM customer JOIN orders ON c_custkey = o_custkey \
                  JOIN lineitem ON l_orderkey = o_orderkey \
                  WHERE c_mktsegment = 'BUILDING' AND o_orderdate < DATE '1995-03-15' \
                  AND l_shipdate > DATE '1995-03-15'",
            ),
        ),
        example(
            JoinConditionPush,
            "one-sided conditions leave the join",
            &sql(
                "SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey \
                  AND r_name = 'ASIA' AND n_nationkey > 5",
            ),
        ),
        example(
            FilterAggregateTranspose,
            "the conjunct on a grouping column moves below GROUP BY",
            &sql("SELECT * FROM lineitem")
                .aggregate(
                    vec![8, 9],
                    vec![AggregateCall::new(
                        AggregateFunction::Sum,
                        Some(4),
                        "sum_qty",
                    )],
                )
                .filter(Expr::and(
                    Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::lit("R")),
                    gt(2, 100.0),
                )),
        ),
        // ---- Column pruning and Projects ----
        example(
            ProjectMerge,
            "two stacked projects",
            &sql("SELECT l_orderkey, l_extendedprice * (1 - l_discount) AS revenue FROM lineitem")
                .project(
                    vec![Expr::col(1), Expr::col(0)],
                    vec!["revenue".into(), "key".into()],
                ),
        ),
        example(
            ProjectRemove,
            "a project that returns its input unchanged",
            &sql("SELECT * FROM region WHERE r_regionkey > 1").project(
                vec![Expr::col(0), Expr::col(1), Expr::col(2)],
                vec!["r_regionkey".into(), "r_name".into(), "r_comment".into()],
            ),
        ),
        example(
            ProjectFilterTranspose,
            "columns used only by the filter are dropped after it",
            &sql("SELECT l_orderkey FROM lineitem WHERE l_shipdate > DATE '1995-03-15'"),
        ),
        example(
            ProjectJoinTranspose,
            "each join input keeps only the columns used above it",
            &sql(
                "SELECT c_name, o_totalprice FROM customer JOIN orders ON c_custkey = o_custkey \
                  AND c_acctbal < o_totalprice",
            ),
        ),
        example(
            ProjectScan,
            "the scan reads only the columns used",
            &sql("SELECT l_extendedprice * l_discount AS revenue FROM lineitem"),
        ),
        example(
            ProjectScan,
            "COUNT(*) still reads one column",
            &sql("SELECT count(*) AS n FROM orders"),
        ),
        // ---- Aggregates ----
        example(
            AggregateProjectMerge,
            "the aggregate reads its input columns directly",
            &sql(
                "SELECT l_returnflag, sum(l_quantity) AS sum_qty FROM lineitem \
                  GROUP BY l_returnflag",
            ),
        ),
        example(
            AggregateRemoveUnused,
            "aggregates nobody reads are dropped",
            &sql(
                "SELECT l_returnflag, sum(l_quantity) AS q, count(*) AS n, max(l_tax) AS t \
                  FROM lineitem GROUP BY l_returnflag",
            )
            .project(
                vec![Expr::col(2), Expr::col(0)],
                vec!["n".into(), "flag".into()],
            ),
        ),
        // ---- Sort and Limit ----
        example(
            LimitMerge,
            "three stacked limits",
            &sql("SELECT * FROM region LIMIT 3").limit(5).limit(2),
        ),
        example(
            SortRemove,
            "a sort below another sort",
            &sql("SELECT * FROM nation ORDER BY n_name").sort(vec![SortKey::desc(0)]),
        ),
        example(
            SortRemove,
            "a sort below an aggregate",
            &sql("SELECT * FROM nation ORDER BY n_name").aggregate(
                vec![2],
                vec![AggregateCall::new(AggregateFunction::Count, None, "n")],
            ),
        ),
        example(
            SortProjectTranspose,
            "the sort moves below a project",
            &sql(
                "SELECT o_orderkey, o_totalprice * 2 AS doubled FROM orders \
                  ORDER BY o_orderkey DESC",
            ),
        ),
        example(
            LimitProjectTranspose,
            "the limit moves below a project",
            &sql("SELECT o_totalprice * 2 AS doubled FROM orders LIMIT 5"),
        ),
    ];
    insta::assert_snapshot!("before_and_after", examples.join("\n"));
}

#[test]
fn rules_leave_plans_alone_when_they_do_not_apply() {
    // Nothing to push: only a key equality.
    unchanged(
        JoinConditionPush,
        &sql("SELECT * FROM nation JOIN region ON n_regionkey = r_regionkey"),
    );
    // Without GROUP BY nothing may move: an empty input still gives one row.
    unchanged(
        FilterAggregateTranspose,
        &sql("SELECT count(*) AS n FROM region").filter(Expr::lit(false)),
    );
    // Merging would compute the expression twice.
    unchanged(
        ProjectMerge,
        &sql("SELECT l_extendedprice * (1 - l_discount) AS revenue FROM lineitem").project(
            vec![Expr::binary(BinaryOp::Multiply, Expr::col(0), Expr::col(0))],
            vec!["squared".into()],
        ),
    );
    // Renaming or reordering columns is real work.
    unchanged(
        ProjectRemove,
        &sql("SELECT r_name, r_regionkey FROM region"),
    );
    unchanged(
        ProjectRemove,
        &sql("SELECT r_regionkey, r_name AS name, r_comment FROM region"),
    );
    // A computed argument needs the Project.
    unchanged(
        AggregateProjectMerge,
        &sql("SELECT sum(l_quantity * 2) AS s FROM lineitem"),
    );
    // A sort under a limit decides which rows are kept, so it stays.
    unchanged(
        SortRemove,
        &sql("SELECT * FROM nation ORDER BY n_name LIMIT 3"),
    );
    // Sorting by a computed column needs the Project first.
    unchanged(
        SortProjectTranspose,
        &sql("SELECT o_totalprice * 2 AS doubled FROM orders ORDER BY doubled"),
    );
}
