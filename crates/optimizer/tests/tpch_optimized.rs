//! The TPC-H test queries after the default rule program, with the rules that fired.
//! Compare with `naive_plans.rs`, which shows the same queries before optimization.
//! Accept intended changes with `INSTA_UPDATE=always cargo test -p optimizer`.

use std::path::PathBuf;

use sql::{TpchSchemas, plan_sql};

fn optimized(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../queries")
        .join(format!("{name}.sql"));
    let text = std::fs::read_to_string(&path).unwrap();
    let logical = plan_sql(&text, &TpchSchemas).unwrap();
    let result = optimizer::optimize(logical.plan()).unwrap();
    assert_eq!(
        result.plan.schema().unwrap().fields().len(),
        logical.plan().schema().unwrap().fields().len()
    );
    let physical = optimizer::to_physical(&result.plan).unwrap();
    format!(
        "Rules fired:\n{}\n\nOptimized logical plan:\n{}\nPhysical plan:\n{}",
        result.summary(),
        result.plan.explain(),
        physical.explain()
    )
}

#[test]
fn q1() {
    insta::assert_snapshot!("q1", optimized("q1"));
}

#[test]
fn q3() {
    insta::assert_snapshot!("q3", optimized("q3"));
}

#[test]
fn q5() {
    insta::assert_snapshot!("q5", optimized("q5"));
}

#[test]
fn q6() {
    insta::assert_snapshot!("q6", optimized("q6"));
}

#[test]
fn q10() {
    insta::assert_snapshot!("q10", optimized("q10"));
}

#[test]
fn pruning_reaches_the_scans_below_a_grouped_join() {
    // Regression test: merging the Project into the Aggregate before pruning left every
    // column of both tables in the scans.
    let logical = plan_sql(
        "SELECT n_name, count(*) AS suppliers FROM supplier JOIN nation \
         ON s_nationkey = n_nationkey WHERE n_regionkey = 2 GROUP BY n_name",
        &TpchSchemas,
    )
    .unwrap();
    let result = optimizer::optimize(logical.plan()).unwrap();
    insta::assert_snapshot!("grouped_join", result.plan.explain());
}
