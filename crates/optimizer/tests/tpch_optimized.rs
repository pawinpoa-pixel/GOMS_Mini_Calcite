//! The TPC-H test queries after the default rule program, kept in one snapshot,
//! `snapshots/integration__tpch_optimized__queries.snap`. For each query it shows the rules
//! that fired, the optimized logical plan and the physical plan the executor runs. Accept
//! intended changes with `INSTA_UPDATE=always cargo test -p optimizer`.

use std::path::PathBuf;

use sql::{TpchSchemas, plan_sql};

const QUERIES: [&str; 5] = ["q1", "q3", "q5", "q6", "q10"];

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
        "## {name}\nRules fired:\n{}\n\nOptimized logical plan:\n{}\nPhysical plan:\n{}",
        result.summary(),
        result.plan.explain(),
        physical.explain()
    )
}

#[test]
fn queries() {
    let plans: Vec<String> = QUERIES.iter().map(|name| optimized(name)).collect();
    insta::assert_snapshot!("queries", plans.join("\n"));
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
    let plan = optimizer::optimize(logical.plan()).unwrap().plan.explain();
    assert!(
        plan.contains("Scan(table=[supplier], columns=[s_nationkey])"),
        "{plan}"
    );
    assert!(
        plan.contains("Scan(table=[nation], columns=[n_nationkey, n_name, n_regionkey])"),
        "{plan}"
    );
}
