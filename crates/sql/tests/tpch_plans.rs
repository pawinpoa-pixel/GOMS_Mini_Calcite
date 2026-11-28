//! Logical plans for the TPC-H test queries in `queries/`, checked with `insta` snapshots.
//!
//! Each snapshot shows the output columns and the EXPLAIN tree. The snapshots are committed
//! under `tests/snapshots/`; if a plan changes, the test fails and shows the difference.
//! To accept intended changes: `INSTA_UPDATE=always cargo test -p sql`, then review the diff.

use std::path::PathBuf;

use adapters::{Catalog, Format};
use common::LogicalPlan;
use sql::{TpchSchemas, plan_sql};

const QUERIES: [&str; 5] = ["q1", "q3", "q5", "q6", "q10"];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn query_text(name: &str) -> String {
    let path = repo_root().join("queries").join(format!("{name}.sql"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn plan(name: &str) -> LogicalPlan {
    match plan_sql(&query_text(name), &TpchSchemas) {
        Ok(statement) => statement.plan().clone(),
        Err(e) => panic!("{name} failed to plan: {e}"),
    }
}

/// The text stored in the snapshot: output columns, then the plan.
fn describe(plan: &LogicalPlan) -> String {
    let mut text = String::from("Output columns:\n");
    for field in plan.schema().unwrap().fields() {
        text.push_str(&format!("  {field}\n"));
    }
    text.push_str("\nPlan:\n");
    text.push_str(&plan.explain());
    text
}

#[test]
fn q1() {
    insta::assert_snapshot!("q1", describe(&plan("q1")));
}

#[test]
fn q3() {
    insta::assert_snapshot!("q3", describe(&plan("q3")));
}

#[test]
fn q5() {
    insta::assert_snapshot!("q5", describe(&plan("q5")));
}

#[test]
fn q6() {
    insta::assert_snapshot!("q6", describe(&plan("q6")));
}

#[test]
fn q10() {
    insta::assert_snapshot!("q10", describe(&plan("q10")));
}

#[test]
fn output_columns_match_the_golden_results() {
    // The golden CSV header lists DuckDB's column names for the same query.
    for name in QUERIES {
        let golden = repo_root().join(format!("tests/golden/sf0.01/{name}.csv"));
        let text = std::fs::read_to_string(&golden).unwrap();
        let header: Vec<&str> = text.lines().next().unwrap().split(',').collect();
        let schema = plan(name).schema().unwrap();
        let ours: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(ours, header, "{name}");
    }
}

#[test]
fn real_catalog_gives_the_same_plans() {
    let dir = repo_root().join("data/sf0.01");
    if !dir.is_dir() {
        eprintln!("skipping: {} not found", dir.display());
        return;
    }
    let catalog = Catalog::tpch(&dir, Format::Parquet).unwrap();
    for name in QUERIES {
        let from_catalog = plan_sql(&query_text(name), &catalog).unwrap();
        assert_eq!(from_catalog.plan(), &plan(name), "{name}");
    }
}
