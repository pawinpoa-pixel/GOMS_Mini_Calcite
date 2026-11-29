//! The TPC-H test queries in `queries/` plan without errors, with DuckDB's output columns.
//!
//! To see a plan, run `cargo cli "EXPLAIN ..."`; the optimized plans are checked by the
//! optimizer's snapshot test.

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
