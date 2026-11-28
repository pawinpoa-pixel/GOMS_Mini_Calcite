//! Runs every TPC-H query on the local executor, with naive and with optimized plans, and
//! compares each result with DuckDB's.
//!
//! Needs the generated data (`scripts/gen_tpch.sh 0.01` and `0.1`); a scale factor whose
//! data is missing is skipped, so these tests do nothing in CI.

use adapters::{Catalog, Format};
use tpch_tests::{Planning, QUERIES, compare, query_text, read_golden, repo_root, run_sql_with};

fn check_scale_factor(sf: &str, format: Format, plannings: &[Planning]) {
    let dir = repo_root().join("data").join(sf);
    if !dir.is_dir() {
        eprintln!("skipping {sf}: {} not found", dir.display());
        return;
    }
    let catalog = Catalog::tpch(&dir, format).unwrap();
    let mut failures = Vec::new();
    for name in QUERIES {
        for &planning in plannings {
            let (actual, schema) = run_sql_with(&query_text(name), &catalog, planning)
                .unwrap_or_else(|e| panic!("{sf} {name} {planning:?} failed: {e}"));
            let golden = repo_root().join(format!("tests/golden/{sf}/{name}.csv"));
            let expected = read_golden(&golden, &schema).unwrap();
            match compare(&actual, &expected) {
                Ok(()) => eprintln!("{sf} {name} {planning:?}: {} rows match", actual.num_rows()),
                Err(e) => failures.push(format!("{sf} {name} ({format:?}, {planning:?}): {e}")),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

const BOTH: [Planning; 2] = [Planning::Naive, Planning::Optimized];

#[test]
fn sf0_01_parquet_matches_duckdb() {
    check_scale_factor("sf0.01", Format::Parquet, &BOTH);
}

#[test]
fn sf0_01_csv_matches_duckdb() {
    check_scale_factor("sf0.01", Format::Csv, &BOTH);
}

#[test]
fn sf0_1_parquet_matches_duckdb() {
    check_scale_factor("sf0.1", Format::Parquet, &BOTH);
}
