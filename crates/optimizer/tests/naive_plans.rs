//! Physical plans that the naive translation produces for the TPC-H test queries.
//!
//! These are the plans the local executor runs before any optimization. Accept intended
//! changes with `INSTA_UPDATE=always cargo test -p optimizer`, then review the diff.

use std::path::PathBuf;

use optimizer::to_physical;
use sql::{TpchSchemas, plan_sql};

fn physical_plan(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../queries")
        .join(format!("{name}.sql"));
    let text = std::fs::read_to_string(&path).unwrap();
    let logical = plan_sql(&text, &TpchSchemas).unwrap();
    let physical = to_physical(logical.plan()).unwrap();
    assert_eq!(physical.schema(), logical.plan().schema(), "{name}");
    physical.explain()
}

#[test]
fn q1() {
    insta::assert_snapshot!("q1", physical_plan("q1"));
}

#[test]
fn q3() {
    insta::assert_snapshot!("q3", physical_plan("q3"));
}

#[test]
fn q5() {
    insta::assert_snapshot!("q5", physical_plan("q5"));
}

#[test]
fn q6() {
    insta::assert_snapshot!("q6", physical_plan("q6"));
}

#[test]
fn q10() {
    insta::assert_snapshot!("q10", physical_plan("q10"));
}
