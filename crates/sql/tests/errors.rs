//! Every kind of invalid or unsupported SQL must fail with a clear message.
//!
//! The messages are kept in one snapshot,
//! `tests/snapshots/integration__errors__error_messages.snap`, which doubles as a readable
//! list of what the frontend rejects and why.

use sql::{SqlError, TpchSchemas, plan_sql};

/// (description, SQL) pairs that must all fail.
const CASES: &[(&str, &str)] = &[
    // Syntax and statements
    ("syntax error", "SELEC * FROM lineitem"),
    ("not a query", "INSERT INTO region VALUES (1, 'x', 'y')"),
    (
        "two statements",
        "SELECT * FROM region; SELECT * FROM nation",
    ),
    // Names
    ("unknown table", "SELECT * FROM lineitems"),
    ("unknown column", "SELECT l_quantityy FROM lineitem"),
    (
        "ambiguous column",
        "SELECT n_name FROM nation JOIN nation n2 ON nation.n_nationkey = n2.n_nationkey",
    ),
    // Types
    (
        "date compared with string",
        "SELECT * FROM lineitem WHERE l_shipdate < '1995-01-01'",
    ),
    (
        "arithmetic on text",
        "SELECT l_quantity + l_comment FROM lineitem",
    ),
    (
        "WHERE not a condition",
        "SELECT * FROM lineitem WHERE l_quantity",
    ),
    (
        "ON not a condition",
        "SELECT * FROM region JOIN nation ON r_name",
    ),
    ("SUM of text", "SELECT sum(l_comment) FROM lineitem"),
    (
        "impossible date",
        "SELECT * FROM orders WHERE o_orderdate = DATE '1995-02-30'",
    ),
    // Aggregation rules
    (
        "column missing from GROUP BY",
        "SELECT l_returnflag, l_linestatus, sum(l_quantity) FROM lineitem GROUP BY l_returnflag",
    ),
    (
        "aggregate in WHERE",
        "SELECT * FROM lineitem WHERE sum(l_quantity) > 10",
    ),
    ("star with aggregate", "SELECT *, count(*) FROM region"),
    // ORDER BY and LIMIT
    (
        "ORDER BY column not selected",
        "SELECT l_orderkey FROM lineitem ORDER BY l_quantity",
    ),
    (
        "ORDER BY expression",
        "SELECT l_orderkey FROM lineitem ORDER BY l_orderkey + 1",
    ),
    ("ORDER BY position", "SELECT * FROM region ORDER BY 9"),
    ("OFFSET", "SELECT * FROM region LIMIT 5 OFFSET 2"),
    // Outside the supported SQL subset
    (
        "INTERVAL",
        "SELECT * FROM lineitem WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY",
    ),
    (
        "subquery",
        "SELECT * FROM orders WHERE EXISTS (SELECT * FROM customer)",
    ),
    (
        "outer join",
        "SELECT * FROM customer LEFT JOIN orders ON c_custkey = o_custkey",
    ),
    (
        "comma join",
        "SELECT * FROM customer, orders WHERE c_custkey = o_custkey",
    ),
    (
        "HAVING",
        "SELECT l_returnflag, count(*) FROM lineitem GROUP BY l_returnflag HAVING count(*) > 1",
    ),
    ("DISTINCT", "SELECT DISTINCT l_returnflag FROM lineitem"),
    (
        "window function",
        "SELECT r_name, sum(r_regionkey) OVER () FROM region",
    ),
    (
        "COUNT DISTINCT",
        "SELECT count(DISTINCT l_orderkey) FROM lineitem",
    ),
];

fn error_for(sql: &str) -> SqlError {
    match plan_sql(sql, &TpchSchemas) {
        Ok(plan) => panic!(
            "expected an error for {sql}, got:\n{}",
            plan.plan().explain()
        ),
        Err(e) => e,
    }
}

#[test]
fn error_messages() {
    let mut text = String::new();
    for (description, sql) in CASES {
        let error = error_for(sql);
        text.push_str(&format!("# {description}\n{sql}\n=> {error}\n\n"));
    }
    insta::assert_snapshot!("error_messages", text);
}

#[test]
fn errors_have_the_right_kind() {
    use SqlError::*;
    let kind = |sql| error_for(sql);
    assert!(matches!(kind("SELEC 1"), Parse(_)));
    assert!(matches!(kind("SELECT * FROM nope"), TableNotFound(_)));
    assert!(matches!(kind("SELECT nope FROM region"), ColumnNotFound(_)));
    assert!(matches!(
        kind("SELECT n_name FROM nation JOIN nation n2 ON nation.n_nationkey = n2.n_nationkey"),
        AmbiguousColumn { .. }
    ));
    assert!(matches!(
        kind("SELECT * FROM region WHERE r_regionkey = 'a'"),
        Type(_)
    ));
    assert!(matches!(
        kind("SELECT r_name, count(*) FROM region"),
        Invalid(_)
    ));
    assert!(matches!(
        kind("SELECT DISTINCT r_name FROM region"),
        Unsupported(_)
    ));
}
