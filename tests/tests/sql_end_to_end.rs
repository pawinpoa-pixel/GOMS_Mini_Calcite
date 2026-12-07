//! SQL in, rows out, on small in-memory tables: the whole local pipeline (parser,
//! validator, naive translation, executor) without any data files, so it also runs in CI.

use std::sync::Arc;

use adapters::{Catalog, MemTable};
use arrow::array::{ArrayRef, Date32Array, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use common::types::parse_date;
use common::{DataType, Field, Schema};
use exec::scalar::value_at;
use tpch_tests::run_sql;

#[test]
fn reordered_three_way_join_matches_baseline_with_nulls_and_duplicates() {
    use common::{BinaryOp, Expr, LogicalPlan, SortKey};
    use exec::{ExecContext, collect};

    let mut catalog = Catalog::new();
    let scan = |name: &str| {
        LogicalPlan::scan(
            name,
            Schema::new(vec![Field::qualified(name, "id", DataType::Int64)]),
        )
    };
    for (name, values) in [
        ("a", vec![Some(1), Some(1), Some(2), None]),
        ("b", vec![Some(1), Some(2), None]),
        ("c", vec![Some(1), None]),
    ] {
        let schema = scan(name).schema().unwrap();
        let batch =
            RecordBatch::try_new(schema.to_arrow(), vec![Arc::new(Int64Array::from(values))])
                .unwrap();
        catalog.register(Arc::new(
            MemTable::try_new(name, schema, vec![vec![batch]]).unwrap(),
        ));
    }
    let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
    // The filter only drops c's NULL, which matches nothing anyway. It makes c look
    // selective, so the estimates favor joining b and c first.
    let positive = Expr::binary(BinaryOp::Gt, Expr::col(0), Expr::lit(0_i64));
    let logical = scan("a")
        .join(scan("b"), eq(0, 1))
        .join(scan("c").filter(positive), eq(1, 2))
        .sort(vec![SortKey::asc(0), SortKey::asc(1), SortKey::asc(2)]);
    let rows = |name: &str| Ok(if name == "c" { 100 } else { 1000 });
    let naive = optimizer::to_physical(&logical).unwrap();
    let chosen = optimizer::volcano::plan(&logical, &rows).unwrap();
    assert!(
        chosen.estimate.cost.total()
            < optimizer::cost::estimate(&naive, &rows)
                .unwrap()
                .cost
                .total()
    );
    let context = ExecContext::new(catalog);
    let expected = collect(&naive, &context).unwrap();
    let actual = collect(&chosen.plan, &context).unwrap();
    assert_eq!(expected.num_rows(), 2);
    tpch_tests::compare(&actual, &expected).unwrap();
}

#[test]
fn non_adjacent_join_order_preserves_columns_and_rows() {
    use common::{BinaryOp, Expr, LogicalPlan, SortKey};
    use exec::{ExecContext, collect};

    let mut catalog = Catalog::new();
    let mut plans = Vec::new();
    for (name, keys, values) in [
        (
            "a",
            vec![Some(1), Some(1), Some(2), None],
            vec![10, 10, 20, 30],
        ),
        (
            "b",
            vec![Some(1), Some(1), Some(2), None],
            vec![10, 99, 12, 13],
        ),
        ("c", vec![Some(1), Some(2), None], vec![10, 99, 30]),
    ] {
        let schema = Schema::new(vec![
            Field::qualified(name, "key", DataType::Int64),
            Field::qualified(name, "value", DataType::Int64),
        ]);
        let batch = RecordBatch::try_new(
            schema.to_arrow(),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap();
        catalog.register(Arc::new(
            MemTable::try_new(name, schema.clone(), vec![vec![batch]]).unwrap(),
        ));
        plans.push(LogicalPlan::scan(name, schema));
    }
    let eq = |a, b| Expr::binary(BinaryOp::Eq, Expr::col(a), Expr::col(b));
    let logical = plans[0]
        .clone()
        .join(plans[1].clone(), eq(0, 2))
        .join(
            // Drops only c's NULL key, which matches nothing, and makes c look selective.
            plans[2]
                .clone()
                .filter(Expr::binary(BinaryOp::Gt, Expr::col(0), Expr::lit(0_i64))),
            Expr::and(Expr::and(eq(0, 4), eq(1, 5)), eq(3, 5)),
        )
        .sort(vec![SortKey::asc(0), SortKey::asc(1)]);
    let rows = |name: &str| Ok(if name == "c" { 100 } else { 1000 });
    let naive = optimizer::to_physical(&logical).unwrap();
    let chosen = optimizer::volcano::plan(&logical, &rows).unwrap();
    assert!(
        chosen.estimate.cost.total()
            < optimizer::cost::estimate(&naive, &rows)
                .unwrap()
                .cost
                .total()
    );
    assert_eq!(chosen.plan.schema().unwrap(), logical.schema().unwrap());
    let context = ExecContext::new(catalog);
    let expected = collect(&naive, &context).unwrap();
    let actual = collect(&chosen.plan, &context).unwrap();
    assert_eq!(expected.num_rows(), 2);
    tpch_tests::compare(&actual, &expected).unwrap();
}

fn catalog() -> Catalog {
    let orders = Schema::new(vec![
        Field::qualified("orders", "o_id", DataType::Int64),
        Field::qualified("orders", "o_cust", DataType::Int64),
        Field::qualified("orders", "o_total", DataType::Float64),
        Field::qualified("orders", "o_date", DataType::Date32),
    ]);
    let customers = Schema::new(vec![
        Field::qualified("customers", "c_id", DataType::Int64),
        Field::qualified("customers", "c_name", DataType::Utf8),
    ]);
    let days: Vec<i32> = [
        "1994-01-05",
        "1994-03-01",
        "1995-06-01",
        "1994-02-10",
        "1994-12-31",
    ]
    .iter()
    .map(|d| parse_date(d).unwrap())
    .collect();
    let order_columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(Int64Array::from(vec![10, 10, 20, 30, 20])),
        Arc::new(Float64Array::from(vec![100.0, 50.0, 70.0, 20.0, 30.0])),
        Arc::new(Date32Array::from(days)),
    ];
    let customer_columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![10, 20, 30])),
        Arc::new(StringArray::from(vec!["ann", "bob", "cat"])),
    ];
    let orders_batch = RecordBatch::try_new(orders.to_arrow(), order_columns).unwrap();
    let customers_batch = RecordBatch::try_new(customers.to_arrow(), customer_columns).unwrap();
    // Orders split over two partitions, as a Parquet table would be.
    let mut catalog = Catalog::new();
    catalog.register(Arc::new(
        MemTable::try_new(
            "orders",
            orders,
            vec![
                vec![orders_batch.slice(0, 2)],
                vec![orders_batch.slice(2, 3)],
            ],
        )
        .unwrap(),
    ));
    catalog.register(Arc::new(
        MemTable::try_new("customers", customers, vec![vec![customers_batch]]).unwrap(),
    ));
    catalog
}

fn query(sql: &str) -> Vec<String> {
    let (batch, _) = run_sql(sql, &catalog()).unwrap_or_else(|e| panic!("{sql}: {e}"));
    (0..batch.num_rows())
        .map(|row| {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|c| value_at(c, row).unwrap().to_string())
                .collect();
            cells.join(" | ")
        })
        .collect()
}

#[test]
fn filter_project_and_sort() {
    assert_eq!(
        query(
            "SELECT o_id, o_total * 2 AS doubled FROM orders WHERE o_total >= 50 ORDER BY o_id DESC"
        ),
        ["3 | 140.0", "2 | 100.0", "1 | 200.0"]
    );
}

#[test]
fn join_group_by_and_top_n() {
    let rows = query(
        "SELECT c_name, sum(o_total) AS spent, count(*) AS n \
         FROM orders JOIN customers ON o_cust = c_id \
         WHERE o_date < DATE '1995-01-01' \
         GROUP BY c_name ORDER BY spent DESC LIMIT 2",
    );
    assert_eq!(rows, ["'ann' | 150.0 | 2", "'bob' | 30.0 | 1"]);
}

#[test]
fn global_aggregates() {
    assert_eq!(
        query("SELECT count(*) AS n, avg(o_total) AS mean, min(o_date) AS first FROM orders"),
        ["5 | 54.0 | DATE '1994-01-05'"]
    );
    // No matching rows: COUNT is 0 and the others are NULL.
    assert_eq!(
        query("SELECT count(*) AS n, sum(o_total) AS s FROM orders WHERE o_total > 1000"),
        ["0 | NULL"]
    );
}

#[test]
fn empty_result() {
    assert!(query("SELECT * FROM orders WHERE o_id = 99").is_empty());
}

#[test]
fn output_columns_are_named_like_the_select_list() {
    let (_, schema) = run_sql(
        "SELECT c_name, o_id FROM customers JOIN orders ON c_id = o_cust",
        &catalog(),
    )
    .unwrap();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["c_name", "o_id"]);
}

/// Queries whose naive and optimized plans must give the same rows. Each one exercises
/// some of the rules: pushdown into joins, pruning, constant folding, sort and limit.
const EQUIVALENCE_QUERIES: &[&str] = &[
    "SELECT * FROM orders",
    "SELECT o_id FROM orders WHERE o_total > 25 + 25",
    "SELECT c_name, o_total FROM orders JOIN customers ON o_cust = c_id WHERE o_total > 40 AND c_name <> 'cat'",
    "SELECT c_name, o_id FROM customers JOIN orders ON c_id = o_cust AND o_date < DATE '1995-01-01' AND 1 = 1",
    "SELECT c_name, count(*) AS n, max(o_total) AS top FROM orders JOIN customers ON o_cust = c_id GROUP BY c_name ORDER BY c_name",
    "SELECT o_cust, sum(o_total) AS s FROM orders WHERE 2 > 1 GROUP BY o_cust ORDER BY s DESC LIMIT 2",
    "SELECT o_total * 2 AS doubled, o_id FROM orders ORDER BY o_id DESC LIMIT 3",
    "SELECT count(*) AS n FROM orders WHERE o_date >= DATE '1994-02-01'",
    "SELECT a.o_id, b.o_id FROM orders a JOIN orders b ON a.o_cust = b.o_cust AND a.o_id < b.o_id ORDER BY a.o_id",
    "SELECT o_id FROM orders WHERE 1 = 2",
];

#[test]
fn optimized_plans_give_the_same_rows_as_naive_plans() {
    use tpch_tests::{Planning, run_sql_with};
    for sql in EQUIVALENCE_QUERIES {
        let run = |planning| {
            let (batch, _) =
                run_sql_with(sql, &catalog(), planning).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let mut rows: Vec<String> = (0..batch.num_rows())
                .map(|row| {
                    let cells: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|c| value_at(c, row).unwrap().to_string())
                        .collect();
                    cells.join(" | ")
                })
                .collect();
            // Only the queries with ORDER BY fix the row order.
            if !sql.contains("ORDER BY") {
                rows.sort();
            }
            rows
        };
        assert_eq!(run(Planning::Naive), run(Planning::Optimized), "{sql}");
    }
}
