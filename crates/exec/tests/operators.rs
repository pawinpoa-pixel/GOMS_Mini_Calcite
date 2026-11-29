//! Scan, Filter, Project, Sort, TopN, Limit and Exchange over small in-memory tables.

use common::{BinaryOp, DataType, Distribution, Expr, Field, PhysicalPlan, Schema, SortKey};
use exec::{ExecError, collect, execute};

use crate::support::*;

#[test]
fn scan_reads_every_partition() {
    let ids: Vec<_> = rows(&sales_scan())
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert_eq!(ids, [int(1), int(2), int(3), int(4), int(5)]);
}

#[test]
fn scan_reads_one_partition_when_asked() {
    let ctx = context().with_partition(1);
    assert_eq!(rows_with(&sales_scan(), &ctx).len(), 2);
}

#[test]
fn scan_reads_only_the_columns_in_its_schema_in_that_order() {
    let schema = Schema::new(vec![
        Field::qualified("sales", "price", DataType::Float64),
        Field::qualified("sales", "id", DataType::Int64),
    ]);
    let result = rows(&scan("sales", schema));
    assert_eq!(result[0], [float(10.0), int(1)]);
    assert_eq!(result[2], [NULL, int(3)]);
}

#[test]
fn scan_rejects_unknown_columns_and_wrong_types() {
    let ctx = context();
    let unknown = scan(
        "sales",
        Schema::new(vec![Field::new("nope", DataType::Int64)]),
    );
    assert!(matches!(
        collect(&unknown, &ctx),
        Err(ExecError::Unsupported(_))
    ));
    let wrong = scan("sales", Schema::new(vec![Field::new("id", DataType::Utf8)]));
    assert!(collect(&wrong, &ctx).is_err());
    let missing = scan("nothing", sales_schema());
    assert!(matches!(
        collect(&missing, &ctx),
        Err(ExecError::Adapter(_))
    ));
}

fn filter(input: PhysicalPlan, predicate: Expr) -> PhysicalPlan {
    PhysicalPlan::Filter {
        input: boxed(input),
        predicate,
    }
}

#[test]
fn filter_keeps_rows_where_the_condition_is_true() {
    // price >= 10.0: the NULL price (id 3) is not kept.
    let plan = filter(
        sales_scan(),
        Expr::binary(BinaryOp::GtEq, Expr::col(2), Expr::lit(10.0)),
    );
    let ids: Vec<_> = rows(&plan).into_iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, [int(1), int(2), int(5)]);
}

#[test]
fn empty_results_still_have_columns() {
    let plan = filter(sales_scan(), Expr::lit(false));
    let batch = collect(&plan, &context()).unwrap();
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.num_columns(), 4);
}

#[test]
fn project_computes_expressions() {
    let plan = PhysicalPlan::Project {
        input: boxed(sales_scan()),
        exprs: vec![
            Expr::col(1),
            Expr::binary(BinaryOp::Multiply, Expr::col(2), Expr::lit(2.0)),
            Expr::binary(BinaryOp::Lt, Expr::col(3), Expr::lit(date("1995-01-01"))),
        ],
        names: vec!["region".into(), "double".into(), "early".into()],
    };
    let result = rows(&plan);
    use common::ScalarValue::Boolean;
    assert_eq!(result[0], [text("EU"), float(20.0), Boolean(true)]);
    assert_eq!(result[2], [text("EU"), NULL, Boolean(true)]);
    assert_eq!(result[4], [text("US"), float(30.0), Boolean(false)]);
}

#[test]
fn project_with_no_columns_keeps_the_row_count() {
    let plan = PhysicalPlan::Project {
        input: boxed(sales_scan()),
        exprs: vec![],
        names: vec![],
    };
    assert_eq!(collect(&plan, &context()).unwrap().num_rows(), 5);
}

#[test]
fn sort_orders_by_several_keys_with_nulls_last_ascending() {
    // ORDER BY region ASC, price DESC
    let plan = PhysicalPlan::Sort {
        input: boxed(sales_scan()),
        keys: vec![SortKey::asc(1), SortKey::desc(2)],
    };
    let ids: Vec<_> = rows(&plan).into_iter().map(|r| r[0].clone()).collect();
    // ASIA(4); EU: NULL price first when descending (3), then 10.0 (1); US: 20.0 (2), 15.0 (5)
    assert_eq!(ids, [int(4), int(3), int(1), int(2), int(5)]);

    let by_price = PhysicalPlan::Sort {
        input: boxed(sales_scan()),
        keys: vec![SortKey::asc(2)],
    };
    let last = rows(&by_price).pop().unwrap();
    assert_eq!(last[0], int(3), "NULL sorts last in ascending order");
}

fn numbers_scan() -> PhysicalPlan {
    scan(
        "numbers",
        Schema::new(vec![Field::qualified("numbers", "n", DataType::Int64)]),
    )
}

#[test]
fn top_n_matches_sort_then_limit() {
    // 1000 rows in 16 batches over 3 partitions, so the best rows are spread out.
    for key in [SortKey::asc(0), SortKey::desc(0)] {
        for fetch in [0, 1, 10, 64, 65, 999, 1000, 5000] {
            let top = PhysicalPlan::TopN {
                input: boxed(numbers_scan()),
                keys: vec![key],
                fetch,
            };
            let sort_limit = PhysicalPlan::Limit {
                input: boxed(PhysicalPlan::Sort {
                    input: boxed(numbers_scan()),
                    keys: vec![key],
                }),
                fetch,
            };
            assert_eq!(rows(&top), rows(&sort_limit), "fetch {fetch}, {key}");
        }
    }
}

#[test]
fn limit_stops_across_batch_boundaries() {
    for fetch in [0, 3, 64, 100, 2000] {
        let plan = PhysicalPlan::Limit {
            input: boxed(numbers_scan()),
            fetch,
        };
        assert_eq!(rows(&plan).len(), fetch.min(1000));
    }
}

#[test]
fn exchange_passes_rows_through_locally() {
    let plan = PhysicalPlan::Exchange {
        input: boxed(sales_scan()),
        distribution: Distribution::Singleton,
    };
    assert_eq!(rows(&plan), rows(&sales_scan()));
}

#[test]
fn stage_input_reads_the_rows_the_context_provides() {
    let schema = sales_scan().schema().unwrap();
    let input = PhysicalPlan::StageInput { stage: 3, schema };
    let rows_of_stage = execute(&sales_scan(), &context()).unwrap();
    let ctx = context().with_stage_input(3, rows_of_stage);
    assert_eq!(collect(&input, &ctx).unwrap().num_rows(), 5);
    assert!(matches!(
        collect(&input, &context()),
        Err(ExecError::MissingStageInput(3))
    ));
}
