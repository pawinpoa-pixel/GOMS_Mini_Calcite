//! HashJoin and HashAggregate over small in-memory tables.

use std::sync::Arc;

use adapters::MemTable;
use common::{
    AggregateCall, AggregateFunction, AggregateMode, BinaryOp, Expr, PhysicalPlan, ScalarValue,
    SortKey,
};
use exec::{ExecError, collect, execute};

use crate::support::*;

fn join(left: PhysicalPlan, right: PhysicalPlan, keys: (&[usize], &[usize])) -> PhysicalPlan {
    PhysicalPlan::HashJoin {
        left: boxed(left),
        right: boxed(right),
        left_keys: keys.0.to_vec(),
        right_keys: keys.1.to_vec(),
        filter: None,
    }
}

fn with_filter(plan: PhysicalPlan, condition: Expr) -> PhysicalPlan {
    match plan {
        PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            ..
        } => PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            filter: Some(condition),
        },
        other => other,
    }
}

/// The `id` column (always column 0) of each row, sorted.
fn ids(plan: &PhysicalPlan) -> Vec<i64> {
    let mut ids: Vec<i64> = rows(plan)
        .into_iter()
        .map(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            ref other => panic!("not an id: {other}"),
        })
        .collect();
    ids.sort();
    ids
}

#[test]
fn join_pairs_rows_with_equal_keys() {
    // sales.region = regions.name: ASIA has no region row and AF has no sales.
    let plan = join(sales_scan(), regions_scan(), (&[1], &[0]));
    assert_eq!(ids(&plan), [1, 2, 3, 5]);
    let first = rows(&plan).into_iter().find(|r| r[0] == int(2)).unwrap();
    assert_eq!(
        first,
        [
            int(2),
            text("US"),
            float(20.0),
            date("1994-02-01"),
            text("US"),
            text("Bo")
        ]
    );
}

#[test]
fn join_filter_applies_to_the_combined_row() {
    // ... AND price > 12.0 AND manager <> 'Ana'
    let condition = Expr::and(
        Expr::binary(BinaryOp::Gt, Expr::col(2), Expr::lit(12.0)),
        Expr::binary(BinaryOp::NotEq, Expr::col(5), Expr::lit("Ana")),
    );
    let plan = with_filter(join(sales_scan(), regions_scan(), (&[1], &[0])), condition);
    assert_eq!(ids(&plan), [2, 5]);
}

#[test]
fn join_returns_every_pair_of_duplicate_keys() {
    // sales JOIN sales ON region: EU 2×2 + US 2×2 + ASIA 1×1.
    let plan = join(sales_scan(), sales_scan(), (&[1], &[1]));
    assert_eq!(rows(&plan).len(), 9);
    // Two key columns: region and id, so each row only matches itself.
    let plan = join(sales_scan(), sales_scan(), (&[1, 0], &[1, 0]));
    assert_eq!(ids(&plan), [1, 2, 3, 4, 5]);
}

#[test]
fn the_smaller_input_is_built_whichever_side_it_is_on() {
    // regions (3 rows) JOIN sales (5 rows): the hash table is built on the left input,
    // and the output columns are still the left input's, then the right input's.
    let plan = join(regions_scan(), sales_scan(), (&[0], &[1]));
    let mut found = rows(&plan);
    found.sort_by_key(|row| format!("{:?}", row[2]));
    let ids: Vec<ScalarValue> = found.iter().map(|row| row[2].clone()).collect();
    assert_eq!(ids, [int(1), int(2), int(3), int(5)]);
    let second = &found[1];
    assert_eq!(second[..2], [text("US"), text("Bo")]);
    assert_eq!(second[2..4], [int(2), text("US")]);
}

#[test]
fn null_keys_never_match() {
    // ON price = price: id 3 has a NULL price and does not even match itself.
    let plan = join(sales_scan(), sales_scan(), (&[2], &[2]));
    assert_eq!(ids(&plan), [1, 2, 4, 5]);
}

#[test]
fn join_without_keys_is_a_cross_product() {
    let plan = join(sales_scan(), regions_scan(), (&[], &[]));
    assert_eq!(rows(&plan).len(), 15);
    let equal = Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::col(4));
    assert_eq!(ids(&with_filter(plan, equal)), [1, 2, 3, 5]);
}

#[test]
fn join_with_an_empty_side_is_empty() {
    let empty = PhysicalPlan::Filter {
        input: boxed(regions_scan()),
        predicate: Expr::lit(false),
    };
    let plan = join(sales_scan(), empty.clone(), (&[1], &[0]));
    assert!(rows(&plan).is_empty());
    let plan = join(empty, sales_scan(), (&[0], &[1]));
    assert!(rows(&plan).is_empty());
}

#[test]
fn join_keys_must_have_the_same_type() {
    // sales.id (BIGINT) = regions.name (VARCHAR)
    let plan = join(sales_scan(), regions_scan(), (&[0], &[0]));
    assert!(matches!(
        collect(&plan, &context()),
        Err(ExecError::Unsupported(_))
    ));
}

fn call(func: AggregateFunction, arg: Option<usize>, name: &str) -> AggregateCall {
    AggregateCall::new(func, arg, name)
}

fn aggregate(
    input: PhysicalPlan,
    group_by: &[usize],
    aggs: Vec<AggregateCall>,
    mode: AggregateMode,
) -> PhysicalPlan {
    PhysicalPlan::HashAggregate {
        input: boxed(input),
        group_by: group_by.to_vec(),
        aggs,
        mode,
    }
}

fn sorted_by_first_column(plan: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Sort {
        input: boxed(plan),
        keys: vec![SortKey::asc(0)],
    }
}

/// GROUP BY region with every aggregate function.
fn by_region(mode: AggregateMode) -> Vec<AggregateCall> {
    use AggregateFunction::*;
    let mut calls = vec![
        call(Count, None, "n"),
        call(Count, Some(2), "priced"),
        call(Sum, Some(2), "total"),
        call(Min, Some(0), "first_id"),
        call(Max, Some(3), "last_day"),
        call(Sum, Some(0), "id_sum"),
    ];
    if mode == AggregateMode::Single {
        calls.push(call(Avg, Some(2), "avg_price"));
    }
    calls
}

#[test]
fn group_by_with_every_aggregate() {
    let plan = sorted_by_first_column(aggregate(
        sales_scan(),
        &[1],
        by_region(AggregateMode::Single),
        AggregateMode::Single,
    ));
    assert_eq!(
        rows(&plan),
        [
            vec![
                text("ASIA"),
                int(1),
                int(1),
                float(5.0),
                int(4),
                date("1995-01-01"),
                int(4),
                float(5.0)
            ],
            // EU's second row has a NULL price: COUNT(price), SUM and AVG skip it.
            vec![
                text("EU"),
                int(2),
                int(1),
                float(10.0),
                int(1),
                date("1994-03-01"),
                int(4),
                float(10.0)
            ],
            vec![
                text("US"),
                int(2),
                int(2),
                float(35.0),
                int(2),
                date("1995-02-01"),
                int(7),
                float(17.5)
            ],
        ]
    );
}

#[test]
fn null_group_keys_form_one_group() {
    // GROUP BY price: four distinct prices plus one NULL group.
    let plan = aggregate(
        sales_scan(),
        &[2],
        vec![call(AggregateFunction::Count, None, "n")],
        AggregateMode::Single,
    );
    let result = rows(&plan);
    assert_eq!(result.len(), 5);
    assert!(result.contains(&vec![NULL, int(1)]));
}

#[test]
fn several_group_keys() {
    let plan = aggregate(
        sales_scan(),
        &[1, 0],
        vec![call(AggregateFunction::Count, None, "n")],
        AggregateMode::Single,
    );
    assert_eq!(rows(&plan).len(), 5);
}

fn nothing() -> PhysicalPlan {
    PhysicalPlan::Filter {
        input: boxed(sales_scan()),
        predicate: Expr::lit(false),
    }
}

#[test]
fn global_aggregate_of_no_rows_returns_one_row() {
    use AggregateFunction::*;
    let plan = aggregate(
        nothing(),
        &[],
        vec![
            call(Count, None, "n"),
            call(Sum, Some(2), "total"),
            call(Avg, Some(2), "average"),
            call(Max, Some(1), "last"),
        ],
        AggregateMode::Single,
    );
    assert_eq!(rows(&plan), [vec![int(0), NULL, NULL, NULL]]);
}

#[test]
fn grouped_aggregate_of_no_rows_returns_no_rows() {
    let plan = aggregate(
        nothing(),
        &[1],
        vec![call(AggregateFunction::Count, None, "n")],
        AggregateMode::Single,
    );
    assert!(rows(&plan).is_empty());
}

#[test]
fn integer_sum_overflow_is_an_error() {
    let huge = PhysicalPlan::Project {
        input: boxed(sales_scan()),
        exprs: vec![Expr::lit(i64::MAX)],
        names: vec!["huge".into()],
    };
    let plan = aggregate(
        huge,
        &[],
        vec![call(AggregateFunction::Sum, Some(0), "total")],
        AggregateMode::Single,
    );
    assert!(matches!(
        collect(&plan, &context()),
        Err(ExecError::Arrow(_))
    ));
}

#[test]
fn partial_then_final_equals_single() {
    // What a distributed aggregate does: each worker aggregates its own partition, the
    // partial results are brought together, and a final step merges them.
    let partial = aggregate(
        sales_scan(),
        &[1],
        by_region(AggregateMode::Partial),
        AggregateMode::Partial,
    );
    let partial_schema = partial.schema().unwrap();
    let ctx = context();
    let mut partitions = Vec::new();
    for p in 0..2 {
        partitions.push(execute(&partial, &ctx.clone().with_partition(p)).unwrap());
    }
    // US appears in both partitions, so its two partial results must be merged.
    let partials = MemTable::try_new("partials", partial_schema.clone(), partitions).unwrap();
    let mut catalog = ctx.catalog().clone();
    catalog.register(Arc::new(partials));
    let ctx = exec::ExecContext::new(catalog);

    // Final: group by column 0, and every aggregate reads its own partial column.
    let final_calls = by_region(AggregateMode::Final)
        .into_iter()
        .enumerate()
        .map(|(i, c)| call(c.func, Some(i + 1), &c.name))
        .collect();
    let final_plan = sorted_by_first_column(aggregate(
        scan("partials", partial_schema),
        &[0],
        final_calls,
        AggregateMode::Final,
    ));
    let single = sorted_by_first_column(aggregate(
        sales_scan(),
        &[1],
        by_region(AggregateMode::Partial),
        AggregateMode::Single,
    ));
    assert_eq!(rows_with(&final_plan, &ctx), rows(&single));
}

#[test]
fn avg_is_rejected_in_a_split_aggregate() {
    let plan = aggregate(
        sales_scan(),
        &[],
        vec![call(AggregateFunction::Avg, Some(2), "a")],
        AggregateMode::Partial,
    );
    assert!(matches!(
        collect(&plan, &context()),
        Err(ExecError::Plan(_))
    ));
}

#[test]
fn large_aggregates_split_over_threads_give_the_same_answer() {
    // 300 000 rows are aggregated in chunks on several threads and then merged.
    let count = 300_000;
    let mut catalog = adapters::Catalog::new();
    catalog.register(Arc::new(numbers(count, 8192)));
    let ctx = exec::ExecContext::new(catalog);
    let schema = adapters::TableSource::schema(&numbers(1, 1)).clone();
    let total = aggregate(
        scan("numbers", schema.clone()),
        &[],
        vec![
            call(AggregateFunction::Sum, Some(0), "sum"),
            call(AggregateFunction::Count, None, "count"),
            call(AggregateFunction::Avg, Some(0), "avg"),
            call(AggregateFunction::Min, Some(0), "min"),
            call(AggregateFunction::Max, Some(0), "max"),
        ],
        AggregateMode::Single,
    );
    assert_eq!(
        rows_with(&total, &ctx),
        [[
            int(count * (count - 1) / 2),
            int(count),
            float((count - 1) as f64 / 2.0),
            int(0),
            int(count - 1)
        ]]
    );

    // Every value is its own group, and groups keep the order of the input rows.
    let grouped = aggregate(
        scan("numbers", schema.clone()),
        &[0],
        vec![call(AggregateFunction::Count, None, "count")],
        AggregateMode::Single,
    );
    let groups = rows_with(&grouped, &ctx);
    let input: Vec<ScalarValue> = rows_with(&scan("numbers", schema), &ctx)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert_eq!(groups.len(), input.len());
    assert!(
        groups
            .iter()
            .zip(&input)
            .all(|(g, n)| g[0] == *n && g[1] == int(1))
    );
}
