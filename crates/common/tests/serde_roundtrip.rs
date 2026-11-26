//! Every shared type must survive a JSON round trip unchanged, because plans travel between
//! the coordinator and the workers as JSON.
//!
//! The plans below are hand-built in the shape of TPC-H Q3 and Q6. The table schemas only
//! include the columns the queries use, to keep the column indices easy to follow.

use std::fmt::Debug;

use common::types::parse_date;
use common::{
    AggregateCall, AggregateFunction, AggregateMode, BinaryOp, Collation, Convention, DataType,
    Distribution, Expr, Field, LogicalPlan, PhysicalPlan, ScalarValue, Schema, SortKey, TraitSet,
};
use serde::{Serialize, de::DeserializeOwned};

/// Serializes `value` to JSON, parses it back, checks the result is equal, and returns the
/// JSON text.
fn roundtrip<T>(value: &T) -> String
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let json = serde_json::to_string(value).expect("serialize");
    let back: T = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(
        &back, value,
        "round trip changed the value; JSON was {json}"
    );
    json
}

fn date(text: &str) -> Expr {
    Expr::lit(ScalarValue::Date32(parse_date(text).unwrap()))
}

fn names(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn table(name: &str, columns: &[(&str, DataType)]) -> Schema {
    Schema::new(
        columns
            .iter()
            .map(|(col, ty)| Field::qualified(name, *col, *ty))
            .collect(),
    )
}

/// lineitem: $0 l_orderkey, $1 l_quantity, $2 l_extendedprice, $3 l_discount, $4 l_shipdate
fn lineitem() -> Schema {
    table(
        "lineitem",
        &[
            ("l_orderkey", DataType::Int64),
            ("l_quantity", DataType::Float64),
            ("l_extendedprice", DataType::Float64),
            ("l_discount", DataType::Float64),
            ("l_shipdate", DataType::Date32),
        ],
    )
}

/// orders: $0 o_orderkey, $1 o_custkey, $2 o_orderdate, $3 o_shippriority
fn orders() -> Schema {
    table(
        "orders",
        &[
            ("o_orderkey", DataType::Int64),
            ("o_custkey", DataType::Int64),
            ("o_orderdate", DataType::Date32),
            ("o_shippriority", DataType::Int64),
        ],
    )
}

/// customer: $0 c_custkey, $1 c_mktsegment
fn customer() -> Schema {
    table(
        "customer",
        &[
            ("c_custkey", DataType::Int64),
            ("c_mktsegment", DataType::Utf8),
        ],
    )
}

fn and_all(preds: Vec<Expr>) -> Expr {
    preds.into_iter().reduce(Expr::and).unwrap()
}

/// `$price * (1 - $discount)`
fn disc_price(price: usize, discount: usize) -> Expr {
    Expr::binary(
        BinaryOp::Multiply,
        Expr::col(price),
        Expr::binary(
            BinaryOp::Minus,
            Expr::cast(Expr::lit(1i64), DataType::Float64),
            Expr::col(discount),
        ),
    )
}

/// Q6 as the SQL frontend would build it.
fn q6_logical() -> LogicalPlan {
    let predicate = and_all(vec![
        Expr::binary(BinaryOp::GtEq, Expr::col(4), date("1994-01-01")),
        Expr::binary(BinaryOp::Lt, Expr::col(4), date("1995-01-01")),
        Expr::binary(BinaryOp::GtEq, Expr::col(3), Expr::lit(0.05)),
        Expr::binary(BinaryOp::LtEq, Expr::col(3), Expr::lit(0.07)),
        Expr::binary(BinaryOp::Lt, Expr::col(1), Expr::lit(24.0)),
    ]);
    LogicalPlan::scan("lineitem", lineitem())
        .filter(predicate)
        .project(
            vec![Expr::binary(BinaryOp::Multiply, Expr::col(2), Expr::col(3))],
            names(&["$f0"]),
        )
        .aggregate(
            vec![],
            vec![AggregateCall::new(
                AggregateFunction::Sum,
                Some(0),
                "revenue",
            )],
        )
}

/// Q3 as the SQL frontend would build it: joins first, then one filter, then aggregate.
fn q3_logical() -> LogicalPlan {
    // customer ⋈ orders: [c_custkey $0, c_mktsegment $1, o_orderkey $2, o_custkey $3,
    //                     o_orderdate $4, o_shippriority $5]
    let co = LogicalPlan::scan("customer", customer()).join(
        LogicalPlan::scan("orders", orders()),
        Expr::binary(BinaryOp::Eq, Expr::col(0), Expr::col(3)),
    );
    // ... ⋈ lineitem: adds [l_orderkey $6, l_quantity $7, l_extendedprice $8,
    //                       l_discount $9, l_shipdate $10]
    let col = co.join(
        LogicalPlan::scan("lineitem", lineitem()),
        Expr::binary(BinaryOp::Eq, Expr::col(6), Expr::col(2)),
    );
    col.filter(and_all(vec![
        Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::lit("BUILDING")),
        Expr::binary(BinaryOp::Lt, Expr::col(4), date("1995-03-15")),
        Expr::binary(BinaryOp::Gt, Expr::col(10), date("1995-03-15")),
    ]))
    .project(
        vec![Expr::col(6), Expr::col(4), Expr::col(5), disc_price(8, 9)],
        names(&["l_orderkey", "o_orderdate", "o_shippriority", "$f3"]),
    )
    .aggregate(
        vec![0, 1, 2],
        vec![AggregateCall::new(
            AggregateFunction::Sum,
            Some(3),
            "revenue",
        )],
    )
    .project(
        vec![Expr::col(0), Expr::col(3), Expr::col(1), Expr::col(2)],
        names(&["l_orderkey", "revenue", "o_orderdate", "o_shippriority"]),
    )
    .sort(vec![SortKey::desc(1), SortKey::asc(2)])
    .limit(10)
}

/// Q6 on 3 workers: partial sums per worker, gathered to one place, then summed.
fn q6_physical() -> PhysicalPlan {
    let LogicalPlan::Aggregate { input, .. } = q6_logical() else {
        unreachable!()
    };
    let LogicalPlan::Project { input, .. } = *input else {
        unreachable!()
    };
    let LogicalPlan::Filter { predicate, .. } = *input else {
        unreachable!()
    };
    let sum = || AggregateCall::new(AggregateFunction::Sum, Some(0), "revenue");
    let partial = PhysicalPlan::HashAggregate {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Scan {
                    table: "lineitem".into(),
                    schema: lineitem(),
                }),
                predicate,
            }),
            exprs: vec![Expr::binary(BinaryOp::Multiply, Expr::col(2), Expr::col(3))],
            names: names(&["$f0"]),
        }),
        group_by: vec![],
        aggs: vec![sum()],
        mode: AggregateMode::Partial,
    };
    PhysicalPlan::HashAggregate {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(partial),
            distribution: Distribution::Singleton,
        }),
        group_by: vec![],
        aggs: vec![sum()],
        mode: AggregateMode::Final,
    }
}

/// Q3 on 3 workers: the small filtered customer table is broadcast, orders and lineitem
/// are hash-shuffled on the order key, and a TopN runs on each worker and again at the end.
fn q3_physical() -> PhysicalPlan {
    let scan = |table: &str, schema: Schema| {
        Box::new(PhysicalPlan::Scan {
            table: table.into(),
            schema,
        })
    };
    let customers = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: scan("customer", customer()),
                predicate: Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::lit("BUILDING")),
            }),
            exprs: vec![Expr::col(0)],
            names: names(&["c_custkey"]),
        }),
        distribution: Distribution::Broadcast,
    };
    // orders ⋈ customers: [o_orderkey $0, o_custkey $1, o_orderdate $2, o_shippriority $3,
    //                      c_custkey $4]
    let orders_join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Filter {
            input: scan("orders", orders()),
            predicate: Expr::binary(BinaryOp::Lt, Expr::col(2), date("1995-03-15")),
        }),
        right: Box::new(customers),
        left_keys: vec![1],
        right_keys: vec![0],
        filter: None,
    };
    let lineitems = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Filter {
            input: scan("lineitem", lineitem()),
            predicate: Expr::binary(BinaryOp::Gt, Expr::col(4), date("1995-03-15")),
        }),
        distribution: Distribution::Hash(vec![0]),
    };
    // lineitem ⋈ (orders ⋈ customers): lineitem $0..$4, then o_orderkey $5, o_custkey $6,
    // o_orderdate $7, o_shippriority $8, c_custkey $9
    let join = PhysicalPlan::HashJoin {
        left: Box::new(lineitems),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(orders_join),
            distribution: Distribution::Hash(vec![0]),
        }),
        left_keys: vec![0],
        right_keys: vec![0],
        filter: None,
    };
    let agg = PhysicalPlan::HashAggregate {
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(join),
            exprs: vec![Expr::col(0), Expr::col(7), Expr::col(8), disc_price(2, 3)],
            names: names(&["l_orderkey", "o_orderdate", "o_shippriority", "$f3"]),
        }),
        group_by: vec![0, 1, 2],
        aggs: vec![AggregateCall::new(
            AggregateFunction::Sum,
            Some(3),
            "revenue",
        )],
        mode: AggregateMode::Single,
    };
    let keys = vec![SortKey::desc(3), SortKey::asc(1)];
    PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::TopN {
            input: Box::new(PhysicalPlan::Exchange {
                input: Box::new(PhysicalPlan::TopN {
                    input: Box::new(agg),
                    keys: keys.clone(),
                    fetch: 10,
                }),
                distribution: Distribution::Singleton,
            }),
            keys,
            fetch: 10,
        }),
        exprs: vec![Expr::col(0), Expr::col(3), Expr::col(1), Expr::col(2)],
        names: names(&["l_orderkey", "revenue", "o_orderdate", "o_shippriority"]),
    }
}

// ---- Tests -----------------------------------------------------------------------------------

#[test]
fn scalar_values_roundtrip() {
    for value in [
        ScalarValue::Null,
        ScalarValue::Boolean(true),
        ScalarValue::Int64(i64::MIN),
        ScalarValue::Int64(i64::MAX),
        ScalarValue::Float64(0.1),
        ScalarValue::Float64(-0.0),
        ScalarValue::Float64(1e300),
        ScalarValue::Float64(526165934.00083846),
        ScalarValue::Utf8(String::new()),
        ScalarValue::Utf8("it's \"quoted\" — ünïcode".into()),
        ScalarValue::Date32(-1),
        ScalarValue::Date32(parse_date("1998-09-02").unwrap()),
    ] {
        roundtrip(&value);
    }
}

#[test]
fn data_types_and_schemas_roundtrip() {
    for ty in [
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::Date32,
        DataType::Boolean,
    ] {
        roundtrip(&ty);
    }
    roundtrip(&lineitem());
    roundtrip(&Schema::default());
    roundtrip(&Field::new("revenue", DataType::Float64));
}

#[test]
fn expressions_roundtrip() {
    use BinaryOp::*;
    for op in [
        Eq, NotEq, Lt, LtEq, Gt, GtEq, And, Or, Plus, Minus, Multiply, Divide,
    ] {
        roundtrip(&Expr::binary(op, Expr::col(0), Expr::lit(1i64)));
    }
    roundtrip(&Expr::negate(Expr::col(0)));
    roundtrip(&disc_price(2, 3));
    for func in [
        AggregateFunction::Count,
        AggregateFunction::Sum,
        AggregateFunction::Avg,
        AggregateFunction::Min,
        AggregateFunction::Max,
    ] {
        roundtrip(&AggregateCall::new(func, Some(1), "x"));
    }
    roundtrip(&AggregateCall::new(AggregateFunction::Count, None, "n"));
    roundtrip(&SortKey::desc(4));
}

#[test]
fn traits_roundtrip() {
    for convention in [Convention::Worker, Convention::Postgres, Convention::Csv] {
        for distribution in [
            Distribution::Singleton,
            Distribution::Hash(vec![0, 3]),
            Distribution::Broadcast,
            Distribution::Any,
        ] {
            for collation in [Collation::none(), Collation(vec![SortKey::desc(1)])] {
                roundtrip(&TraitSet {
                    convention,
                    distribution: distribution.clone(),
                    collation,
                });
            }
        }
    }
}

#[test]
fn q6_logical_plan_roundtrips_and_is_well_formed() {
    let plan = q6_logical();
    roundtrip(&plan);
    let schema = plan.schema().unwrap();
    assert_eq!(schema.fields(), &[Field::new("revenue", DataType::Float64)]);
}

#[test]
fn q3_logical_plan_roundtrips_and_is_well_formed() {
    let plan = q3_logical();
    roundtrip(&plan);
    let schema = plan.schema().unwrap();
    assert_eq!(
        schema.to_string(),
        "[lineitem.l_orderkey: BIGINT, revenue: DOUBLE, orders.o_orderdate: DATE, \
         orders.o_shippriority: BIGINT]"
    );
}

#[test]
fn q6_physical_plan_roundtrips_and_is_well_formed() {
    let plan = q6_physical();
    roundtrip(&plan);
    assert_eq!(plan.schema().unwrap().len(), 1);
}

#[test]
fn q3_physical_plan_roundtrips_and_matches_logical_schema() {
    let plan = q3_physical();
    roundtrip(&plan);
    assert_eq!(plan.schema().unwrap(), q3_logical().schema().unwrap());
}

#[test]
fn physical_plans_reject_bad_indices() {
    let scan = || {
        Box::new(PhysicalPlan::Scan {
            table: "orders".into(),
            schema: orders(),
        })
    };
    let bad_exchange = PhysicalPlan::Exchange {
        input: scan(),
        distribution: Distribution::Hash(vec![4]),
    };
    assert!(bad_exchange.schema().is_err());

    let mismatched_keys = PhysicalPlan::HashJoin {
        left: scan(),
        right: scan(),
        left_keys: vec![0, 1],
        right_keys: vec![0],
        filter: None,
    };
    assert!(mismatched_keys.schema().is_err());

    let bad_right_key = PhysicalPlan::HashJoin {
        left: scan(),
        right: scan(),
        left_keys: vec![0],
        right_keys: vec![4],
        filter: None,
    };
    assert!(bad_right_key.schema().is_err());

    let split_avg = PhysicalPlan::HashAggregate {
        input: scan(),
        group_by: vec![],
        aggs: vec![AggregateCall::new(AggregateFunction::Avg, Some(0), "a")],
        mode: AggregateMode::Partial,
    };
    assert!(split_avg.schema().is_err());
}

#[test]
fn json_format_is_readable() {
    // The wire format is plain serde JSON: enum variants are tagged by name.
    assert_eq!(roundtrip(&Expr::col(3)), r#"{"InputRef":3}"#);
    assert_eq!(
        roundtrip(&Expr::lit(24.0)),
        r#"{"Literal":{"Float64":24.0}}"#
    );
    assert_eq!(roundtrip(&Distribution::Hash(vec![0])), r#"{"Hash":[0]}"#);
}
