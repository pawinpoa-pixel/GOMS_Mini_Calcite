//! Every shared type must survive a JSON round trip unchanged, because plans travel between
//! the coordinator and the workers as JSON. Whole TPC-H plans and task messages are checked
//! in the coordinator crate; this file covers the values whose encoding is easy to get wrong.

use std::fmt::Debug;

use common::types::parse_date;
use common::{
    AggregateCall, AggregateFunction, BinaryOp, Collation, Convention, DataType, Distribution,
    Expr, Field, ScalarValue, Schema, SortKey, TraitSet,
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

#[test]
fn scalar_values() {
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
fn types_expressions_and_traits() {
    let types = [
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::Date32,
        DataType::Boolean,
    ];
    let fields = types.map(|t| Field::qualified("t", format!("{t}"), t));
    roundtrip(&Schema::new(fields.to_vec()));
    roundtrip(&Schema::default());

    use BinaryOp::*;
    for op in [
        Eq, NotEq, Lt, LtEq, Gt, GtEq, And, Or, Plus, Minus, Multiply, Divide,
    ] {
        roundtrip(&Expr::binary(op, Expr::col(0), Expr::lit(1i64)));
    }
    roundtrip(&Expr::negate(Expr::cast(Expr::col(0), DataType::Boolean)));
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

    for distribution in [
        Distribution::Singleton,
        Distribution::Hash(vec![0, 3]),
        Distribution::Broadcast,
        Distribution::Any,
    ] {
        for convention in [Convention::Worker, Convention::Postgres, Convention::Csv] {
            roundtrip(&TraitSet {
                convention,
                distribution: distribution.clone(),
                collation: Collation(vec![SortKey::desc(1), SortKey::asc(0)]),
            });
        }
    }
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
