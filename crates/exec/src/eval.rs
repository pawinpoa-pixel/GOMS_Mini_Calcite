//! Evaluates scalar expressions over a record batch, one whole column at a time.
//!
//! Every operator is an Arrow compute kernel, so `$5 * (1.0 - $6)` runs as two vectorized
//! passes over the batch rather than a loop over rows. Literals are passed to the kernels
//! as one-element "scalars", which the kernels broadcast without building a full column.
//!
//! The validator has already made both sides of every operator the same type (for example
//! by casting integers to floats), so no type conversion happens here.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Datum, Scalar, UInt32Array};
use arrow::compute::kernels::{boolean, cmp, numeric};
use arrow::compute::{cast, take};
use arrow::record_batch::RecordBatch;
use common::{BinaryOp, Expr};

use crate::error::{ExecError, Result};
use crate::scalar::{downcast, to_array};

/// The result of evaluating an expression: a full column, or one value for every row.
enum Value {
    Array(ArrayRef),
    /// A one-element array standing for the same value in every row.
    Scalar(ArrayRef),
}

impl Value {
    /// A full column of `len` rows.
    fn into_array(self, len: usize) -> Result<ArrayRef> {
        match self {
            Value::Array(array) => Ok(array),
            Value::Scalar(one) => {
                let indices = UInt32Array::from(vec![0u32; len]);
                Ok(take(&one, &indices, None)?)
            }
        }
    }

    fn array(&self) -> &ArrayRef {
        match self {
            Value::Array(array) | Value::Scalar(array) => array,
        }
    }

    fn is_scalar(&self) -> bool {
        matches!(self, Value::Scalar(_))
    }
}

/// Evaluates `expr` for every row of `batch`.
pub fn evaluate(expr: &Expr, batch: &RecordBatch) -> Result<ArrayRef> {
    eval(expr, batch)?.into_array(batch.num_rows())
}

/// Evaluates a boolean `expr` for every row of `batch`. A NULL result means "not true".
pub fn evaluate_predicate(expr: &Expr, batch: &RecordBatch) -> Result<BooleanArray> {
    let array = evaluate(expr, batch)?;
    match array.as_any().downcast_ref::<BooleanArray>() {
        Some(result) => Ok(result.clone()),
        None => Err(ExecError::Unsupported(format!(
            "condition {expr} produces {}, not BOOLEAN",
            array.data_type()
        ))),
    }
}

fn eval(expr: &Expr, batch: &RecordBatch) -> Result<Value> {
    match expr {
        Expr::InputRef(index) => match batch.columns().get(*index) {
            Some(column) => Ok(Value::Array(column.clone())),
            None => Err(common::CommonError::ColumnOutOfRange {
                index: *index,
                len: batch.num_columns(),
            }
            .into()),
        },
        Expr::Literal(value) => Ok(Value::Scalar(to_array(value, 1)?)),
        Expr::Cast { expr, data_type } => {
            let value = eval(expr, batch)?;
            let result = cast(value.array(), &data_type.to_arrow())?;
            Ok(same_shape(&value, result))
        }
        Expr::Not(expr) => {
            let value = eval(expr, batch)?;
            let result = Arc::new(boolean::not(as_boolean(value.array(), expr)?)?);
            Ok(same_shape(&value, result))
        }
        Expr::BinaryOp { op, left, right } => {
            let l = eval(left, batch)?;
            let r = eval(right, batch)?;
            let both_scalar = l.is_scalar() && r.is_scalar();
            let result = if op.is_logical() {
                // AND/OR take full columns; SQL's three-valued logic is the "Kleene" variant.
                let rows = if both_scalar { 1 } else { batch.num_rows() };
                let (l, r) = (l.into_array(rows)?, r.into_array(rows)?);
                let (l, r) = (as_boolean(&l, left)?, as_boolean(&r, right)?);
                let result = match op {
                    BinaryOp::And => boolean::and_kleene(l, r)?,
                    _ => boolean::or_kleene(l, r)?,
                };
                Arc::new(result) as ArrayRef
            } else {
                binary_kernel(*op, datum(&l).as_ref(), datum(&r).as_ref())?
            };
            Ok(if both_scalar {
                Value::Scalar(result)
            } else {
                Value::Array(result)
            })
        }
    }
}

/// Runs a comparison or arithmetic kernel.
fn binary_kernel(op: BinaryOp, l: &dyn Datum, r: &dyn Datum) -> Result<ArrayRef> {
    use BinaryOp::*;
    let compared = |result: BooleanArray| Arc::new(result) as ArrayRef;
    Ok(match op {
        Eq => compared(cmp::eq(l, r)?),
        NotEq => compared(cmp::neq(l, r)?),
        Lt => compared(cmp::lt(l, r)?),
        LtEq => compared(cmp::lt_eq(l, r)?),
        Gt => compared(cmp::gt(l, r)?),
        GtEq => compared(cmp::gt_eq(l, r)?),
        // Integer arithmetic is checked: overflow and division by zero are errors.
        Plus => numeric::add(l, r)?,
        Minus => numeric::sub(l, r)?,
        Multiply => numeric::mul(l, r)?,
        Divide => numeric::div(l, r)?,
        And | Or => unreachable!("handled by the caller"),
    })
}

/// Wraps a value so a kernel sees either a column or a broadcast scalar.
fn datum(value: &Value) -> Box<dyn Datum + '_> {
    match value {
        Value::Array(array) => Box::new(array),
        Value::Scalar(one) => Box::new(Scalar::new(one.clone())),
    }
}

fn same_shape(input: &Value, result: ArrayRef) -> Value {
    if input.is_scalar() {
        Value::Scalar(result)
    } else {
        Value::Array(result)
    }
}

fn as_boolean<'a>(array: &'a ArrayRef, expr: &Expr) -> Result<&'a BooleanArray> {
    if array.data_type() == &arrow::datatypes::DataType::Boolean {
        Ok(downcast::<BooleanArray>(array.as_any()))
    } else {
        Err(ExecError::Unsupported(format!(
            "{expr} is used as a condition but produces {}",
            array.data_type()
        )))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Date32Array, Float64Array, Int64Array, StringArray};
    use common::{DataType, Field, ScalarValue, Schema, types::parse_date};

    use super::*;

    /// Columns: $0 qty Int64, $1 price Float64, $2 flag Utf8, $3 day Date32, $4 ok Boolean.
    fn batch() -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("qty", DataType::Int64),
            Field::new("price", DataType::Float64),
            Field::new("flag", DataType::Utf8),
            Field::new("day", DataType::Date32),
            Field::new("ok", DataType::Boolean),
        ]);
        let day = |s| parse_date(s).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![Some(10), Some(30), None])),
            Arc::new(Float64Array::from(vec![1.5, 2.0, 4.0])),
            Arc::new(StringArray::from(vec!["A", "N", "R"])),
            Arc::new(Date32Array::from(vec![
                day("1994-01-01"),
                day("1994-06-30"),
                day("1995-01-01"),
            ])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        ];
        RecordBatch::try_new(schema.to_arrow(), columns).unwrap()
    }

    fn values(expr: &Expr) -> Vec<ScalarValue> {
        let array = evaluate(expr, &batch()).unwrap();
        (0..array.len())
            .map(|i| crate::scalar::value_at(&array, i).unwrap())
            .collect()
    }

    fn date(text: &str) -> Expr {
        Expr::lit(ScalarValue::Date32(parse_date(text).unwrap()))
    }

    use ScalarValue::{Boolean as B, Float64 as F, Int64 as I, Null};

    #[test]
    fn arithmetic_with_columns_and_literals() {
        // $1 * (1.0 - $1)
        let expr = Expr::binary(
            BinaryOp::Multiply,
            Expr::col(1),
            Expr::binary(BinaryOp::Minus, Expr::lit(1.0), Expr::col(1)),
        );
        assert_eq!(values(&expr), [F(-0.75), F(-2.0), F(-12.0)]);
        // NULL propagates through arithmetic.
        let plus = Expr::binary(BinaryOp::Plus, Expr::col(0), Expr::lit(1i64));
        assert_eq!(values(&plus), [I(11), I(31), Null]);
    }

    #[test]
    fn comparisons_on_every_type() {
        let lt = |l, r| Expr::binary(BinaryOp::Lt, l, r);
        assert_eq!(
            values(&lt(Expr::col(0), Expr::lit(24i64))),
            [B(true), B(false), Null]
        );
        assert_eq!(
            values(&Expr::binary(BinaryOp::Eq, Expr::col(2), Expr::lit("N"))),
            [B(false), B(true), B(false)]
        );
        assert_eq!(
            values(&Expr::binary(
                BinaryOp::GtEq,
                Expr::col(3),
                date("1994-06-30")
            )),
            [B(false), B(true), B(true)]
        );
    }

    #[test]
    fn and_or_not_use_three_valued_logic() {
        let and = Expr::and(Expr::col(4), Expr::lit(false));
        assert_eq!(values(&and), [B(false), B(false), B(false)]);
        let or = Expr::binary(BinaryOp::Or, Expr::col(4), Expr::lit(true));
        assert_eq!(values(&or), [B(true), B(true), B(true)]);
        let and_true = Expr::and(Expr::col(4), Expr::lit(true));
        assert_eq!(values(&and_true), [B(true), B(false), Null]);
        assert_eq!(
            values(&Expr::negate(Expr::col(4))),
            [B(false), B(true), Null]
        );
    }

    #[test]
    fn literal_only_expressions_fill_every_row() {
        let expr = Expr::binary(BinaryOp::Plus, Expr::lit(1i64), Expr::lit(2i64));
        assert_eq!(values(&expr), [I(3), I(3), I(3)]);
        let both = Expr::and(Expr::lit(true), Expr::lit(true));
        assert_eq!(values(&both), [B(true), B(true), B(true)]);
    }

    #[test]
    fn casts() {
        let expr = Expr::cast(Expr::col(0), DataType::Float64);
        assert_eq!(values(&expr), [F(10.0), F(30.0), Null]);
    }

    #[test]
    fn predicate_must_be_boolean() {
        assert!(evaluate_predicate(&Expr::col(0), &batch()).is_err());
        let ok = evaluate_predicate(&Expr::col(4), &batch()).unwrap();
        assert_eq!(ok.len(), 3);
    }

    #[test]
    fn integer_errors_are_reported() {
        let overflow = Expr::binary(BinaryOp::Plus, Expr::col(0), Expr::lit(i64::MAX));
        assert!(matches!(
            evaluate(&overflow, &batch()),
            Err(ExecError::Arrow(_))
        ));
        let divide = Expr::binary(BinaryOp::Divide, Expr::col(0), Expr::lit(0i64));
        assert!(evaluate(&divide, &batch()).is_err());
        assert!(evaluate(&Expr::col(9), &batch()).is_err());
    }
}
