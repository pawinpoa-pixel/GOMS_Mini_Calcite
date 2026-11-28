//! Conversions between single values ([`ScalarValue`]) and Arrow arrays.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
    new_null_array,
};
use arrow::datatypes::DataType as ArrowType;
use common::{DataType, ScalarValue};

use crate::error::{ExecError, Result};

/// An array of `len` copies of `value`. An untyped `NULL` has no array type, so it fails.
pub fn to_array(value: &ScalarValue, len: usize) -> Result<ArrayRef> {
    Ok(match value {
        ScalarValue::Null => {
            return Err(ExecError::Unsupported(
                "a NULL literal without a type".into(),
            ));
        }
        ScalarValue::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; len])),
        ScalarValue::Int64(v) => Arc::new(Int64Array::from(vec![*v; len])),
        ScalarValue::Float64(v) => Arc::new(Float64Array::from(vec![*v; len])),
        ScalarValue::Utf8(v) => Arc::new(StringArray::from(vec![v.as_str(); len])),
        ScalarValue::Date32(v) => Arc::new(Date32Array::from(vec![*v; len])),
    })
}

/// The value at `row` of `array`.
pub fn value_at(array: &dyn Array, row: usize) -> Result<ScalarValue> {
    if array.is_null(row) {
        return Ok(ScalarValue::Null);
    }
    let any = array.as_any();
    Ok(match array.data_type() {
        ArrowType::Boolean => ScalarValue::Boolean(downcast::<BooleanArray>(any).value(row)),
        ArrowType::Int64 => ScalarValue::Int64(downcast::<Int64Array>(any).value(row)),
        ArrowType::Float64 => ScalarValue::Float64(downcast::<Float64Array>(any).value(row)),
        ArrowType::Utf8 => ScalarValue::Utf8(downcast::<StringArray>(any).value(row).to_string()),
        ArrowType::Date32 => ScalarValue::Date32(downcast::<Date32Array>(any).value(row)),
        other => {
            return Err(ExecError::Unsupported(format!(
                "values of Arrow type {other}"
            )));
        }
    })
}

/// An array of `data_type` holding `values`, where `ScalarValue::Null` becomes a null.
pub fn from_values(data_type: DataType, values: &[ScalarValue]) -> Result<ArrayRef> {
    let wrong = |v: &ScalarValue| {
        ExecError::Unsupported(format!("value {v} in a column of type {data_type}"))
    };
    macro_rules! build {
        ($array:ty, $variant:ident) => {{
            let items = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Null => Ok(None),
                    ScalarValue::$variant(x) => Ok(Some(x.clone())),
                    other => Err(wrong(other)),
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(<$array>::from(items)) as ArrayRef
        }};
    }
    Ok(match data_type {
        DataType::Boolean => build!(BooleanArray, Boolean),
        DataType::Int64 => build!(Int64Array, Int64),
        DataType::Float64 => build!(Float64Array, Float64),
        DataType::Utf8 => build!(StringArray, Utf8),
        DataType::Date32 => build!(Date32Array, Date32),
    })
}

/// An all-null array, for columns with no values yet.
pub fn nulls(data_type: DataType, len: usize) -> ArrayRef {
    new_null_array(&data_type.to_arrow(), len)
}

/// Downcasts an array whose Arrow type has already been checked.
pub(crate) fn downcast<T: 'static>(any: &dyn std::any::Any) -> &T {
    any.downcast_ref::<T>()
        .expect("array type was checked before downcasting")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_every_type() {
        let values = [
            ScalarValue::Boolean(true),
            ScalarValue::Int64(-3),
            ScalarValue::Float64(2.5),
            ScalarValue::Utf8("ASIA".into()),
            ScalarValue::Date32(9131),
        ];
        for value in values {
            let array = to_array(&value, 3).unwrap();
            assert_eq!(array.len(), 3);
            assert_eq!(value_at(&array, 2).unwrap(), value);
            let data_type = value.data_type().unwrap();
            let built = from_values(data_type, &[ScalarValue::Null, value.clone()]).unwrap();
            assert_eq!(value_at(&built, 0).unwrap(), ScalarValue::Null);
            assert_eq!(value_at(&built, 1).unwrap(), value);
        }
    }

    #[test]
    fn untyped_null_and_mismatched_values_fail() {
        assert!(to_array(&ScalarValue::Null, 1).is_err());
        assert!(from_values(DataType::Int64, &[ScalarValue::Utf8("x".into())]).is_err());
    }
}
