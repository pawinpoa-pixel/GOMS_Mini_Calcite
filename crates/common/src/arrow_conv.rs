//! Conversions between our types and Apache Arrow's.
//!
//! Rows are held in memory as Arrow `RecordBatch`es, so the adapters and the executor need
//! Arrow schemas. Our five data types map one-to-one onto Arrow types; anything else Arrow
//! can express (decimals, timestamps, lists, ...) is rejected with an error.

use std::sync::Arc;

use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef,
};

use crate::error::{CommonError, Result};
use crate::types::{DataType, Field, Schema};

impl DataType {
    /// The equivalent Arrow type.
    pub fn to_arrow(self) -> ArrowDataType {
        match self {
            DataType::Int64 => ArrowDataType::Int64,
            DataType::Float64 => ArrowDataType::Float64,
            DataType::Utf8 => ArrowDataType::Utf8,
            DataType::Date32 => ArrowDataType::Date32,
            DataType::Boolean => ArrowDataType::Boolean,
        }
    }

    /// Our type for an Arrow type, or an error if we do not support it.
    pub fn from_arrow(arrow_type: &ArrowDataType) -> Result<DataType> {
        match arrow_type {
            ArrowDataType::Int64 => Ok(DataType::Int64),
            ArrowDataType::Float64 => Ok(DataType::Float64),
            ArrowDataType::Utf8 => Ok(DataType::Utf8),
            ArrowDataType::Date32 => Ok(DataType::Date32),
            ArrowDataType::Boolean => Ok(DataType::Boolean),
            other => Err(CommonError::Type(format!(
                "Arrow type {other} is not supported"
            ))),
        }
    }
}

impl Schema {
    /// The equivalent Arrow schema. Table qualifiers are dropped (Arrow has no such idea),
    /// and every field is nullable.
    pub fn to_arrow(&self) -> SchemaRef {
        let fields: Vec<ArrowField> = self
            .fields()
            .iter()
            .map(|f| ArrowField::new(&f.name, f.data_type.to_arrow(), true))
            .collect();
        Arc::new(ArrowSchema::new(fields))
    }

    /// Our schema for an Arrow schema, with every field qualified by `qualifier` if given.
    pub fn from_arrow(arrow_schema: &ArrowSchema, qualifier: Option<&str>) -> Result<Schema> {
        let fields = arrow_schema
            .fields()
            .iter()
            .map(|f| {
                let data_type = DataType::from_arrow(f.data_type()).map_err(|_| {
                    CommonError::Type(format!(
                        "column {} has Arrow type {}, which is not supported",
                        f.name(),
                        f.data_type()
                    ))
                })?;
                Ok(Field {
                    qualifier: qualifier.map(str::to_string),
                    name: f.name().clone(),
                    data_type,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Schema::new(fields))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [DataType; 5] = [
        DataType::Int64,
        DataType::Float64,
        DataType::Utf8,
        DataType::Date32,
        DataType::Boolean,
    ];

    #[test]
    fn data_types_roundtrip_through_arrow() {
        for t in ALL {
            assert_eq!(DataType::from_arrow(&t.to_arrow()), Ok(t));
        }
    }

    #[test]
    fn unsupported_arrow_types_are_rejected() {
        for t in [
            ArrowDataType::Int32,
            ArrowDataType::Decimal128(15, 2),
            ArrowDataType::LargeUtf8,
            ArrowDataType::Date64,
        ] {
            assert!(DataType::from_arrow(&t).is_err(), "{t} should be rejected");
        }
    }

    #[test]
    fn schemas_roundtrip_through_arrow() {
        let schema = Schema::new(
            ALL.iter()
                .enumerate()
                .map(|(i, t)| Field::qualified("t", format!("c{i}"), *t))
                .collect(),
        );
        let arrow = schema.to_arrow();
        assert_eq!(arrow.fields().len(), 5);
        assert!(arrow.fields().iter().all(|f| f.is_nullable()));
        assert_eq!(arrow.field(3).name(), "c3");
        // Qualifiers are not stored in Arrow, so they are supplied again on the way back.
        assert_eq!(Schema::from_arrow(&arrow, Some("t")), Ok(schema));
        assert!(
            Schema::from_arrow(&arrow, None)
                .unwrap()
                .fields()
                .iter()
                .all(|f| f.qualifier.is_none())
        );
    }

    #[test]
    fn unsupported_column_is_named_in_the_error() {
        let arrow = ArrowSchema::new(vec![
            ArrowField::new("ok", ArrowDataType::Int64, true),
            ArrowField::new("price", ArrowDataType::Decimal128(15, 2), true),
        ]);
        let err = Schema::from_arrow(&arrow, None).unwrap_err();
        assert!(err.to_string().contains("price"), "{err}");
    }
}
