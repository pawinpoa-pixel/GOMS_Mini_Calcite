//! Partition Arrow batches with the same row-key encoding used by the hash join.

use arrow::array::UInt32Array;
use arrow::compute::take;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};

use crate::error::{ExecError, Result};

/// Split batches into deterministic hash buckets. Equal keys always go to the same bucket.
pub fn hash_partition(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    keys: &[usize],
    buckets: usize,
) -> Result<Vec<Vec<RecordBatch>>> {
    if keys.is_empty() || buckets == 0 {
        return Err(ExecError::Unsupported(
            "hash partitioning needs keys and at least one bucket".into(),
        ));
    }
    let fields = keys
        .iter()
        .map(|&index| {
            schema
                .fields()
                .get(index)
                .map(|field| SortField::new(field.data_type().clone()))
                .ok_or_else(|| ExecError::Unsupported(format!("hash key ${index} is out of range")))
        })
        .collect::<Result<Vec<_>>>()?;
    let converter = RowConverter::new(fields)?;
    let mut output = vec![Vec::new(); buckets];
    for batch in batches {
        if batch.schema() != *schema {
            return Err(ExecError::Unsupported(
                "hash partition schema mismatch".into(),
            ));
        }
        let columns = keys
            .iter()
            .map(|&index| batch.column(index).clone())
            .collect::<Vec<_>>();
        let rows = converter.convert_columns(&columns)?;
        let mut indices = vec![Vec::new(); buckets];
        for (index, row) in rows.iter().enumerate() {
            let index = u32::try_from(index).map_err(|_| {
                ExecError::Unsupported("hash partition batch exceeds u32 row indices".into())
            })?;
            indices[(stable_hash(row.data()) % buckets as u64) as usize].push(index);
        }
        for (bucket, indices) in indices.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let indices = UInt32Array::from(indices);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column.as_ref(), &indices, None))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            output[bucket].push(RecordBatch::try_new(schema.clone(), columns)?);
        }
    }
    Ok(output)
}

fn stable_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use common::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn equal_composite_keys_stay_together_across_batches() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64),
            Field::new("b", DataType::Utf8),
        ])
        .to_arrow();
        let make = |a: Vec<Option<i64>>, b: Vec<Option<&str>>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(a)),
                    Arc::new(StringArray::from(b)),
                ],
            )
            .unwrap()
        };
        let batches = vec![
            make(
                vec![Some(1), None, Some(2)],
                vec![Some("a"), Some("b"), None],
            ),
            make(
                vec![Some(2), Some(1), None],
                vec![None, Some("a"), Some("b")],
            ),
        ];
        let buckets = hash_partition(&schema, &batches, &[0, 1], 3).unwrap();
        let mut locations = HashMap::new();
        let mut count = 0;
        for (bucket, batches) in buckets.iter().enumerate() {
            for batch in batches {
                let a = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let b = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                use arrow::array::Array;
                for row in 0..batch.num_rows() {
                    let key = (
                        (!a.is_null(row)).then(|| a.value(row)),
                        (!b.is_null(row)).then(|| b.value(row).to_string()),
                    );
                    if let Some(previous) = locations.insert(key, bucket) {
                        assert_eq!(previous, bucket);
                    }
                    count += 1;
                }
            }
        }
        assert_eq!(count, 6);
        assert_eq!(locations.len(), 3);
        assert!(hash_partition(&schema, &batches, &[0], 0).is_err());
        assert!(hash_partition(&schema, &batches, &[2], 3).is_err());
    }
}
