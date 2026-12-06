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

    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::compute::concat_batches;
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

    #[test]
    fn partitioning_is_stable_across_independent_calls_and_rejects_bad_inputs() {
        let schema = Schema::new(vec![Field::new("key", DataType::Int64)]).to_arrow();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(1)]))],
        )
        .unwrap();
        let combined = hash_partition(&schema, &[batch.clone(), batch.clone()], &[0], 4).unwrap();
        let first = hash_partition(&schema, std::slice::from_ref(&batch), &[0], 4).unwrap();
        for (combined_bucket, first_bucket) in combined.iter().zip(&first) {
            let combined_rows: usize = combined_bucket.iter().map(RecordBatch::num_rows).sum();
            let first_rows: usize = first_bucket.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(combined_rows, first_rows * 2);
            assert_eq!(combined_bucket.first(), first_bucket.first());
        }

        assert!(hash_partition(&schema, std::slice::from_ref(&batch), &[], 4).is_err());
        let other_schema = Schema::new(vec![Field::new("other", DataType::Int64)]).to_arrow();
        assert!(hash_partition(&other_schema, &[batch], &[0], 4).is_err());
        assert_eq!(hash_partition(&schema, &[], &[0], 4).unwrap().len(), 4);
    }

    #[test]
    fn matching_keys_use_same_buckets_across_different_input_schemas() {
        let left_schema = Schema::new(vec![
            Field::new("number", DataType::Int64),
            Field::new("payload", DataType::Int64),
            Field::new("text", DataType::Utf8),
        ])
        .to_arrow();
        let right_schema = Schema::new(vec![
            Field::new("text", DataType::Utf8),
            Field::new("number", DataType::Int64),
            Field::new("payload", DataType::Utf8),
        ])
        .to_arrow();
        let left = RecordBatch::try_new(
            left_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(0),
                    None,
                    Some(i64::MAX),
                    Some(0),
                ])),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec![
                    Some(""),
                    Some("x\0y"),
                    Some("null"),
                    None,
                    Some("x\0y"),
                ])),
            ],
        )
        .unwrap();
        let right = RecordBatch::try_new(
            right_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    None,
                    Some("null"),
                    Some("x\0y"),
                    Some(""),
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(i64::MAX),
                    None,
                    Some(0),
                    Some(i64::MIN),
                ])),
                Arc::new(StringArray::from(vec!["d", "c", "b", "a"])),
            ],
        )
        .unwrap();
        let locations = |buckets: Vec<Vec<RecordBatch>>, number: usize, text: usize| {
            let mut locations = HashMap::new();
            for (bucket, batches) in buckets.iter().enumerate() {
                for batch in batches {
                    let numbers = batch
                        .column(number)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let texts = batch
                        .column(text)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    for row in 0..batch.num_rows() {
                        let key = (
                            (!numbers.is_null(row)).then(|| numbers.value(row)),
                            (!texts.is_null(row)).then(|| texts.value(row).to_owned()),
                        );
                        if let Some(previous) = locations.insert(key, bucket) {
                            assert_eq!(previous, bucket);
                        }
                    }
                }
            }
            locations
        };
        let left_locations = locations(
            hash_partition(&left_schema, &[left], &[0, 2], 7).unwrap(),
            0,
            2,
        );
        let right_locations = locations(
            hash_partition(&right_schema, &[right], &[1, 0], 7).unwrap(),
            1,
            0,
        );
        assert_eq!(left_locations.len(), 4);
        assert_eq!(left_locations, right_locations);
    }

    #[test]
    fn skew_and_empty_sliced_batches_preserve_rows_and_payloads() {
        let schema = Schema::new(vec![
            Field::new("key", DataType::Int64),
            Field::new("payload", DataType::Utf8),
        ])
        .to_arrow();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![99, 7, 7, 7, 99])),
                Arc::new(StringArray::from(vec!["before", "a", "b", "c", "after"])),
            ],
        )
        .unwrap();
        let input = batch.slice(1, 3);
        let empty = batch.slice(2, 0);
        for bucket_count in [1, 8] {
            let buckets =
                hash_partition(&schema, &[empty.clone(), input.clone()], &[0], bucket_count)
                    .unwrap();
            assert_eq!(buckets.len(), bucket_count);
            let nonempty: Vec<_> = buckets.iter().filter(|bucket| !bucket.is_empty()).collect();
            assert_eq!(nonempty.len(), 1);
            assert_eq!(concat_batches(&schema, nonempty[0]).unwrap(), input);
        }
        let buckets = hash_partition(&schema, &[empty], &[0], 8).unwrap();
        assert!(buckets.iter().all(Vec::is_empty));
    }

    #[test]
    fn invalid_key_and_later_schema_mismatch_are_reported() {
        let schema = Schema::new(vec![Field::new("key", DataType::Int64)]).to_arrow();
        let out_of_range = hash_partition(&schema, &[], &[1], 3).unwrap_err();
        assert!(
            out_of_range
                .to_string()
                .contains("hash key $1 is out of range")
        );

        let valid = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))])
            .unwrap();
        let other_schema = Schema::new(vec![Field::new("key", DataType::Utf8)]).to_arrow();
        let invalid =
            RecordBatch::try_new(other_schema, vec![Arc::new(StringArray::from(vec!["1"]))])
                .unwrap();
        let error = hash_partition(&schema, &[valid, invalid], &[0], 3).unwrap_err();
        assert!(error.to_string().contains("hash partition schema mismatch"));
    }
}
