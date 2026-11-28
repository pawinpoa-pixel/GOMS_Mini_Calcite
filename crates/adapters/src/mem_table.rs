//! An in-memory table, used by tests to run queries without data files.

use arrow::record_batch::RecordBatch;
use common::{Convention, Schema};

use crate::error::{AdapterError, Result};
use crate::source::{BatchIter, Statistics, TableSource, check_partition, check_projection};

/// A table whose partitions are lists of record batches held in memory.
#[derive(Debug, Clone)]
pub struct MemTable {
    name: String,
    schema: Schema,
    partitions: Vec<Vec<RecordBatch>>,
}

impl MemTable {
    /// Creates a table from its partitions. Every batch must have the columns of `schema`,
    /// with the same types, and there must be at least one partition.
    pub fn try_new(
        name: impl Into<String>,
        schema: Schema,
        partitions: Vec<Vec<RecordBatch>>,
    ) -> Result<Self> {
        let name = name.into().to_lowercase();
        if partitions.is_empty() {
            return Err(AdapterError::invalid_source(
                &name,
                "a table needs at least one partition",
            ));
        }
        let expected: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| f.data_type.to_arrow())
            .collect();
        for batch in partitions.iter().flatten() {
            let actual: Vec<_> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            if actual != expected {
                return Err(AdapterError::invalid_source(
                    &name,
                    format!("a batch has column types {actual:?}, expected {expected:?}"),
                ));
            }
        }
        Ok(MemTable {
            name,
            schema,
            partitions,
        })
    }
}

impl TableSource for MemTable {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn statistics(&self) -> Statistics {
        let rows: usize = self.partitions.iter().flatten().map(|b| b.num_rows()).sum();
        Statistics {
            row_count: rows as u64,
        }
    }

    fn convention(&self) -> Convention {
        Convention::Worker
    }

    fn partitions(&self) -> usize {
        self.partitions.len()
    }

    fn scan(&self, partition: usize, projection: Option<&[usize]>) -> Result<BatchIter> {
        check_partition(&self.name, partition, self.partitions.len())?;
        if let Some(projection) = projection {
            check_projection(&self.name, &self.schema, projection)?;
        }
        let batches = self.partitions[partition].clone();
        let projection = projection.map(<[usize]>::to_vec);
        Ok(Box::new(batches.into_iter().map(move |batch| {
            Ok(match &projection {
                Some(columns) => batch.project(columns)?,
                None => batch,
            })
        })))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use common::{DataType, Field};

    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::qualified("t", "id", DataType::Int64),
            Field::qualified("t", "name", DataType::Utf8),
        ])
    }

    fn batch(ids: &[i64], names: &[&str]) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ];
        RecordBatch::try_new(schema().to_arrow(), columns).unwrap()
    }

    #[test]
    fn scans_partitions_and_projections() {
        let table = MemTable::try_new(
            "T",
            schema(),
            vec![vec![batch(&[1, 2], &["a", "b"])], vec![batch(&[3], &["c"])]],
        )
        .unwrap();
        assert_eq!(table.name(), "t");
        assert_eq!(table.partitions(), 2);
        assert_eq!(table.statistics().row_count, 3);

        let batches: Vec<_> = table
            .scan(1, Some(&[1]))
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert!(table.scan(2, None).is_err());
    }

    #[test]
    fn rejects_batches_of_the_wrong_type() {
        let other = Schema::new(vec![Field::new("x", DataType::Int64)]);
        let bad = RecordBatch::try_new(
            other.to_arrow(),
            vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        )
        .unwrap();
        assert!(MemTable::try_new("t", schema(), vec![vec![bad]]).is_err());
        assert!(MemTable::try_new("t", schema(), vec![]).is_err());
    }
}
