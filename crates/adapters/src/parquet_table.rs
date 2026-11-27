//! A table stored as a directory of Parquet files, one file per partition.
//!
//! The layout written by `scripts/gen_tpch.sh` is `<dir>/part-0.parquet`,
//! `<dir>/part-1.parquet`, ... Parquet files describe their own columns and row counts, so
//! both the schema and the statistics come from the files' metadata, without reading data.
//! Any worker can read any partition (the files sit on shared storage), so the convention
//! is `Worker`.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use common::{Convention, Schema};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::error::{AdapterError, Result};
use crate::source::{
    BATCH_SIZE, BatchIter, Statistics, TableSource, check_partition, check_projection,
};

#[derive(Debug)]
pub struct ParquetTable {
    name: String,
    /// One file per partition, in partition order.
    files: Vec<PathBuf>,
    schema: Schema,
    row_count: u64,
}

impl ParquetTable {
    /// Opens every `*.parquet` file in `dir` as one partition of table `name`.
    ///
    /// Fails if there are no such files, if the files do not all have the same columns, or if
    /// a column has a type the engine does not support.
    pub fn try_new(name: &str, dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        let mut files = Vec::new();
        for entry in fs::read_dir(dir).map_err(|e| AdapterError::io(dir, e))? {
            let path = entry.map_err(|e| AdapterError::io(dir, e))?.path();
            if path.extension().is_some_and(|ext| ext == "parquet") {
                files.push(path);
            }
        }
        if files.is_empty() {
            return Err(AdapterError::invalid_source(
                name,
                format!("no .parquet files in {}", dir.display()),
            ));
        }
        sort_partition_files(&mut files);

        let mut schema: Option<Schema> = None;
        let mut row_count = 0;
        for path in &files {
            let file = File::open(path).map_err(|e| AdapterError::io(path, e))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            let file_schema = Schema::from_arrow(builder.schema(), Some(name))?;
            match &schema {
                None => schema = Some(file_schema),
                Some(first) if *first != file_schema => {
                    return Err(AdapterError::invalid_source(
                        name,
                        format!(
                            "{} has columns {file_schema}, but {} has {first}",
                            path.display(),
                            files[0].display()
                        ),
                    ));
                }
                Some(_) => {}
            }
            row_count += builder.metadata().file_metadata().num_rows() as u64;
        }

        Ok(ParquetTable {
            name: name.to_string(),
            files,
            schema: schema.expect("at least one file"),
            row_count,
        })
    }
}

/// Sorts partition files so that `part-2` comes before `part-10`: shorter names first, then
/// alphabetically.
fn sort_partition_files(files: &mut [PathBuf]) {
    files.sort_by_key(|path| {
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        (name.len(), name)
    });
}

impl TableSource for ParquetTable {
    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn statistics(&self) -> Statistics {
        Statistics {
            row_count: self.row_count,
        }
    }

    fn convention(&self) -> Convention {
        Convention::Worker
    }

    fn partitions(&self) -> usize {
        self.files.len()
    }

    fn scan(&self, partition: usize, projection: Option<&[usize]>) -> Result<BatchIter> {
        check_partition(&self.name, partition, self.files.len())?;
        let path = &self.files[partition];
        let file = File::open(path).map_err(|e| AdapterError::io(path, e))?;
        let mut builder =
            ParquetRecordBatchReaderBuilder::try_new(file)?.with_batch_size(BATCH_SIZE);
        if let Some(projection) = projection {
            check_projection(&self.name, &self.schema, projection)?;
            // Columns that are not selected are never decompressed or decoded.
            let mask = ProjectionMask::roots(builder.parquet_schema(), projection.iter().copied());
            builder = builder.with_projection(mask);
        }
        let reader = builder.build()?;
        Ok(Box::new(
            reader.map(|batch| batch.map_err(AdapterError::from)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use common::{DataType, Field};
    use parquet::arrow::ArrowWriter;

    /// A fresh, empty directory under the system temp directory, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(test: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("mini-calcite-{}-{test}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            TempDir(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn batch(ids: &[i64], names: &[&str]) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ];
        RecordBatch::try_from_iter(["id", "name"].into_iter().zip(columns)).unwrap()
    }

    fn write(path: &Path, batch: &RecordBatch) {
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }

    /// Two partitions: ids 1-3 and 4-5.
    fn two_parts(dir: &TempDir) -> ParquetTable {
        write(
            &dir.0.join("part-0.parquet"),
            &batch(&[1, 2, 3], &["a", "b", "c"]),
        );
        write(&dir.0.join("part-1.parquet"), &batch(&[4, 5], &["d", "e"]));
        fs::write(dir.0.join("README.txt"), "not a parquet file").unwrap();
        ParquetTable::try_new("t", &dir.0).unwrap()
    }

    fn rows(table: &ParquetTable, partition: usize, projection: Option<&[usize]>) -> usize {
        table
            .scan(partition, projection)
            .unwrap()
            .map(|b| b.unwrap().num_rows())
            .sum()
    }

    #[test]
    fn metadata_comes_from_the_files() {
        let dir = TempDir::new("metadata");
        let table = two_parts(&dir);
        assert_eq!(
            table.schema(),
            &Schema::new(vec![
                Field::qualified("t", "id", DataType::Int64),
                Field::qualified("t", "name", DataType::Utf8),
            ])
        );
        assert_eq!(table.statistics(), Statistics { row_count: 5 });
        assert_eq!(table.partitions(), 2);
        assert_eq!(table.convention(), Convention::Worker);
    }

    #[test]
    fn each_partition_reads_its_own_file() {
        let dir = TempDir::new("partitions");
        let table = two_parts(&dir);
        assert_eq!(rows(&table, 0, None), 3);
        assert_eq!(rows(&table, 1, None), 2);

        let batch = table.scan(1, None).unwrap().next().unwrap().unwrap();
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
        assert_eq!(ids.unwrap().values(), &[4, 5]);

        assert!(matches!(
            table.scan(2, None),
            Err(AdapterError::PartitionOutOfRange { count: 2, .. })
        ));
    }

    #[test]
    fn projection_reads_only_requested_columns() {
        let dir = TempDir::new("projection");
        let table = two_parts(&dir);
        let batch = table.scan(0, Some(&[1])).unwrap().next().unwrap().unwrap();
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.schema().field(0).name(), "name");
        assert_eq!(batch.num_rows(), 3);
        assert!(table.scan(0, Some(&[1, 0])).is_err());
        assert!(table.scan(0, Some(&[2])).is_err());
    }

    #[test]
    fn empty_directory_is_rejected() {
        let dir = TempDir::new("empty");
        let err = ParquetTable::try_new("t", &dir.0).unwrap_err();
        assert!(matches!(err, AdapterError::InvalidSource { .. }), "{err}");
    }

    #[test]
    fn files_with_different_columns_are_rejected() {
        let dir = TempDir::new("mismatch");
        write(&dir.0.join("part-0.parquet"), &batch(&[1], &["a"]));
        let other =
            RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef)])
                .unwrap();
        write(&dir.0.join("part-1.parquet"), &other);
        let err = ParquetTable::try_new("t", &dir.0).unwrap_err();
        assert!(matches!(err, AdapterError::InvalidSource { .. }), "{err}");
    }

    #[test]
    fn unsupported_column_types_are_rejected() {
        let dir = TempDir::new("unsupported");
        let int32 = RecordBatch::try_from_iter([(
            "small",
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )])
        .unwrap();
        write(&dir.0.join("part-0.parquet"), &int32);
        let err = ParquetTable::try_new("t", &dir.0).unwrap_err();
        assert!(err.to_string().contains("small"), "{err}");
    }

    #[test]
    fn partition_files_sort_numerically() {
        let mut files: Vec<PathBuf> = ["part-10.parquet", "part-2.parquet", "part-0.parquet"]
            .iter()
            .map(PathBuf::from)
            .collect();
        sort_partition_files(&mut files);
        assert_eq!(
            files,
            ["part-0.parquet", "part-2.parquet", "part-10.parquet"].map(PathBuf::from)
        );
    }
}
