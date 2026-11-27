//! A table stored in a single CSV file with a header row.
//!
//! CSV files carry no type information, so the schema is given by the caller and the
//! header row is only checked against it. The whole file is one partition and, as in the
//! project design, is read on the coordinator (convention `Csv`).

use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use arrow::csv::ReaderBuilder;
use common::{Convention, Schema};

use crate::error::{AdapterError, Result};
use crate::source::{
    BATCH_SIZE, BatchIter, Statistics, TableSource, check_partition, check_projection,
};

#[derive(Debug)]
pub struct CsvTable {
    name: String,
    path: PathBuf,
    schema: Schema,
    row_count: u64,
}

impl CsvTable {
    /// Opens `path` as table `name` with the given schema.
    ///
    /// Fails if the file cannot be read or its header does not list exactly the schema's
    /// column names, in order. Counts the rows once, for the statistics.
    pub fn try_new(name: &str, path: impl AsRef<Path>, schema: Schema) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path).map_err(|e| AdapterError::io(&path, e))?;
        let mut reader = BufReader::new(file);

        let mut header = String::new();
        reader
            .read_line(&mut header)
            .map_err(|e| AdapterError::io(&path, e))?;
        let header: Vec<&str> = header.trim_end_matches(['\r', '\n']).split(',').collect();
        let expected: Vec<&str> = schema.fields().iter().map(|f| f.name.as_str()).collect();
        if header != expected {
            return Err(AdapterError::invalid_source(
                name,
                format!(
                    "{} has header {header:?}, expected {expected:?}",
                    path.display()
                ),
            ));
        }

        let row_count = count_lines(reader).map_err(|e| AdapterError::io(&path, e))?;
        Ok(CsvTable {
            name: name.to_string(),
            path,
            schema,
            row_count,
        })
    }
}

/// Counts the remaining lines of `reader`, including a last line with no final newline.
///
/// This assumes no quoted value contains a line break, which holds for TPC-H data.
fn count_lines(mut reader: impl Read) -> std::io::Result<u64> {
    let mut buf = vec![0u8; 64 * 1024];
    let mut lines = 0u64;
    let mut last_byte = b'\n';
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        lines += buf[..n].iter().filter(|&&b| b == b'\n').count() as u64;
        last_byte = buf[n - 1];
    }
    if last_byte != b'\n' {
        lines += 1;
    }
    Ok(lines)
}

impl TableSource for CsvTable {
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
        Convention::Csv
    }

    fn partitions(&self) -> usize {
        1
    }

    fn scan(&self, partition: usize, projection: Option<&[usize]>) -> Result<BatchIter> {
        check_partition(&self.name, partition, 1)?;
        let mut builder = ReaderBuilder::new(self.schema.to_arrow())
            .with_header(true)
            .with_batch_size(BATCH_SIZE);
        if let Some(projection) = projection {
            check_projection(&self.name, &self.schema, projection)?;
            builder = builder.with_projection(projection.to_vec());
        }
        let file = File::open(&self.path).map_err(|e| AdapterError::io(&self.path, e))?;
        let reader = builder.build(file)?;
        Ok(Box::new(
            reader.map(|batch| batch.map_err(AdapterError::from)),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Date32Array, Float64Array, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use common::types::parse_date;
    use common::{DataType, Field};

    fn fixture() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tiny.csv")
    }

    fn tiny_schema() -> Schema {
        Schema::new(vec![
            Field::qualified("tiny", "id", DataType::Int64),
            Field::qualified("tiny", "price", DataType::Float64),
            Field::qualified("tiny", "name", DataType::Utf8),
            Field::qualified("tiny", "day", DataType::Date32),
        ])
    }

    fn tiny() -> CsvTable {
        CsvTable::try_new("tiny", fixture(), tiny_schema()).unwrap()
    }

    fn read_all(iter: BatchIter) -> Vec<RecordBatch> {
        iter.collect::<Result<Vec<_>>>().unwrap()
    }

    #[test]
    fn metadata() {
        let table = tiny();
        assert_eq!(table.name(), "tiny");
        assert_eq!(table.schema(), &tiny_schema());
        assert_eq!(table.statistics(), Statistics { row_count: 3 });
        assert_eq!(table.partitions(), 1);
        assert_eq!(table.convention(), Convention::Csv);
    }

    #[test]
    fn reads_all_types_including_quoted_strings_and_dates() {
        let batches = read_all(tiny().scan(0, None).unwrap());
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.schema(), tiny_schema().to_arrow());

        let col = |i: usize| batch.column(i).as_any();
        let ids = col(0).downcast_ref::<Int64Array>().unwrap();
        let prices = col(1).downcast_ref::<Float64Array>().unwrap();
        let names = col(2).downcast_ref::<StringArray>().unwrap();
        let days = col(3).downcast_ref::<Date32Array>().unwrap();
        assert_eq!(ids.values(), &[1, 2, 3]);
        assert_eq!(prices.values(), &[10.5, 0.25, 100.0]);
        assert_eq!(names.value(0), "Smith, Anna");
        assert_eq!(names.value(2), "say \"hi\"");
        assert_eq!(days.value(0), parse_date("1995-03-15").unwrap());
        assert_eq!(days.value(1), 0);
        assert_eq!(names.null_count(), 0);
    }

    #[test]
    fn projection_reads_only_requested_columns() {
        let batches = read_all(tiny().scan(0, Some(&[1, 3])).unwrap());
        let schema = batches[0].schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["price", "day"]);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[test]
    fn invalid_scans_are_rejected() {
        let table = tiny();
        assert!(matches!(
            table.scan(1, None),
            Err(AdapterError::PartitionOutOfRange {
                partition: 1,
                count: 1,
                ..
            })
        ));
        assert!(matches!(
            table.scan(0, Some(&[3, 1])),
            Err(AdapterError::InvalidProjection { .. })
        ));
        assert!(matches!(
            table.scan(0, Some(&[1, 1])),
            Err(AdapterError::InvalidProjection { .. })
        ));
        assert!(matches!(
            table.scan(0, Some(&[4])),
            Err(AdapterError::InvalidProjection { .. })
        ));
    }

    #[test]
    fn header_must_match_schema() {
        let mut fields = tiny_schema().fields().to_vec();
        fields.swap(0, 1);
        let err = CsvTable::try_new("tiny", fixture(), Schema::new(fields)).unwrap_err();
        assert!(matches!(err, AdapterError::InvalidSource { .. }), "{err}");
    }

    #[test]
    fn missing_file_is_an_io_error() {
        let err = CsvTable::try_new("tiny", "does/not/exist.csv", tiny_schema()).unwrap_err();
        assert!(matches!(err, AdapterError::Io { .. }), "{err}");
    }

    #[test]
    fn count_lines_handles_missing_final_newline() {
        assert_eq!(count_lines(&b""[..]).unwrap(), 0);
        assert_eq!(count_lines(&b"a\nb\n"[..]).unwrap(), 2);
        assert_eq!(count_lines(&b"a\nb"[..]).unwrap(), 2);
    }
}
