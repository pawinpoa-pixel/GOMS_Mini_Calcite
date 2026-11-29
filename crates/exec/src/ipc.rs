//! Arrow IPC, the format in which batches travel between processes.
//!
//! A task's whole output is encoded as one IPC *stream*: the schema, then each batch. The
//! schema is always written, so an empty output still tells the reader its columns.

use std::io::Cursor;

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

use crate::error::Result;

pub fn encode(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?)
}

pub fn decode(bytes: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None)?;
    let schema = reader.schema();
    let batches = reader.collect::<std::result::Result<_, _>>()?;
    Ok((schema, batches))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use common::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn round_trips_batches_and_empty_outputs() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64),
            Field::new("name", DataType::Utf8),
        ])
        .to_arrow();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();

        let (read_schema, batches) =
            decode(&encode(&schema, std::slice::from_ref(&batch)).unwrap()).unwrap();
        assert_eq!(read_schema, schema);
        assert_eq!(batches, [batch]);

        let (read_schema, batches) = decode(&encode(&schema, &[]).unwrap()).unwrap();
        assert_eq!(read_schema, schema);
        assert!(batches.is_empty());
    }
}
