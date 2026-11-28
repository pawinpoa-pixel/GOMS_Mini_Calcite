//! Limit: the first `fetch` rows.

use arrow::record_batch::RecordBatch;

pub fn limit(input: Vec<RecordBatch>, fetch: usize) -> Vec<RecordBatch> {
    let mut remaining = fetch;
    let mut output = Vec::new();
    for batch in input {
        if remaining == 0 {
            break;
        }
        let rows = batch.num_rows().min(remaining);
        remaining -= rows;
        output.push(batch.slice(0, rows));
    }
    output
}
