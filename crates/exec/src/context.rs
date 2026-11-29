//! What an executing plan needs from its surroundings.

use std::collections::HashMap;

use adapters::Catalog;
use arrow::record_batch::RecordBatch;

/// The tables a plan can read, which of their partitions to read, and the outputs of
/// earlier stages.
#[derive(Debug, Clone)]
pub struct ExecContext {
    catalog: Catalog,
    partition: Option<usize>,
    stage_inputs: HashMap<usize, Vec<RecordBatch>>,
}

impl ExecContext {
    /// Reads every partition of every table: the whole query runs in this process.
    pub fn new(catalog: Catalog) -> Self {
        ExecContext {
            catalog,
            partition: None,
            stage_inputs: HashMap::new(),
        }
    }

    /// Reads only partition `partition` of each scanned table, as one worker task does.
    pub fn with_partition(mut self, partition: usize) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Provides the rows that `StageInput { stage }` reads: the gathered output of `stage`.
    pub fn with_stage_input(mut self, stage: usize, batches: Vec<RecordBatch>) -> Self {
        self.stage_inputs.insert(stage, batches);
        self
    }

    pub fn stage_input(&self, stage: usize) -> Option<&[RecordBatch]> {
        self.stage_inputs.get(&stage).map(Vec::as_slice)
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The partition to read, or `None` for all of them.
    pub fn partition(&self) -> Option<usize> {
        self.partition
    }
}
