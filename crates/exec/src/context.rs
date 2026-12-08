//! What an executing plan needs from its surroundings.

use std::collections::HashMap;
use std::time::Instant;

use adapters::Catalog;
use arrow::record_batch::RecordBatch;

use crate::error::{ExecError, Result};

/// The tables a plan can read, which of their partitions to read, the outputs of earlier
/// stages, and when to give up.
#[derive(Debug, Clone)]
pub struct ExecContext {
    catalog: Catalog,
    partition: Option<usize>,
    stage_inputs: HashMap<usize, Vec<RecordBatch>>,
    deadline: Deadline,
}

/// When a running plan must stop, if ever. Operators check it between batches, so a plan
/// stops soon after its time is up rather than running to the end.
#[derive(Debug, Clone, Copy, Default)]
pub struct Deadline(pub Option<Instant>);

impl Deadline {
    /// Fails once the deadline has passed.
    pub fn check(self) -> Result<()> {
        match self.0 {
            Some(at) if Instant::now() > at => Err(ExecError::TimedOut),
            _ => Ok(()),
        }
    }
}

impl ExecContext {
    /// Reads every partition of every table: the whole query runs in this process.
    pub fn new(catalog: Catalog) -> Self {
        ExecContext {
            catalog,
            partition: None,
            stage_inputs: HashMap::new(),
            deadline: Deadline::default(),
        }
    }

    /// Stops the plan with [`ExecError::TimedOut`] once `deadline` has passed.
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Deadline(Some(deadline));
        self
    }

    pub fn deadline(&self) -> Deadline {
        self.deadline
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
