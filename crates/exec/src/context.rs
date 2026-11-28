//! What an executing plan needs from its surroundings.

use adapters::Catalog;

/// The tables a plan can read, and which of their partitions to read.
#[derive(Debug, Clone)]
pub struct ExecContext {
    catalog: Catalog,
    partition: Option<usize>,
}

impl ExecContext {
    /// Reads every partition of every table: the whole query runs in this process.
    pub fn new(catalog: Catalog) -> Self {
        ExecContext {
            catalog,
            partition: None,
        }
    }

    /// Reads only partition `partition` of each scanned table, as one worker task does.
    pub fn with_partition(mut self, partition: usize) -> Self {
        self.partition = Some(partition);
        self
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The partition to read, or `None` for all of them.
    pub fn partition(&self) -> Option<usize> {
        self.partition
    }
}
