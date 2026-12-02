//! The messages between the coordinator and the workers.
//!
//! The coordinator sends each task as a [`TaskRequest`] in JSON. The worker runs it, keeps
//! the output in memory and answers with a [`TaskResponse`]. Later tasks fetch that output
//! as an Arrow IPC stream from [`output_path`].

use serde::{Deserialize, Serialize};

use crate::physical::PhysicalPlan;

/// The content type of an Arrow IPC stream, as task outputs and query results are sent.
pub const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";

/// One task: run one stage's plan fragment, on one partition or on all of them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskRequest {
    pub query: u64,
    pub stage: usize,
    pub task: usize,
    pub plan: PhysicalPlan,
    /// The partition of the scanned table to read, or `None` for all of them.
    pub partition: Option<usize>,
    /// Partition this task's output for a hash exchange, if required.
    pub output_partitioning: Option<HashPartitioning>,
    /// Where to fetch the output of every stage that the plan reads with `StageInput`.
    pub inputs: Vec<StageOutput>,
}

/// Hash exchange output parameters shared by every producer task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HashPartitioning {
    pub keys: Vec<usize>,
    pub buckets: usize,
}

/// The output of a finished stage: one URL per task, each serving an Arrow IPC stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StageOutput {
    pub stage: usize,
    pub urls: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResponse {
    pub rows: usize,
}

/// The path, on the worker that ran it, where a task's output is served.
pub fn output_path(query: u64, stage: usize, task: usize) -> String {
    format!("/queries/{query}/stages/{stage}/tasks/{task}/output")
}

/// Path for one bucket of a hash-partitioned task output.
pub fn bucket_path(query: u64, stage: usize, task: usize, bucket: usize) -> String {
    format!("{}/buckets/{bucket}", output_path(query, stage, task))
}
