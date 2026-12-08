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
    /// How many milliseconds the task may take before the worker stops it, or `None` for no
    /// limit. A duration rather than a time of day, since clocks differ between machines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_limit_ms: Option<u64>,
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

/// A worker's answer to `GET /stats`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerStats {
    /// How many tasks the worker has finished since it started.
    pub tasks_run: usize,
    /// How many task outputs it holds in memory.
    pub outputs_held: usize,
}

/// The path, on the worker that ran it, where a task's output is served.
pub fn output_path(query: u64, stage: usize, task: usize) -> String {
    format!("/queries/{query}/stages/{stage}/tasks/{task}/output")
}
