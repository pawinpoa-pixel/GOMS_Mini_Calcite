//! The coordinator: plans each query, cuts it into stages and runs the stages on workers.
//!
//! A query goes SQL → logical plan → rewrite rules → distributed physical plan (Volcano
//! planner, with [`distribute()`] as fallback) → [`fragment()`] into stages →
//! [`Coordinator::run`], which sends every stage's tasks to the
//! workers and fetches the result of the last stage as Arrow IPC.

pub mod client;
pub mod console;
pub mod distribute;
pub mod error;
pub mod fragment;
pub mod schedule;
pub mod server;

pub use distribute::distribute;
pub use error::{CoordinatorError, Result};
pub use fragment::{Parallelism, Stage, fragment};
pub use schedule::{
    Coordinator, ExplainedStage, Explanation, MAX_RUNNING, PlanSource, QueryOutput, QueryResult,
    StageReport, TIME_LIMIT, WorkerStatus,
};

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use common::task::{StageOutput, TaskRequest};
    use serde::{Serialize, de::DeserializeOwned};
    use sql::{TpchSchemas, plan_sql};

    use super::*;

    fn roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
        let json = serde_json::to_string(value).unwrap();
        assert_eq!(&serde_json::from_str::<T>(&json).unwrap(), value, "{json}");
    }

    /// Plans travel as JSON, so every TPC-H plan, at every step, must survive the trip.
    #[test]
    fn plans_and_tasks_survive_json() {
        for name in ["q1", "q3", "q5", "q6", "q10"] {
            let path = format!("{}/../../queries/{name}.sql", env!("CARGO_MANIFEST_DIR"));
            let logical = plan_sql(&std::fs::read_to_string(path).unwrap(), &TpchSchemas)
                .unwrap()
                .plan()
                .clone();
            let optimized = optimizer::optimize(&logical).unwrap().plan;
            let distributed = distribute(&optimizer::to_physical(&optimized).unwrap());
            roundtrip(&logical);
            roundtrip(&optimized);
            roundtrip(&distributed);
            for stage in fragment(&distributed).unwrap() {
                roundtrip(&TaskRequest {
                    query: 7,
                    stage: stage.id,
                    task: 0,
                    plan: stage.plan,
                    partition: Some(2),
                    output_partitioning: None,
                    inputs: vec![StageOutput {
                        stage: 0,
                        urls: vec!["http://127.0.0.1:7001/x".into()],
                    }],
                    time_limit_ms: Some(30_000),
                });
            }
        }
    }
}
