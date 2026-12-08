//! A worker: runs the tasks the coordinator sends and serves their output.
//!
//! | Request                                                | Answer                            |
//! |--------------------------------------------------------|-----------------------------------|
//! | `POST /tasks` with a JSON `TaskRequest`                | runs it, then `{"rows": n}`       |
//! | `GET /queries/{q}/stages/{s}/tasks/{t}/output`         | that task's output, Arrow IPC     |
//! | `DELETE /queries/{q}`                                  | forgets every output of query `q` |
//! | `GET /stats`                                           | `{"tasks_run": n, "outputs_held": m}` |
//!
//! A task first fetches the output of the stages it reads, from whichever workers ran
//! them, then executes its plan fragment. Its output stays in memory until the query ends.
//! A task that runs past its time limit stops, keeps nothing, and is answered with 422, as
//! is one that hits another query limit; other failures get 500.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use adapters::Catalog;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Json, Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use common::task::{ARROW_STREAM, TaskRequest, TaskResponse, WorkerStats};
use exec::{ExecContext, ExecError, execute, ipc};
use thiserror::Error;
use tokio::task::JoinSet;

/// (query, stage, task, optional hash bucket)
type TaskKey = (u64, usize, usize, Option<usize>);

pub struct Worker {
    catalog: Catalog,
    client: reqwest::Client,
    outputs: Mutex<HashMap<TaskKey, Bytes>>,
    tasks_run: AtomicUsize,
}

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error(transparent)]
    Exec(#[from] ExecError),

    #[error("fetching {url} failed: {message}")]
    Fetch { url: String, message: String },
}

impl IntoResponse for WorkerError {
    fn into_response(self) -> Response {
        // A query that asks too much fails the same way on any worker, so the coordinator
        // passes it on rather than treating the worker as broken.
        let status = match self {
            WorkerError::Exec(ExecError::TimedOut | ExecError::TooManyRows(_)) => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (status, self.to_string()).into_response()
    }
}

impl Worker {
    pub fn new(catalog: Catalog) -> Self {
        Worker {
            catalog,
            client: reqwest::Client::new(),
            outputs: Mutex::new(HashMap::new()),
            tasks_run: AtomicUsize::new(0),
        }
    }

    /// How many tasks this worker has finished.
    pub fn tasks_run(&self) -> usize {
        self.tasks_run.load(Ordering::Relaxed)
    }

    /// How many task outputs this worker still holds in memory.
    pub fn outputs_held(&self) -> usize {
        self.outputs.lock().unwrap().len()
    }

    async fn run_task(&self, request: TaskRequest) -> Result<TaskResponse, WorkerError> {
        let deadline = request
            .time_limit_ms
            .map(|ms| Instant::now() + Duration::from_millis(ms));
        let mut ctx = ExecContext::new(self.catalog.clone());
        if let Some(partition) = request.partition {
            ctx = ctx.with_partition(partition);
        }
        if let Some(deadline) = deadline {
            ctx = ctx.with_deadline(deadline);
        }
        // Fetch every input piece at the same time; they come from different workers.
        let mut fetches = JoinSet::new();
        for (input, piece, url) in request.inputs.iter().enumerate().flat_map(|(i, input)| {
            input
                .urls
                .iter()
                .enumerate()
                .map(move |(p, url)| (i, p, url))
        }) {
            let (client, url) = (self.client.clone(), url.clone());
            fetches.spawn(async move { ((input, piece), fetch(&client, &url).await) });
        }
        let mut pieces = fetches.join_all().await;
        // Keep the order of the URLs, so that a task always sees its rows in the same order.
        pieces.sort_by_key(|(at, _)| *at);
        let mut inputs: Vec<Vec<_>> = vec![Vec::new(); request.inputs.len()];
        for ((input, _), bytes) in pieces {
            inputs[input].extend(ipc::decode(&bytes?)?.1);
        }
        for (input, batches) in request.inputs.iter().zip(inputs) {
            ctx = ctx.with_stage_input(input.stage, batches);
        }
        // Executing is CPU work, so it runs on a thread where blocking is allowed.
        let plan = request.plan;
        let partitioning = request.output_partitioning;
        let run = move || -> Result<(Vec<Vec<u8>>, usize, bool), ExecError> {
            let batches = execute(&plan, &ctx)?;
            let rows = batches.iter().map(|b| b.num_rows()).sum();
            let schema = plan.schema()?.to_arrow();
            if let Some(partitioning) = partitioning {
                let buckets = exec::partition::hash_partition(
                    &schema,
                    &batches,
                    &partitioning.keys,
                    partitioning.buckets,
                )?;
                let outputs = buckets
                    .iter()
                    .map(|bucket| ipc::encode(&schema, bucket))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((outputs, rows, true))
            } else {
                Ok((vec![ipc::encode(&schema, &batches)?], rows, false))
            }
        };
        let (outputs, rows, partitioned) = tokio::task::spawn_blocking(run)
            .await
            .expect("task execution panicked")?;
        // The coordinator has given up on a query that ran out of time, and may already have
        // asked to forget it, so a late output would never be freed.
        if deadline.is_some_and(|at| Instant::now() > at) {
            return Err(ExecError::TimedOut.into());
        }
        let mut stored = self.outputs.lock().unwrap();
        for (bucket, output) in outputs.into_iter().enumerate() {
            let key = (
                request.query,
                request.stage,
                request.task,
                partitioned.then_some(bucket),
            );
            stored.insert(key, Bytes::from(output));
        }
        self.tasks_run.fetch_add(1, Ordering::Relaxed);
        Ok(TaskResponse { rows })
    }
}

async fn fetch(client: &reqwest::Client, url: &str) -> Result<Bytes, WorkerError> {
    let error = |message: String| WorkerError::Fetch {
        url: url.to_string(),
        message,
    };
    let response = client.get(url).send().await;
    let response = response.map_err(|e| error(e.to_string()))?;
    if !response.status().is_success() {
        return Err(error(response.status().to_string()));
    }
    response.bytes().await.map_err(|e| error(e.to_string()))
}

pub fn router(worker: Arc<Worker>) -> Router {
    Router::new()
        .route("/tasks", post(run_task))
        .route(
            "/queries/{query}/stages/{stage}/tasks/{task}/output",
            get(output),
        )
        .route(
            "/queries/{query}/stages/{stage}/tasks/{task}/output/buckets/{bucket}",
            get(bucket),
        )
        .route("/queries/{query}", delete(forget_query))
        .route("/health", get(|| async { "ok" }))
        .route("/stats", get(stats))
        .with_state(worker)
}

async fn stats(State(worker): State<Arc<Worker>>) -> Json<WorkerStats> {
    Json(WorkerStats {
        tasks_run: worker.tasks_run(),
        outputs_held: worker.outputs_held(),
    })
}

async fn run_task(
    State(worker): State<Arc<Worker>>,
    Json(request): Json<TaskRequest>,
) -> Result<Json<TaskResponse>, WorkerError> {
    Ok(Json(worker.run_task(request).await?))
}

async fn output(
    State(worker): State<Arc<Worker>>,
    Path((query, stage, task)): Path<(u64, usize, usize)>,
) -> Response {
    serve_output(&worker, (query, stage, task, None))
}

async fn bucket(
    State(worker): State<Arc<Worker>>,
    Path((query, stage, task, bucket)): Path<(u64, usize, usize, usize)>,
) -> Response {
    serve_output(&worker, (query, stage, task, Some(bucket)))
}

fn serve_output(worker: &Worker, key: TaskKey) -> Response {
    match worker.outputs.lock().unwrap().get(&key) {
        Some(bytes) => ([(header::CONTENT_TYPE, ARROW_STREAM)], bytes.clone()).into_response(),
        None => (StatusCode::NOT_FOUND, "no such task output").into_response(),
    }
}

async fn forget_query(State(worker): State<Arc<Worker>>, Path(query): Path<u64>) -> StatusCode {
    worker
        .outputs
        .lock()
        .unwrap()
        .retain(|key, _| key.0 != query);
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use adapters::CsvTable;
    use common::task::HashPartitioning;
    use common::{DataType, Field, PhysicalPlan, Schema};

    use super::*;

    #[tokio::test]
    async fn repeated_partitioned_task_replaces_output_and_cleanup_is_query_scoped() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64),
            Field::new("price", DataType::Float64),
            Field::new("name", DataType::Utf8),
            Field::new("day", DataType::Date32),
        ]);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("adapters")
            .join("tests")
            .join("fixtures")
            .join("tiny.csv");
        let mut catalog = Catalog::new();
        catalog.register(Arc::new(
            CsvTable::try_new("tiny", path, schema.clone()).unwrap(),
        ));
        let worker = Arc::new(Worker::new(catalog));
        let request = TaskRequest {
            query: 1,
            stage: 2,
            task: 3,
            plan: PhysicalPlan::Scan {
                table: "tiny".into(),
                schema,
            },
            partition: Some(0),
            output_partitioning: Some(HashPartitioning {
                keys: vec![0],
                buckets: 4,
            }),
            inputs: vec![],
            time_limit_ms: None,
        };
        assert_eq!(worker.run_task(request.clone()).await.unwrap().rows, 3);
        let first = worker.outputs.lock().unwrap().clone();
        assert_eq!(first.len(), 4);
        assert_eq!(
            first
                .values()
                .flat_map(|bytes| ipc::decode(bytes).unwrap().1)
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            3
        );
        assert_eq!(worker.run_task(request.clone()).await.unwrap().rows, 3);
        assert_eq!(*worker.outputs.lock().unwrap(), first);
        let other_query = TaskRequest {
            query: 2,
            ..request.clone()
        };
        worker.run_task(other_query).await.unwrap();
        assert_eq!(worker.outputs_held(), 8);
        let Json(counts) = stats(State(worker.clone())).await;
        assert_eq!(
            counts,
            WorkerStats {
                tasks_run: 3,
                outputs_held: 8
            }
        );
        assert_eq!(
            forget_query(State(worker.clone()), Path(1)).await,
            StatusCode::NO_CONTENT
        );
        let remaining = worker.outputs.lock().unwrap().clone();
        assert_eq!(remaining.len(), 4);
        assert!(remaining.keys().all(|key| key.0 == 2));

        // A task without time left stops, keeps nothing, and says why with a 422.
        let late = TaskRequest {
            query: 3,
            time_limit_ms: Some(0),
            ..request
        };
        let error = worker.run_task(late).await.unwrap_err();
        assert!(
            matches!(error, WorkerError::Exec(ExecError::TimedOut)),
            "{error}"
        );
        assert_eq!(
            error.into_response().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(worker.outputs_held(), 4);
    }
}
