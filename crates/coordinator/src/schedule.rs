//! Runs a query's stages on the workers, one stage after another.
//!
//! All tasks of a stage run at the same time, each on worker `task % workers`, and the next
//! stage starts when they have all finished. Each task's output stays on its worker until
//! the query ends; the tasks of the next stage fetch it from there.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use adapters::Catalog;
use common::task::{HashPartitioning, StageOutput, TaskRequest, TaskResponse, output_path};
use common::{Distribution, PhysicalPlan};
use sql::{PlannedStatement, plan_sql};
use tokio::task::JoinSet;

use crate::error::{CoordinatorError, Result};
use crate::fragment::{Parallelism, Stage, fragment};

pub struct Coordinator {
    catalog: Catalog,
    workers: Vec<String>,
    client: reqwest::Client,
    next_query: AtomicU64,
}

/// What a query returns: the rows as an Arrow IPC stream, or EXPLAIN text.
#[derive(Debug)]
pub enum QueryResult {
    Rows(QueryOutput),
    Explain(String),
}

#[derive(Debug)]
pub struct QueryOutput {
    pub ipc: Vec<u8>,
    pub stages: Vec<StageReport>,
}

/// Where the tasks of one stage ran.
#[derive(Debug, Clone)]
pub struct StageReport {
    pub stage: usize,
    /// `(worker, partition, rows)` for each task.
    pub tasks: Vec<(String, Option<usize>, usize)>,
}

impl fmt::Display for StageReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.tasks.len();
        write!(
            f,
            "stage {}: {n} task{}",
            self.stage,
            if n == 1 { "" } else { "s" }
        )
    }
}

impl Coordinator {
    /// `catalog` is used for planning; the workers open the same tables themselves.
    pub fn new(catalog: Catalog, workers: Vec<String>) -> Self {
        let workers = workers
            .into_iter()
            .map(|w| w.trim_end_matches('/').to_string())
            .collect();
        Coordinator {
            catalog,
            workers,
            client: reqwest::Client::new(),
            next_query: AtomicU64::new(1),
        }
    }

    /// Plans and runs `sql`, or explains how it would run.
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        let statement = plan_sql(sql, &self.catalog)?;
        let optimized = optimizer::optimize(statement.plan())?;
        let plan = self.distributed_plan(&optimized.plan)?;
        match statement {
            PlannedStatement::Explain(_) => Ok(QueryResult::Explain(self.explain(&plan)?)),
            PlannedStatement::Query(_) => Ok(QueryResult::Rows(self.run(&plan).await?)),
        }
    }

    /// The Volcano planner places the Exchanges by cost. If its plan cannot be cut into
    /// stages, the hand-written rewrite is used instead.
    fn distributed_plan(&self, logical: &common::LogicalPlan) -> Result<PhysicalPlan> {
        let rows = |table: &str| {
            self.catalog
                .get(table)
                .map(|source| source.statistics().row_count)
                .map_err(|error| common::CommonError::InvalidPlan(error.to_string()))
        };
        let planned = optimizer::volcano::plan_distributed(logical, &rows, self.workers.len())
            .map_err(CoordinatorError::from)
            .and_then(|best| fragment(&best.plan).map(|_| best.plan));
        match planned {
            Ok(plan) => Ok(plan),
            Err(_) => Ok(crate::distribute(&optimizer::to_physical(logical)?)),
        }
    }

    fn explain(&self, plan: &PhysicalPlan) -> Result<String> {
        let mut text = format!("Distributed physical plan:\n{plan}");
        for stage in fragment(plan)? {
            let tasks = match &stage.parallelism {
                Parallelism::Single => "1 task".to_string(),
                Parallelism::PerPartition { table } => {
                    let n = self.catalog.get(table)?.partitions();
                    format!("{n} tasks, one per partition of {table}")
                }
                Parallelism::PerBucket => {
                    format!("{} tasks, one per hash bucket", self.workers.len())
                }
            };
            text.push_str(&format!("\nStage {} ({tasks}):\n", stage.id));
            for line in stage.plan.explain().lines() {
                text.push_str(&format!("  {line}\n"));
            }
        }
        Ok(text)
    }

    /// Runs a physical plan on the workers and returns the output of its last stage.
    pub async fn run(&self, plan: &PhysicalPlan) -> Result<QueryOutput> {
        if self.workers.is_empty() {
            return Err(CoordinatorError::Unsupported(
                "a cluster without workers".into(),
            ));
        }
        let query = self.next_query.fetch_add(1, Ordering::Relaxed);
        let result = self.run_stages(query, plan).await;
        // The outputs are no longer needed, whether the query succeeded or not.
        for worker in &self.workers {
            let url = format!("{worker}/queries/{query}");
            let _ = self.client.delete(url).send().await;
        }
        result
    }

    async fn run_stages(&self, query: u64, plan: &PhysicalPlan) -> Result<QueryOutput> {
        let stages = fragment(plan)?;
        let mut outputs: Vec<StageOutput> = Vec::new();
        let mut reports = Vec::new();
        for stage in &stages {
            let report = self.run_stage(query, stage, &stages, &outputs).await?;
            outputs.push(StageOutput {
                stage: stage.id,
                urls: report
                    .tasks
                    .iter()
                    .enumerate()
                    .map(|(task, (worker, ..))| {
                        format!("{worker}{}", output_path(query, stage.id, task))
                    })
                    .collect(),
            });
            reports.push(report);
        }
        // The last stage is the root and has a single task.
        let url = &outputs.last().expect("at least one stage").urls[0];
        let response = self.client.get(url).send().await;
        let ipc = checked(url, response).await?.bytes().await;
        let ipc = ipc.map_err(|e| worker_error(url, e))?.to_vec();
        Ok(QueryOutput {
            ipc,
            stages: reports,
        })
    }

    async fn run_stage(
        &self,
        query: u64,
        stage: &Stage,
        stages: &[Stage],
        outputs: &[StageOutput],
    ) -> Result<StageReport> {
        let partitions: Vec<Option<usize>> = match &stage.parallelism {
            Parallelism::Single => vec![None],
            Parallelism::PerPartition { table } => (0..self.catalog.get(table)?.partitions())
                .map(Some)
                .collect(),
            Parallelism::PerBucket => vec![None; self.workers.len()],
        };
        let mut running = JoinSet::new();
        for (task, &partition) in partitions.iter().enumerate() {
            let worker = self.workers[task % self.workers.len()].clone();
            let inputs: Vec<StageOutput> = stage
                .inputs
                .iter()
                .map(|&id| {
                    let source = &outputs[id];
                    let urls = match &stages[id].output {
                        Distribution::Hash(_) => {
                            let buckets: Vec<usize> = match stage.parallelism {
                                Parallelism::PerBucket => vec![task],
                                _ => (0..self.workers.len()).collect(),
                            };
                            source
                                .urls
                                .iter()
                                .flat_map(|url| {
                                    buckets
                                        .iter()
                                        .map(move |bucket| format!("{url}/buckets/{bucket}"))
                                })
                                .collect()
                        }
                        _ => source.urls.clone(),
                    };
                    StageOutput { stage: id, urls }
                })
                .collect();
            let request = TaskRequest {
                query,
                stage: stage.id,
                task,
                plan: stage.plan.clone(),
                partition,
                output_partitioning: match &stage.output {
                    Distribution::Hash(keys) => Some(HashPartitioning {
                        keys: keys.clone(),
                        buckets: self.workers.len(),
                    }),
                    _ => None,
                },
                inputs,
            };
            let client = self.client.clone();
            running.spawn(async move {
                let rows = post_task(&client, &worker, &request).await?.rows;
                Ok::<_, CoordinatorError>((task, worker, rows))
            });
        }
        let mut tasks = vec![(String::new(), None, 0); partitions.len()];
        while let Some(done) = running.join_next().await {
            let (task, worker, rows) = done.expect("task panicked")?;
            tasks[task] = (worker, partitions[task], rows);
        }
        Ok(StageReport {
            stage: stage.id,
            tasks,
        })
    }
}

async fn post_task(
    client: &reqwest::Client,
    worker: &str,
    request: &TaskRequest,
) -> Result<TaskResponse> {
    let url = format!("{worker}/tasks");
    let response = client.post(&url).json(request).send().await;
    let response = checked(&url, response).await?;
    response.json().await.map_err(|e| worker_error(&url, e))
}

/// The response if the request succeeded, or an error with the worker's message.
async fn checked(
    url: &str,
    response: reqwest::Result<reqwest::Response>,
) -> Result<reqwest::Response> {
    let response = response.map_err(|e| worker_error(url, e))?;
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status();
    let message = response.text().await.unwrap_or_default();
    Err(CoordinatorError::Worker {
        url: url.to_string(),
        message: format!("{status}: {message}"),
    })
}

fn worker_error(url: &str, error: reqwest::Error) -> CoordinatorError {
    CoordinatorError::Worker {
        url: url.to_string(),
        message: error.to_string(),
    }
}
