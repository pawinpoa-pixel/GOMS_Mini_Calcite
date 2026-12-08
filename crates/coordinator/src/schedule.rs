//! Runs a query's stages on the workers, in order.
//!
//! All tasks of a stage run at the same time, each on live worker `task % live.len()`. A
//! stage starts when the stages it reads have finished; consecutive stages that do not read
//! each other (such as the scans feeding a join) run at the same time. Each task's output
//! stays on its worker until the query ends; the tasks of later stages fetch it from there.
//!
//! If a worker dies mid-query, the coordinator probes every worker's `/health`, drops the
//! dead ones, and re-runs the finished tasks whose output was on a dead worker (oldest
//! stage first) before retrying the stage that failed. Task ids are stable and tasks are
//! deterministic, so a re-run produces the same output under the same URL path.
//!
//! Anyone who can reach the coordinator can run any query, so each run has limits: only a
//! few queries run at once, and each has a time limit. Every task carries the time left, so
//! the workers stop too when the time is up, not only the coordinator.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use adapters::Catalog;
use common::task::{
    HashPartitioning, StageOutput, TaskRequest, TaskResponse, WorkerStats, output_path,
};
use common::{Distribution, LogicalPlan, PhysicalPlan};
use optimizer::Optimized;
use serde::Serialize;
use sql::{PlannedStatement, plan_sql};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::error::{CoordinatorError, Result};
use crate::fragment::{Parallelism, Stage, fragment};

/// How many times one query may lose workers and recover before it gives up.
const MAX_RECOVERIES: usize = 5;

/// How long to wait for a worker to answer `/health`, or to accept a connection.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long a task may run before its worker is treated as hung and given up on. A task
/// also gets no longer than the query's time left plus [`PROBE_TIMEOUT`]: a worker stops
/// its own task at the deadline and answers, so one that is still silent then is hung.
const TASK_TIMEOUT: Duration = Duration::from_secs(300);

/// How long a worker that failed is skipped without probing it again.
const DEAD_FOR: Duration = Duration::from_secs(10);

/// How many queries may run at once, unless [`Coordinator::with_limits`] says otherwise.
pub const MAX_RUNNING: usize = 4;

/// How long a query may run, unless [`Coordinator::with_limits`] says otherwise.
pub const TIME_LIMIT: Duration = Duration::from_secs(30);

/// Workers that failed, and when.
type Dead = Arc<Mutex<HashMap<String, Instant>>>;

pub struct Coordinator {
    catalog: Catalog,
    workers: Vec<String>,
    client: reqwest::Client,
    next_query: AtomicU64,
    dead: Dead,
    task_timeout: Duration,
    /// One permit per query that may run at the same time.
    running: Semaphore,
    max_running: usize,
    time_limit: Duration,
}

/// Which planner produced a distributed plan.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanSource {
    /// The Volcano planner placed the Exchanges by cost.
    Volcano,
    /// The Volcano planner failed, or its plan could not be cut into stages, for this
    /// reason; the hand-written rewrite was used instead.
    Fallback(String),
}

/// What a query returns: the rows as an Arrow IPC stream and the plan that made them, or
/// for `EXPLAIN` only the plan.
#[derive(Debug)]
pub enum QueryResult {
    Rows(QueryOutput, Explanation),
    Explain(Explanation),
}

/// What a status check found out about one worker.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WorkerStatus {
    pub url: String,
    /// It answered the check.
    pub up: bool,
    /// It failed during a query in the last few seconds, so new queries leave it out for now.
    pub skipped: bool,
    /// How long it took to answer, if it did.
    pub latency_ms: Option<f64>,
    /// How many tasks it has finished since it started, if it answered.
    pub tasks_run: Option<usize>,
}

/// How a query is planned: the logical plan before and after the rewrite rules, the
/// distributed plan, and the stages it is cut into.
#[derive(Debug)]
pub struct Explanation {
    /// The logical plan straight from the SQL.
    pub logical: LogicalPlan,
    /// The logical plan after the rewrite rules, and the rules that fired.
    pub optimized: Optimized,
    /// Which planner made the plan, and why, if it was the fallback.
    pub planner: String,
    /// The stages in the order they run; the last is the root.
    pub stages: Vec<ExplainedStage>,
    /// All of the above as text, as `EXPLAIN` prints it.
    pub text: String,
}

/// One stage of an explained plan.
#[derive(Debug)]
pub struct ExplainedStage {
    pub id: usize,
    /// How many tasks run the stage, and why, such as "3 tasks, one per partition of t".
    pub tasks: String,
    /// How the stage's rows reach the stage that reads them; `None` for the root.
    pub output: Option<Distribution>,
    /// The stage's plan; `StageInput` leaves read earlier stages.
    pub plan: PhysicalPlan,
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
            client: reqwest::Client::builder()
                .connect_timeout(PROBE_TIMEOUT)
                .build()
                .expect("a default HTTP client"),
            next_query: AtomicU64::new(1),
            dead: Dead::default(),
            task_timeout: TASK_TIMEOUT,
            running: Semaphore::new(MAX_RUNNING),
            max_running: MAX_RUNNING,
            time_limit: TIME_LIMIT,
        }
    }

    /// Runs at most `max_running` queries at once, turning others away, and stops a query
    /// that takes longer than `time_limit`.
    pub fn with_limits(mut self, max_running: usize, time_limit: Duration) -> Self {
        self.running = Semaphore::new(max_running);
        self.max_running = max_running;
        self.time_limit = time_limit;
        self
    }

    /// The tables queries can read.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Gives up on a worker whose task takes longer than `timeout`.
    pub fn with_task_timeout(mut self, timeout: Duration) -> Self {
        self.task_timeout = timeout;
        self
    }

    /// Workers that failed recently and are not worth contacting yet.
    fn is_dead(&self, worker: &str) -> bool {
        let mut dead = self.dead.lock().unwrap();
        dead.retain(|_, since| since.elapsed() < DEAD_FOR);
        dead.contains_key(worker)
    }

    /// Plans and runs `sql`, or explains how it would run.
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        let statement = plan_sql(sql, &self.catalog)?;
        let optimized = optimizer::optimize(statement.plan())?;
        let (plan, source) = self.choose_plan(&optimized.plan)?;
        if let PlanSource::Fallback(reason) = &source {
            eprintln!("Volcano plan not used ({reason}); running the hand-written plan instead");
        }
        let explanation = self.explain(statement.plan().clone(), optimized, &plan, &source)?;
        match statement {
            PlannedStatement::Explain(_) => Ok(QueryResult::Explain(explanation)),
            PlannedStatement::Query(_) => {
                Ok(QueryResult::Rows(self.run(&plan).await?, explanation))
            }
        }
    }

    /// The Volcano planner places the Exchanges by cost. If its plan cannot be cut into
    /// stages, the hand-written rewrite is used instead.
    pub fn distributed_plan(&self, logical: &common::LogicalPlan) -> Result<PhysicalPlan> {
        Ok(self.choose_plan(logical)?.0)
    }

    /// Like [`Coordinator::distributed_plan`], and also says which planner made the plan.
    pub fn choose_plan(&self, logical: &common::LogicalPlan) -> Result<(PhysicalPlan, PlanSource)> {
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
            Ok(plan) => Ok((plan, PlanSource::Volcano)),
            Err(error) => {
                let plan = crate::distribute(&optimizer::to_physical(logical)?);
                Ok((plan, PlanSource::Fallback(error.to_string())))
            }
        }
    }

    fn explain(
        &self,
        logical: LogicalPlan,
        optimized: Optimized,
        plan: &PhysicalPlan,
        source: &PlanSource,
    ) -> Result<Explanation> {
        let planner = match source {
            PlanSource::Volcano => "Volcano (Exchanges placed by cost)".to_string(),
            PlanSource::Fallback(reason) => {
                format!("hand-written fallback, because the Volcano plan failed: {reason}")
            }
        };
        let mut text = format!("Planner: {planner}\n\nDistributed physical plan:\n{plan}");
        let count = |n: usize| format!("{n} task{}", if n == 1 { "" } else { "s" });
        let mut stages = Vec::new();
        let fragments = fragment(plan)?;
        let root = fragments.len() - 1;
        for stage in fragments {
            let tasks = match &stage.parallelism {
                Parallelism::Single => count(1),
                Parallelism::PerPartition { table } => {
                    let n = self.catalog.get(table)?.partitions();
                    format!("{}, one per partition of {table}", count(n))
                }
                Parallelism::PerBucket => {
                    format!("{}, one per hash bucket", count(self.workers.len()))
                }
            };
            text.push_str(&format!("\nStage {} ({tasks}):\n", stage.id));
            for line in stage.plan.explain().lines() {
                text.push_str(&format!("  {line}\n"));
            }
            stages.push(ExplainedStage {
                id: stage.id,
                tasks,
                output: (stage.id != root).then_some(stage.output),
                plan: stage.plan,
            });
        }
        Ok(Explanation {
            logical,
            optimized,
            planner: format!("Planner: {planner}"),
            stages,
            text,
        })
    }

    /// Runs a physical plan on the workers and returns the output of its last stage.
    pub async fn run(&self, plan: &PhysicalPlan) -> Result<QueryOutput> {
        if self.workers.is_empty() {
            return Err(CoordinatorError::Unsupported(
                "a cluster without workers".into(),
            ));
        }
        let Ok(_permit) = self.running.try_acquire() else {
            return Err(CoordinatorError::Busy(self.max_running));
        };
        let query = self.next_query.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + self.time_limit;
        let out_of_time = || {
            CoordinatorError::Limit(format!(
                "the query ran longer than its time limit of {} and was stopped",
                seconds(self.time_limit)
            ))
        };
        let running = self.run_stages(query, plan, deadline);
        // Workers stop their tasks at the deadline and say so; the extra time lets them
        // answer, and lets a task on a hung worker time out first, so that worker is
        // written off rather than waited on again by the next query.
        let grace = 2 * PROBE_TIMEOUT;
        let result = match tokio::time::timeout(self.time_limit + grace, running).await {
            Err(_) => Err(out_of_time()),
            // A worker that stopped its task in time may answer just before the timer above
            // goes off. Its message does not say how long the limit is, so it is replaced.
            Ok(Err(CoordinatorError::Limit(_))) if Instant::now() >= deadline => Err(out_of_time()),
            Ok(result) => result,
        };
        // The outputs are no longer needed, whether the query succeeded or not. Dead
        // workers just fail the request.
        let mut cleanups = JoinSet::new();
        for worker in self.workers.iter().filter(|worker| !self.is_dead(worker)) {
            let request = self
                .client
                .delete(format!("{worker}/queries/{query}"))
                .timeout(PROBE_TIMEOUT);
            cleanups.spawn(async move {
                let _ = request.send().await;
            });
        }
        cleanups.join_all().await;
        result
    }

    /// Asks every worker for its `/stats`, all at once. Unlike the checks before a query,
    /// this only looks: a worker that does not answer is not marked dead.
    pub async fn worker_status(&self) -> Vec<WorkerStatus> {
        let mut checks = JoinSet::new();
        for (index, worker) in self.workers.iter().enumerate() {
            let request = self
                .client
                .get(format!("{worker}/stats"))
                .timeout(PROBE_TIMEOUT);
            checks.spawn(async move {
                let start = Instant::now();
                let stats = match request.send().await {
                    Ok(response) if response.status().is_success() => {
                        response.json::<WorkerStats>().await.ok()
                    }
                    _ => None,
                };
                (index, stats, start.elapsed().as_secs_f64() * 1000.0)
            });
        }
        let mut status: Vec<WorkerStatus> = self
            .workers
            .iter()
            .map(|worker| WorkerStatus {
                url: worker.clone(),
                up: false,
                skipped: self.is_dead(worker),
                latency_ms: None,
                tasks_run: None,
            })
            .collect();
        for (index, stats, latency_ms) in checks.join_all().await {
            if let Some(stats) = stats {
                status[index].up = true;
                status[index].latency_ms = Some(latency_ms);
                status[index].tasks_run = Some(stats.tasks_run);
            }
        }
        status
    }

    /// The workers that answer `/health` right now, not counting those that failed in the
    /// last few seconds. Those that fail the probe are remembered as dead.
    async fn live_workers(&self) -> Vec<String> {
        let mut probes = JoinSet::new();
        for worker in self.workers.iter().filter(|worker| !self.is_dead(worker)) {
            let request = self
                .client
                .get(format!("{worker}/health"))
                .timeout(PROBE_TIMEOUT);
            let worker = worker.clone();
            probes.spawn(async move {
                let healthy = matches!(request.send().await, Ok(r) if r.status().is_success());
                (worker, healthy)
            });
        }
        let mut healthy = HashSet::new();
        for (worker, ok) in probes.join_all().await {
            if ok {
                healthy.insert(worker);
            } else {
                self.dead.lock().unwrap().insert(worker, Instant::now());
            }
        }
        // Keep the configured order, so tasks land on the same workers from query to query.
        self.workers
            .iter()
            .filter(|worker| healthy.contains(*worker))
            .cloned()
            .collect()
    }

    async fn run_stages(
        &self,
        query: u64,
        plan: &PhysicalPlan,
        deadline: Instant,
    ) -> Result<QueryOutput> {
        let stages = fragment(plan)?;
        let mut live = self.live_workers().await;
        if live.is_empty() {
            return Err(CoordinatorError::Unsupported("no worker is alive".into()));
        }
        let mut reports: Vec<StageReport> = Vec::new();
        let mut recoveries = 0;
        loop {
            let step = self.step(query, &stages, &mut reports, &live, deadline);
            let error = match step.await {
                Ok(Some(ipc)) => {
                    return Ok(QueryOutput {
                        ipc,
                        stages: reports,
                    });
                }
                Ok(None) => continue,
                Err(error @ CoordinatorError::Limit(_)) => return Err(error),
                Err(error) => error,
            };
            // A failure that did not lose a worker is not one recovery can fix.
            let now_live = self.live_workers().await;
            recoveries += 1;
            if now_live.len() == live.len() || now_live.is_empty() || recoveries > MAX_RECOVERIES {
                return Err(error);
            }
            live = now_live;
        }
    }

    /// Re-runs tasks lost with a dead worker, then runs the next stages, or fetches the
    /// result once every stage is done (`Some`).
    async fn step(
        &self,
        query: u64,
        stages: &[Stage],
        reports: &mut Vec<StageReport>,
        live: &[String],
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>> {
        for s in 0..reports.len() {
            let lost: Vec<usize> = (0..reports[s].tasks.len())
                .filter(|&task| !live.contains(&reports[s].tasks[task].0))
                .collect();
            if lost.is_empty() {
                continue;
            }
            let tasks = Tasks {
                stage: &stages[s],
                tasks: &lost,
                deadline,
            };
            let rerun = self.run_tasks(query, tasks, stages, reports, live).await?;
            for (task, worker, rows) in rerun {
                let slot = &mut reports[s].tasks[task];
                slot.0 = worker;
                slot.2 = rows;
            }
        }
        let first = reports.len();
        if first < stages.len() {
            // The next stages that read only finished stages run together.
            let ready: Vec<&Stage> = stages[first..]
                .iter()
                .take_while(|stage| stage.inputs.iter().all(|&input| input < first))
                .collect();
            let mut running = JoinSet::new();
            let mut partitions = Vec::with_capacity(ready.len());
            for stage in &ready {
                let stage_partitions = self.partitions(stage)?;
                let all: Vec<usize> = (0..stage_partitions.len()).collect();
                let tasks = Tasks {
                    stage,
                    tasks: &all,
                    deadline,
                };
                self.spawn_tasks(&mut running, query, tasks, stages, reports, live)?;
                partitions.push(stage_partitions);
            }
            let mut done: Vec<Vec<(String, Option<usize>, usize)>> = partitions
                .iter()
                .map(|p| vec![(String::new(), None, 0); p.len()])
                .collect();
            for (stage, task, worker, rows) in finish(running).await? {
                let at = stage - first;
                done[at][task] = (worker, partitions[at][task], rows);
            }
            for (stage, tasks) in ready.iter().zip(done) {
                reports.push(StageReport {
                    stage: stage.id,
                    tasks,
                });
            }
            return Ok(None);
        }
        // The last stage is the root and has a single task.
        let last = reports.last().expect("at least one stage");
        let url = output_url(query, last, 0);
        let response = self.client.get(&url).send().await;
        let ipc = checked(&url, response).await?.bytes().await;
        Ok(Some(ipc.map_err(|e| worker_error(&url, e))?.to_vec()))
    }

    /// The partition each task of `stage` reads, which also says how many tasks it has.
    fn partitions(&self, stage: &Stage) -> Result<Vec<Option<usize>>> {
        Ok(match &stage.parallelism {
            Parallelism::Single => vec![None],
            Parallelism::PerPartition { table } => (0..self.catalog.get(table)?.partitions())
                .map(Some)
                .collect(),
            Parallelism::PerBucket => vec![None; self.workers.len()],
        })
    }

    /// Runs the given tasks at the same time on the live workers. Returns
    /// `(task, worker, rows)` for each. `reports` holds the stages before theirs.
    async fn run_tasks(
        &self,
        query: u64,
        tasks: Tasks<'_>,
        stages: &[Stage],
        reports: &[StageReport],
        live: &[String],
    ) -> Result<Vec<(usize, String, usize)>> {
        let mut running = JoinSet::new();
        self.spawn_tasks(&mut running, query, tasks, stages, reports, live)?;
        Ok(finish(running)
            .await?
            .into_iter()
            .map(|(_, task, worker, rows)| (task, worker, rows))
            .collect())
    }

    /// Starts the given tasks on the live workers. Each reports `(stage, task, worker, rows)`
    /// when done. `reports` holds the stages they read.
    fn spawn_tasks(
        &self,
        running: &mut JoinSet<Result<TaskDone>>,
        query: u64,
        Tasks {
            stage,
            tasks,
            deadline,
        }: Tasks,
        stages: &[Stage],
        reports: &[StageReport],
        live: &[String],
    ) -> Result<()> {
        let partitions = self.partitions(stage)?;
        let time_left = deadline.saturating_duration_since(Instant::now());
        for &task in tasks {
            let partition = partitions[task];
            let worker = live[task % live.len()].clone();
            let inputs: Vec<StageOutput> = stage
                .inputs
                .iter()
                .map(|&id| {
                    let source: Vec<String> = (0..reports[id].tasks.len())
                        .map(|t| output_url(query, &reports[id], t))
                        .collect();
                    let urls = match &stages[id].output {
                        Distribution::Hash(_) => {
                            let buckets: Vec<usize> = match stage.parallelism {
                                Parallelism::PerBucket => vec![task],
                                _ => (0..self.workers.len()).collect(),
                            };
                            source
                                .iter()
                                .flat_map(|url| {
                                    buckets
                                        .iter()
                                        .map(move |bucket| format!("{url}/buckets/{bucket}"))
                                })
                                .collect()
                        }
                        _ => source,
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
                // Rounded up, so a worker never stops before the coordinator's deadline.
                time_limit_ms: Some(time_left.as_micros().div_ceil(1000) as u64),
            };
            let client = self.client.clone();
            let dead = self.dead.clone();
            let timeout = self.task_timeout.min(time_left + PROBE_TIMEOUT);
            let id = stage.id;
            running.spawn(async move {
                let rows = post_task(&client, &worker, &request, timeout, &dead)
                    .await?
                    .rows;
                Ok((id, task, worker, rows))
            });
        }
        Ok(())
    }
}

/// `(stage, task, worker, rows)` for a finished task.
type TaskDone = (usize, usize, String, usize);

/// Some tasks of one stage, and when the query's time is up.
struct Tasks<'a> {
    stage: &'a Stage,
    tasks: &'a [usize],
    deadline: Instant,
}

/// "30 s", or "1.5 s".
fn seconds(duration: Duration) -> String {
    format!("{} s", duration.as_secs_f64())
}

/// Waits for every started task. Fails with the first error.
async fn finish(mut running: JoinSet<Result<TaskDone>>) -> Result<Vec<TaskDone>> {
    let mut done = Vec::with_capacity(running.len());
    while let Some(result) = running.join_next().await {
        done.push(result.expect("task panicked")?);
    }
    Ok(done)
}

/// Where task `task` of the stage in `report` keeps its output.
fn output_url(query: u64, report: &StageReport, task: usize) -> String {
    format!(
        "{}{}",
        report.tasks[task].0,
        output_path(query, report.stage, task)
    )
}

async fn post_task(
    client: &reqwest::Client,
    worker: &str,
    request: &TaskRequest,
    timeout: Duration,
    dead: &Dead,
) -> Result<TaskResponse> {
    let url = format!("{worker}/tasks");
    let response = client
        .post(&url)
        .json(request)
        .timeout(timeout)
        .send()
        .await;
    if matches!(&response, Err(e) if e.is_timeout()) {
        // A worker that hangs may still answer `/health`, so it is written off here.
        dead.lock()
            .unwrap()
            .insert(worker.to_string(), Instant::now());
    }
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
    // The worker stopped the query for asking too much, which is the query's fault.
    if status == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
        return Err(CoordinatorError::Limit(message));
    }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use adapters::MemTable;
    use common::{DataType, Field, Schema};

    use super::*;

    fn coordinator(workers: usize) -> Coordinator {
        let schema = Schema::new(vec![
            Field::qualified("t", "k", DataType::Int64),
            Field::qualified("t", "v", DataType::Int64),
        ]);
        let mut catalog = Catalog::new();
        let table = MemTable::try_new("t", schema, vec![vec![]; 3]).unwrap();
        catalog.register(Arc::new(table));
        let urls = (0..workers)
            .map(|i| format!("http://127.0.0.1:{}", 7001 + i))
            .collect();
        Coordinator::new(catalog, urls)
    }

    fn logical(coordinator: &Coordinator, sql: &str) -> common::LogicalPlan {
        plan_sql(sql, &coordinator.catalog).unwrap().plan().clone()
    }

    #[tokio::test]
    async fn explain_names_the_planner_that_made_the_plan() {
        let cluster = coordinator(3);
        let sql = "SELECT k, sum(v) AS s FROM t GROUP BY k";
        let (_, source) = cluster.choose_plan(&logical(&cluster, sql)).unwrap();
        assert_eq!(source, PlanSource::Volcano);
        let QueryResult::Explain(explain) = cluster.query(&format!("EXPLAIN {sql}")).await.unwrap()
        else {
            panic!("expected EXPLAIN text");
        };
        assert!(
            explain.text.starts_with("Planner: Volcano"),
            "{}",
            explain.text
        );
        assert!(explain.planner.starts_with("Planner: Volcano"));
        // Partial sums per partition, then the final sums on one worker.
        let tasks: Vec<&str> = explain.stages.iter().map(|s| s.tasks.as_str()).collect();
        assert_eq!(tasks.last(), Some(&"1 task"));
        assert_eq!(explain.stages.last().unwrap().output, None);
        assert!(explain.stages[0].output.is_some());
    }

    #[tokio::test]
    async fn a_full_cluster_turns_queries_away_but_still_explains() {
        // No query may run, so none reaches the (absent) workers.
        let cluster = coordinator(3).with_limits(0, TIME_LIMIT);
        let error = cluster.query("SELECT k FROM t").await.unwrap_err();
        assert!(matches!(error, CoordinatorError::Busy(0)), "{error}");
        assert!(
            error.to_string().starts_with("the cluster is busy"),
            "{error}"
        );
        assert!(matches!(
            cluster.query("EXPLAIN SELECT k FROM t").await,
            Ok(QueryResult::Explain(_))
        ));
    }

    #[test]
    fn a_failed_volcano_plan_falls_back_and_says_why() {
        // Without workers the Volcano planner refuses; the hand-written rewrite still plans.
        let cluster = coordinator(0);
        let logical = logical(&cluster, "SELECT k FROM t");
        let (plan, source) = cluster.choose_plan(&logical).unwrap();
        let PlanSource::Fallback(reason) = source else {
            panic!("expected the fallback, got {source:?}");
        };
        assert!(reason.contains("at least one worker"), "{reason}");
        assert_eq!(plan.schema().unwrap(), logical.schema().unwrap());
    }
}
