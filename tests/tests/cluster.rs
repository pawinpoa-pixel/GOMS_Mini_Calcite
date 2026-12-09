//! A coordinator and three workers talking HTTP on localhost, all in this test process.

use std::sync::Arc;

use adapters::{Catalog, Format, MemTable};
use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use axum::response::IntoResponse;
use common::{
    AggregateCall, AggregateFunction, AggregateMode, DataType, Distribution, Field, PhysicalPlan,
    Schema, SortKey,
};
use coordinator::{Coordinator, CoordinatorError, QueryOutput, QueryResult};
use exec::ipc;
use tpch_tests::{compare, query_text, read_golden, repo_root, run_sql};
use worker::Worker;

#[derive(Clone, Copy)]
enum Failure {
    Dies,
    Hangs,
}

struct Cluster {
    coordinator: Coordinator,
    workers: Vec<Arc<Worker>>,
    urls: Vec<String>,
}

impl Cluster {
    /// Starts three workers on free ports, all reading `catalog`.
    async fn start(catalog: Catalog) -> Cluster {
        Cluster::start_failing(catalog, None).await
    }

    /// Like `start`, but worker `victim` dies once it has finished one task.
    async fn start_killing(catalog: Catalog, victim: Option<usize>) -> Cluster {
        Cluster::start_failing(catalog, victim.map(|v| (v, Failure::Dies))).await
    }

    /// A `Dies` worker refuses every request once it has finished one task, as a killed
    /// process would. A `Hangs` worker never answers a task again but still answers
    /// `/health`.
    async fn start_failing(catalog: Catalog, victim: Option<(usize, Failure)>) -> Cluster {
        let mut urls = Vec::new();
        let mut workers = Vec::new();
        for index in 0..3 {
            let worker = Arc::new(Worker::new(catalog.clone()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", listener.local_addr().unwrap()));
            let mut router = worker::router(worker.clone());
            if let Some((_, failure)) = victim.filter(|(v, _)| *v == index) {
                let watched = worker.clone();
                router = router.layer(axum::middleware::from_fn(
                    move |request: axum::extract::Request, next: axum::middleware::Next| {
                        let failed = watched.tasks_run() >= 1;
                        let is_task = request.uri().path() == "/tasks";
                        async move {
                            match failure {
                                Failure::Dies if failed => {
                                    return axum::http::StatusCode::SERVICE_UNAVAILABLE
                                        .into_response();
                                }
                                Failure::Hangs if failed && is_task => {
                                    std::future::pending::<()>().await;
                                }
                                _ => {}
                            }
                            next.run(request).await
                        }
                    },
                ));
            }
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            workers.push(worker);
        }
        Cluster {
            coordinator: Coordinator::new(catalog, urls.clone())
                .with_task_timeout(std::time::Duration::from_secs(2)),
            workers,
            urls,
        }
    }

    async fn run(&self, sql: &str) -> Result<(RecordBatch, QueryOutput), CoordinatorError> {
        match self.coordinator.query(sql).await? {
            QueryResult::Rows(output, _) => {
                let (schema, batches) = ipc::decode(&output.ipc).unwrap();
                Ok((concat_batches(&schema, &batches).unwrap(), output))
            }
            QueryResult::Explain(_) => panic!("expected rows for {sql}"),
        }
    }

    async fn run_plan(
        &self,
        plan: &PhysicalPlan,
    ) -> Result<(RecordBatch, QueryOutput), CoordinatorError> {
        let output = self.coordinator.run(plan).await?;
        let (schema, batches) = ipc::decode(&output.ipc).unwrap();
        Ok((concat_batches(&schema, &batches).unwrap(), output))
    }

    fn tasks_per_worker(&self) -> Vec<usize> {
        self.workers.iter().map(|w| w.tasks_run()).collect()
    }
}

fn tasks_per_stage(output: &QueryOutput) -> Vec<usize> {
    output.stages.iter().map(|s| s.tasks.len()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn shuffle_and_broadcast_join_match_local_execution() {
    let catalog = sales();
    let cluster = Cluster::start(catalog.clone()).await;
    let schema = catalog.get("sales").unwrap().schema().clone();
    let scan = || PhysicalPlan::Scan {
        table: "sales".into(),
        schema: schema.clone(),
    };
    let exchange = |plan, distribution| PhysicalPlan::Exchange {
        input: Box::new(plan),
        distribution,
    };
    let join = |left, right| PhysicalPlan::HashJoin {
        left: Box::new(left),
        right: Box::new(right),
        left_keys: vec![1],
        right_keys: vec![1],
        filter: None,
    };
    let sort = |plan| PhysicalPlan::Sort {
        input: Box::new(plan),
        keys: vec![SortKey::asc(0), SortKey::asc(3)],
    };
    let local = sort(join(scan(), scan()));
    let expected = exec::collect(&local, &exec::ExecContext::new(catalog)).unwrap();
    let shuffle = sort(exchange(
        join(
            exchange(scan(), Distribution::Hash(vec![1])),
            exchange(scan(), Distribution::Hash(vec![1])),
        ),
        Distribution::Singleton,
    ));
    let broadcast = sort(exchange(
        join(scan(), exchange(scan(), Distribution::Broadcast)),
        Distribution::Singleton,
    ));
    let (actual, report) = cluster.run_plan(&shuffle).await.unwrap();
    compare(&actual, &expected).unwrap();
    assert_eq!(tasks_per_stage(&report), [3, 3, 3, 1]);
    let (actual, report) = cluster.run_plan(&broadcast).await.unwrap();
    compare(&actual, &expected).unwrap();
    assert_eq!(tasks_per_stage(&report), [3, 3, 1]);
    let expected_scan = exec::collect(
        &PhysicalPlan::Sort {
            input: Box::new(scan()),
            keys: vec![SortKey::asc(0)],
        },
        &exec::ExecContext::new(sales()),
    )
    .unwrap();
    let gathered = PhysicalPlan::Sort {
        input: Box::new(exchange(scan(), Distribution::Hash(vec![1]))),
        keys: vec![SortKey::asc(0)],
    };
    let (actual, report) = cluster.run_plan(&gathered).await.unwrap();
    compare(&actual, &expected_scan).unwrap();
    assert_eq!(tasks_per_stage(&report), [3, 1]);
    assert!(
        cluster
            .workers
            .iter()
            .all(|worker| worker.outputs_held() == 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shuffled_composite_join_preserves_duplicates_and_excludes_null_keys() {
    let schema = Schema::new(vec![
        Field::qualified("keys", "a", DataType::Int64),
        Field::qualified("keys", "b", DataType::Utf8),
        Field::qualified("keys", "id", DataType::Int64),
    ]);
    let batch = |a: Vec<Option<i64>>, b: Vec<Option<&str>>, id: Vec<i64>| {
        RecordBatch::try_new(
            schema.to_arrow(),
            vec![
                Arc::new(Int64Array::from(a)),
                Arc::new(StringArray::from(b)),
                Arc::new(Int64Array::from(id)),
            ],
        )
        .unwrap()
    };
    let mut catalog = Catalog::new();
    catalog.register(Arc::new(
        MemTable::try_new(
            "keys",
            schema.clone(),
            vec![
                vec![batch(
                    vec![Some(1), None],
                    vec![Some("x"), Some("x")],
                    vec![1, 2],
                )],
                vec![batch(
                    vec![Some(1), Some(1)],
                    vec![Some("x"), None],
                    vec![3, 4],
                )],
                vec![batch(
                    vec![Some(1), Some(2)],
                    vec![Some("y"), Some("z")],
                    vec![5, 6],
                )],
            ],
        )
        .unwrap(),
    ));
    let scan = || PhysicalPlan::Scan {
        table: "keys".into(),
        schema: schema.clone(),
    };
    let exchange = |input, distribution| PhysicalPlan::Exchange {
        input: Box::new(input),
        distribution,
    };
    let join = |left, right| PhysicalPlan::HashJoin {
        left: Box::new(left),
        right: Box::new(right),
        left_keys: vec![0, 1],
        right_keys: vec![0, 1],
        filter: None,
    };
    let sort = |input| PhysicalPlan::Sort {
        input: Box::new(input),
        keys: vec![SortKey::asc(2), SortKey::asc(5)],
    };
    let local = sort(join(scan(), scan()));
    let expected = exec::collect(&local, &exec::ExecContext::new(catalog.clone())).unwrap();
    assert_eq!(expected.num_rows(), 6);
    let shuffled = sort(exchange(
        join(
            exchange(scan(), Distribution::Hash(vec![0, 1])),
            exchange(scan(), Distribution::Hash(vec![0, 1])),
        ),
        Distribution::Singleton,
    ));
    let cluster = Cluster::start(catalog).await;
    let (actual, report) = cluster.run_plan(&shuffled).await.unwrap();
    compare(&actual, &expected).unwrap();
    assert_eq!(tasks_per_stage(&report), [3, 3, 3, 1]);
    assert!(
        cluster
            .workers
            .iter()
            .all(|worker| worker.outputs_held() == 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shuffled_partial_aggregate_matches_local_execution() {
    let catalog = sales();
    let schema = catalog.get("sales").unwrap().schema().clone();
    let scan = || PhysicalPlan::Scan {
        table: "sales".into(),
        schema: schema.clone(),
    };
    let aggs = vec![
        AggregateCall::new(AggregateFunction::Sum, Some(2), "total"),
        AggregateCall::new(AggregateFunction::Count, None, "n"),
    ];
    let local = PhysicalPlan::HashAggregate {
        input: Box::new(scan()),
        group_by: vec![1],
        aggs: aggs.clone(),
        mode: AggregateMode::Single,
    };
    let partial = PhysicalPlan::HashAggregate {
        input: Box::new(scan()),
        group_by: vec![1],
        aggs,
        mode: AggregateMode::Partial,
    };
    let exchange = |plan, distribution| PhysicalPlan::Exchange {
        input: Box::new(plan),
        distribution,
    };
    let final_aggregate = PhysicalPlan::HashAggregate {
        input: Box::new(exchange(partial, Distribution::Hash(vec![0]))),
        group_by: vec![0],
        aggs: vec![
            AggregateCall::new(AggregateFunction::Sum, Some(1), "total"),
            AggregateCall::new(AggregateFunction::Count, Some(2), "n"),
        ],
        mode: AggregateMode::Final,
    };
    let sort = |plan| PhysicalPlan::Sort {
        input: Box::new(plan),
        keys: vec![SortKey::asc(0)],
    };
    let expected = exec::collect(&sort(local), &exec::ExecContext::new(catalog.clone())).unwrap();
    let plan = sort(exchange(final_aggregate, Distribution::Singleton));
    let cluster = Cluster::start(catalog).await;
    let (actual, report) = cluster.run_plan(&plan).await.unwrap();
    compare(&actual, &expected).unwrap();
    assert_eq!(tasks_per_stage(&report), [3, 3, 1]);
}

/// `sales(id, region, price)` in three partitions, one per worker.
fn sales() -> Catalog {
    let schema = Schema::new(vec![
        Field::qualified("sales", "id", DataType::Int64),
        Field::qualified("sales", "region", DataType::Utf8),
        Field::qualified("sales", "price", DataType::Float64),
    ]);
    let batch = |ids: Vec<i64>, regions: Vec<&str>, prices: Vec<f64>| {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(regions)),
            Arc::new(Float64Array::from(prices)),
        ];
        RecordBatch::try_new(schema.to_arrow(), columns).unwrap()
    };
    let partitions = vec![
        vec![batch(vec![1, 2], vec!["EU", "US"], vec![10.0, 20.0])],
        vec![batch(
            vec![3, 4, 5],
            vec!["EU", "ASIA", "US"],
            vec![5.0, 7.5, 1.0],
        )],
        vec![batch(vec![6], vec!["EU"], vec![2.5])],
    ];
    let mut catalog = Catalog::new();
    let table = MemTable::try_new("sales", schema.clone(), partitions).unwrap();
    catalog.register(Arc::new(table));
    catalog
}

#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_runs_one_partial_task_per_worker() {
    let cluster = Cluster::start(sales()).await;
    let sql = "SELECT region, sum(price) AS total, count(*) AS n, max(id) AS last \
               FROM sales GROUP BY region ORDER BY region";
    let (rows, output) = cluster.run(sql).await.unwrap();
    compare(&rows, &run_sql(sql, &sales()).unwrap().0).unwrap();
    assert_eq!(tasks_per_stage(&output), [3, 3, 1]);
    // Partial tasks on every worker, a final task per hash bucket, and the gathering root.
    assert_eq!(cluster.tasks_per_worker(), [3, 2, 2]);
    // The outputs are dropped when the query ends.
    assert!(cluster.workers.iter().all(|w| w.outputs_held() == 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_lost_mid_query_is_recovered_from() {
    let sql = "SELECT region, sum(price) AS total, count(*) AS n, max(id) AS last \
               FROM sales GROUP BY region ORDER BY region";
    let expected = run_sql(sql, &sales()).unwrap().0;
    for victim in 0..3 {
        let cluster = Cluster::start_killing(sales(), Some(victim)).await;
        let (rows, output) = cluster.run(sql).await.unwrap();
        compare(&rows, &expected).unwrap();
        // Its first task finished, then it died, so the result must come from the others.
        assert_eq!(cluster.workers[victim].tasks_run(), 1, "victim {victim}");
        for stage in &output.stages {
            assert!(
                stage.tasks.iter().all(|t| t.0 != cluster.urls[victim]),
                "victim {victim}, stage {}: {:?}",
                stage.stage,
                stage.tasks
            );
        }
        // Later queries skip the dead worker from the start.
        let (rows, _) = cluster.run(sql).await.unwrap();
        compare(&rows, &expected).unwrap();
        assert_eq!(cluster.workers[victim].tasks_run(), 1);
        // A status check sees it down and left out, and the others up with their counts.
        let status = cluster.coordinator.worker_status().await;
        for (index, worker) in status.iter().enumerate() {
            assert_eq!(worker.url, cluster.urls[index]);
            let alive = index != victim;
            assert_eq!(worker.up, alive, "victim {victim}: {worker:?}");
            assert_eq!(worker.skipped, !alive, "victim {victim}: {worker:?}");
            let tasks = alive.then(|| cluster.workers[index].tasks_run());
            assert_eq!(worker.tasks_run, tasks, "victim {victim}: {worker:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hung_worker_is_given_up_on() {
    let sql = "SELECT region, sum(price) AS total, count(*) AS n, max(id) AS last \
               FROM sales GROUP BY region ORDER BY region";
    let expected = run_sql(sql, &sales()).unwrap().0;
    let cluster = Cluster::start_failing(sales(), Some((1, Failure::Hangs))).await;
    let (rows, output) = cluster.run(sql).await.unwrap();
    compare(&rows, &expected).unwrap();
    assert!(
        output
            .stages
            .iter()
            .all(|s| s.tasks.iter().all(|t| t.0 != cluster.urls[1]))
    );
    // It stays written off, so the next query does not wait for it again.
    let started = std::time::Instant::now();
    let (rows, _) = cluster.run(sql).await.unwrap();
    compare(&rows, &expected).unwrap();
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hung_worker_is_written_off_within_the_time_limit() {
    let sql = "SELECT region, sum(price) AS total FROM sales GROUP BY region";
    let cluster = Cluster::start_failing(sales(), Some((1, Failure::Hangs))).await;
    // The default task timeout is minutes; the query's time limit cuts it short.
    let coordinator = Coordinator::new(sales(), cluster.urls.clone())
        .with_limits(4, std::time::Duration::from_secs(1));
    // Worker 1 finishes its first task, then hangs on its next one, in this same query.
    let error = coordinator.query(sql).await.unwrap_err();
    assert!(error.to_string().contains("time limit"), "{error}");
    // The hung worker was written off, so the next query runs without it.
    let started = std::time::Instant::now();
    assert!(matches!(
        coordinator.query(sql).await,
        Ok(QueryResult::Rows(..))
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn avg_runs_as_partial_sum_and_count() {
    let cluster = Cluster::start(sales()).await;
    let sql = "SELECT region, avg(price) AS mean FROM sales GROUP BY region ORDER BY region";
    let (rows, output) = cluster.run(sql).await.unwrap();
    compare(&rows, &run_sql(sql, &sales()).unwrap().0).unwrap();
    // Partial averages cannot be merged, so each partition sums and counts its prices,
    // and the final step adds those up by region and divides.
    assert_eq!(tasks_per_stage(&output), [3, 3, 1]);
    let QueryResult::Explain(explain) = cluster
        .coordinator
        .query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
    else {
        panic!("expected EXPLAIN text");
    };
    let explain = explain.text;
    assert!(explain.contains("mode=[partial]"), "{explain}");
    assert!(
        explain.contains("mode=[partial], group=[$0], mean$sum=[SUM($1)], mean$count=[COUNT($1)]"),
        "{explain}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_reach_the_caller() {
    let cluster = Cluster::start(sales()).await;
    let planning = cluster.run("SELECT nope FROM sales").await.unwrap_err();
    assert!(matches!(planning, CoordinatorError::Sql(_)), "{planning}");
    // Integer division by zero fails on the worker.
    let running = cluster
        .run("SELECT id / 0 AS x FROM sales")
        .await
        .unwrap_err();
    assert!(
        matches!(running, CoordinatorError::Worker { .. }),
        "{running}"
    );
    assert!(running.to_string().contains("by zero"), "{running}");
    assert!(
        cluster
            .workers
            .iter()
            .all(|worker| worker.outputs_held() == 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_out_of_time_is_stopped_everywhere() {
    let cluster = Cluster::start(sales()).await;
    let hurried = Coordinator::new(sales(), cluster.urls.clone())
        .with_limits(4, std::time::Duration::from_millis(1));
    let sql = "SELECT region, sum(price) AS total FROM sales GROUP BY region";
    let error = hurried.query(sql).await.unwrap_err();
    // The coordinator or a worker noticed first; either way it is the query's fault.
    assert!(matches!(error, CoordinatorError::Limit(_)), "{error}");
    assert!(error.to_string().contains("time limit"), "{error}");
    // Tasks still running on the workers stop too and keep nothing.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while cluster
        .workers
        .iter()
        .any(|worker| worker.outputs_held() > 0)
    {
        assert!(std::time::Instant::now() < deadline, "outputs were kept");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // The workers are fine, and a coordinator with time to spare gets the answer.
    assert_eq!(cluster.run(sql).await.unwrap().0.num_rows(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn unavailable_workers_return_an_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let app =
            axum::Router::new().fallback(|| async { axum::http::StatusCode::SERVICE_UNAVAILABLE });
        axum::serve(listener, app).await.unwrap();
    });
    let coordinator = Coordinator::new(sales(), vec![url]);
    let result = coordinator.query("SELECT id FROM sales").await;
    assert!(
        matches!(result, Err(CoordinatorError::Unsupported(message)) if message.contains("no worker is alive"))
    );
    server.abort();
}

/// TPC-H Q6 on three workers gives DuckDB's answer.
#[tokio::test(flavor = "multi_thread")]
async fn q6_on_three_workers_matches_duckdb() {
    for sf in ["sf0.01", "sf0.1"] {
        let dir = repo_root().join("data").join(sf);
        if !dir.is_dir() {
            eprintln!("skipping {sf}: {} not found", dir.display());
            continue;
        }

        let cluster = Cluster::start(Catalog::tpch(&dir, Format::Parquet).unwrap()).await;
        let (rows, output) = cluster.run(&query_text("q6")).await.unwrap();
        let golden = repo_root().join(format!("tests/golden/{sf}/q6.csv"));
        let schema = Schema::new(vec![Field::new("revenue", DataType::Float64)]);
        compare(&rows, &read_golden(&golden, &schema).unwrap()).unwrap();
        assert_eq!(tasks_per_stage(&output), [3, 1], "{sf}");
        assert_eq!(cluster.tasks_per_worker(), [2, 1, 1], "{sf}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn planner_chosen_exchanges_match_duckdb_on_three_workers() {
    let dir = repo_root().join("data").join("sf0.01");
    if !dir.is_dir() {
        eprintln!("skipping sf0.01: {} not found", dir.display());
        return;
    }
    let catalog = Catalog::tpch(&dir, Format::Parquet).unwrap();
    let cluster = Cluster::start(catalog.clone()).await;
    // Q1 also checks AVG, which runs as a partial SUM and COUNT on each worker.
    for name in ["q1", "q3", "q5", "q6", "q10"] {
        let sql = query_text(name);
        let schema = sql::plan_sql(&sql, &catalog)
            .unwrap()
            .plan()
            .schema()
            .unwrap();
        let (rows, _) = cluster.run(&sql).await.unwrap();
        let golden = repo_root().join(format!("tests/golden/sf0.01/{name}.csv"));
        compare(&rows, &read_golden(&golden, &schema).unwrap()).unwrap_or_else(|e| {
            panic!("{name}: {e}");
        });
        let explain = match cluster
            .coordinator
            .query(&format!("EXPLAIN {sql}"))
            .await
            .unwrap()
        {
            QueryResult::Explain(explain) => explain.text,
            QueryResult::Rows(..) => panic!("expected EXPLAIN text"),
        };
        eprintln!("{name}\n{explain}");
        // The cost-based plan must be cut into stages as it is, not replaced by the fallback.
        assert!(explain.starts_with("Planner: Volcano"), "{name}: {explain}");
        assert!(
            explain.contains("Exchange(distribution=[singleton])"),
            "{name}: {explain}"
        );
        // Q3 and Q5 join a large table with small ones, which pays off to partition. Q10's
        // joined rows at SF 0.01 are few but wide, so gathering them on one worker can be
        // cheaper than moving them twice, and Q6 has no join.
        if matches!(name, "q3" | "q5") {
            assert!(
                explain.contains("distribution=[hash")
                    || explain.contains("distribution=[broadcast"),
                "{name}"
            );
        }
    }
    assert!(cluster.workers.iter().all(|w| w.outputs_held() == 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn q3_survives_a_worker_dying_and_matches_duckdb() {
    let dir = repo_root().join("data").join("sf0.01");
    if !dir.is_dir() {
        eprintln!("skipping sf0.01: {} not found", dir.display());
        return;
    }
    let catalog = Catalog::tpch(&dir, Format::Parquet).unwrap();
    let sql = query_text("q3");
    let schema = sql::plan_sql(&sql, &catalog)
        .unwrap()
        .plan()
        .schema()
        .unwrap();
    let golden = read_golden(&repo_root().join("tests/golden/sf0.01/q3.csv"), &schema).unwrap();
    for victim in 0..3 {
        let cluster = Cluster::start_killing(catalog.clone(), Some(victim)).await;
        let (rows, _) = cluster.run(&sql).await.unwrap();
        compare(&rows, &golden).unwrap_or_else(|e| panic!("victim {victim}: {e}"));
        assert_eq!(cluster.workers[victim].tasks_run(), 1, "victim {victim}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn q3_on_three_workers_matches_duckdb() {
    let dir = repo_root().join("data").join("sf0.01");
    if !dir.is_dir() {
        eprintln!("skipping sf0.01: {} not found", dir.display());
        return;
    }
    let catalog = Catalog::tpch(&dir, Format::Parquet).unwrap();
    let sql = query_text("q3");
    let logical = sql::plan_sql(&sql, &catalog).unwrap();
    let schema = logical.plan().schema().unwrap();
    let cluster = Cluster::start(catalog).await;
    let (rows, report) = cluster.run(&sql).await.unwrap();
    let golden = repo_root()
        .join("tests")
        .join("golden")
        .join("sf0.01")
        .join("q3.csv");
    compare(&rows, &read_golden(&golden, &schema).unwrap()).unwrap();
    assert!(report.stages.iter().any(|stage| stage.tasks.len() == 3));
    assert!(cluster.tasks_per_worker().iter().all(|count| *count > 0));
    assert!(
        cluster
            .workers
            .iter()
            .all(|worker| worker.outputs_held() == 0)
    );
}
