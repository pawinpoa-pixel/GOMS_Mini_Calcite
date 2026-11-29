//! A coordinator and three workers talking HTTP on localhost, all in this test process.

use std::sync::Arc;

use adapters::{Catalog, Format, MemTable};
use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use common::{DataType, Field, Schema};
use coordinator::{Coordinator, CoordinatorError, QueryOutput, QueryResult};
use exec::ipc;
use tpch_tests::{compare, query_text, read_golden, repo_root, run_sql};
use worker::Worker;

struct Cluster {
    coordinator: Coordinator,
    workers: Vec<Arc<Worker>>,
}

impl Cluster {
    /// Starts three workers on free ports, all reading `catalog`.
    async fn start(catalog: Catalog) -> Cluster {
        let mut urls = Vec::new();
        let mut workers = Vec::new();
        for _ in 0..3 {
            let worker = Arc::new(Worker::new(catalog.clone()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", listener.local_addr().unwrap()));
            let router = worker::router(worker.clone());
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            workers.push(worker);
        }
        Cluster {
            coordinator: Coordinator::new(catalog, urls),
            workers,
        }
    }

    async fn run(&self, sql: &str) -> Result<(RecordBatch, QueryOutput), CoordinatorError> {
        match self.coordinator.query(sql).await? {
            QueryResult::Rows(output) => {
                let (schema, batches) = ipc::decode(&output.ipc).unwrap();
                Ok((concat_batches(&schema, &batches).unwrap(), output))
            }
            QueryResult::Explain(_) => panic!("expected rows for {sql}"),
        }
    }

    fn tasks_per_worker(&self) -> Vec<usize> {
        self.workers.iter().map(|w| w.tasks_run()).collect()
    }
}

fn tasks_per_stage(output: &QueryOutput) -> Vec<usize> {
    output.stages.iter().map(|s| s.tasks.len()).collect()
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
    assert_eq!(tasks_per_stage(&output), [3, 1]);
    // One partial task on each worker; the final task on the first.
    assert_eq!(cluster.tasks_per_worker(), [2, 1, 1]);
    // The outputs are dropped when the query ends.
    assert!(cluster.workers.iter().all(|w| w.outputs_held() == 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn other_plans_run_as_one_task() {
    let cluster = Cluster::start(sales()).await;
    let sql = "SELECT region, avg(price) AS mean FROM sales GROUP BY region ORDER BY region";
    let (rows, output) = cluster.run(sql).await.unwrap();
    compare(&rows, &run_sql(sql, &sales()).unwrap().0).unwrap();
    assert_eq!(tasks_per_stage(&output), [1]);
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
}

/// Milestone of stage 6: TPC-H Q6 on three workers gives DuckDB's answer.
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
