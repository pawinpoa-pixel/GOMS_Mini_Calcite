//! Benchmarks TPC-H queries: local naive vs Volcano planning, and a cluster of 1, 2 and 3
//! workers (HTTP servers inside this process), with and without a worker dying mid-query.
//! Planning and execution are timed separately; each number is the median of `--runs`.
//!
//! ```text
//! cargo run --release -p bench -- --data data/sf0.1 --out docs/benchmarks.md
//! ```

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use adapters::{Catalog, Format};
use axum::response::IntoResponse;
use clap::Parser;
use coordinator::Coordinator;
use exec::{ExecContext, collect};
use sql::plan_sql;
use worker::Worker;

#[derive(Parser)]
#[command(name = "bench")]
struct Args {
    /// Directory of one TPC-H scale factor, as written by scripts/gen_tpch.sh.
    #[arg(long, default_value = "data/sf0.1")]
    data: PathBuf,

    /// Directory with the query files.
    #[arg(long, default_value = "queries")]
    queries: PathBuf,

    /// Queries to run, separated by commas.
    #[arg(long, value_delimiter = ',', default_value = "q1,q3,q5,q6,q10")]
    only: Vec<String>,

    /// Timed repetitions of each measurement (after one warm-up run).
    #[arg(long, default_value_t = 3)]
    runs: usize,

    /// Also write the report to this file.
    #[arg(long)]
    out: Option<PathBuf>,
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn median(mut times: Vec<Duration>) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// Starts `workers` workers and a coordinator for them. Worker `victim` refuses every
/// request once it has run one task, like a killed process.
async fn cluster(catalog: &Catalog, workers: usize, victim: Option<usize>) -> Coordinator {
    let mut urls = Vec::new();
    for index in 0..workers {
        let worker = Arc::new(Worker::new(catalog.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", listener.local_addr().unwrap()));
        let mut router = worker::router(worker.clone());
        if victim == Some(index) {
            router = router.layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let dead = worker.tasks_run() >= 1;
                    async move {
                        if dead {
                            return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        next.run(request).await
                    }
                },
            ));
        }
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    }
    Coordinator::new(catalog.clone(), urls)
}

struct Timing {
    plan: Duration,
    exec: Duration,
    rows: usize,
}

/// Plans and runs `sql` in this process. `volcano` picks the planner.
fn local(sql: &str, catalog: &Catalog, volcano: bool) -> Result<Timing, String> {
    let start = Instant::now();
    let statement = plan_sql(sql, catalog).map_err(|e| e.to_string())?;
    let optimized = optimizer::optimize(statement.plan()).map_err(|e| e.to_string())?;
    let physical = if volcano {
        let rows = |table: &str| {
            catalog
                .get(table)
                .map(|source| source.statistics().row_count)
                .map_err(|error| common::CommonError::InvalidPlan(error.to_string()))
        };
        optimizer::volcano::plan(&optimized.plan, &rows)
            .map_err(|e| e.to_string())?
            .plan
    } else {
        optimizer::to_physical(&optimized.plan).map_err(|e| e.to_string())?
    };
    let plan = start.elapsed();
    let start = Instant::now();
    let batch =
        collect(&physical, &ExecContext::new(catalog.clone())).map_err(|e| e.to_string())?;
    Ok(Timing {
        plan,
        exec: start.elapsed(),
        rows: batch.num_rows(),
    })
}

/// Plans `sql` the way the coordinator does, then runs it on the cluster.
async fn distributed(
    sql: &str,
    catalog: &Catalog,
    coordinator: &Coordinator,
) -> Result<Timing, String> {
    let start = Instant::now();
    let statement = plan_sql(sql, catalog).map_err(|e| e.to_string())?;
    let optimized = optimizer::optimize(statement.plan()).map_err(|e| e.to_string())?;
    let physical = coordinator
        .distributed_plan(&optimized.plan)
        .map_err(|e| e.to_string())?;
    let plan = start.elapsed();
    let start = Instant::now();
    let output = coordinator
        .run(&physical)
        .await
        .map_err(|e| e.to_string())?;
    let exec = start.elapsed();
    let (_, batches) = exec::ipc::decode(&output.ipc).map_err(|e| e.to_string())?;
    Ok(Timing {
        plan,
        exec,
        rows: batches.iter().map(|b| b.num_rows()).sum(),
    })
}

fn summarize(timings: Vec<Timing>) -> Timing {
    Timing {
        rows: timings[0].rows,
        plan: median(timings.iter().map(|t| t.plan).collect()),
        exec: median(timings.iter().map(|t| t.exec).collect()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let catalog = Catalog::tpch(&args.data, Format::Parquet)
        .map_err(|e| format!("cannot load {}: {e}", args.data.display()))?;
    let mut queries = Vec::new();
    for name in &args.only {
        let path = args.queries.join(format!("{name}.sql"));
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        queries.push((name.clone(), text));
    }

    let mut report = format!(
        "# Benchmarks\n\nData: `{}`. Median of {} runs after one warm-up, in milliseconds. \
         Workers are HTTP servers inside the benchmark process, so network and CPU are \
         shared with the coordinator.\n\n",
        args.data.display(),
        args.runs
    );
    report.push_str("## Local: naive vs Volcano planner\n\n");
    report.push_str("| query | rows | naive plan | naive exec | volcano plan | volcano exec |\n");
    report.push_str("|---|---:|---:|---:|---:|---:|\n");
    for (name, sql) in &queries {
        let mut cells = Vec::new();
        let mut rows = 0;
        for volcano in [false, true] {
            local(sql, &catalog, volcano)?;
            let t = summarize(
                (0..args.runs)
                    .map(|_| local(sql, &catalog, volcano))
                    .collect::<Result<_, _>>()?,
            );
            rows = t.rows;
            cells.push(format!("{:.1} | {:.1}", ms(t.plan), ms(t.exec)));
        }
        writeln!(report, "| {name} | {rows} | {} |", cells.join(" | "))?;
    }

    report.push_str("\n## Cluster: 1, 2 and 3 workers\n\n");
    report.push_str("Planning is the Volcano distributed planner.\n\n");
    report.push_str("| query | rows | 1 worker plan | 1 worker exec | 2 workers plan | 2 workers exec | 3 workers plan | 3 workers exec |\n");
    report.push_str("|---|---:|---:|---:|---:|---:|---:|---:|\n");
    for (name, sql) in &queries {
        let mut cells = Vec::new();
        let mut rows = 0;
        for workers in 1..=3 {
            let coordinator = cluster(&catalog, workers, None).await;
            distributed(sql, &catalog, &coordinator).await?;
            let mut runs = Vec::new();
            for _ in 0..args.runs {
                runs.push(distributed(sql, &catalog, &coordinator).await?);
            }
            let t = summarize(runs);
            rows = t.rows;
            cells.push(format!("{:.1} | {:.1}", ms(t.plan), ms(t.exec)));
        }
        writeln!(report, "| {name} | {rows} | {} |", cells.join(" | "))?;
    }

    report.push_str("\n## Recovery: 3 workers, one dies after its first task\n\n");
    report.push_str("| query | healthy exec | with a dead worker exec | rows match |\n");
    report.push_str("|---|---:|---:|---|\n");
    for (name, sql) in &queries {
        let mut healthy = Vec::new();
        let mut recovered = Vec::new();
        let mut same_rows = true;
        for _ in 0..args.runs {
            let coordinator = cluster(&catalog, 3, None).await;
            healthy.push(distributed(sql, &catalog, &coordinator).await?);
            // Each run gets a fresh cluster, as a worker only dies once.
            let coordinator = cluster(&catalog, 3, Some(1)).await;
            let t = distributed(sql, &catalog, &coordinator).await?;
            same_rows &= t.rows == healthy[0].rows;
            recovered.push(t);
        }
        writeln!(
            report,
            "| {name} | {:.1} | {:.1} | {} |",
            ms(summarize(healthy).exec),
            ms(summarize(recovered).exec),
            if same_rows { "yes" } else { "NO" }
        )?;
    }

    print!("{report}");
    if let Some(path) = &args.out {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(path, &report)?;
    }
    Ok(())
}
