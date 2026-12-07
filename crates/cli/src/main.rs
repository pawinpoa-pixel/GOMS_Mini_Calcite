//! Command-line client: runs SQL on the TPC-H data and prints the result or EXPLAIN output.
//!
//! By default everything runs in this process. With `--coordinator URL` the query is sent
//! to a running coordinator instead, which runs it on its workers.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use adapters::{Catalog, Format};
use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use clap::Parser;
use coordinator::client::{Reply, send_query};
use exec::{ExecContext, collect, ipc};
use sql::{PlannedStatement, plan_sql};

/// Run a SQL query on TPC-H data with the Mini-Calcite engine.
#[derive(Parser)]
#[command(name = "cli")]
struct Args {
    /// The SQL to run. Prefix it with EXPLAIN to see the plans instead of running it.
    sql: Option<String>,

    /// Read the SQL from this file instead.
    #[arg(short, long, conflicts_with = "sql")]
    file: Option<PathBuf>,

    /// Directory of one TPC-H scale factor, as written by scripts/gen_tpch.sh.
    #[arg(long, default_value = "data/sf0.01")]
    data: PathBuf,

    /// Which copy of the tables to read: parquet or csv.
    #[arg(long, default_value = "parquet")]
    format: Format,

    /// Read TPC-H tables from MINICALCITE_POSTGRES_URL instead of local files.
    #[arg(long, conflicts_with = "coordinator")]
    postgres: bool,

    /// Print at most this many result rows.
    #[arg(long, default_value_t = 50)]
    max_rows: usize,

    /// Run the plan as written, without the rewrite rules (to compare with the optimized
    /// plan).
    #[arg(long)]
    no_optimize: bool,

    /// Use the Volcano cost-based planner, which also picks the join order (the
    /// coordinator always uses it)
    #[arg(long, conflicts_with = "coordinator")]
    volcano: bool,

    /// Send the query to the coordinator at this URL (for example http://127.0.0.1:7000)
    /// instead of running it here. The coordinator chooses the data, so --data and
    /// --format are ignored.
    #[arg(long, conflicts_with = "no_optimize")]
    coordinator: Option<String>,
}

fn main() -> ExitCode {
    match run(Args::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let text = match (&args.sql, &args.file) {
        (Some(sql), _) => sql.clone(),
        (None, Some(path)) => std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?,
        (None, None) => return Err("give a SQL query or --file (see --help)".into()),
    };
    if let Some(url) = &args.coordinator {
        return run_remote(url, &text, args.max_rows);
    }
    let catalog = if args.postgres {
        let connection = std::env::var("MINICALCITE_POSTGRES_URL")
            .map_err(|_| "set MINICALCITE_POSTGRES_URL to use --postgres")?;
        Catalog::tpch_postgres(&connection)?
    } else {
        Catalog::tpch(&args.data, args.format)
            .map_err(|e| format!("cannot load the tables in {}: {e}", args.data.display()))?
    };

    let start = Instant::now();
    let statement = plan_sql(&text, &catalog)?;
    let logical = statement.plan();
    let optimized = if args.no_optimize {
        None
    } else {
        Some(optimizer::optimize(logical)?)
    };
    let chosen = optimized.as_ref().map_or(logical, |o| &o.plan);
    let (physical, estimated_cost) = if args.volcano {
        let best = optimizer::volcano::plan(chosen, &|table| {
            catalog
                .get(table)
                .map(|source| source.statistics().row_count)
                .map_err(|error| common::CommonError::InvalidPlan(error.to_string()))
        })?;
        (best.plan, Some(best.estimate.cost.total()))
    } else {
        (optimizer::to_physical(chosen)?, None)
    };
    if let PlannedStatement::Explain(_) = &statement {
        println!("Logical plan:\n{logical}");
        if let Some(optimized) = &optimized {
            let fired = match optimized.summary() {
                summary if summary.is_empty() => "(none)".to_string(),
                summary => summary,
            };
            println!("Rules fired:\n{fired}\n");
            println!("Optimized logical plan:\n{}", optimized.plan);
        }
        println!("Physical plan:\n{physical}");
        if let Some(cost) = estimated_cost {
            println!("Estimated cost: {cost:.2}");
        }
        return Ok(());
    }

    let batch = collect(&physical, &ExecContext::new(catalog))?;
    print_rows(&batch, args.max_rows, start.elapsed());
    Ok(())
}

fn run_remote(url: &str, sql: &str, max_rows: usize) -> Result<(), Box<dyn std::error::Error>> {
    let start = Instant::now();
    let reply = tokio::runtime::Runtime::new()?.block_on(send_query(url, sql))?;
    match reply {
        Reply::Explain(text) => print!("{text}"),
        Reply::Rows { ipc, stages } => {
            let (schema, batches) = ipc::decode(&ipc)?;
            print_rows(
                &concat_batches(&schema, &batches)?,
                max_rows,
                start.elapsed(),
            );
            println!("ran {stages}");
        }
    }
    Ok(())
}

fn print_rows(batch: &RecordBatch, max_rows: usize, elapsed: Duration) {
    let shown = batch.slice(0, batch.num_rows().min(max_rows));
    match pretty_format_batches(&[shown]) {
        Ok(table) => println!("{table}"),
        Err(e) => eprintln!("cannot print the rows: {e}"),
    }
    let rows = batch.num_rows();
    let note = if rows > max_rows {
        format!(", showing the first {max_rows}")
    } else {
        String::new()
    };
    println!(
        "{rows} row{}{note} in {:.1} ms",
        if rows == 1 { "" } else { "s" },
        elapsed.as_secs_f64() * 1000.0
    );
}
