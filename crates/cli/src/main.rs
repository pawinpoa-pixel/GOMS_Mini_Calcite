//! Command-line client: runs SQL on the TPC-H data and prints the result or EXPLAIN output.
//!
//! For now everything runs in this process. Later stages send the query to the coordinator
//! instead.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use adapters::{Catalog, Format};
use arrow::util::pretty::pretty_format_batches;
use clap::{Parser, ValueEnum};
use exec::{ExecContext, collect};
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

    /// Which copy of the tables to read.
    #[arg(long, value_enum, default_value_t = FileFormat::Parquet)]
    format: FileFormat,

    /// Print at most this many result rows.
    #[arg(long, default_value_t = 50)]
    max_rows: usize,

    /// Run the plan as written, without the rewrite rules (to compare with the optimized
    /// plan).
    #[arg(long)]
    no_optimize: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum FileFormat {
    Parquet,
    Csv,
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
    let format = match args.format {
        FileFormat::Parquet => Format::Parquet,
        FileFormat::Csv => Format::Csv,
    };
    let catalog = Catalog::tpch(&args.data, format)
        .map_err(|e| format!("cannot load the tables in {}: {e}", args.data.display()))?;

    let start = Instant::now();
    let statement = plan_sql(&text, &catalog)?;
    let logical = statement.plan();
    let optimized = if args.no_optimize {
        None
    } else {
        Some(optimizer::optimize(logical)?)
    };
    let chosen = optimized.as_ref().map_or(logical, |o| &o.plan);
    let physical = optimizer::to_physical(chosen)?;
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
        return Ok(());
    }

    let batch = collect(&physical, &ExecContext::new(catalog))?;
    let elapsed = start.elapsed();
    let shown = batch.slice(0, batch.num_rows().min(args.max_rows));
    println!("{}", pretty_format_batches(&[shown])?);
    let rows = batch.num_rows();
    let note = if rows > args.max_rows {
        format!(", showing the first {}", args.max_rows)
    } else {
        String::new()
    };
    println!(
        "{rows} row{}{note} in {:.1} ms",
        if rows == 1 { "" } else { "s" },
        elapsed.as_secs_f64() * 1000.0
    );
    Ok(())
}
