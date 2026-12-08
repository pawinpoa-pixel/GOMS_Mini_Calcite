//! Coordinator server. Example, with three workers already running:
//!
//! ```text
//! cargo run --release -p coordinator -- \
//!     --workers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use adapters::{Catalog, Format};
use clap::Parser;
use coordinator::Coordinator;

#[derive(Parser)]
#[command(name = "coordinator")]
struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: SocketAddr,

    /// Base URLs of the workers, separated by commas.
    #[arg(long, value_delimiter = ',', required = true)]
    workers: Vec<String>,

    /// Directory of one TPC-H scale factor. The workers must read the same one.
    #[arg(long, default_value = "data/sf0.01")]
    data: PathBuf,

    /// Which copy of the tables to read: parquet or csv.
    #[arg(long, default_value = "parquet")]
    format: Format,

    /// Read TPC-H tables from MINICALCITE_POSTGRES_URL instead of local files.
    #[arg(long)]
    postgres: bool,

    /// How many queries may run at once; more are turned away until one finishes.
    #[arg(long, default_value_t = coordinator::MAX_RUNNING)]
    max_queries: usize,

    /// How many seconds a query may run before it is stopped.
    #[arg(long, default_value_t = coordinator::TIME_LIMIT.as_secs_f64())]
    time_limit: f64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let catalog = if args.postgres {
        let connection = std::env::var("MINICALCITE_POSTGRES_URL")
            .map_err(|_| "set MINICALCITE_POSTGRES_URL to use --postgres")?;
        tokio::task::spawn_blocking(move || Catalog::tpch_postgres(&connection)).await??
    } else {
        Catalog::tpch(&args.data, args.format)
            .map_err(|e| format!("cannot load the tables in {}: {e}", args.data.display()))?
    };
    let time_limit = Duration::try_from_secs_f64(args.time_limit)
        .ok()
        .filter(|limit| !limit.is_zero())
        .ok_or("--time-limit must be a positive number of seconds")?;
    let coordinator =
        Coordinator::new(catalog, args.workers.clone()).with_limits(args.max_queries, time_limit);
    let coordinator = Arc::new(coordinator);
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!(
        "coordinator listening on http://{}, workers: {}",
        args.listen,
        args.workers.join(", ")
    );
    eprintln!(
        "at most {} queries at once, each stopped after {} s",
        args.max_queries, args.time_limit
    );
    axum::serve(listener, coordinator::server::router(coordinator)).await?;
    Ok(())
}
