//! Coordinator server. Example, with three workers already running:
//!
//! ```text
//! cargo run --release -p coordinator -- \
//!     --workers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003
//! ```

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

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
    let coordinator = Arc::new(Coordinator::new(catalog, args.workers.clone()));
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!(
        "coordinator listening on http://{}, workers: {}",
        args.listen,
        args.workers.join(", ")
    );
    axum::serve(listener, coordinator::server::router(coordinator)).await?;
    Ok(())
}
