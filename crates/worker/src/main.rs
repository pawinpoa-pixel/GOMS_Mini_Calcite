//! Worker server. Example: `cargo run --release -p worker -- --listen 127.0.0.1:7001`.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use adapters::{Catalog, Format};
use clap::Parser;
use worker::Worker;

#[derive(Parser)]
#[command(name = "worker")]
struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1:7001")]
    listen: SocketAddr,

    /// Directory of one TPC-H scale factor, the same one the coordinator reads.
    #[arg(long, default_value = "data/sf0.01")]
    data: PathBuf,

    /// Which copy of the tables to read: parquet or csv.
    #[arg(long, default_value = "parquet")]
    format: Format,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let catalog = Catalog::tpch(&args.data, args.format)
        .map_err(|e| format!("cannot load the tables in {}: {e}", args.data.display()))?;
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    eprintln!("worker listening on http://{}", args.listen);
    axum::serve(listener, worker::router(Arc::new(Worker::new(catalog)))).await?;
    Ok(())
}
