//! Data sources: the `TableSource` trait and its CSV, Parquet and PostgreSQL implementations.

pub mod csv_table;
pub mod error;
pub mod source;
pub use csv_table::CsvTable;
pub use error::{AdapterError, Result};
pub use source::{BATCH_SIZE, BatchIter, Statistics, TableSource};

pub mod parquet_table;
pub use parquet_table::ParquetTable;

pub mod catalog;
pub mod tpch;
pub use catalog::{Catalog, Format};

pub mod mem_table;
pub use mem_table::MemTable;

pub mod postgres_table;
pub use postgres_table::PostgresTable;
