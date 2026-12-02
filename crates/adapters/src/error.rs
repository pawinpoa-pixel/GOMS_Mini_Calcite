//! Errors raised by table sources and the catalog.

use std::path::PathBuf;

use arrow::error::ArrowError;
use common::CommonError;
use parquet::errors::ParquetError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("cannot read {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),

    #[error("parquet error: {0}")]
    Parquet(#[from] ParquetError),

    #[error("postgres error: {0}")]
    Postgres(#[from] postgres::Error),

    #[error(transparent)]
    Common(#[from] CommonError),

    #[error("table '{0}' not found")]
    TableNotFound(String),

    #[error("table '{table}' has {count} partition(s); there is no partition {partition}")]
    PartitionOutOfRange {
        table: String,
        partition: usize,
        count: usize,
    },

    #[error("invalid projection {projection:?} for table '{table}': {reason}")]
    InvalidProjection {
        table: String,
        projection: Vec<usize>,
        reason: String,
    },

    /// The files on disk do not match what was expected (missing files, wrong columns, ...).
    #[error("invalid source for table '{table}': {reason}")]
    InvalidSource { table: String, reason: String },
}

impl AdapterError {
    pub(crate) fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        AdapterError::Io {
            path: path.into(),
            source,
        }
    }

    pub(crate) fn invalid_source(table: &str, reason: impl Into<String>) -> Self {
        AdapterError::InvalidSource {
            table: table.to_string(),
            reason: reason.into(),
        }
    }
}

pub type Result<T> = std::result::Result<T, AdapterError>;
