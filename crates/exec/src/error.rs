//! Errors raised while executing a physical plan.

use adapters::AdapterError;
use arrow::error::ArrowError;
use common::CommonError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ExecError {
    /// An Arrow kernel failed, for example on integer overflow or division by zero.
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),

    /// Reading a table failed.
    #[error(transparent)]
    Adapter(#[from] AdapterError),

    /// The plan is invalid, for example a column index is out of range.
    #[error("invalid plan: {0}")]
    Plan(#[from] CommonError),

    /// The plan is valid but uses something the executor cannot run.
    #[error("cannot execute: {0}")]
    Unsupported(String),

    /// The plan reads the output of a stage that the context does not provide.
    #[error("no input rows for stage {0}")]
    MissingStageInput(usize),
}

pub type Result<T, E = ExecError> = std::result::Result<T, E>;
