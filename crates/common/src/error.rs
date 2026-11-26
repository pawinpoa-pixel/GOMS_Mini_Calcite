//! Errors raised by the shared types and helpers.

use thiserror::Error;

/// An error from type derivation or index rewriting.
///
/// These signal a bug in whoever built the plan (the SQL validator or an optimizer rule),
/// not a user mistake, so the messages name the offending index.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CommonError {
    #[error("column ${index} is out of range for an input with {len} columns")]
    ColumnOutOfRange { index: usize, len: usize },

    #[error("column ${index} has no new position in the column mapping")]
    UnmappedColumn { index: usize },

    #[error("shifting column ${index} by {delta} would make it negative")]
    NegativeColumn { index: usize, delta: isize },

    #[error("type error: {0}")]
    Type(String),

    #[error("invalid plan: {0}")]
    InvalidPlan(String),
}

/// Result type used throughout `common`.
pub type Result<T> = std::result::Result<T, CommonError>;
