//! Errors reported to the user for SQL that cannot be planned.

use common::CommonError;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Error)]
pub enum SqlError {
    /// The text is not valid SQL.
    #[error("syntax error: {0}")]
    Parse(String),

    /// Valid SQL that this engine does not support (subqueries, outer joins, ...).
    #[error("not supported: {0}")]
    Unsupported(String),

    #[error("table '{0}' not found")]
    TableNotFound(String),

    #[error("column '{0}' not found")]
    ColumnNotFound(String),

    #[error("column '{name}' is ambiguous: it could be {}", .candidates.join(" or "))]
    AmbiguousColumn {
        name: String,
        candidates: Vec<String>,
    },

    /// Operands of the wrong type, for example comparing a date with a string.
    #[error("type error: {0}")]
    Type(String),

    /// A query that breaks a SQL rule, for example a column missing from GROUP BY.
    #[error("invalid query: {0}")]
    Invalid(String),

    /// The planner built an inconsistent plan. This is a bug in the planner, not in the query.
    #[error("internal planner error: {0}")]
    Plan(#[from] CommonError),
}

pub type Result<T> = std::result::Result<T, SqlError>;
