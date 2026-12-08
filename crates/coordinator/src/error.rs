use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error(transparent)]
    Sql(#[from] sql::SqlError),

    #[error("invalid plan: {0}")]
    Plan(#[from] common::CommonError),

    #[error(transparent)]
    Adapter(#[from] adapters::AdapterError),

    /// The plan is valid but needs something the distributed engine cannot do yet.
    #[error("not supported yet: {0}")]
    Unsupported(String),

    /// The rows of a finished query could not be read.
    #[error("cannot read the query result: {0}")]
    Result(String),

    #[error("worker request {url} failed: {message}")]
    Worker { url: String, message: String },

    /// As many queries as allowed are already running.
    #[error(
        "the cluster is busy running as many queries as it allows at once ({0}); try again in a moment"
    )]
    Busy(usize),

    /// The query asked too much: it ran out of time, or a join grew too large.
    #[error("{0}")]
    Limit(String),
}

pub type Result<T, E = CoordinatorError> = std::result::Result<T, E>;
