//! Physical operators that execute plans over Arrow record batches.

pub mod context;
pub mod error;
pub mod eval;
pub mod scalar;
pub use context::ExecContext;
pub use error::{ExecError, Result};

pub mod execute;
pub mod ipc;
pub mod ops;
pub mod partition;
pub use execute::{collect, execute};
