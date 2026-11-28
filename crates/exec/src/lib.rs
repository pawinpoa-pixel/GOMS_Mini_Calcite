//! Physical operators that execute plans over Arrow record batches.

pub mod context;
pub mod error;
pub mod eval;
pub mod scalar;
pub use context::ExecContext;
pub use error::{ExecError, Result};

pub mod execute;
pub mod ops;
pub use execute::{collect, execute};
