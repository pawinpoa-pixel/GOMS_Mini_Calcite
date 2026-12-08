//! Physical operators that execute plans over Arrow record batches.

pub mod context;
pub mod error;
pub mod eval;
pub mod scalar;
pub use context::{Deadline, ExecContext};
pub use error::{ExecError, Result};

pub mod execute;
pub mod hash;
pub mod ipc;
pub mod ops;
mod parallel;
pub mod partition;
pub use execute::{collect, execute};
