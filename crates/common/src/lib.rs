//! Shared types: data types, schemas, expressions, logical and physical plans, and traits.
//!
//! Everything here is `serde`-serializable, because plans travel between the coordinator and
//! the workers as JSON.

pub mod types;
pub use types::{DataType, Field, ScalarValue, Schema};

pub mod error;
pub mod expr;
pub use error::{CommonError, Result};
pub use expr::{AggregateCall, AggregateFunction, BinaryOp, Expr, SortKey};

pub mod index;

pub mod logical;
pub use logical::LogicalPlan;

pub mod physical;
pub mod traits;
pub use physical::{AggregateMode, PhysicalPlan};
pub use traits::{Collation, Convention, Distribution, TraitSet};

pub mod arrow_conv;

pub mod explain;

pub mod task;
