//! SQL frontend: parsing, catalog, validation and logical plan building.

pub mod error;
pub mod parser;
pub mod provider;
pub use error::{Result, SqlError};
pub use provider::{SchemaProvider, TpchSchemas};

pub(crate) mod expr;
pub mod scope;

pub mod planner;
pub use planner::{PlannedStatement, plan_query, plan_sql};
