//! Where the planner looks up table schemas.

use adapters::{Catalog, tpch};
use common::Schema;

/// Gives the planner a table's schema by name. This is all the planner needs from a
/// catalog; it never reads data.
pub trait SchemaProvider {
    /// The schema of table `name` (case-insensitive), with every column qualified by the
    /// table name, or `None` if there is no such table.
    fn table_schema(&self, name: &str) -> Option<Schema>;
}

/// The real catalog of table sources.
impl SchemaProvider for Catalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.get(name).ok().map(|table| table.schema().clone())
    }
}

/// The eight TPC-H schemas, without any data behind them. Lets the planner be tested
/// without generated data files.
#[derive(Debug, Clone, Copy, Default)]
pub struct TpchSchemas;

impl SchemaProvider for TpchSchemas {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        tpch::schema(&name.to_lowercase())
    }
}
