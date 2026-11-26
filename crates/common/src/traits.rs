//! Physical traits: properties of a plan node's output that a parent may require.
//!
//! These are the three trait kinds from the Calcite paper, as used here:
//! - **Convention**: which system runs this part of the plan.
//! - **Distribution**: how the rows are spread over the workers.
//! - **Collation**: the sort order of the rows.
//!
//! When a parent needs a trait its input lacks, the Volcano planner inserts an *enforcer*:
//! an Exchange to change the distribution, or a Sort to change the collation. The planner
//! logic lives in the `optimizer` crate; this module only defines the values.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::expr::SortKey;

/// Which system executes a part of the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Convention {
    /// Our own operators, running on the workers (and the coordinator).
    Worker,
    /// Pushed down into PostgreSQL as generated SQL.
    Postgres,
    /// Read from a CSV file (a single partition, read on the coordinator).
    Csv,
}

impl fmt::Display for Convention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Convention::Worker => "worker",
            Convention::Postgres => "postgres",
            Convention::Csv => "csv",
        };
        f.write_str(name)
    }
}

/// How rows are spread over the workers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Distribution {
    /// All rows in one place (for example, the final result on the coordinator).
    Singleton,
    /// Rows with equal values in these columns are on the same worker.
    Hash(Vec<usize>),
    /// Every worker has a full copy of all rows.
    Broadcast,
    /// No guarantee; whatever the data happens to be.
    Any,
}

impl fmt::Display for Distribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Distribution::Singleton => f.write_str("singleton"),
            Distribution::Hash(keys) => {
                let keys: Vec<String> = keys.iter().map(|k| format!("${k}")).collect();
                write!(f, "hash[{}]", keys.join(", "))
            }
            Distribution::Broadcast => f.write_str("broadcast"),
            Distribution::Any => f.write_str("any"),
        }
    }
}

/// The sort order of the rows; empty means unsorted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Collation(pub Vec<SortKey>);

impl Collation {
    /// No particular order.
    pub fn none() -> Self {
        Collation(Vec::new())
    }

    pub fn is_none(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for Collation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<String> = self.0.iter().map(SortKey::to_string).collect();
        write!(f, "[{}]", keys.join(", "))
    }
}

/// One value for each trait kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TraitSet {
    pub convention: Convention,
    pub distribution: Distribution,
    pub collation: Collation,
}

impl fmt::Display for TraitSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.convention, self.distribution)?;
        if !self.collation.is_none() {
            write!(f, ".{}", self.collation)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display() {
        assert_eq!(Distribution::Hash(vec![0, 2]).to_string(), "hash[$0, $2]");
        assert_eq!(Distribution::Singleton.to_string(), "singleton");
        let traits = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Hash(vec![1]),
            collation: Collation::none(),
        };
        assert_eq!(traits.to_string(), "worker.hash[$1]");
        let sorted = TraitSet {
            convention: Convention::Worker,
            distribution: Distribution::Singleton,
            collation: Collation(vec![SortKey::desc(1), SortKey::asc(0)]),
        };
        assert_eq!(sorted.to_string(), "worker.singleton.[$1 DESC, $0 ASC]");
    }
}
