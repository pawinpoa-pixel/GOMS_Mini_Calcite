//! The rewrite rules, and the default program that runs them.

pub mod aggregate;
pub mod filter;
pub mod project;
pub mod reduce;
pub mod sort;

pub use aggregate::{AggregateProjectMerge, AggregateRemoveUnused};
pub use filter::{
    FilterAggregateTranspose, FilterIntoJoin, FilterMerge, FilterProjectTranspose,
    JoinConditionPush,
};
pub use project::{
    ProjectFilterTranspose, ProjectJoinTranspose, ProjectMerge, ProjectRemove, ProjectScan,
};
pub use reduce::{ReduceFilterExpressions, ReduceJoinExpressions, ReduceProjectExpressions};
pub use sort::{LimitMerge, LimitProjectTranspose, SortProjectTranspose, SortRemove};

use crate::hep::{HepProgram, Phase};

/// The default optimization program: three phases, each run until nothing changes.
///
/// 1. **Simplify and push filters down**, so rows are dropped as early as possible.
/// 2. **Prune columns**, so each operator only carries the columns used above it.
/// 3. **Sort and limit**, then tidy up the Projects the earlier phases left behind.
///
/// Filter pushdown comes first because pruning is easier once the filters sit at the
/// tables: a filter's columns are then needed only at the bottom of the plan.
///
/// `AggregateProjectMerge` waits until phase 3: pruning starts from the Project below an
/// Aggregate, so merging that Project away first would stop any columns from being pruned.
pub fn default_program() -> HepProgram {
    HepProgram {
        phases: vec![
            Phase::new(
                "simplify and push filters",
                vec![
                    Box::new(ReduceFilterExpressions),
                    Box::new(ReduceProjectExpressions),
                    Box::new(ReduceJoinExpressions),
                    Box::new(FilterMerge),
                    Box::new(FilterProjectTranspose),
                    Box::new(FilterAggregateTranspose),
                    Box::new(FilterIntoJoin),
                    Box::new(JoinConditionPush),
                ],
            ),
            Phase::new(
                "prune columns",
                vec![
                    Box::new(AggregateRemoveUnused),
                    Box::new(ProjectMerge),
                    Box::new(ProjectRemove),
                    Box::new(ProjectFilterTranspose),
                    Box::new(ProjectJoinTranspose),
                    Box::new(ProjectScan),
                ],
            ),
            Phase::new(
                "sort and limit",
                vec![
                    Box::new(SortRemove),
                    Box::new(AggregateProjectMerge),
                    Box::new(LimitMerge),
                    Box::new(SortProjectTranspose),
                    Box::new(LimitProjectTranspose),
                    Box::new(ProjectMerge),
                    Box::new(ProjectRemove),
                ],
            ),
        ],
    }
}
