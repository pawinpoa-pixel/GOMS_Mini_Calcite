//! Query optimizer: rules, the rule-based planner, the Volcano planner, metadata and cost.

pub mod naive;
pub use naive::to_physical;

pub mod cost;
pub mod volcano;

pub mod hep;
pub mod rule;
pub use hep::{HepPlanner, HepProgram, Optimized, Phase};
pub use rule::Rule;
pub mod rules;
pub use rules::default_program;

/// Optimizes a logical plan with the default rule program.
pub fn optimize(plan: &common::LogicalPlan) -> common::Result<Optimized> {
    HepPlanner::new(default_program()).optimize(plan)
}
