//! The interface every rewrite rule implements.

use common::{LogicalPlan, Result};

/// A rewrite rule: recognizes a pattern at the root of a plan and replaces it with an
/// equivalent plan, one that produces the same rows and the same columns.
///
/// Rules only look at the node they are given and its descendants; the planner decides
/// where in the tree to try them and how often.
pub trait Rule: Send + Sync {
    /// The rule's name, shown in EXPLAIN and in error messages.
    fn name(&self) -> &'static str;

    /// Rewrites `plan` if the rule applies at its root. `Ok(None)` means it does not
    /// apply. A rule must not return a plan equal to its input.
    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>>;
}
