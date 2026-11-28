//! The rule-based planner, after Calcite's `HepPlanner`.
//!
//! A [`HepProgram`] is a list of phases. Each phase has a set of rules and runs them to a
//! *fixpoint*: it walks the plan from the root down, trying every rule at every node, and
//! repeats until a whole walk changes nothing. Then the next phase starts.
//!
//! Phases exist because some useful rules undo each other. "Move a filter below a project"
//! and "prune columns below a filter" would swap the same two nodes forever if they ran
//! together, so they live in different phases.
//!
//! Two safety nets catch broken rules:
//! - after every rewrite the plan must still produce the same column names and types;
//! - a phase stops with an error after too many rewrites, which means two rules are
//!   undoing each other.

use std::fmt;

use common::{CommonError, LogicalPlan, Result, Schema};

use crate::rule::Rule;

/// A named group of rules that run together to a fixpoint.
pub struct Phase {
    pub name: &'static str,
    pub rules: Vec<Box<dyn Rule>>,
}

impl Phase {
    pub fn new(name: &'static str, rules: Vec<Box<dyn Rule>>) -> Self {
        Phase { name, rules }
    }
}

/// The phases to run, in order.
pub struct HepProgram {
    pub phases: Vec<Phase>,
}

/// One rule application, in the order they happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Firing {
    pub phase: &'static str,
    pub rule: &'static str,
}

/// The planner's result: the rewritten plan and the rules that produced it.
#[derive(Debug, Clone)]
pub struct Optimized {
    pub plan: LogicalPlan,
    pub fired: Vec<Firing>,
}

impl Optimized {
    /// How often each rule fired, per phase, in order of first firing. For example
    /// `push filters: FilterIntoJoin x2, ReduceFilterExpressions x1`.
    pub fn summary(&self) -> String {
        let mut lines: Vec<(&str, Vec<(&str, usize)>)> = Vec::new();
        for firing in &self.fired {
            if lines.last().is_none_or(|(phase, _)| *phase != firing.phase) {
                lines.push((firing.phase, Vec::new()));
            }
            let counts = &mut lines.last_mut().expect("just pushed").1;
            match counts.iter_mut().find(|(rule, _)| *rule == firing.rule) {
                Some((_, n)) => *n += 1,
                None => counts.push((firing.rule, 1)),
            }
        }
        lines
            .iter()
            .map(|(phase, counts)| {
                let rules: Vec<String> = counts.iter().map(|(r, n)| format!("{r} x{n}")).collect();
                format!("{phase}: {}", rules.join(", "))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl fmt::Display for Optimized {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.plan.explain())
    }
}

/// Runs a [`HepProgram`] over a plan.
pub struct HepPlanner {
    program: HepProgram,
    max_rewrites: usize,
}

/// The default limit on rewrites per phase.
pub const MAX_REWRITES: usize = 10_000;

impl HepPlanner {
    pub fn new(program: HepProgram) -> Self {
        HepPlanner {
            program,
            max_rewrites: MAX_REWRITES,
        }
    }

    /// Changes the limit on rewrites per phase.
    pub fn with_max_rewrites(mut self, max_rewrites: usize) -> Self {
        self.max_rewrites = max_rewrites;
        self
    }

    pub fn optimize(&self, plan: &LogicalPlan) -> Result<Optimized> {
        plan.schema()?; // reject an invalid plan before rewriting it
        let mut plan = plan.clone();
        let mut fired = Vec::new();
        for phase in &self.program.phases {
            let mut run = PhaseRun {
                phase,
                fired: &mut fired,
                rewrites: 0,
                max_rewrites: self.max_rewrites,
            };
            loop {
                let (next, changed) = run.walk(&plan)?;
                plan = next;
                if !changed {
                    break;
                }
            }
        }
        Ok(Optimized { plan, fired })
    }
}

struct PhaseRun<'a> {
    phase: &'a Phase,
    fired: &'a mut Vec<Firing>,
    rewrites: usize,
    max_rewrites: usize,
}

impl PhaseRun<'_> {
    /// One top-down walk: rewrite the node until no rule applies, then walk its children.
    /// Returns the new plan and whether anything changed.
    fn walk(&mut self, plan: &LogicalPlan) -> Result<(LogicalPlan, bool)> {
        let mut node = plan.clone();
        let mut changed = false;
        while let Some(next) = self.rewrite_once(&node)? {
            node = next;
            changed = true;
        }
        let mut inputs = Vec::new();
        let mut child_changed = false;
        for input in node.inputs() {
            let (input, c) = self.walk(input)?;
            child_changed |= c;
            inputs.push(input);
        }
        if child_changed {
            node = node.with_inputs(inputs);
        }
        Ok((node, changed || child_changed))
    }

    /// Applies the first rule that matches at the root of `node`, if any.
    fn rewrite_once(&mut self, node: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        for rule in &self.phase.rules {
            let Some(next) = rule.apply(node)? else {
                continue;
            };
            if next == *node {
                continue;
            }
            check_same_columns(
                rule.name(),
                &node.schema()?,
                &next.schema().map_err(|e| {
                    CommonError::InvalidPlan(format!(
                        "rule {} built an invalid plan: {e}",
                        rule.name()
                    ))
                })?,
            )?;
            self.rewrites += 1;
            if self.rewrites > self.max_rewrites {
                return Err(CommonError::InvalidPlan(format!(
                    "phase '{}' did not finish after {} rewrites; rules may be undoing each other",
                    self.phase.name, self.max_rewrites
                )));
            }
            self.fired.push(Firing {
                phase: self.phase.name,
                rule: rule.name(),
            });
            return Ok(Some(next));
        }
        Ok(None)
    }
}

/// A rewrite must keep the output columns: same names and types, in the same order.
/// Table qualifiers may change (for example when a Project is removed).
fn check_same_columns(rule: &str, before: &Schema, after: &Schema) -> Result<()> {
    let columns = |s: &Schema| -> Vec<_> {
        s.fields()
            .iter()
            .map(|f| (f.name.to_lowercase(), f.data_type))
            .collect()
    };
    if columns(before) == columns(after) {
        Ok(())
    } else {
        Err(CommonError::InvalidPlan(format!(
            "rule {rule} changed the output columns from {before} to {after}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use common::{DataType, Expr, Field};

    use super::*;

    fn scan() -> LogicalPlan {
        LogicalPlan::scan(
            "t",
            Schema::new(vec![
                Field::qualified("t", "a", DataType::Int64),
                Field::qualified("t", "b", DataType::Int64),
            ]),
        )
    }

    /// Limit(Limit(x, a), b) → Limit(x, min(a, b)).
    struct MergeLimits;
    impl Rule for MergeLimits {
        fn name(&self) -> &'static str {
            "MergeLimits"
        }
        fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
            if let LogicalPlan::Limit { input, fetch } = plan
                && let LogicalPlan::Limit {
                    input: inner,
                    fetch: inner_fetch,
                } = input.as_ref()
            {
                return Ok(Some(inner.as_ref().clone().limit(*fetch.min(inner_fetch))));
            }
            Ok(None)
        }
    }

    /// Limit(n) → Limit(n + 1) for n < 100: fires 100 times.
    struct GrowLimit;
    impl Rule for GrowLimit {
        fn name(&self) -> &'static str {
            "GrowLimit"
        }
        fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
            match plan {
                LogicalPlan::Limit { input, fetch } if *fetch < 100 => {
                    Ok(Some(input.as_ref().clone().limit(fetch + 1)))
                }
                _ => Ok(None),
            }
        }
    }

    /// Filter(x) → Filter(NOT x) forever.
    struct Flip;
    impl Rule for Flip {
        fn name(&self) -> &'static str {
            "Flip"
        }
        fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
            match plan {
                LogicalPlan::Filter { input, predicate } => Ok(Some(
                    input
                        .as_ref()
                        .clone()
                        .filter(Expr::negate(predicate.clone())),
                )),
                _ => Ok(None),
            }
        }
    }

    /// Wraps every Scan in a Project that drops its last column: breaks the plan's columns.
    struct DropColumn;
    impl Rule for DropColumn {
        fn name(&self) -> &'static str {
            "DropColumn"
        }
        fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
            match plan {
                LogicalPlan::Scan { .. } => Ok(Some(
                    plan.clone().project(vec![Expr::col(0)], vec!["a".into()]),
                )),
                _ => Ok(None),
            }
        }
    }

    fn planner(phases: Vec<Phase>) -> HepPlanner {
        HepPlanner::new(HepProgram { phases })
    }

    #[test]
    fn a_phase_runs_until_nothing_changes() {
        let plan = scan().limit(7).limit(3).limit(5).limit(9);
        let result = planner(vec![Phase::new("merge", vec![Box::new(MergeLimits)])])
            .optimize(&plan)
            .unwrap();
        assert_eq!(result.plan, scan().limit(3));
        assert_eq!(result.fired.len(), 3);
        assert_eq!(result.summary(), "merge: MergeLimits x3");
    }

    #[test]
    fn rules_reach_nodes_below_other_nodes() {
        let plan = scan()
            .limit(4)
            .limit(2)
            .filter(Expr::lit(true))
            .sort(vec![])
            .limit(8)
            .limit(6);
        let result = planner(vec![Phase::new("merge", vec![Box::new(MergeLimits)])])
            .optimize(&plan)
            .unwrap();
        assert_eq!(
            result.plan,
            scan()
                .limit(2)
                .filter(Expr::lit(true))
                .sort(vec![])
                .limit(6)
        );
    }

    #[test]
    fn phases_run_in_order() {
        // GrowLimit runs first, so MergeLimits sees Limit(100) over Limit(100).
        let plan = scan().limit(1).limit(50);
        let result = planner(vec![
            Phase::new("grow", vec![Box::new(GrowLimit)]),
            Phase::new("merge", vec![Box::new(MergeLimits)]),
        ])
        .optimize(&plan)
        .unwrap();
        assert_eq!(result.plan, scan().limit(100));
        assert_eq!(
            result.summary(),
            "grow: GrowLimit x149\nmerge: MergeLimits x1"
        );
    }

    #[test]
    fn rules_that_never_finish_hit_the_limit() {
        let plan = scan().filter(Expr::lit(true));
        let err = planner(vec![Phase::new("flip", vec![Box::new(Flip)])])
            .with_max_rewrites(50)
            .optimize(&plan)
            .unwrap_err();
        assert!(
            err.to_string().contains("did not finish after 50 rewrites"),
            "{err}"
        );
    }

    #[test]
    fn a_rule_that_changes_the_columns_is_caught() {
        let err = planner(vec![Phase::new("broken", vec![Box::new(DropColumn)])])
            .optimize(&scan())
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("rule DropColumn changed the output columns"),
            "{err}"
        );
    }

    #[test]
    fn an_empty_program_returns_the_plan_unchanged() {
        let plan = scan().limit(3);
        let result = planner(vec![]).optimize(&plan).unwrap();
        assert_eq!(result.plan, plan);
        assert!(result.fired.is_empty());
        assert_eq!(result.summary(), "");
    }
}
