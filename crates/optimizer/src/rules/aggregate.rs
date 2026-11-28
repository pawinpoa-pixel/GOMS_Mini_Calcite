//! Rules for Aggregate nodes.

use common::index::{input_refs, remap};
use common::{AggregateCall, Expr, LogicalPlan, Result};

use crate::rule::Rule;

/// `Aggregate(Project(x))` where the Project only selects columns: the Aggregate reads
/// those columns of `x` directly. Skipped if the Project renames a grouping column, since
/// the Aggregate's output would then have a different name.
pub struct AggregateProjectMerge;

/// `Project(Aggregate)`: removes the aggregate calls that the Project does not use.
pub struct AggregateRemoveUnused;

impl Rule for AggregateProjectMerge {
    fn name(&self) -> &'static str {
        "AggregateProjectMerge"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Aggregate {
            input,
            group_by,
            aggs,
        } = plan
        else {
            return Ok(None);
        };
        let LogicalPlan::Project {
            input: below,
            exprs,
            names,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let Some(columns) = exprs
            .iter()
            .map(|e| match e {
                Expr::InputRef(i) => Some(*i),
                _ => None,
            })
            .collect::<Option<Vec<usize>>>()
        else {
            return Ok(None);
        };
        let below_schema = below.schema()?;
        let keeps_names = group_by
            .iter()
            .all(|&g| names[g].eq_ignore_ascii_case(&below_schema.fields()[columns[g]].name));
        if !keeps_names {
            return Ok(None);
        }
        let group_by = group_by.iter().map(|&g| columns[g]).collect();
        let aggs = aggs
            .iter()
            .map(|a| AggregateCall {
                arg: a.arg.map(|i| columns[i]),
                ..a.clone()
            })
            .collect();
        Ok(Some(below.as_ref().clone().aggregate(group_by, aggs)))
    }
}

impl Rule for AggregateRemoveUnused {
    fn name(&self) -> &'static str {
        "AggregateRemoveUnused"
    }

    fn apply(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::Project {
            input,
            exprs,
            names,
        } = plan
        else {
            return Ok(None);
        };
        let LogicalPlan::Aggregate {
            input: below,
            group_by,
            aggs,
        } = input.as_ref()
        else {
            return Ok(None);
        };
        let groups = group_by.len();
        let used: std::collections::BTreeSet<usize> = exprs.iter().flat_map(input_refs).collect();
        let kept: Vec<usize> = (0..aggs.len())
            .filter(|k| used.contains(&(groups + k)))
            .collect();
        if kept.len() == aggs.len() {
            return Ok(None);
        }
        // Group columns keep their positions; kept aggregates move up to fill the gaps.
        let mut mapping: Vec<Option<usize>> = (0..groups).map(Some).collect();
        mapping
            .extend((0..aggs.len()).map(|k| kept.iter().position(|&j| j == k).map(|p| groups + p)));
        let aggs = kept.iter().map(|&k| aggs[k].clone()).collect();
        let aggregate = below.as_ref().clone().aggregate(group_by.clone(), aggs);
        let exprs = exprs
            .iter()
            .map(|e| remap(e, &mapping))
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(aggregate.project(exprs, names.clone())))
    }
}
