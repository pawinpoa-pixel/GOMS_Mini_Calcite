//! Runs a physical plan, bottom up.
//!
//! Every operator computes its whole output before its parent starts ("materialized"
//! execution). That is the simplest model, and it matches how the distributed engine runs
//! a plan stage by stage, with each stage's output kept in memory. The cost is memory:
//! each intermediate result is held in full, which is fine at the scale factors we use.

use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use common::PhysicalPlan;

use crate::context::ExecContext;
use crate::error::{ExecError, Result};
use crate::ops::aggregate::{self, AggregateSpec};
use crate::ops::join::{self, JoinSpec};
use crate::ops::{filter, limit, project, scan, sort};

/// Runs `plan` and returns its output batches. Batches may differ in size, and there may
/// be none at all if the result is empty.
pub fn execute(plan: &PhysicalPlan, ctx: &ExecContext) -> Result<Vec<RecordBatch>> {
    let schema = plan.schema()?.to_arrow();
    if let Some(batches) = try_source_plan(plan, ctx)? {
        return Ok(batches);
    }
    let run = |input: &PhysicalPlan| execute(input, ctx);
    Ok(match plan {
        PhysicalPlan::Scan { table, schema } => scan::scan(ctx, table, schema)?,
        PhysicalPlan::Filter { input, predicate } => filter::filter(run(input)?, predicate)?,
        PhysicalPlan::Project { input, exprs, .. } => {
            project::project(run(input)?, exprs, &schema)?
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            filter,
        } => {
            let spec = JoinSpec {
                left_keys,
                right_keys,
                filter: filter.as_ref(),
                schema: &schema,
            };
            let right_schema = right.schema()?.to_arrow();
            join::hash_join(run(left)?, run(right)?, &right_schema, &spec)?
        }
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggs,
            mode,
        } => {
            let spec = AggregateSpec {
                group_by,
                aggs,
                mode: *mode,
                input_schema: &input.schema()?,
                schema: &schema,
            };
            aggregate::hash_aggregate(run(input)?, &spec)?
        }
        PhysicalPlan::Sort { input, keys } => sort::sort(run(input)?, keys, &schema)?,
        PhysicalPlan::TopN { input, keys, fetch } => {
            sort::top_n(run(input)?, keys, *fetch, &schema)?
        }
        PhysicalPlan::Limit { input, fetch } => limit::limit(run(input)?, *fetch),
        // In a single process all rows are already in one place, so moving rows between
        // workers is a no-op. The distributed engine replaces Exchange with real transfers.
        PhysicalPlan::Exchange { input, .. } => run(input)?,
        PhysicalPlan::StageInput { stage, .. } => match ctx.stage_input(*stage) {
            Some(batches) => batches.to_vec(),
            None => return Err(ExecError::MissingStageInput(*stage)),
        },
    })
}

fn try_source_plan(plan: &PhysicalPlan, ctx: &ExecContext) -> Result<Option<Vec<RecordBatch>>> {
    fn scan(plan: &PhysicalPlan) -> Option<&str> {
        match plan {
            PhysicalPlan::Scan { table, .. } => Some(table),
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::HashAggregate { input, .. } => scan(input),
            _ => None,
        }
    }
    if matches!(plan, PhysicalPlan::Scan { .. }) {
        return Ok(None);
    }
    let Some(table) = scan(plan) else {
        return Ok(None);
    };
    let source = ctx.catalog().get(table)?;
    // A pushed aggregate must see the whole source partition. Other sources can opt in
    // only when they have one partition, so global aggregation remains correct.
    if source.partitions() != 1 {
        return Ok(None);
    }
    let partition = ctx.partition().unwrap_or(0);
    match source.try_execute_plan(partition, plan)? {
        Some(batches) => Ok(Some(batches.collect::<adapters::Result<Vec<_>>>()?)),
        None => Ok(None),
    }
}

/// Runs `plan` and returns its whole output as one batch, which has the plan's columns
/// even when there are no rows.
pub fn collect(plan: &PhysicalPlan, ctx: &ExecContext) -> Result<RecordBatch> {
    let schema = plan.schema()?.to_arrow();
    let batches = execute(plan, ctx)?;
    Ok(concat_batches(&schema, &batches)?)
}
