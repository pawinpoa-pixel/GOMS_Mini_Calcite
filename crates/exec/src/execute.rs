//! Runs a physical plan, bottom up.
//!
//! Every operator computes its whole output before its parent starts ("materialized"
//! execution). That is the simplest model, and it matches how the distributed engine runs
//! a plan stage by stage, with each stage's output kept in memory. The cost is memory:
//! each intermediate result is held in full, which is fine at the scale factors we use.
//!
//! Two exceptions use the machine's cores and save memory:
//! - A Scan under Filters and Projects is a *pipeline*: each batch goes through every step
//!   as soon as it is read, so the unfiltered table is never held in full. Each partition
//!   of the table runs on its own thread.
//! - The two inputs of a join are computed at the same time, on two threads.
//!
//! Neither changes the output: batches come out in partition order, as before.

use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use common::{Expr, PhysicalPlan};

use crate::context::ExecContext;
use crate::error::{ExecError, Result};
use crate::ops::aggregate::{self, AggregateSpec};
use crate::ops::join::{self, JoinSpec};
use crate::ops::scan::TableScan;
use crate::ops::{filter, limit, project, sort};
use crate::parallel::{both, on_threads};

/// Runs `plan` and returns its output batches. Batches may differ in size, and there may
/// be none at all if the result is empty.
pub fn execute(plan: &PhysicalPlan, ctx: &ExecContext) -> Result<Vec<RecordBatch>> {
    ctx.deadline().check()?;
    let schema = plan.schema()?.to_arrow();
    if let Some(batches) = try_source_plan(plan, ctx)? {
        return Ok(batches);
    }
    if let Some(pipeline) = Pipeline::new(plan)? {
        return pipeline.run(ctx);
    }
    let run = |input: &PhysicalPlan| execute(input, ctx);
    Ok(match plan {
        PhysicalPlan::Scan { .. } => unreachable!("a Scan always runs as a pipeline"),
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
                max_rows: join::MAX_ROWS,
                deadline: ctx.deadline(),
            };
            let (left, right) = both(|| run(left), || run(right));
            join::hash_join(left?, right?, &spec)?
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

/// A Scan under Filters and Projects, run batch by batch.
struct Pipeline<'a> {
    table: &'a str,
    schema: &'a common::Schema,
    /// The steps in the order they apply, the one nearest the Scan first.
    steps: Vec<Step<'a>>,
}

enum Step<'a> {
    Filter(&'a Expr),
    Project(&'a [Expr], SchemaRef),
}

impl<'a> Pipeline<'a> {
    /// The pipeline `plan` consists of, or `None` if it is not one.
    fn new(plan: &'a PhysicalPlan) -> Result<Option<Self>> {
        let mut steps = Vec::new();
        let mut node = plan;
        loop {
            match node {
                PhysicalPlan::Scan { table, schema } => {
                    steps.reverse();
                    return Ok(Some(Pipeline {
                        table,
                        schema,
                        steps,
                    }));
                }
                PhysicalPlan::Filter { input, predicate } => {
                    steps.push(Step::Filter(predicate));
                    node = input;
                }
                PhysicalPlan::Project { input, exprs, .. } => {
                    steps.push(Step::Project(exprs, node.schema()?.to_arrow()));
                    node = input;
                }
                _ => return Ok(None),
            }
        }
    }

    /// Runs every partition the context asks for, each on its own thread.
    fn run(&self, ctx: &ExecContext) -> Result<Vec<RecordBatch>> {
        let scan = TableScan::new(ctx, self.table, self.schema)?;
        let run_partition = |partition: usize| -> Result<Vec<RecordBatch>> {
            let mut output = Vec::new();
            'batches: for batch in scan.read(partition)? {
                ctx.deadline().check()?;
                let mut batch = batch?;
                for step in &self.steps {
                    batch = match step {
                        Step::Filter(predicate) => filter::filter_batch(&batch, predicate)?,
                        Step::Project(exprs, schema) => {
                            project::project_batch(&batch, exprs, schema)?
                        }
                    };
                    if batch.num_rows() == 0 {
                        continue 'batches;
                    }
                }
                output.push(batch);
            }
            Ok(output)
        };
        let outputs = on_threads(scan.partitions(ctx), run_partition)?;
        Ok(outputs.into_iter().flatten().collect())
    }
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
