//! Cuts a physical plan into stages at every Exchange.
//!
//! The subtree below an Exchange becomes a stage of its own, and the Exchange is replaced
//! by a `StageInput` leaf that reads that stage's gathered output. Stages are returned
//! children first, so running them in order means every input is ready when it is read.
//! The last stage is the root of the query.

use common::{AggregateMode, Distribution, Expr, PhysicalPlan};

use crate::error::{CoordinatorError, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct Stage {
    pub id: usize,
    pub plan: PhysicalPlan,
    /// The stages whose output this one reads.
    pub inputs: Vec<usize>,
    pub parallelism: Parallelism,
    /// How this stage's output is delivered to its parent.
    pub output: Distribution,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Parallelism {
    /// One task reads all of its input.
    Single,
    /// One task per partition of `table`, read by the stage's only Scan. The outputs of
    /// all tasks together are the stage's output.
    PerPartition { table: String },
    /// One task per hash bucket.
    PerBucket,
}

pub fn fragment(plan: &PhysicalPlan) -> Result<Vec<Stage>> {
    plan.schema()?;
    let mut stages = Vec::new();
    let root = cut(plan, &mut stages)?;
    push_stage(root, true, Distribution::Singleton, &mut stages)?;
    Ok(stages)
}

/// Replaces every Exchange below `plan` by a `StageInput`, adding the stages it cuts off.
fn cut(plan: &PhysicalPlan, stages: &mut Vec<Stage>) -> Result<PhysicalPlan> {
    if let PhysicalPlan::Exchange {
        input,
        distribution,
    } = plan
    {
        if matches!(distribution, Distribution::Any)
            || matches!(distribution, Distribution::Hash(keys) if keys.is_empty())
        {
            return Err(CoordinatorError::Unsupported(format!(
                "Exchange with distribution {distribution}"
            )));
        }
        let below = cut(input, stages)?;
        let schema = below.schema()?;
        let stage = push_stage(below, false, distribution.clone(), stages)?;
        return Ok(PhysicalPlan::StageInput { stage, schema });
    }
    let inputs = plan
        .inputs()
        .into_iter()
        .map(|input| cut(input, stages))
        .collect::<Result<Vec<_>>>()?;
    Ok(with_inputs(plan, inputs))
}

fn push_stage(
    plan: PhysicalPlan,
    is_root: bool,
    output: Distribution,
    stages: &mut Vec<Stage>,
) -> Result<usize> {
    let mut tables = Vec::new();
    let mut inputs = Vec::new();
    visit(&plan, &mut |node| match node {
        PhysicalPlan::Scan { table, .. } => tables.push(table.clone()),
        PhysicalPlan::StageInput { stage, .. } => inputs.push(*stage),
        _ => {}
    });
    // The root runs once and reads everything, so that its output is the query result. A
    // stage below an Exchange can split its work by partition only if it has one Scan:
    // partition i of one input does not join with partition i of another, even of the
    // same table.
    let has_hash = inputs
        .iter()
        .any(|&id| matches!(stages[id].output, Distribution::Hash(_)));
    if !is_root && has_hash && !tables.is_empty() {
        return Err(CoordinatorError::Unsupported(
            "a bucketed stage that also scans a table".into(),
        ));
    }
    if !is_root
        && !tables.is_empty()
        && inputs
            .iter()
            .any(|&id| stages[id].output != Distribution::Broadcast)
    {
        return Err(CoordinatorError::Unsupported(
            "a partitioned scan stage with a non-broadcast input".into(),
        ));
    }
    if !is_root
        && has_hash
        && inputs
            .iter()
            .any(|&id| stages[id].output == Distribution::Singleton)
    {
        return Err(CoordinatorError::Unsupported(
            "a bucketed stage with a singleton input".into(),
        ));
    }
    let parallelism = match tables.as_slice() {
        [] if !is_root && has_hash => Parallelism::PerBucket,
        [table] if !is_root => Parallelism::PerPartition {
            table: table.clone(),
        },
        [_, _, ..] if !is_root => {
            return Err(CoordinatorError::Unsupported(format!(
                "a stage that scans several tables ({}) below an Exchange",
                tables.join(", ")
            )));
        }
        _ => Parallelism::Single,
    };
    if parallelism == Parallelism::PerBucket
        && !matches!(
            bucket_distribution(&plan, stages)?,
            Distribution::Hash(_) | Distribution::Any
        )
    {
        return Err(CoordinatorError::Unsupported(
            "a bucketed stage without partitioned output".into(),
        ));
    }
    let id = stages.len();
    stages.push(Stage {
        id,
        plan,
        inputs,
        parallelism,
        output,
    });
    Ok(id)
}

fn bucket_distribution(plan: &PhysicalPlan, stages: &[Stage]) -> Result<Distribution> {
    let unsupported = || CoordinatorError::Unsupported("unsafe bucketed stage".into());
    match plan {
        PhysicalPlan::StageInput { stage, .. } => Ok(stages[*stage].output.clone()),
        // Keeping some of a bucket's rows (a TopN or Limit before the rows are gathered)
        // leaves them where they were.
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Limit { input, .. } => bucket_distribution(input, stages),
        PhysicalPlan::Project { input, exprs, .. } => match bucket_distribution(input, stages)? {
            Distribution::Hash(keys) => {
                let projected = keys
                    .iter()
                    .map(|key| {
                        exprs
                            .iter()
                            .position(|expr| *expr == Expr::InputRef(*key))
                            .ok_or_else(unsupported)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Distribution::Hash(projected))
            }
            distribution => Ok(distribution),
        },
        PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            ..
        } => {
            let left_dist = bucket_distribution(left, stages)?;
            let right_dist = bucket_distribution(right, stages)?;
            match (left_dist, right_dist) {
                (Distribution::Hash(l), Distribution::Hash(r))
                    if l == *left_keys && r == *right_keys && !l.is_empty() =>
                {
                    let left_schema = left.schema()?;
                    let right_schema = right.schema()?;
                    if l.iter().zip(&r).any(|(&a, &b)| {
                        left_schema.fields()[a].data_type != right_schema.fields()[b].data_type
                    }) {
                        return Err(unsupported());
                    }
                    Ok(Distribution::Hash(l))
                }
                (Distribution::Hash(keys), Distribution::Broadcast) => Ok(Distribution::Hash(keys)),
                (Distribution::Broadcast, Distribution::Hash(keys)) => {
                    let offset = left.schema()?.len();
                    Ok(Distribution::Hash(
                        keys.into_iter().map(|key| key + offset).collect(),
                    ))
                }
                (Distribution::Broadcast, Distribution::Broadcast) => Ok(Distribution::Broadcast),
                _ => Err(unsupported()),
            }
        }
        // Merging partial results is correct whatever the input partitioning; the output
        // is not partitioned by anything useful, and an Exchange above must follow.
        PhysicalPlan::HashAggregate {
            input,
            mode: AggregateMode::Partial,
            ..
        } => match bucket_distribution(input, stages)? {
            Distribution::Hash(_) | Distribution::Any => Ok(Distribution::Any),
            _ => Err(unsupported()),
        },
        PhysicalPlan::HashAggregate {
            input, group_by, ..
        } => match bucket_distribution(input, stages)? {
            Distribution::Hash(keys) => {
                let grouped = keys
                    .iter()
                    .map(|key| {
                        group_by
                            .iter()
                            .position(|group| group == key)
                            .ok_or_else(unsupported)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Distribution::Hash(grouped))
            }
            _ => Err(unsupported()),
        },
        _ => Err(unsupported()),
    }
}

fn visit(plan: &PhysicalPlan, f: &mut impl FnMut(&PhysicalPlan)) {
    f(plan);
    for input in plan.inputs() {
        visit(input, f);
    }
}

/// A copy of `plan` with new inputs, in the order of [`PhysicalPlan::inputs`].
fn with_inputs(plan: &PhysicalPlan, inputs: Vec<PhysicalPlan>) -> PhysicalPlan {
    let mut inputs = inputs.into_iter().map(Box::new);
    let mut next = || inputs.next().expect("one input per child");
    let mut plan = plan.clone();
    match &mut plan {
        PhysicalPlan::Scan { .. } | PhysicalPlan::StageInput { .. } => {}
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::HashAggregate { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Exchange { input, .. } => *input = next(),
        PhysicalPlan::HashJoin { left, right, .. } => {
            *left = next();
            *right = next();
        }
    }
    plan
}

#[cfg(test)]
mod tests {
    use common::{DataType, Expr, Field, Schema};

    use super::*;

    fn scan(table: &str) -> PhysicalPlan {
        PhysicalPlan::Scan {
            table: table.into(),
            schema: Schema::new(vec![Field::new("x", DataType::Int64)]),
        }
    }

    fn exchange(input: PhysicalPlan, distribution: Distribution) -> PhysicalPlan {
        PhysicalPlan::Exchange {
            input: Box::new(input),
            distribution,
        }
    }

    fn limit(input: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::Limit {
            input: Box::new(input),
            fetch: 1,
        }
    }

    #[test]
    fn a_plan_without_exchanges_is_one_stage() {
        let stages = fragment(&limit(scan("t"))).unwrap();
        assert_eq!(stages.len(), 1);
        assert_eq!(stages[0].plan, limit(scan("t")));
        assert_eq!(stages[0].parallelism, Parallelism::Single);
    }

    #[test]
    fn an_exchange_cuts_off_a_stage_per_partition() {
        let filter = PhysicalPlan::Filter {
            input: Box::new(scan("t")),
            predicate: Expr::lit(true),
        };
        let plan = limit(exchange(filter.clone(), Distribution::Singleton));
        let stages = fragment(&plan).unwrap();
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].plan, filter);
        assert_eq!(
            stages[0].parallelism,
            Parallelism::PerPartition { table: "t".into() }
        );
        assert_eq!(
            stages[1].plan.explain(),
            "Limit(fetch=[1])\n  StageInput(stage=[0])\n"
        );
        assert_eq!(stages[1].inputs, [0]);
        assert_eq!(stages[1].plan.schema().unwrap(), plan.schema().unwrap());
    }

    #[test]
    fn nested_exchanges_give_stages_children_first() {
        let middle = limit(exchange(scan("t"), Distribution::Singleton));
        let plan = limit(exchange(middle, Distribution::Singleton));
        let stages = fragment(&plan).unwrap();
        let inputs: Vec<_> = stages.iter().map(|s| s.inputs.clone()).collect();
        assert_eq!(inputs, [vec![], vec![0], vec![1]]);
    }

    #[test]
    fn unsupported_exchanges_and_stages_are_rejected() {
        let any = exchange(scan("t"), Distribution::Any);
        assert!(fragment(&limit(any)).is_err());
        let join = PhysicalPlan::HashJoin {
            left: Box::new(scan("a")),
            right: Box::new(scan("b")),
            left_keys: vec![0],
            right_keys: vec![0],
            filter: None,
        };
        assert!(fragment(&limit(exchange(join.clone(), Distribution::Singleton))).is_err());
        // At the root, a join over two tables is fine: it reads all of both.
        assert_eq!(fragment(&join).unwrap().len(), 1);
    }

    #[test]
    fn bucketed_join_and_aggregate_require_compatible_keys() {
        let scan_two = || PhysicalPlan::Scan {
            table: "t".into(),
            schema: Schema::new(vec![
                Field::new("x", DataType::Int64),
                Field::new("y", DataType::Int64),
            ]),
        };
        let shuffled = |key| exchange(scan_two(), Distribution::Hash(vec![key]));
        let join = PhysicalPlan::HashJoin {
            left: Box::new(shuffled(0)),
            right: Box::new(shuffled(1)),
            left_keys: vec![0],
            right_keys: vec![0],
            filter: None,
        };
        assert!(fragment(&exchange(join, Distribution::Singleton)).is_err());
        let aggregate = PhysicalPlan::HashAggregate {
            input: Box::new(shuffled(0)),
            group_by: vec![1],
            aggs: vec![],
            mode: common::AggregateMode::Single,
        };
        assert!(fragment(&exchange(aggregate, Distribution::Singleton)).is_err());
    }
}
