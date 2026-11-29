//! Cuts a physical plan into stages at every Exchange.
//!
//! The subtree below an Exchange becomes a stage of its own, and the Exchange is replaced
//! by a `StageInput` leaf that reads that stage's gathered output. Stages are returned
//! children first, so running them in order means every input is ready when it is read.
//! The last stage is the root of the query.

use common::{Distribution, PhysicalPlan};

use crate::error::{CoordinatorError, Result};

#[derive(Debug, Clone, PartialEq)]
pub struct Stage {
    pub id: usize,
    pub plan: PhysicalPlan,
    /// The stages whose output this one reads.
    pub inputs: Vec<usize>,
    pub parallelism: Parallelism,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Parallelism {
    /// One task reads all of its input.
    Single,
    /// One task per partition of `table`, read by the stage's only Scan. The outputs of
    /// all tasks together are the stage's output.
    PerPartition { table: String },
}

pub fn fragment(plan: &PhysicalPlan) -> Result<Vec<Stage>> {
    let mut stages = Vec::new();
    let root = cut(plan, &mut stages)?;
    push_stage(root, true, &mut stages)?;
    Ok(stages)
}

/// Replaces every Exchange below `plan` by a `StageInput`, adding the stages it cuts off.
fn cut(plan: &PhysicalPlan, stages: &mut Vec<Stage>) -> Result<PhysicalPlan> {
    if let PhysicalPlan::Exchange {
        input,
        distribution,
    } = plan
    {
        if *distribution != Distribution::Singleton {
            return Err(CoordinatorError::Unsupported(format!(
                "Exchange with distribution {distribution} (only gathering to one place, \
                 distribution singleton, is supported so far)"
            )));
        }
        let below = cut(input, stages)?;
        let schema = below.schema()?;
        let stage = push_stage(below, false, stages)?;
        return Ok(PhysicalPlan::StageInput { stage, schema });
    }
    let inputs = plan
        .inputs()
        .into_iter()
        .map(|input| cut(input, stages))
        .collect::<Result<Vec<_>>>()?;
    Ok(with_inputs(plan, inputs))
}

fn push_stage(plan: PhysicalPlan, is_root: bool, stages: &mut Vec<Stage>) -> Result<usize> {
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
    let parallelism = match tables.as_slice() {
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
    let id = stages.len();
    stages.push(Stage {
        id,
        plan,
        inputs,
        parallelism,
    });
    Ok(id)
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
        let hash = exchange(scan("t"), Distribution::Hash(vec![0]));
        assert!(fragment(&limit(hash)).is_err());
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
}
