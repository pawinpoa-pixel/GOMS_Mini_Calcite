//! Enumerate connected join subsets while preserving the original output column order.
//!
//! Only joins with ordinary, same-type equality keys enter the graph. Other operators
//! are leaves: changing the position of a residual expression could change errors.

use common::index::{input_refs, remap, shift};
use common::{Expr, LogicalPlan, PhysicalPlan, Result, Schema, TraitSet};

use super::{
    BestPlan, MAX_JOIN_INPUTS, Memo, best, join_has_only_keys, join_inputs, simple_equalities,
};
use crate::cost::estimate;
use crate::naive::split_join_condition;

const MAX_PARTITIONS: usize = 1024;

struct Leaf<'a> {
    plan: &'a LogicalPlan,
    columns: Vec<usize>,
}

struct Graph<'a> {
    schema: Schema,
    leaves: Vec<Leaf<'a>>,
    predicates: Vec<Expr>,
    owners: Vec<usize>,
}

impl<'a> Graph<'a> {
    fn new(plan: &'a LogicalPlan) -> Result<Self> {
        let schema = plan.schema()?;
        let mut graph = Self {
            owners: vec![0; schema.len()],
            schema,
            leaves: Vec::new(),
            predicates: Vec::new(),
        };
        graph.collect(plan, 0)?;
        Ok(graph)
    }

    fn collect(&mut self, plan: &'a LogicalPlan, offset: usize) -> Result<()> {
        if let LogicalPlan::Join {
            left,
            right,
            condition,
        } = plan
            && simple_equalities(condition)
            && join_has_only_keys(plan)?
        {
            self.collect(left, offset)?;
            self.collect(right, offset + left.schema()?.len())?;
            self.predicates.push(shift(condition, offset as isize)?);
            return Ok(());
        }
        let width = plan.schema()?.len();
        let owner = self.leaves.len();
        let columns: Vec<usize> = (offset..offset + width).collect();
        for &column in &columns {
            self.owners[column] = owner;
        }
        self.leaves.push(Leaf { plan, columns });
        Ok(())
    }

    fn columns(&self, mask: usize) -> Vec<usize> {
        self.leaves
            .iter()
            .enumerate()
            .filter(|(index, _)| mask & (1 << index) != 0)
            .flat_map(|(_, leaf)| leaf.columns.iter().copied())
            .collect()
    }

    /// Predicate conjuncts whose two sides cross this particular split.
    fn crossing(&self, left: usize, right: usize) -> Vec<Expr> {
        self.predicates
            .iter()
            .flat_map(Expr::conjuncts)
            .filter(|expr| {
                let refs: Vec<_> = input_refs(expr).into_iter().collect();
                if refs.len() != 2 {
                    return false;
                }
                let a = 1 << self.owners[refs[0]];
                let b = 1 << self.owners[refs[1]];
                (left & a != 0 && right & b != 0) || (left & b != 0 && right & a != 0)
            })
            .cloned()
            .collect()
    }
}

pub(super) fn search(
    logical: &LogicalPlan,
    rows: &impl Fn(&str) -> Result<u64>,
    memo: &mut Memo,
    required: &TraitSet,
    bound: f64,
) -> Result<Option<BestPlan>> {
    if !matches!(logical, LogicalPlan::Join { .. }) || join_inputs(logical) > MAX_JOIN_INPUTS {
        return Ok(None);
    }
    let graph = Graph::new(logical)?;
    let count = graph.leaves.len();
    if count < 3 {
        return Ok(None);
    }
    let full = (1 << count) - 1;
    let mut groups: Vec<Option<BestPlan>> = vec![None; full + 1];
    for (index, leaf) in graph.leaves.iter().enumerate() {
        groups[1 << index] = Some(best(leaf.plan, rows, memo, required)?);
    }
    let mut partitions = 0;
    for mask in 1..=full {
        if mask.count_ones() < 2 {
            continue;
        }
        let mut left = (mask - 1) & mask;
        while left != 0 {
            let right = mask ^ left;
            if let (Some(left_plan), Some(right_plan)) = (&groups[left], &groups[right]) {
                let predicates = graph.crossing(left, right);
                if !predicates.is_empty() {
                    partitions += 1;
                    if partitions > MAX_PARTITIONS {
                        break;
                    }
                    let limit = if mask == full {
                        bound.min(
                            groups[mask]
                                .as_ref()
                                .map_or(f64::INFINITY, |b| b.estimate.cost.total()),
                        )
                    } else {
                        groups[mask]
                            .as_ref()
                            .map_or(f64::INFINITY, |b| b.estimate.cost.total())
                    };
                    if left_plan.estimate.cost.total() + right_plan.estimate.cost.total() < limit {
                        let physical =
                            join(&graph, left, right, left_plan, right_plan, predicates)?;
                        let estimated = estimate(&physical, rows)?;
                        if estimated.cost.total() < limit {
                            groups[mask] = Some(BestPlan {
                                plan: physical,
                                estimate: estimated,
                            });
                        }
                    }
                }
            }
            left = (left - 1) & mask;
        }
        if partitions > MAX_PARTITIONS {
            break;
        }
    }
    Ok(groups[full].take())
}

fn join(
    graph: &Graph<'_>,
    left: usize,
    right: usize,
    left_plan: &BestPlan,
    right_plan: &BestPlan,
    predicates: Vec<Expr>,
) -> Result<PhysicalPlan> {
    let mut columns = graph.columns(left);
    columns.extend(graph.columns(right));
    let mut mapping = vec![None; graph.schema.len()];
    for (position, &column) in columns.iter().enumerate() {
        mapping[column] = Some(position);
    }
    let parts = predicates
        .iter()
        .map(|expr| remap(expr, &mapping))
        .collect::<Result<Vec<_>>>()?;
    let condition = Expr::conjunction(parts)
        .ok_or_else(|| common::CommonError::InvalidPlan("join graph has no condition".into()))?;
    let left_schema = left_plan.plan.schema()?;
    let right_schema = right_plan.plan.schema()?;
    let keys = split_join_condition(&condition, &left_schema, &right_schema);
    if keys.left_keys.is_empty() || keys.filter.is_some() {
        return Err(common::CommonError::InvalidPlan(
            "join graph contains an invalid key".into(),
        ));
    }
    let physical = PhysicalPlan::HashJoin {
        left: Box::new(left_plan.plan.clone()),
        right: Box::new(right_plan.plan.clone()),
        left_keys: keys.left_keys,
        right_keys: keys.right_keys,
        filter: None,
    };
    let expected = graph.columns(left | right);
    if columns == expected {
        return Ok(physical);
    }
    Ok(PhysicalPlan::Project {
        input: Box::new(physical),
        exprs: expected
            .iter()
            .map(|&i| Expr::col(mapping[i].expect("selected column")))
            .collect(),
        names: expected
            .iter()
            .map(|&i| graph.schema.fields()[i].name.clone())
            .collect(),
    })
}
