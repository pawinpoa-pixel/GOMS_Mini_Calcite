//! Fallback distributed plans for aggregates and equijoins, hand-written.
//!
//! The Volcano planner places Exchanges by cost (`optimizer::volcano::plan_distributed`);
//! this rewrite is used only when its plan cannot be cut into stages. An aggregate over
//! one table, such as TPC-H Q6, becomes
//!
//! ```text
//! HashAggregate(mode=[final])         one task: merges the partial results
//!   Exchange(distribution=[singleton])
//!     HashAggregate(mode=[partial])   one task per partition of the table
//!       ...
//! ```
//!
//! Equijoins without residual filters shuffle both inputs by their join keys, then gather
//! the joined rows for the parent. More advanced exchange placement belongs in stage 9.

use common::{AggregateCall, AggregateFunction, AggregateMode, Distribution, PhysicalPlan};

/// Splits the topmost aggregate of `plan` if it can run per partition: it reads one table
/// through Filters and Projects only, and has no AVG (which cannot be merged directly).
pub fn distribute(plan: &PhysicalPlan) -> PhysicalPlan {
    match plan {
        PhysicalPlan::HashAggregate {
            input,
            group_by,
            aggs,
            mode: AggregateMode::Single,
        } if is_scan_pipeline(input) && aggs.iter().all(|a| a.func != AggregateFunction::Avg) => {
            split(input, group_by, aggs)
        }
        PhysicalPlan::HashJoin {
            left,
            right,
            left_keys,
            right_keys,
            filter: None,
        } if !left_keys.is_empty() && left_keys.len() == right_keys.len() => {
            let join = PhysicalPlan::HashJoin {
                left: Box::new(exchange(
                    distribute(left),
                    Distribution::Hash(left_keys.clone()),
                )),
                right: Box::new(exchange(
                    distribute(right),
                    Distribution::Hash(right_keys.clone()),
                )),
                left_keys: left_keys.clone(),
                right_keys: right_keys.clone(),
                filter: None,
            };
            exchange(join, Distribution::Singleton)
        }
        // Look through the operators that usually sit above an aggregate.
        PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::HashAggregate { input, .. }
        | PhysicalPlan::Limit { input, .. } => {
            let mut plan = plan.clone();
            let distributed = distribute(input);
            set_input(&mut plan, distributed);
            plan
        }
        _ => plan.clone(),
    }
}

fn exchange(input: PhysicalPlan, distribution: Distribution) -> PhysicalPlan {
    PhysicalPlan::Exchange {
        input: Box::new(input),
        distribution,
    }
}

fn split(input: &PhysicalPlan, group_by: &[usize], aggs: &[AggregateCall]) -> PhysicalPlan {
    let partial = PhysicalPlan::HashAggregate {
        input: Box::new(input.clone()),
        group_by: group_by.to_vec(),
        aggs: aggs.to_vec(),
        mode: AggregateMode::Partial,
    };
    // The partial output is the group columns, then one column per aggregate; the final
    // aggregate groups by the former and merges each of the latter.
    let groups = group_by.len();
    let final_aggs = aggs
        .iter()
        .enumerate()
        .map(|(i, call)| AggregateCall::new(call.func, Some(groups + i), call.name.clone()))
        .collect();
    PhysicalPlan::HashAggregate {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(partial),
            distribution: Distribution::Singleton,
        }),
        group_by: (0..groups).collect(),
        aggs: final_aggs,
        mode: AggregateMode::Final,
    }
}

fn is_scan_pipeline(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { .. } => true,
        PhysicalPlan::Filter { input, .. } | PhysicalPlan::Project { input, .. } => {
            is_scan_pipeline(input)
        }
        _ => false,
    }
}

fn set_input(plan: &mut PhysicalPlan, new_input: PhysicalPlan) {
    if let PhysicalPlan::Project { input, .. }
    | PhysicalPlan::Filter { input, .. }
    | PhysicalPlan::Sort { input, .. }
    | PhysicalPlan::TopN { input, .. }
    | PhysicalPlan::HashAggregate { input, .. }
    | PhysicalPlan::Limit { input, .. } = plan
    {
        **input = new_input;
    }
}

#[cfg(test)]
mod tests {
    use sql::{TpchSchemas, plan_sql};

    use super::*;

    fn physical(sql: &str) -> PhysicalPlan {
        let logical = plan_sql(sql, &TpchSchemas).unwrap();
        let optimized = optimizer::optimize(logical.plan()).unwrap();
        optimizer::to_physical(&optimized.plan).unwrap()
    }

    #[test]
    fn splits_q6() {
        let text =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../queries/q6.sql"))
                .unwrap();
        let plan = physical(&text);
        let distributed = distribute(&plan);
        assert_eq!(distributed.schema().unwrap(), plan.schema().unwrap());
        let lines: Vec<String> = distributed
            .explain()
            .lines()
            .take(3)
            .map(|l| l.trim().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "HashAggregate(mode=[final], group=[], revenue=[SUM($0)])",
                "Exchange(distribution=[singleton])",
                "HashAggregate(mode=[partial], group=[], revenue=[SUM($0)])",
            ]
        );
    }

    #[test]
    fn splits_a_grouped_aggregate_below_a_sort() {
        let plan = physical(
            "SELECT l_returnflag, count(*) AS n, max(l_tax) AS t FROM lineitem \
             GROUP BY l_returnflag ORDER BY l_returnflag",
        );
        let distributed = distribute(&plan);
        assert_eq!(distributed.schema().unwrap(), plan.schema().unwrap());
        assert!(
            distributed
                .explain()
                .contains("HashAggregate(mode=[final], group=[$0], n=[COUNT($1)], t=[MAX($2)])")
        );
    }

    #[test]
    fn leaves_other_plans_alone() {
        for sql in [
            "SELECT avg(l_tax) AS a FROM lineitem",
            "SELECT l_tax FROM lineitem LIMIT 3",
        ] {
            let plan = physical(sql);
            assert_eq!(distribute(&plan), plan, "{sql}");
        }
    }

    #[test]
    fn equijoins_get_hash_shuffles_and_a_gather() {
        let plan =
            physical("SELECT count(*) AS n FROM nation JOIN region ON n_regionkey = r_regionkey");
        let distributed = distribute(&plan);
        assert_eq!(distributed.schema().unwrap(), plan.schema().unwrap());
        let explain = distributed.explain();
        assert_eq!(explain.matches("Exchange(distribution=[hash").count(), 2);
        assert!(explain.contains("Exchange(distribution=[singleton])"));
    }
}
