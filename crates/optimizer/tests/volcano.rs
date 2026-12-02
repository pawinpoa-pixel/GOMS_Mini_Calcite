//! Plans the TPC-H queries with fixed statistics, so this test runs without data files.

use std::path::PathBuf;

use common::{CommonError, PhysicalPlan, Result};
use sql::{TpchSchemas, plan_sql};

fn rows(table: &str) -> Result<u64> {
    match table {
        "region" => Ok(5),
        "nation" => Ok(25),
        "supplier" => Ok(100),
        "customer" => Ok(1500),
        "part" => Ok(2000),
        "partsupp" => Ok(8000),
        "orders" => Ok(15000),
        "lineitem" => Ok(60175),
        _ => Err(CommonError::InvalidPlan(format!(
            "missing statistics for {table}"
        ))),
    }
}

fn check_build_sides(plan: &PhysicalPlan) {
    if let PhysicalPlan::HashJoin { left, right, .. } = plan {
        let left_rows = optimizer::cost::estimate(left, &rows).unwrap().rows;
        let right_rows = optimizer::cost::estimate(right, &rows).unwrap().rows;
        assert!(
            right_rows <= left_rows,
            "build side: {right_rows}, probe side: {left_rows}"
        );
    }
    for input in plan.inputs() {
        check_build_sides(input);
    }
}

#[test]
fn tpch_plans_and_costs() {
    let mut plans = Vec::new();
    for name in ["q1", "q3", "q5", "q6", "q10"] {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../queries")
            .join(format!("{name}.sql"));
        let sql = std::fs::read_to_string(path).unwrap();
        let statement = plan_sql(&sql, &TpchSchemas).unwrap();
        let logical = optimizer::optimize(statement.plan()).unwrap().plan;
        let baseline = optimizer::to_physical(&logical).unwrap();
        let baseline_cost = optimizer::cost::estimate(&baseline, &rows)
            .unwrap()
            .cost
            .total();
        let best = optimizer::volcano::plan(&logical, &rows).unwrap();
        assert!(best.estimate.cost.total() <= baseline_cost, "{name}");
        assert_eq!(best.plan.schema().unwrap(), logical.schema().unwrap());
        if name == "q3" {
            check_build_sides(&best.plan);
        }
        plans.push(format!(
            "## {name}\nEstimated cost: {:.2}\n{}",
            best.estimate.cost.total(),
            best.plan.explain()
        ));
    }
    insta::assert_snapshot!("tpch_plans_and_costs", plans.join("\n"));
}
