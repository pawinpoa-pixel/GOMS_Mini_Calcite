//! PostgreSQL parity tests. Set MINICALCITE_TEST_POSTGRES_URL to a disposable TPC-H database.

use adapters::{AdapterError, Catalog, Format};
use common::{
    AggregateCall, AggregateFunction, AggregateMode, BinaryOp, Expr, PhysicalPlan, SortKey,
};
use exec::{ExecContext, collect};
use tpch_tests::{compare, query_text, repo_root, run_sql};

#[test]
fn postgres_queries_match_parquet() {
    let Ok(connection) = std::env::var("MINICALCITE_TEST_POSTGRES_URL") else {
        eprintln!("skipping PostgreSQL parity: MINICALCITE_TEST_POSTGRES_URL is not set");
        return;
    };
    let data = repo_root().join("data").join("sf0.01");
    assert!(
        data.is_dir(),
        "TPC-H test data not found: {}",
        data.display()
    );
    let postgres = match Catalog::tpch_postgres(&connection) {
        Ok(catalog) => catalog,
        Err(AdapterError::Postgres(error)) if connection_unavailable(&error) => {
            eprintln!("skipping PostgreSQL parity: database is unreachable: {error}");
            return;
        }
        Err(error) => panic!("PostgreSQL catalog failed: {error}"),
    };
    let parquet = Catalog::tpch(data, Format::Parquet).unwrap();
    for query in ["q3", "q6"] {
        let sql = query_text(query);
        let (actual, schema) = run_sql(&sql, &postgres).unwrap();
        let (expected, parquet_schema) = run_sql(&sql, &parquet).unwrap();
        assert_eq!(schema, parquet_schema, "{query}");
        compare(&actual, &expected).unwrap_or_else(|error| panic!("{query}: {error}"));
    }

    fn connection_unavailable(error: &(dyn std::error::Error + 'static)) -> bool {
        let mut cause = Some(error);
        while let Some(error) = cause {
            if error.downcast_ref::<std::io::Error>().is_some_and(|io| {
                matches!(
                    io.kind(),
                    std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::NetworkUnreachable
                        | std::io::ErrorKind::HostUnreachable
                )
            }) {
                return true;
            }
            cause = error.source();
        }
        false
    }

    let source = postgres.get("nation").unwrap();
    let scan = PhysicalPlan::Scan {
        table: "nation".into(),
        schema: source.schema().clone(),
    };
    let filter = PhysicalPlan::Filter {
        input: Box::new(scan),
        predicate: Expr::binary(BinaryOp::NotEq, Expr::col(1), Expr::lit("not a nation")),
    };
    let project = PhysicalPlan::Project {
        input: Box::new(filter),
        exprs: vec![
            Expr::col(2),
            Expr::col(0),
            Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::lit("ALGERIA")),
        ],
        names: vec!["region".into(), "nation".into(), "is_algeria".into()],
    };
    let aggregate = PhysicalPlan::HashAggregate {
        input: Box::new(project),
        group_by: vec![0],
        aggs: vec![
            AggregateCall::new(AggregateFunction::Count, None, "count"),
            AggregateCall::new(AggregateFunction::Min, Some(1), "min_nation"),
            AggregateCall::new(AggregateFunction::Count, Some(2), "count_flag"),
        ],
        mode: AggregateMode::Single,
    };
    assert!(source.try_execute_plan(0, &aggregate).unwrap().is_some());
    let plan = PhysicalPlan::Sort {
        input: Box::new(aggregate),
        keys: vec![SortKey::asc(0)],
    };
    let actual = collect(&plan, &ExecContext::new(postgres)).unwrap();
    let expected = collect(&plan, &ExecContext::new(parquet)).unwrap();
    compare(&actual, &expected).unwrap();
}
