use arrow::array::{Array, BooleanArray, Date32Array, Int64Array, StringArray};
use common::{
    AggregateCall, AggregateFunction, AggregateMode, BinaryOp, Expr, Field, PhysicalPlan,
};
use postgres::Client;

use super::*;

struct Fixture {
    client: Client,
    name: String,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Err(error) = self
            .client
            .batch_execute(&format!("DROP TABLE {}", quote(&self.name)))
        {
            eprintln!("failed to remove PostgreSQL test fixture: {error}");
        }
    }
}

#[test]
fn reads_nulls_dates_projection_and_quoted_identifiers() {
    let Ok(connection) = std::env::var("MINICALCITE_TEST_POSTGRES_URL") else {
        eprintln!("skipping PostgreSQL adapter test: MINICALCITE_TEST_POSTGRES_URL is not set");
        return;
    };
    let name = format!("minicalcite_test_{}_\"quoted", std::process::id());
    let mut client = match Client::connect(&connection, NoTls) {
        Ok(client) => client,
        Err(error) if connection_unavailable(&error) => {
            eprintln!("skipping PostgreSQL adapter test: database is unreachable: {error}");
            return;
        }
        Err(error) => panic!("PostgreSQL connection failed: {error}"),
    };
    client
        .batch_execute(&format!(
            "CREATE TABLE {} (id BIGINT, text_value TEXT, day DATE)",
            quote(&name)
        ))
        .unwrap();
    let mut fixture = Fixture { client, name };
    fixture
        .client
        .batch_execute(&format!(
            "INSERT INTO {} VALUES (1, 'one', DATE '1970-01-02'), (NULL, NULL, NULL)",
            quote(&fixture.name)
        ))
        .unwrap();
    let schema = Schema::new(vec![
        Field::qualified("fixture", "id", DataType::Int64),
        Field::qualified("fixture", "text_value", DataType::Utf8),
        Field::qualified("fixture", "day", DataType::Date32),
    ]);
    let table =
        PostgresTable::try_new("fixture", "public", &fixture.name, schema, &connection).unwrap();
    assert_eq!(table.convention(), Convention::Postgres);
    assert_eq!(table.statistics().row_count, 2);
    let batches = table
        .scan(0, None)
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    let batch = &batches[0];
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let strings = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let dates = batch
        .column(2)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(ids.value(0), 1);
    assert_eq!(strings.value(0), "one");
    assert_eq!(dates.value(0), 1);
    assert!(ids.is_null(1) && strings.is_null(1) && dates.is_null(1));
    let projected = table
        .scan(0, Some(&[2]))
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(projected[0].num_columns(), 1);
    assert_eq!(projected[0].num_rows(), 2);
    let empty = table
        .scan(0, Some(&[]))
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(empty[0].num_columns(), 0);
    assert_eq!(empty[0].num_rows(), 2);
    assert!(table.scan(1, None).is_err());
    assert!(table.scan(0, Some(&[1, 0])).is_err());
    let incorrect = Schema::new(vec![Field::qualified("fixture", "id", DataType::Utf8)]);
    assert!(
        PostgresTable::try_new("fixture", "public", &fixture.name, incorrect, &connection).is_err()
    );

    let scan = || PhysicalPlan::Scan {
        table: "fixture".into(),
        schema: table.schema().clone(),
    };
    let filter = |text| PhysicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::binary(BinaryOp::Eq, Expr::col(1), Expr::lit(text)),
    };
    let project = PhysicalPlan::Project {
        input: Box::new(filter("one")),
        exprs: vec![
            Expr::binary(BinaryOp::Gt, Expr::col(0), Expr::lit(0i64)),
            Expr::col(2),
        ],
        names: vec!["positive".into(), "day".into()],
    };
    let projected = table
        .try_execute_plan(0, &project)
        .unwrap()
        .expect("project and filter should be pushed")
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(projected[0].num_rows(), 1);
    assert!(
        projected[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(
        projected[0]
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(0),
        1
    );

    let injected = table
        .try_execute_plan(0, &filter("one' OR TRUE --"))
        .unwrap()
        .expect("filter should be pushed")
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert!(injected.is_empty());

    let aggregate = PhysicalPlan::HashAggregate {
        input: Box::new(scan()),
        group_by: vec![],
        aggs: vec![
            AggregateCall::new(AggregateFunction::Count, Some(0), "count_id"),
            AggregateCall::new(AggregateFunction::Count, None, "count_all"),
            AggregateCall::new(AggregateFunction::Max, Some(2), "max_day"),
        ],
        mode: AggregateMode::Single,
    };
    let batches = table
        .try_execute_plan(0, &aggregate)
        .unwrap()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(
        batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap()
            .value(0),
        1
    );
    let grouped = PhysicalPlan::HashAggregate {
        input: Box::new(scan()),
        group_by: vec![1],
        aggs: vec![AggregateCall::new(AggregateFunction::Count, None, "n")],
        mode: AggregateMode::Single,
    };
    let batches = table
        .try_execute_plan(0, &grouped)
        .unwrap()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(batches[0].num_rows(), 2);
    let groups = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(groups.null_count(), 1);
    let empty_aggregate = PhysicalPlan::HashAggregate {
        input: Box::new(filter("not present")),
        group_by: vec![],
        aggs: vec![
            AggregateCall::new(AggregateFunction::Count, None, "n"),
            AggregateCall::new(AggregateFunction::Max, Some(2), "max_day"),
        ],
        mode: AggregateMode::Single,
    };
    let batches = table
        .try_execute_plan(0, &empty_aggregate)
        .unwrap()
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    assert!(batches[0].column(1).is_null(0));
    let unsupported = PhysicalPlan::HashAggregate {
        input: Box::new(scan()),
        group_by: vec![],
        aggs: vec![AggregateCall::new(AggregateFunction::Sum, Some(0), "total")],
        mode: AggregateMode::Single,
    };
    assert!(table.try_execute_plan(0, &unsupported).unwrap().is_none());
    assert!(table.try_execute_plan(1, &project).is_err());
    let extreme_date = PhysicalPlan::Filter {
        input: Box::new(scan()),
        predicate: Expr::binary(
            BinaryOp::Gt,
            Expr::col(2),
            Expr::lit(common::ScalarValue::Date32(i32::MIN)),
        ),
    };
    assert!(table.try_execute_plan(0, &extreme_date).unwrap().is_none());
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
