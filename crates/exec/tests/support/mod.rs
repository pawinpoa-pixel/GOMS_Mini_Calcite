//! Small in-memory tables and helpers shared by the executor tests.

#![allow(dead_code)]

use std::sync::Arc;

use adapters::{Catalog, MemTable};
use arrow::array::{ArrayRef, Date32Array, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use common::types::parse_date;
use common::{DataType, Field, PhysicalPlan, ScalarValue, Schema};
use exec::{ExecContext, collect, scalar::value_at};

/// `sales(id, region, price, day)` in two partitions:
///
/// | partition | id | region | price | day        |
/// |-----------|----|--------|-------|------------|
/// | 0         | 1  | EU     | 10.0  | 1994-01-01 |
/// | 0         | 2  | US     | 20.0  | 1994-02-01 |
/// | 0         | 3  | EU     | NULL  | 1994-03-01 |
/// | 1         | 4  | ASIA   | 5.0   | 1995-01-01 |
/// | 1         | 5  | US     | 15.0  | 1995-02-01 |
pub fn sales_schema() -> Schema {
    Schema::new(vec![
        Field::qualified("sales", "id", DataType::Int64),
        Field::qualified("sales", "region", DataType::Utf8),
        Field::qualified("sales", "price", DataType::Float64),
        Field::qualified("sales", "day", DataType::Date32),
    ])
}

fn sales_batch(
    ids: &[i64],
    regions: &[&str],
    prices: &[Option<f64>],
    days: &[&str],
) -> RecordBatch {
    let days: Vec<i32> = days.iter().map(|d| parse_date(d).unwrap()).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(regions.to_vec())),
        Arc::new(Float64Array::from(prices.to_vec())),
        Arc::new(Date32Array::from(days)),
    ];
    RecordBatch::try_new(sales_schema().to_arrow(), columns).unwrap()
}

pub fn sales() -> MemTable {
    MemTable::try_new(
        "sales",
        sales_schema(),
        vec![
            vec![sales_batch(
                &[1, 2, 3],
                &["EU", "US", "EU"],
                &[Some(10.0), Some(20.0), None],
                &["1994-01-01", "1994-02-01", "1994-03-01"],
            )],
            vec![sales_batch(
                &[4, 5],
                &["ASIA", "US"],
                &[Some(5.0), Some(15.0)],
                &["1995-01-01", "1995-02-01"],
            )],
        ],
    )
    .unwrap()
}

/// `regions(name, manager)`: EU → Ana, US → Bo, AF → Cy (no ASIA, and AF has no sales).
pub fn regions_schema() -> Schema {
    Schema::new(vec![
        Field::qualified("regions", "name", DataType::Utf8),
        Field::qualified("regions", "manager", DataType::Utf8),
    ])
}

pub fn regions() -> MemTable {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["EU", "US", "AF"])),
        Arc::new(StringArray::from(vec!["Ana", "Bo", "Cy"])),
    ];
    let batch = RecordBatch::try_new(regions_schema().to_arrow(), columns).unwrap();
    MemTable::try_new("regions", regions_schema(), vec![vec![batch]]).unwrap()
}

/// `numbers(n)` with the values `0..count` in a scrambled order, cut into batches of
/// `per_batch` rows that are dealt round-robin to three partitions.
pub fn numbers(count: i64, per_batch: usize) -> MemTable {
    let schema = Schema::new(vec![Field::qualified("numbers", "n", DataType::Int64)]);
    let values: Vec<i64> = (0..count).map(|i| (i * 7919) % count).collect();
    let mut partitions = vec![Vec::new(), Vec::new(), Vec::new()];
    for (i, chunk) in values.chunks(per_batch).enumerate() {
        let column: ArrayRef = Arc::new(Int64Array::from(chunk.to_vec()));
        let batch = RecordBatch::try_new(schema.to_arrow(), vec![column]).unwrap();
        partitions[i % 3].push(batch);
    }
    MemTable::try_new("numbers", schema, partitions).unwrap()
}

pub fn context() -> ExecContext {
    let mut catalog = Catalog::new();
    catalog.register(Arc::new(sales()));
    catalog.register(Arc::new(regions()));
    catalog.register(Arc::new(numbers(1000, 64)));
    ExecContext::new(catalog)
}

pub fn scan(table: &str, schema: Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        table: table.into(),
        schema,
    }
}

pub fn sales_scan() -> PhysicalPlan {
    scan("sales", sales_schema())
}

pub fn regions_scan() -> PhysicalPlan {
    scan("regions", regions_schema())
}

/// Runs `plan` and returns its rows.
pub fn rows_with(plan: &PhysicalPlan, ctx: &ExecContext) -> Vec<Vec<ScalarValue>> {
    let batch = collect(plan, ctx).unwrap_or_else(|e| panic!("{e}"));
    (0..batch.num_rows())
        .map(|r| {
            batch
                .columns()
                .iter()
                .map(|c| value_at(c, r).unwrap())
                .collect()
        })
        .collect()
}

pub fn rows(plan: &PhysicalPlan) -> Vec<Vec<ScalarValue>> {
    rows_with(plan, &context())
}

pub fn int(v: i64) -> ScalarValue {
    ScalarValue::Int64(v)
}

pub fn float(v: f64) -> ScalarValue {
    ScalarValue::Float64(v)
}

pub fn text(v: &str) -> ScalarValue {
    ScalarValue::Utf8(v.into())
}

pub fn date(v: &str) -> ScalarValue {
    ScalarValue::Date32(parse_date(v).unwrap())
}

pub const NULL: ScalarValue = ScalarValue::Null;

pub fn boxed(plan: PhysicalPlan) -> Box<PhysicalPlan> {
    Box::new(plan)
}
