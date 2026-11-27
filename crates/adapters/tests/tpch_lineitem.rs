//! Reads the generated TPC-H data (sf 0.01) through the catalog, in both formats.
//!
//! These tests need `data/sf0.01`, created by `scripts/gen_tpch.sh 0.01`. The data is not
//! in git, so when it is missing (as in CI) each test prints a note and passes.

use std::path::PathBuf;
use std::sync::Arc;

use adapters::{Catalog, Format, Statistics, TableSource, tpch};
use arrow::array::{Array, Date32Array, Float64Array, StringArray};
use common::Convention;

/// Row count of `lineitem` at sf 0.01, as reported by DuckDB.
const LINEITEM_ROWS: u64 = 60_175;

fn data_dir() -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/sf0.01");
    if dir.is_dir() {
        Some(dir)
    } else {
        eprintln!(
            "skipping: {} not found; run scripts/gen_tpch.sh 0.01",
            dir.display()
        );
        None
    }
}

fn lineitem(format: Format) -> Option<Arc<dyn TableSource>> {
    let catalog = Catalog::tpch(data_dir()?, format).expect("load TPC-H catalog");
    Some(catalog.get("lineitem").unwrap())
}

/// Rows in one partition, counted by actually reading it.
fn rows_in(table: &dyn TableSource, partition: usize) -> u64 {
    table
        .scan(partition, None)
        .unwrap()
        .map(|batch| batch.unwrap().num_rows() as u64)
        .sum()
}

/// Simple totals over three columns of every partition, to compare the two formats:
/// the sum of `l_quantity` (whole numbers, so the float sum is exact in any order), the sum
/// of `l_shipdate` as days, and the total length of `l_comment`.
fn checksums(table: &dyn TableSource) -> (f64, i64, usize) {
    // l_quantity = 4, l_shipdate = 10, l_comment = 15
    let projection = [4, 10, 15];
    let (mut quantity, mut days, mut comment_len) = (0.0, 0i64, 0usize);
    for partition in 0..table.partitions() {
        for batch in table.scan(partition, Some(&projection)).unwrap() {
            let batch = batch.unwrap();
            let q = batch.column(0).as_any().downcast_ref::<Float64Array>();
            let d = batch.column(1).as_any().downcast_ref::<Date32Array>();
            let c = batch.column(2).as_any().downcast_ref::<StringArray>();
            let (q, d, c) = (q.unwrap(), d.unwrap(), c.unwrap());
            assert_eq!(q.null_count() + d.null_count() + c.null_count(), 0);
            quantity += q.values().iter().sum::<f64>();
            days += d.values().iter().map(|&v| i64::from(v)).sum::<i64>();
            comment_len += (0..c.len()).map(|i| c.value(i).len()).sum::<usize>();
        }
    }
    (quantity, days, comment_len)
}

#[test]
fn lineitem_from_csv() {
    let Some(table) = lineitem(Format::Csv) else {
        return;
    };
    assert_eq!(table.schema(), &tpch::schema("lineitem").unwrap());
    assert_eq!(
        table.statistics(),
        Statistics {
            row_count: LINEITEM_ROWS
        }
    );
    assert_eq!(table.convention(), Convention::Csv);
    assert_eq!(table.partitions(), 1);
    assert_eq!(rows_in(table.as_ref(), 0), LINEITEM_ROWS);
}

#[test]
fn lineitem_from_parquet() {
    let Some(table) = lineitem(Format::Parquet) else {
        return;
    };
    assert_eq!(table.schema(), &tpch::schema("lineitem").unwrap());
    assert_eq!(
        table.statistics(),
        Statistics {
            row_count: LINEITEM_ROWS
        }
    );
    assert_eq!(table.convention(), Convention::Worker);
    assert_eq!(table.partitions(), 3);
    let per_partition: Vec<u64> = (0..3).map(|p| rows_in(table.as_ref(), p)).collect();
    assert_eq!(per_partition, [20_059, 20_058, 20_058]);
}

#[test]
fn both_formats_hold_the_same_data() {
    let (Some(csv), Some(parquet)) = (lineitem(Format::Csv), lineitem(Format::Parquet)) else {
        return;
    };
    let (quantity, days, comment_len) = checksums(csv.as_ref());
    assert_eq!((quantity, days, comment_len), checksums(parquet.as_ref()));
    // Sanity check against DuckDB: SELECT sum(l_quantity) FROM lineitem  =>  1536127
    assert_eq!(quantity, 1_536_127.0);
}

#[test]
fn every_table_loads_in_both_formats_with_equal_row_counts() {
    let Some(dir) = data_dir() else {
        return;
    };
    // Loading the Parquet catalog also checks every file's schema against tpch::schema.
    let csv = Catalog::tpch(&dir, Format::Csv).unwrap();
    let parquet = Catalog::tpch(&dir, Format::Parquet).unwrap();
    assert_eq!(csv.table_names().len(), 8);
    for table in tpch::TABLES {
        let (c, p) = (csv.get(table).unwrap(), parquet.get(table).unwrap());
        assert_eq!(c.schema(), p.schema(), "{table}");
        assert_eq!(c.statistics(), p.statistics(), "{table}");
    }
    assert_eq!(csv.get("region").unwrap().statistics().row_count, 5);
}

#[test]
fn projection_on_real_data() {
    let Some(table) = lineitem(Format::Parquet) else {
        return;
    };
    let batch = table
        .scan(0, Some(&[4, 10]))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let schema = batch.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["l_quantity", "l_shipdate"]);
}
