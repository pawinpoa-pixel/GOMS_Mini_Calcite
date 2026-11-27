//! The eight TPC-H table schemas, as exported by `scripts/gen_tpch.sh`.
//!
//! These must match `scripts/tpch_schema.sql`. CSV files need them because CSV has no types;
//! for Parquet, the catalog checks that the files' own schemas agree with them.

use common::{DataType, Field, Schema};

/// The TPC-H tables, smallest first.
pub const TABLES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

/// The schema of TPC-H table `table`, with every column qualified by the table name, or
/// `None` if `table` is not a TPC-H table.
pub fn schema(table: &str) -> Option<Schema> {
    use DataType::{Date32 as D, Float64 as F, Int64 as I, Utf8 as S};
    let columns: &[(&str, DataType)] = match table {
        "region" => &[("r_regionkey", I), ("r_name", S), ("r_comment", S)],
        "nation" => &[
            ("n_nationkey", I),
            ("n_name", S),
            ("n_regionkey", I),
            ("n_comment", S),
        ],
        "supplier" => &[
            ("s_suppkey", I),
            ("s_name", S),
            ("s_address", S),
            ("s_nationkey", I),
            ("s_phone", S),
            ("s_acctbal", F),
            ("s_comment", S),
        ],
        "customer" => &[
            ("c_custkey", I),
            ("c_name", S),
            ("c_address", S),
            ("c_nationkey", I),
            ("c_phone", S),
            ("c_acctbal", F),
            ("c_mktsegment", S),
            ("c_comment", S),
        ],
        "part" => &[
            ("p_partkey", I),
            ("p_name", S),
            ("p_mfgr", S),
            ("p_brand", S),
            ("p_type", S),
            ("p_size", I),
            ("p_container", S),
            ("p_retailprice", F),
            ("p_comment", S),
        ],
        "partsupp" => &[
            ("ps_partkey", I),
            ("ps_suppkey", I),
            ("ps_availqty", I),
            ("ps_supplycost", F),
            ("ps_comment", S),
        ],
        "orders" => &[
            ("o_orderkey", I),
            ("o_custkey", I),
            ("o_orderstatus", S),
            ("o_totalprice", F),
            ("o_orderdate", D),
            ("o_orderpriority", S),
            ("o_clerk", S),
            ("o_shippriority", I),
            ("o_comment", S),
        ],
        "lineitem" => &[
            ("l_orderkey", I),
            ("l_partkey", I),
            ("l_suppkey", I),
            ("l_linenumber", I),
            ("l_quantity", F),
            ("l_extendedprice", F),
            ("l_discount", F),
            ("l_tax", F),
            ("l_returnflag", S),
            ("l_linestatus", S),
            ("l_shipdate", D),
            ("l_commitdate", D),
            ("l_receiptdate", D),
            ("l_shipinstruct", S),
            ("l_shipmode", S),
            ("l_comment", S),
        ],
        _ => return None,
    };
    Some(Schema::new(
        columns
            .iter()
            .map(|(name, ty)| Field::qualified(table, *name, *ty))
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_table_has_a_schema_with_its_own_prefix() {
        for table in TABLES {
            let schema = schema(table).unwrap();
            let prefix = &schema.field(0).unwrap().name[..2];
            for field in schema.fields() {
                assert_eq!(field.qualifier.as_deref(), Some(table));
                assert!(field.name.starts_with(prefix), "{table}.{}", field.name);
            }
        }
        assert_eq!(schema("lineitem").unwrap().len(), 16);
        assert_eq!(schema("nope"), None);
    }
}
