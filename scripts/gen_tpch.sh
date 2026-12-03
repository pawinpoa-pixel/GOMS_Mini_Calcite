#!/usr/bin/env bash
# Generate TPC-H data with DuckDB and export it as CSV and partitioned Parquet.
#
# Usage: scripts/gen_tpch.sh [SCALE_FACTOR]     (default 0.01; the demo uses 0.1)
#
# Output, for each of the 8 TPC-H tables:
#   data/sf<SF>/csv/<table>.csv                      one file, with a header row
#   data/sf<SF>/parquet/<table>/part-{0,1,2}.parquet  rows split round-robin into 3 partitions
#
# The data is first generated into a scratch schema, then copied into tables created from
# scripts/tpch_schema.sql, which converts the types (INTEGER -> BIGINT, DECIMAL -> DOUBLE).
set -euo pipefail

SF="${1:-0.01}"
PARTITIONS=3
TABLES=(region nation supplier customer part partsupp orders lineitem)

ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })" # pwd -W: Windows path under Git Bash
OUT="$ROOT/data/sf$SF"

command -v duckdb > /dev/null || { echo "error: duckdb CLI not found on PATH" >&2; exit 1; }

rm -rf "$OUT"
mkdir -p "$OUT/csv"

# Build one SQL script and run it in a single in-memory DuckDB session.
sql="CREATE SCHEMA gen; CALL dbgen(sf = $SF, schema = 'gen');"
sql+="$(cat "$ROOT/scripts/tpch_schema.sql")"
for t in "${TABLES[@]}"; do
    mkdir -p "$OUT/parquet/$t"
    sql+="INSERT INTO $t SELECT * FROM gen.$t;"
    sql+="COPY $t TO '$OUT/csv/$t.csv' (HEADER, DELIMITER ',');"
    for ((p = 0; p < PARTITIONS; p++)); do
        sql+="COPY (SELECT * FROM $t WHERE rowid % $PARTITIONS = $p)"
        sql+=" TO '$OUT/parquet/$t/part-$p.parquet' (FORMAT parquet);"
    done
done

echo "Generating TPC-H sf=$SF into $OUT ..."
duckdb :memory: -c "$sql" > /dev/null

# Print row counts per table, read back from the Parquet partitions.
counts=""
for t in "${TABLES[@]}"; do
    [[ -n "$counts" ]] && counts+=" UNION ALL "
    counts+="SELECT '$t' AS table_name, count(*) AS row_count"
    counts+=" FROM read_parquet('$OUT/parquet/$t/*.parquet')"
done
duckdb :memory: -c "$counts ORDER BY row_count;"
echo "Done."
