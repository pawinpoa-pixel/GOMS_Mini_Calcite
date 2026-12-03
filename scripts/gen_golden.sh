#!/usr/bin/env bash
# Run every query in queries/ with DuckDB over the generated Parquet data and save the result
# as a golden CSV file that the end-to-end tests compare against.
#
# Usage: scripts/gen_golden.sh [SCALE_FACTOR]     (default 0.01; run gen_tpch.sh first)
#
# Output: tests/golden/sf<SF>/<query>.csv, with a header row.
set -euo pipefail

SF="${1:-0.01}"
TABLES=(region nation supplier customer part partsupp orders lineitem)

ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })" # pwd -W: Windows path under Git Bash
DATA="$ROOT/data/sf$SF/parquet"
OUT="$ROOT/tests/golden/sf$SF"

command -v duckdb > /dev/null || { echo "error: duckdb CLI not found on PATH" >&2; exit 1; }
[[ -d "$DATA" ]] || { echo "error: $DATA not found; run scripts/gen_tpch.sh $SF first" >&2; exit 1; }

mkdir -p "$OUT"

# One view per table over its Parquet partitions, so the queries see exactly our data and types.
views=""
for t in "${TABLES[@]}"; do
    views+="CREATE VIEW $t AS SELECT * FROM read_parquet('$DATA/$t/*.parquet');"
done

for q in "$ROOT"/queries/*.sql; do
    name="$(basename "$q" .sql)"
    # COPY needs the query without its trailing semicolon.
    query="$(sed -e 's/;[[:space:]]*$//' "$q")"
    duckdb :memory: -c "$views COPY ($query) TO '$OUT/$name.csv' (HEADER, DELIMITER ',');" > /dev/null
    rows=$(($(wc -l < "$OUT/$name.csv") - 1))
    echo "$name: $rows rows -> tests/golden/sf$SF/$name.csv"
done
