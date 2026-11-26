#!/usr/bin/env bash
# Load the generated TPC-H CSV files into the PostgreSQL container from docker-compose.yml.
# Existing TPC-H tables are dropped and recreated from scripts/tpch_schema.sql.
#
# Usage: scripts/load_postgres.sh [SCALE_FACTOR]  (default 0.01; run gen_tpch.sh first)
#
# psql runs inside the container, so no PostgreSQL client is needed on the host.
set -euo pipefail

SF="${1:-0.01}"
TABLES=(region nation supplier customer part partsupp orders lineitem)

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CSV="$ROOT/data/sf$SF/csv"

[[ -d "$CSV" ]] || { echo "error: $CSV not found; run scripts/gen_tpch.sh $SF first" >&2; exit 1; }

cd "$ROOT"
echo "Starting PostgreSQL ..."
docker compose up -d --wait postgres

psql() { docker compose exec -T -e PGOPTIONS='--client-min-messages=warning' postgres psql -U minicalcite -d tpch -v ON_ERROR_STOP=1 -q "$@"; }

echo "Creating tables ..."
psql < scripts/tpch_schema.sql

for t in "${TABLES[@]}"; do
    echo "Loading $t ..."
    psql -c "COPY $t FROM STDIN WITH (FORMAT csv, HEADER true)" < "$CSV/$t.csv"
done

# ANALYZE fills pg_class.reltuples, which the Postgres adapter reads as table statistics.
psql -c "ANALYZE"

echo "Row counts:"
psql -c "SELECT relname AS table_name, reltuples::bigint AS row_count
         FROM pg_class
         WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace
         ORDER BY reltuples;"
