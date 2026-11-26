# TPC-H test queries

Five TPC-H queries without subqueries, using the standard validation parameters, simplified so
they fit the engine's SQL subset:

- Date arithmetic is pre-computed into plain DATE literals
  (for example `date '1998-12-01' - interval '90' day` becomes `date '1998-09-02'`).
- `BETWEEN` is written as two comparisons, with the bounds as plain numbers (Q6).
- Joins are written as explicit `JOIN ... ON` instead of comma-separated tables.

Golden results come from running these same files in DuckDB over the generated Parquet data
(`scripts/gen_golden.sh`).
