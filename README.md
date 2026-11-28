# Mini-Calcite

A small, distributed, extensible query optimizer and engine written in Rust, based on the
Apache Calcite paper (Begoli et al., *Apache Calcite: A Foundational Framework for Optimized
Query Processing Over Heterogeneous Data Sources*, SIGMOD 2018).

It parses SQL, turns it into relational algebra, optimizes it with rewrite rules and a
Volcano-style cost-based planner with traits, and runs the chosen plan on a coordinator and
three workers.

## Layout

| Path | Contents |
| --- | --- |
| `crates/common` | Data types, schemas, expressions, logical and physical plans, traits |
| `crates/sql` | SQL parsing, catalog, validation, logical plan building |
| `crates/optimizer` | Rules, rule-based planner, Volcano planner, metadata, cost model |
| `crates/adapters` | `TableSource` trait; CSV, Parquet and PostgreSQL sources |
| `crates/exec` | Physical operators over Arrow record batches |
| `crates/coordinator` | Coordinator server |
| `crates/worker` | Worker server |
| `crates/cli` | Command-line client |
| `tests` | TPC-H end-to-end tests and golden results |
| `queries` | TPC-H test queries |
| `scripts` | Test data generation and loading |

## Requirements

- Rust (stable)
- [DuckDB](https://duckdb.org) CLI, to generate TPC-H data and golden results
- Docker, to run PostgreSQL

## Build and test

```sh
cargo build
cargo test
```

The end-to-end TPC-H tests need generated data and are skipped without it:

```sh
scripts/gen_tpch.sh 0.01
scripts/gen_tpch.sh 0.1
```

## Run a query

```sh
cargo cli -f queries/q6.sql
cargo cli --data data/sf0.1 "SELECT n_name, count(*) AS suppliers FROM supplier JOIN nation ON s_nationkey = n_nationkey GROUP BY n_name"
cargo cli "EXPLAIN SELECT * FROM region"
```

`cargo cli` is an alias (in `.cargo/config.toml`) for `cargo run --release -p cli --`. Run
`cargo cli --help` for the options, such as `--format csv` to read the CSV copy of the tables,
or `--no-optimize` to run the plan without the rewrite rules. `EXPLAIN` shows the plan
before and after optimization, the rules that fired, and the physical plan.
