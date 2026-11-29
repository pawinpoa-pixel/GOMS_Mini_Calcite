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
| `crates/optimizer` | Rewrite rules, rule-based planner, translation to physical plans (Volcano planner: stage 7) |
| `crates/adapters` | `TableSource` trait; CSV, Parquet and in-memory tables (PostgreSQL: stage 8) |
| `crates/exec` | Physical operators over Arrow record batches, Arrow IPC |
| `crates/coordinator` | Coordinator server: cuts plans into stages and schedules them on workers |
| `crates/worker` | Worker server: runs tasks and serves their output |
| `crates/cli` | Command-line client, local or through the coordinator |
| `tests` | TPC-H end-to-end tests and golden results |
| `queries` | TPC-H test queries |
| `scripts` | Test data generation and loading |

## Requirements

- Rust (stable)
- [DuckDB](https://duckdb.org) CLI, to generate TPC-H data and golden results
- Docker, to run PostgreSQL

## Build and test

```sh
cargo test
```

A full build of the tests, clippy and the release binaries takes about 1.7 GB in `target/`
(mostly Arrow and Parquet, compiled once for debug and once for release); `cargo clean`
frees it. The end-to-end TPC-H tests need generated data and are skipped without it:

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

## Run on three workers

Start three workers and a coordinator, each in its own terminal (all must read the same
`--data` directory):

```sh
cargo run --release -p worker -- --listen 127.0.0.1:7001
cargo run --release -p worker -- --listen 127.0.0.1:7002
cargo run --release -p worker -- --listen 127.0.0.1:7003
cargo run --release -p coordinator -- --workers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003
```

Then send queries to the coordinator:

```sh
cargo cli --coordinator http://127.0.0.1:7000 -f queries/q6.sql
cargo cli --coordinator http://127.0.0.1:7000 "EXPLAIN $(cat queries/q6.sql)"
```

The coordinator cuts the physical plan into stages at each Exchange and runs every stage's
tasks on the workers, which exchange rows as Arrow IPC over HTTP. For now only an aggregate
over a single table, such as Q6, is split across the workers (one task per Parquet
partition, then one task that merges the results). Other queries run as a single task.
