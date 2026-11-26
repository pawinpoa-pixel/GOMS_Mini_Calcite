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
