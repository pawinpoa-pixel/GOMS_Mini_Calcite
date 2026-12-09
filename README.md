# Mini-Calcite

A small, distributed, extensible query optimizer and engine written in Rust, based on the
Apache Calcite paper (Begoli et al., *Apache Calcite: A Foundational Framework for Optimized
Query Processing Over Heterogeneous Data Sources*, SIGMOD 2018).

It parses SQL, turns it into relational algebra, optimizes it with rewrite rules and a
Volcano-style cost-based planner, and runs queries locally or on a coordinator and workers.
On the cluster, the cost-based planner also decides where rows move between workers.

## Layout

| Path | Contents |
| --- | --- |
| `crates/common` | Data types, schemas, expressions, logical and physical plans, traits |
| `crates/sql` | SQL parsing, catalog, validation, logical plan building |
| `crates/optimizer` | Rewrite rules, cost-based planner (local and distributed), physical plans |
| `crates/adapters` | `TableSource` trait; CSV, Parquet, PostgreSQL and in-memory tables |
| `crates/exec` | Physical operators over Arrow record batches, Arrow IPC |
| `crates/coordinator` | Coordinator server: cuts plans into stages and schedules them on workers |
| `crates/worker` | Worker server: runs tasks and serves their output |
| `crates/cli` | Command-line client, local or through the coordinator |
| `crates/bench` | Benchmark runner (see Benchmarks) |
| `frontend` | Front page and web console (plain HTML, CSS and JavaScript), served by the coordinator |
| `deploy` | Compose file, Caddy config, and setup, stop, restart and reboot scripts for hosting (see Hosting the console) |
| `tests` | TPC-H end-to-end tests and golden results |
| `queries` | TPC-H test queries |
| `scripts` | Test data generation and loading |

## Requirements

- Rust (stable)
- Bash and [DuckDB](https://duckdb.org) CLI, to generate TPC-H data and golden results
- Docker with Compose, for the PostgreSQL tests, the Docker cluster and hosting (not needed
  for the other tests)

## Build and test

From the repository root, generate the small TPC-H dataset and DuckDB reference results,
then run the tests:

```sh
scripts/gen_tpch.sh 0.01
scripts/gen_golden.sh 0.01
cargo test
```

The generation script **replaces** `data/sf0.01`, and the golden script overwrites the
corresponding files in `tests/golden/sf0.01`; review any changes before committing.
The TPC-H tests skip a scale factor if its data is absent. Generate `0.1` as well to run
those additional tests. On Windows, use WSL with Rust and DuckDB installed inside WSL:
the committed generation scripts may not work with a Windows DuckDB executable in Git Bash.

To run only the planner and cluster tests:

```sh
cargo test -p optimizer volcano -- --nocapture
cargo test -p tpch-tests golden -- --nocapture
cargo test -p tpch-tests cluster -- --nocapture
```

The golden tests compare local naive, rule-based and Volcano plans with DuckDB. The cluster
tests exercise shuffle, broadcast and a hash-shuffled aggregate, and compare Q3 and Q6 on
three in-process workers with the SF 0.01 golden results, also after a worker dies
mid-query. They also check the time limit and that a hung worker is given up on. Check the output for `skipping`: a passing
test can mean its required data was not present. PostgreSQL tests require the separate setup
below.

A full build of the tests, clippy and the release binaries takes about 1.9 GB in `target/`
(mostly Arrow and Parquet, compiled once for debug and once for release); `cargo clean`
frees it.

## Run a query

```sh
cargo cli -f queries/q6.sql
cargo cli --data data/sf0.1 "SELECT n_name, count(*) AS suppliers FROM supplier JOIN nation ON s_nationkey = n_nationkey GROUP BY n_name"
cargo cli "EXPLAIN SELECT * FROM region"
```

`cargo cli` is an alias (in `.cargo/config.toml`) for `cargo run --release -p cli --`. Run
`cargo cli --help` for the options, such as `--format csv` to read the CSV copy of the tables,
or `--no-optimize` to run the plan without the rewrite rules. Add `--volcano` to use the
local cost-based planner. `EXPLAIN` shows the plans, rules that fired and, with `--volcano`,
the estimated cost:

```sh
cargo cli --volcano -f queries/q3.sql
cargo cli --volcano "EXPLAIN SELECT * FROM region"
```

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
cargo cli --coordinator http://127.0.0.1:7000 -f queries/q3.sql
cargo cli --coordinator http://127.0.0.1:7000 "EXPLAIN SELECT * FROM region"
```

The coordinator cuts the physical plan into stages at each Exchange and runs every stage's
tasks on the workers, which exchange rows as Arrow IPC over HTTP. The Volcano planner
(`optimizer::volcano::plan_distributed`) chooses where rows move by cost: it picks hash
shuffle, broadcast or gather for each join, splits aggregates into partial and final, and
adds no Exchange or Sort where the required distribution or collation already holds. For
`LIMIT` and `ORDER BY ... LIMIT`, each worker first keeps its own first rows, so only those
are gathered: `SELECT * FROM lineitem LIMIT 10` moves 30 rows instead of 600,572.
Changing table sizes flips a join between broadcast and shuffle. If its plan cannot be cut
into stages, the coordinator falls back to the older hand-written rewrite and logs why;
`EXPLAIN` names the planner that made the plan. PostgreSQL scans are treated like any other
single-partition scan, with no separate convention converter.

### Web console

The coordinator also serves a front page at <http://127.0.0.1:7000/> that explains the
project (with the cluster's live status), and a web console at
<http://127.0.0.1:7000/console>. Both share one look (black, acid green, monospace
labels). The console has a SQL editor
with line numbers and syntax colors, a table browser, an Examples menu of the TPC-H queries,
and a Cluster card that shows each worker's health live (kill a worker and it turns red while
queries keep working). A History card lists the queries run from your browser (kept in its
local storage), to open or run again. Over each result, a strip of readouts counts up its
rows, time, stages, tasks and rule firings, and names the planner. Each query's result is
shown together with its plan (**Explain**, or ⌘/Ctrl+Shift+Enter, shows only the plan;
press `?` for the keyboard shortcuts):

- **Rows**: the result as a table (the first 1000 rows).
- **Optimizer**: the logical plan from the SQL, the rewrite rules that fired in each
  phase, and the rewritten plan, with the operators the rules changed marked.
- **Stages**: the distributed plan as one box of operators per stage, with which worker
  ran each task and how many rows it produced.
- **Text**: the plan as `EXPLAIN` prints it.

Both pages are compiled into the coordinator binary, so they need no build step or separate
server, and load nothing from other sites. The console talks to the coordinator's JSON API
(`POST /api/query`, `GET /api/tables`, `GET /api/examples`, `GET /api/cluster`).

### Worker failures

Before each query the coordinator probes every worker's `/health`. If a worker dies
mid-query (a failed request), it probes again, drops the dead workers, re-runs the
finished tasks whose output was on them (task ids are stable and tasks deterministic), and
retries the failing stage on the live workers. The query then returns the same rows. A
query fails only if no worker is left, or after 5 recoveries.

### Query limits

Anyone who can reach the coordinator can run any query, so it keeps each one in bounds:

- At most 4 queries run at once (`--max-queries`). Another is turned away with
  `503 Service Unavailable` until one finishes; `EXPLAIN` is never turned away.
- A query is stopped after 30 seconds (`--time-limit`, in seconds). Each task carries the
  time left, so the workers stop their tasks too and keep no output.
- A join stops once it has produced 10 million rows. A join without an equal-columns
  condition pairs every row with every row, and would otherwise fill the memory.

A query stopped by a limit fails with `400 Bad Request` and a message that says which
limit it hit. The workers are not blamed, so no worker is marked dead.

### Docker

`docker compose` runs PostgreSQL, a coordinator and three workers from one image, with
`./data` mounted read-only:

```sh
scripts/gen_tpch.sh 0.01
docker compose up -d --build --wait
cargo cli --coordinator http://127.0.0.1:7000 -f queries/q3.sql   # or open http://127.0.0.1:7000/console
docker kill mini-calcite-worker-2     # even mid-query; queries keep returning the same rows
docker compose down
```

The first image build compiles the workspace in release mode and takes several minutes.
A worker that is dead, or still silent 2 seconds after its query's time limit, is skipped
for 10 seconds before the coordinator probes it again.

The coordinator (port 7000) and PostgreSQL (port 5433) are published on `127.0.0.1` only.
On macOS the AirPlay Receiver also listens on port 7000, so while no coordinator is running,
requests to that port get an empty `403 Forbidden` from AirPlay instead of an error.

### Hosting the console

`deploy/compose.yml` runs the same image on a public server, behind
[Caddy](https://caddyserver.com), which gets and renews the site's HTTPS certificate by
itself. On a fresh Ubuntu or Debian server, `deploy/setup.sh` does everything in one
command:

```sh
git clone https://github.com/pawinpoa-pixel/GOMS_Mini_Calcite.git mini-calcite
cd mini-calcite
sudo deploy/setup.sh sql.example.com     # a domain whose DNS points at the server
sudo deploy/setup.sh                     # or none: uses the free <ip>.sslip.io name
```

It checks that the name points at the server (Let's Encrypt limits failed attempts),
installs Docker if needed, adds swap on servers with less than about 3.5 GB of memory (the
build compiles Rust), opens ports 80 and 443 if `ufw` is on, generates the TPC-H data with
DuckDB v2.0.1 if it is missing (scale 0.1, or `TPCH_SCALE`), writes `deploy/.env` and
starts the cluster. If the provider has its own firewall, open ports 80 and 443 there too.
Running it again after a `git pull` rebuilds and restarts what changed.

The build is the heavy part: it needs about 4 GB of disk, and each crate compiled at once
can need over 1 GB of memory. So the script compiles one crate at a time per 2 GB of memory
(`BUILD_JOBS`), makes the swap file 2 GB instead of 4 GB on a disk under 20 GB, and on such
a disk deletes the build cache (about 3 GB) once the cluster is up, so each update compiles
from scratch. A server with 2 GB of memory and a 20 GB disk is comfortable; with 1 GB and
10 GB the build fits, but takes longer.

By hand, the same steps are:

```sh
scripts/gen_tpch.sh 0.1                                # on your machine
rsync -a data/sf0.1 server:mini-calcite/data/          # mini-calcite is the clone on the server

echo DOMAIN=sql.example.com > deploy/.env              # on the server, in the clone
docker compose -f deploy/compose.yml up -d --build --wait
docker compose -f deploy/compose.yml kill worker-2     # the console keeps answering
```

Then open `https://sql.example.com/`. `deploy/.env` (not committed) can also set
`TPCH_SCALE`, `MAX_QUERIES` and `TIME_LIMIT`; the comments in `deploy/compose.yml` list them.

Once it is set up, three scripts turn the site off and on. None of them compiles or touches
the data, `deploy/.env` or Caddy's certificates:

```sh
sudo deploy/stop.sh       # remove the containers: the site is offline, also after a reboot
sudo deploy/restart.sh    # start what is not running; if it runs, restart the coordinator and workers
sudo deploy/reboot.sh     # remove every container and create them fresh (stop.sh, then restart.sh)
```

Stopping the site does not stop the provider's bill: a server is billed while it exists,
even powered off.

- Only Caddy is reachable from the network. The coordinator listens on the server's
  `127.0.0.1:7000`; the CLI speaks plain HTTP, so reach it through an SSH tunnel
  (`ssh -L 7000:127.0.0.1:7000 server`) with `--coordinator http://127.0.0.1:7000`.
- Caddy sends a strict `Content-Security-Policy` (the page loads only its own files) and
  refuses request bodies over 1 MB; the query limits above apply to every visitor.
- The containers restart after a crash or reboot, and run with read-only file systems.
- To try it on one machine, use `DOMAIN=localhost`: Caddy then uses its own certificate,
  which the browser warns about.
- Keep the `caddy-data` volume (`down` without `-v`), or Caddy asks Let's Encrypt for new
  certificates, which it allows only a few times a week.

## Benchmarks

One command generates the tables in [docs/benchmarks.md](docs/benchmarks.md): Q1, Q3, Q5,
Q6 and Q10 locally with the naive and the Volcano planner, on 1, 2 and 3 workers, and with a
worker dying mid-query. Planning and execution are timed separately (median of 3 runs).

```sh
scripts/gen_tpch.sh 0.1                  # run in Bash (Git Bash or WSL on Windows)
cargo run --release -p bench -- --data data/sf0.1 --out docs/benchmarks.md
```

What the SF 0.1 numbers show:

- **Queries take 3–18 ms.** The local engine uses several cores: each partition of a
  table is read on its own thread, a join computes its two inputs at the same time, and a
  large GROUP BY is split over threads. Planning takes 0.1–2 ms of that; the Volcano
  planner costs about 0.1–0.5 ms more than the naive one.
- **Volcano and naive run about equally fast locally.** The rewrite rules already pick good
  plans for these queries, and the executor builds each hash table on the smaller input
  whatever the plan says, so the cost-based search has little left to improve.
- **More workers do not make queries faster here.** The workers are processes on one
  machine that share its CPU, and each query reads only 0.1 GB, so adding workers adds
  HTTP and shuffle work but no extra compute. Speed-ups need workers on separate machines
  or a larger scale factor.
- **Recovery is cheap.** Losing a worker mid-query adds at most about 10 ms, and the rows
  always match.

## PostgreSQL

After generating SF 0.01 data, start and load the local Compose database:

```sh
docker compose up -d --wait postgres
scripts/load_postgres.sh 0.01
```

**Warning:** the loader drops and recreates the TPC-H tables in the Compose PostgreSQL
database, whose volume persists between runs. Use it only with a disposable local database.
On Windows, run these Bash commands in WSL with Docker integration enabled.

Set the connection strings below for the local development database defined in
`docker-compose.yml`, then run the opt-in PostgreSQL tests and a local query:

```sh
export MINICALCITE_POSTGRES_URL='postgresql://minicalcite:minicalcite@127.0.0.1:5433/tpch'
export MINICALCITE_TEST_POSTGRES_URL="$MINICALCITE_POSTGRES_URL"
cargo test -p adapters -p tpch-tests postgres -- --nocapture
cargo cli --postgres -f queries/q3.sql
```

The tests compare PostgreSQL Q3 and Q6 with Parquet and exercise supported pushdowns. They
report a skip if the test URL is unset or the database is unreachable; authentication,
schema and query errors fail. Use `--nocapture` and check for skip messages. For PowerShell,
set the variables using `$env:MINICALCITE_POSTGRES_URL = '...'` and
`$env:MINICALCITE_TEST_POSTGRES_URL = $env:MINICALCITE_POSTGRES_URL`.

To query PostgreSQL through the cluster, set `MINICALCITE_POSTGRES_URL` in each worker
and coordinator terminal and add `--postgres` to each of their startup commands above.
The client uses `--coordinator` as before, without `--postgres`. All processes must use
the same database. Supported comparisons, boolean expressions, projections, COUNT and
integer/date/text MIN/MAX can run in PostgreSQL; unsupported expressions, SUM/AVG and
floating-point grouping run locally. A PostgreSQL table has one scan partition.
