# One image holds the coordinator and worker binaries; compose picks which one to run.
#
#   docker build -t mini-calcite .
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
# The cache mounts keep downloaded crates and compiled dependencies between builds.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release -p coordinator -p worker \
    && cp target/release/coordinator target/release/worker /usr/local/bin/

FROM debian:bookworm-slim
# curl is for the container health checks in docker-compose.yml.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/coordinator /usr/local/bin/worker /usr/local/bin/
# The TPC-H data is mounted here, the same directory on every container.
WORKDIR /app
