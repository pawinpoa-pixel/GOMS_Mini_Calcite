# Benchmarks

Data: `data/sf0.1`. Median of 3 runs after one warm-up, in milliseconds. Workers are HTTP servers inside the benchmark process, so network and CPU are shared with the coordinator.

## Local: naive vs Volcano planner

| query | rows | naive plan | naive exec | volcano plan | volcano exec |
|---|---:|---:|---:|---:|---:|
| q1 | 4 | 0.2 | 43.8 | 0.3 | 43.7 |
| q3 | 10 | 0.6 | 50.3 | 0.8 | 44.5 |
| q5 | 5 | 1.1 | 70.3 | 1.7 | 74.2 |
| q6 | 1 | 0.1 | 9.5 | 0.2 | 9.0 |
| q10 | 20 | 0.9 | 37.5 | 1.4 | 34.6 |

## Cluster: 1, 2 and 3 workers

Planning is the Volcano distributed planner.

| query | rows | 1 worker plan | 1 worker exec | 2 workers plan | 2 workers exec | 3 workers plan | 3 workers exec |
|---|---:|---:|---:|---:|---:|---:|---:|
| q1 | 4 | 0.3 | 58.8 | 0.3 | 61.1 | 0.3 | 55.3 |
| q3 | 10 | 1.0 | 55.7 | 1.0 | 51.4 | 1.0 | 41.6 |
| q5 | 5 | 2.0 | 89.8 | 2.0 | 108.3 | 2.0 | 93.5 |
| q6 | 1 | 0.2 | 3.8 | 0.2 | 4.0 | 0.2 | 4.0 |
| q10 | 20 | 1.8 | 31.1 | 1.8 | 32.3 | 1.8 | 35.5 |

## Recovery: 3 workers, one dies after its first task

| query | healthy exec | with a dead worker exec | rows match |
|---|---:|---:|---|
| q1 | 49.9 | 65.2 | yes |
| q3 | 53.4 | 50.3 | yes |
| q5 | 105.4 | 101.7 | yes |
| q6 | 5.9 | 9.0 | yes |
| q10 | 34.2 | 37.2 | yes |
