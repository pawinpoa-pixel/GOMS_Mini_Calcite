# Benchmarks

Data: `data/sf0.1`. Median of 3 runs after one warm-up, in milliseconds. Workers are HTTP servers inside the benchmark process, so network and CPU are shared with the coordinator.

## Local: naive vs Volcano planner

| query | rows | naive plan | naive exec | volcano plan | volcano exec |
|---|---:|---:|---:|---:|---:|
| q1 | 4 | 0.3 | 11.1 | 0.3 | 9.5 |
| q3 | 10 | 0.5 | 7.8 | 0.7 | 7.8 |
| q5 | 5 | 1.0 | 17.4 | 1.5 | 17.5 |
| q6 | 1 | 0.1 | 2.5 | 0.2 | 2.6 |
| q10 | 20 | 0.8 | 12.8 | 1.2 | 12.6 |

## Cluster: 1, 2 and 3 workers

Planning is the Volcano distributed planner.

| query | rows | 1 worker plan | 1 worker exec | 2 workers plan | 2 workers exec | 3 workers plan | 3 workers exec |
|---|---:|---:|---:|---:|---:|---:|---:|
| q1 | 4 | 0.3 | 11.0 | 0.3 | 11.3 | 0.3 | 11.3 |
| q3 | 10 | 0.9 | 9.5 | 0.9 | 9.3 | 1.0 | 9.9 |
| q5 | 5 | 1.9 | 13.2 | 1.9 | 13.5 | 1.9 | 13.7 |
| q6 | 1 | 0.2 | 3.5 | 0.2 | 3.4 | 0.2 | 3.5 |
| q10 | 20 | 1.6 | 17.3 | 1.6 | 17.7 | 1.5 | 17.5 |

## Recovery: 3 workers, one dies after its first task

| query | healthy exec | with a dead worker exec | rows match |
|---|---:|---:|---|
| q1 | 12.3 | 20.8 | yes |
| q3 | 10.4 | 12.1 | yes |
| q5 | 15.9 | 17.5 | yes |
| q6 | 4.2 | 6.8 | yes |
| q10 | 19.0 | 28.8 | yes |
