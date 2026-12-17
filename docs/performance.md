# Release measurements for PyFlux Engine 0.1.0

Windows, CPython 3.12.16, local Redis 7 in Docker Desktop. The release
run uses the workloads documented in the [README](../README.md). Original
reports remain in reports/. Fresh measurements are under reports/release/.

## CPU and memory profile

The workload registers abs, submits 10,000 calls across ten priorities, then
drains the binary heap synchronously. Every run checks the complete result
order including ties. Wall time covers registration, submission, execution
and result collection. Each profile uses one warmup, seven timed runs, one
cProfile pass and a separate tracemalloc pass. The memory snapshot retains
all results. Traced allocations measure Python memory, excluding native
allocations and external services.

| Measurement | Before | After |
| --- | ---: | ---: |
| Median elapsed | 123.56 ms | 113.90 ms |
| Peak traced allocations | 8,074,140 B | 5,162,280 B |
| Traced bytes with results retained | 7,865,128 B | 3,785,064 B |
| Scheduler lock wrapper calls | 30,003 | 20,002 |
| Heap sift-down self time | 57.22 ms | 36.48 ms |

The local median fell 7.8% and peak traced allocations fell 36.1%.
The scheduler holds one lock while promoting and claiming due work. Heap
removal saves the moving entry, shifts larger children upward and writes the
entry once. Task records now use slots to avoid per-instance dictionaries.
The remaining high self times include UUID creation and heap removal.
The before and after runs were sequential and have overlapping timings.
Treat this as a workload-specific observation. The profile does not isolate
each change or establish a distributed throughput improvement.

[Original profile](../reports/profile_before.json) and
[updated profile](../reports/profile_after.json) contain all timing samples,
CPU hot spots and allocation summaries. Reproduce the current version with
`python benchmarks/profiling.py --save reports/release/profile.json`.

## Release run

- [Scheduling](../reports/release/scheduling.csv) took 19.06 ms for 50,000
  heap insertions versus 220.93 ms for the list. At 10,000 entries the
  original heap was slightly faster than the revised heap.
- [Redis workers](../reports/release/scalability.csv) handled 208.20,
  374.88, 689.05 and 827.54 tasks/s at 1, 2, 4 and 8 workers respectively.
  All 40,000 results were correct. Eight workers used 347.01 MiB combined
  sampled peak RSS. Throughput at eight workers was 12.4% below the previous
  run. Single batches cannot distinguish a regression from host variability.
- [Execution](../reports/release/execution.csv) took 204 ms with threads
  and 217 ms with AsyncIO for eight simulated I/O tasks. For the CPU job,
  fresh process pools took 2.258 s versus 1.642 s sequentially.
- [Cache](../reports/release/cache.csv) at capacity 4,096 took 5.95 ms for
  10,000 hits and 5.71 ms for mixed operations. The list took 278.05 ms
  and 157.50 ms respectively. It won both comparisons at 16 entries.
- [Recovery](../reports/release/recovery.csv) succeeded in all six worker
  crashes. Median confirmation-to-acknowledgement times were 1.745 s for
  the 1.5 s lease and 14.649 s for the 15 s lease. The lease clock starts
  before the process is confirmed dead, so some observations are shorter
  than the lease. These are three samples per configuration.

Run `python -m benchmarks.run_all` from the checkout with Redis running.
This executes the five benchmarks sequentially, writes summaries and trials
under reports/release/, and cross-checks those files. Run
`python benchmarks/check_reports.py` to check the original reports instead.
