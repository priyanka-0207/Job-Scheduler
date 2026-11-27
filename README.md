# Python Job Scheduler

**Status:** Completed

## Purpose

A small scheduler, written in plain Python, that runs a graph of dependent jobs across worker processes. It starts each job as soon as the jobs it depends on finish, retries failures with a growing delay, kills jobs that run past their time limit, and records how long each job took and how much memory it used.

I built it to learn the problems a compute platform team deals with: scheduling work across processes, finding where compute time goes, and working out why a job failed when it ran in another process.

## Methods Used

* Dependency graph ordering (Kahn's algorithm) and cycle detection (iterative depth-first search)
* Priority queue scheduling with a binary heap
* Process-based parallelism with message passing over pipes
* Bounded retries with capped exponential backoff and optional jitter
* Per-attempt timeouts enforced by killing and replacing the worker
* Per-job profiling: wall time, CPU time, peak memory and a function-level profile
* Benchmarking with interleaved repeats and an independent answer check

## Technologies

* Python 3.14
* pytest
* IPython for the live status view

## Required Libraries

The scheduler uses only the standard library: `multiprocessing`, `heapq`, `threading`, `pickle`, `cProfile`, `pstats`, `marshal`, `tracemalloc`, `time`, `signal`, `random`.

Optional:

* `pytest` to run the tests
* `ipython` for the live status view
* `psutil` so the benchmark can report physical cores

## Project Description

You describe each job with a function, its arguments, the jobs it depends on, a priority, a retry budget and an optional timeout:

```python
from jobsched import Job, Scheduler
from jobsched.workloads import count_primes, sum_upstream

sched = Scheduler(workers=4, cprofile=True)
sched.add(Job("low", count_primes, args=(0, 500_000), retries=2, timeout=30))
sched.add(Job("high", count_primes, args=(500_000, 1_000_000), priority=5, retries=2, timeout=30))
sched.add(Job("total", sum_upstream, deps=("low", "high"), pass_upstream=True))

report = sched.run()
print(report.table())
```

Before anything starts, `run()` checks the graph and stops if a dependency is missing or a cycle exists. It then starts the workers and hands the highest-priority ready job to the next free worker. A job that fails for good does not stop the run. Only the jobs downstream of it are skipped.

## Design Decisions

### Processes, not threads

Python's GIL lets only one thread run Python code at a time, so threads don't speed up CPU-bound work. Each worker process has its own interpreter, so 12 processes can use 12 cores. The cost is that each job's inputs and results are pickled between processes, and each process takes time to start.

### Its own worker pool

`ProcessPoolExecutor` can't stop a task that is already running, so it can't enforce timeouts. The scheduler runs its own workers, each with its own pipe. Killing a hung worker breaks only that worker's pipe, and a fresh worker replaces it.

### Bounded retries

`retries=N` means at most N + 1 attempts. Exceptions, timeouts and crashed workers all count as failed attempts. Each wait doubles up to a cap, and optional jitter spreads retries out so failed jobs don't all retry at once.

### Cycle detection

A three-colour depth-first search finds cycles before any worker starts and reports the path, for example `x -> y -> z -> x`. It's iterative, so a 20,000-job chain doesn't hit Python's recursion limit.

## Benchmark

Counting primes below 3,000,000, split into 61 dependent jobs. Each run's answer is checked against a separate sieve, and the 7 repeats rotate through every configuration so machine noise affects them all equally.

| Configuration | Median (s) | Speedup |
|---|---|---|
| Sequential loop | 7.68 | 1.00x |
| Scheduler, 1 worker | 7.76 | 0.99x |
| Scheduler, 6 workers | 2.49 | 3.08x |
| Scheduler, 12 workers | **2.45** | **3.14x** |
| 12 workers + memory tracking | 3.16 | 2.43x |
| 12 workers + cProfile on every job | 2.75 | 2.79x |

* 6 cores gave about half the ideal 6x. The laptop was on battery with other apps running, and the final summing stages have to wait for their inputs.
* Going from 6 to 12 workers added almost nothing, because two hardware threads on one core share its execution units.
* On a tiny workload the scheduler is slower than a plain loop, because starting processes costs more than the work itself.

## Tests

26 pytest tests cover:

* dependency ordering and priority
* retries, backoff and skipping downstream jobs
* timeouts on hung jobs
* crashed workers
* cycle detection
* profiling output

## Limitations

* Runs on one machine only. Spreading jobs across many hosts would need network transport and worker heartbeats.
* Results live in memory, so a run can't be resumed if the main process stops.
* `tracemalloc` misses memory allocated by C extensions.
* The live status view was tested in terminal IPython, not in a browser notebook.

## To Use

```bash
pip install -r requirements.txt
python -m pytest -v
python benchmarks/bench.py
```

To read the profile of the slowest job:

```bash
python -c "import pstats; pstats.Stats('benchmarks/slowest.prof').sort_stats('cumulative').print_stats(10)"
```

## Author

Priyanka Bhutada
