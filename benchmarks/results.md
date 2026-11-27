Workload: count primes below 3,000,000 by trial division, split into 48 chunk jobs,
then 12 partial-sum jobs and 1 total job (61 jobs).
Answer 216,816 matches an independent sieve count.
Machine: 6 physical / 12 logical cores, Python 3.14.4, Windows 11, on battery 43%, CPU 55.7% busy before the run.
Repeats: 7, run round-robin. Speedup = 'sequential loop, this process' time / configuration time.

| configuration                                | median s |  best s | worst s | x median |  x best |
|----------------------------------------------|----------|---------|---------|----------|---------|
| sequential loop, this process                |     7.68 |    7.15 |    9.22 |    1.00x |   1.00x |
| sequential loop, fresh child process         |     7.39 |    7.19 |    9.12 |    1.04x |   0.99x |
| scheduler, 1 worker                          |     7.76 |    7.52 |    9.43 |    0.99x |   0.95x |
| scheduler, 6 workers, FIFO                   |     2.49 |    2.23 |    2.96 |    3.08x |   3.20x |
| scheduler, 12 workers, FIFO                  |     2.45 |    2.20 |    3.15 |    3.14x |   3.25x |
| scheduler, 12 workers, biggest chunk first   |     2.45 |    2.22 |    2.88 |    3.13x |   3.22x |
| scheduler, 12 workers, FIFO + tracemalloc    |     3.16 |    2.92 |    3.41 |    2.43x |   2.45x |
| scheduler, 12 workers, FIFO + cProfile       |     2.75 |    2.30 |    3.14 |    2.79x |   3.10x |

Scheduler overhead with 1 worker (run time minus summed job wall times; includes starting the worker process): median 0.356s, range 0.327-0.365s per run of 61 jobs.
Slowest job in the last cProfile run: primes_36 (0.66s wall, 0.44s CPU). Profile saved to slowest.prof.
