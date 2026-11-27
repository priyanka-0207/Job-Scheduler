Workload: count primes below 200,000 by trial division, split into 8 chunk jobs,
then 2 partial-sum jobs and 1 total job (11 jobs).
Answer 17,984 matches an independent sieve count.
Machine: 6 physical / 12 logical cores, Python 3.14.4, Windows 11, on battery 40%, CPU 73.4% busy before the run.
Repeats: 5, run round-robin. Speedup = 'sequential loop, this process' time / configuration time.

| configuration                                | median s |  best s | worst s | x median |  x best |
|----------------------------------------------|----------|---------|---------|----------|---------|
| sequential loop, this process                |     0.15 |    0.13 |    0.18 |    1.00x |   1.00x |
| sequential loop, fresh child process         |     0.15 |    0.13 |    0.17 |    1.01x |   0.99x |
| scheduler, 1 worker                          |     0.48 |    0.46 |    0.51 |    0.33x |   0.28x |
| scheduler, 6 workers, FIFO                   |     0.47 |    0.46 |    0.48 |    0.33x |   0.28x |
| scheduler, 12 workers, FIFO                  |     0.72 |    0.67 |    0.90 |    0.22x |   0.19x |
| scheduler, 12 workers, biggest chunk first   |     0.67 |    0.64 |    0.76 |    0.23x |   0.20x |
| scheduler, 12 workers, FIFO + tracemalloc    |     0.71 |    0.66 |    0.76 |    0.22x |   0.20x |
| scheduler, 12 workers, FIFO + cProfile       |     0.77 |    0.66 |    0.90 |    0.20x |   0.20x |

Scheduler overhead with 1 worker (run time minus summed job wall times; includes starting the worker process): median 0.330s, range 0.328-0.372s per run of 11 jobs.
Slowest job in the last cProfile run: primes_07 (0.06s wall, 0.06s CPU). Profile saved to results_small_slowest.prof.
