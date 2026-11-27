"""CPU-bound workload used by the benchmark and the demo notebook.

Counting primes by trial division is pure Python, so it holds the GIL for
its whole run. That makes it a fair test of processes against a plain loop.
"""

from __future__ import annotations

import math

from .dag import topological_order
from .job import Job


def count_primes(lo: int, hi: int) -> int:
    count = 0
    for n in range(max(lo, 2), hi):
        if n < 4:
            count += 1
            continue
        if n % 2 == 0:
            continue
        limit = math.isqrt(n)
        d = 3
        while d <= limit:
            if n % d == 0:
                break
            d += 2
        else:
            count += 1
    return count


def sum_upstream(*, upstream: dict) -> int:
    return sum(upstream.values())


def sieve_count(limit: int) -> int:
    """Independent check on the answer: primes below limit by a sieve."""
    sieve = bytearray([1]) * limit
    sieve[0:2] = b"\x00\x00"
    for p in range(2, math.isqrt(limit - 1) + 1):
        if sieve[p]:
            sieve[p * p :: p] = bytes(len(range(p * p, limit, p)))
    return sum(sieve)


def build_prime_dag(limit: int, chunks: int, group: int = 4, prioritize: bool = True) -> list[Job]:
    """chunks count jobs -> one partial-sum job per group -> one total job.

    Higher ranges cost more per number, so with prioritize=True the most
    expensive chunks get the highest priority and start first.
    """
    bounds = [limit * i // chunks for i in range(chunks + 1)]
    jobs: list[Job] = []
    chunk_ids = []
    for i in range(chunks):
        jid = f"primes_{i:02d}"
        chunk_ids.append(jid)
        jobs.append(
            Job(jid, count_primes, args=(bounds[i], bounds[i + 1]), priority=i if prioritize else 0, retries=1)
        )
    partial_ids = []
    for g in range(0, chunks, group):
        jid = f"partial_{g // group:02d}"
        partial_ids.append(jid)
        jobs.append(Job(jid, sum_upstream, deps=tuple(chunk_ids[g : g + group]), pass_upstream=True))
    jobs.append(Job("total", sum_upstream, deps=tuple(partial_ids), pass_upstream=True))
    return jobs


def run_sequential(jobs: list[Job]) -> dict:
    """The naive baseline: call every job in dependency order in this process."""
    by_id = {j.id: j for j in jobs}
    results: dict = {}
    for jid in topological_order({j.id: j.deps for j in jobs}):
        job = by_id[jid]
        kwargs = dict(job.kwargs)
        if job.pass_upstream:
            kwargs["upstream"] = {d: results[d] for d in job.deps}
        results[jid] = job.fn(*job.args, **kwargs)
    return results
