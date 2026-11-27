"""Sequential loop vs the scheduler on a CPU-bound prime-counting DAG.

Each repeat runs every configuration once, in turn, so a slow stretch on
the machine (another app, a clock change on battery) hits all of them
instead of one. Scheduler times come from perf_counter() around the whole
run() call, so they include starting the worker processes.

    python benchmarks/bench.py
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from jobsched import Scheduler  # noqa: E402
from jobsched.workloads import build_prime_dag, run_sequential, sieve_count  # noqa: E402


def run_sequential_here(jobs):
    t = time.perf_counter()
    answer = run_sequential(jobs)["total"]
    return time.perf_counter() - t, answer, None


def run_sequential_child(limit, chunks):
    """Same loop in a new interpreter, timed inside the child (startup not counted)."""
    out = subprocess.run(
        [sys.executable, __file__, "--child-seq", "--limit", str(limit), "--chunks", str(chunks)],
        capture_output=True, text=True, check=True,
    ).stdout.split()
    return float(out[0]), int(out[1]), None


def run_scheduler(jobs, workers, opts):
    s = Scheduler(workers=workers, **opts)
    s.add_all(jobs)
    t = time.perf_counter()
    report = s.run()
    elapsed = time.perf_counter() - t
    assert report.ok
    return elapsed, report.results["total"], report


def machine_state():
    try:
        import psutil
    except ImportError:
        return None, None, "unknown"
    load = psutil.cpu_percent(interval=2)
    battery = psutil.sensors_battery()
    power = "unknown" if battery is None else ("plugged in" if battery.power_plugged else f"on battery {battery.percent}%")
    return psutil.cpu_count(logical=False), load, power


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=3_000_000)
    ap.add_argument("--chunks", type=int, default=48)
    ap.add_argument("--workers", type=int, default=os.cpu_count())
    ap.add_argument("--repeats", type=int, default=7)
    ap.add_argument("--out", default=str(ROOT / "benchmarks" / "results"))
    ap.add_argument("--child-seq", action="store_true", help=argparse.SUPPRESS)
    args = ap.parse_args()

    if args.child_seq:
        elapsed, answer, _ = run_sequential_here(build_prime_dag(args.limit, args.chunks))
        print(elapsed, answer)
        return

    physical, idle_load, power = machine_state()
    expected = sieve_count(args.limit)
    prio_jobs = build_prime_dag(args.limit, args.chunks, prioritize=True)
    fifo_jobs = build_prime_dag(args.limit, args.chunks, prioritize=False)
    w = args.workers
    half = physical or max(1, w // 2)

    configs = [
        ("sequential loop, this process", lambda: run_sequential_here(fifo_jobs)),
        ("sequential loop, fresh child process", lambda: run_sequential_child(args.limit, args.chunks)),
        ("scheduler, 1 worker", lambda: run_scheduler(fifo_jobs, 1, {"profile_memory": False})),
        (f"scheduler, {half} workers, FIFO", lambda: run_scheduler(fifo_jobs, half, {"profile_memory": False})),
        (f"scheduler, {w} workers, FIFO", lambda: run_scheduler(fifo_jobs, w, {"profile_memory": False})),
        (f"scheduler, {w} workers, biggest chunk first", lambda: run_scheduler(prio_jobs, w, {"profile_memory": False})),
        (f"scheduler, {w} workers, FIFO + tracemalloc", lambda: run_scheduler(fifo_jobs, w, {"profile_memory": True})),
        (f"scheduler, {w} workers, FIFO + cProfile", lambda: run_scheduler(fifo_jobs, w, {"profile_memory": False, "cprofile": True})),
    ]

    print(f"workload: count primes below {args.limit:,} in {args.chunks} chunks, {len(prio_jobs)} jobs")
    print(f"machine: {platform.processor() or platform.machine()}, {physical} physical / {os.cpu_count()} logical cores")
    print(f"power: {power}; CPU busy before start: {idle_load}%")
    print()

    times = {name: [] for name, _ in configs}
    one_worker_overheads: list[float] = []
    last_profiled = None
    for rep in range(args.repeats):
        for name, fn in configs:
            elapsed, answer, report = fn()
            assert answer == expected, (name, answer, expected)
            times[name].append(elapsed)
            if name == "scheduler, 1 worker":
                busy = sum(a.wall_s for r in report.records.values() for a in r.attempts if a.wall_s is not None)
                one_worker_overheads.append(elapsed - busy)
            if name.endswith("cProfile"):
                last_profiled = report
        print(f"repeat {rep + 1}/{args.repeats}: " + ", ".join(f"{t[-1]:.2f}" for t in times.values()))

    base_name = "sequential loop, this process"
    base_med = statistics.median(times[base_name])
    base_best = min(times[base_name])
    lines = [
        f"Workload: count primes below {args.limit:,} by trial division, split into {args.chunks} chunk jobs,",
        f"then {len(prio_jobs) - args.chunks - 1} partial-sum jobs and 1 total job ({len(prio_jobs)} jobs).",
        f"Answer {expected:,} matches an independent sieve count.",
        f"Machine: {physical} physical / {os.cpu_count()} logical cores, Python {platform.python_version()}, "
        f"{platform.system()} {platform.release()}, {power}, CPU {idle_load}% busy before the run.",
        f"Repeats: {args.repeats}, run round-robin. Speedup = '{base_name}' time / configuration time.",
        "",
        f"| {'configuration':<44} | {'median s':>8} | {'best s':>7} | {'worst s':>7} | {'x median':>8} | {'x best':>7} |",
        f"|{'-' * 46}|{'-' * 10}|{'-' * 9}|{'-' * 9}|{'-' * 10}|{'-' * 9}|",
    ]
    results = []
    for name, ts in times.items():
        med, best = statistics.median(ts), min(ts)
        lines.append(
            f"| {name:<44} | {med:>8.2f} | {best:>7.2f} | {max(ts):>7.2f} | {base_med / med:>7.2f}x | {base_best / best:>6.2f}x |"
        )
        results.append(
            {"config": name, "times_s": ts, "median_s": med, "best_s": best,
             "speedup_median": base_med / med, "speedup_best": base_best / best}
        )
    lines += [
        "",
        "Scheduler overhead with 1 worker (run time minus summed job wall times; includes starting the "
        f"worker process): median {statistics.median(one_worker_overheads):.3f}s, "
        f"range {min(one_worker_overheads):.3f}-{max(one_worker_overheads):.3f}s per run of {len(prio_jobs)} jobs.",
    ]
    if last_profiled is not None:
        slow = last_profiled.records[last_profiled.slowest_job_id]
        out = Path(args.out)
        prof_path = out.with_name("slowest.prof" if out.name == "results" else out.name + "_slowest.prof")
        last_profiled.save_slowest_profile(str(prof_path))
        lines.append(
            f"Slowest job in the last cProfile run: {last_profiled.slowest_job_id} "
            f"({slow.wall_s:.2f}s wall, {slow.cpu_s:.2f}s CPU). Profile saved to {prof_path.name}."
        )

    text = "\n".join(lines)
    print()
    print(text)
    Path(args.out + ".md").write_text(text + "\n", encoding="utf-8")
    Path(args.out + ".json").write_text(
        json.dumps(
            {
                "limit": args.limit, "chunks": args.chunks, "jobs": len(prio_jobs), "workers": w,
                "physical_cores": physical, "logical_cores": os.cpu_count(),
                "python": platform.python_version(), "os": f"{platform.system()} {platform.release()}",
                "power": power, "cpu_busy_before_pct": idle_load, "answer": expected,
                "one_worker_overhead_s": one_worker_overheads, "results": results,
            },
            indent=2,
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
