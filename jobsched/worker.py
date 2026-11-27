"""Code that runs inside each worker process."""

from __future__ import annotations

import cProfile
import marshal
import os
import signal
import time
import traceback
import tracemalloc


def run_profiled(fn, args, kwargs, profile_memory: bool, use_cprofile: bool):
    """Call fn once and measure it. Returns (result, error_text, stats, profile_bytes)."""
    prof = cProfile.Profile() if use_cprofile else None
    if profile_memory:
        tracemalloc.start()
    wall0 = time.perf_counter()
    cpu0 = time.process_time()
    result, error = None, None
    try:
        if prof is not None:
            result = prof.runcall(fn, *args, **kwargs)
        else:
            result = fn(*args, **kwargs)
    except Exception:
        error = traceback.format_exc()
    finally:
        wall = time.perf_counter() - wall0
        cpu = time.process_time() - cpu0
        peak = None
        if profile_memory:
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
    stats = {"wall_s": wall, "cpu_s": cpu, "peak_mem_bytes": peak}
    prof_bytes = None
    if prof is not None:
        prof.create_stats()
        prof_bytes = marshal.dumps(prof.stats)
    return result, error, stats, prof_bytes


def worker_main(conn) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    conn.send(("ready", os.getpid()))
    while True:
        try:
            msg = conn.recv()
        except EOFError:
            return
        if msg is None:
            return
        job_id, attempt, fn, args, kwargs, profile_memory, use_cprofile = msg
        result, error, stats, prof_bytes = run_profiled(fn, args, kwargs, profile_memory, use_cprofile)
        if error is None:
            try:
                conn.send(("ok", job_id, attempt, result, stats, prof_bytes))
                continue
            except Exception:
                error = "result could not be pickled:\n" + traceback.format_exc()
        conn.send(("err", job_id, attempt, error, stats, None))
