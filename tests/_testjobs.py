"""Job functions for the tests. They live in a module because spawned workers
import functions by name; a function defined inside a test cannot be pickled."""

import os
import time
from pathlib import Path


def echo(value):
    return value


def record(value, log_path):
    with open(log_path, "a") as f:
        f.write(f"{value}\n")
    return value


def collect(*, upstream):
    return dict(upstream)


def _bump(counter_path) -> int:
    p = Path(counter_path)
    n = int(p.read_text()) if p.exists() else 0
    p.write_text(str(n + 1))
    return n


def fail_until(counter_path, failures):
    n = _bump(counter_path)
    if n < failures:
        raise RuntimeError(f"planned failure {n + 1} of {failures}")
    return n + 1


def always_fail():
    raise ValueError("this job always fails")


def sleep_for(seconds):
    time.sleep(seconds)
    return seconds


def slow_first_attempt(counter_path, seconds):
    n = _bump(counter_path)
    if n == 0:
        time.sleep(seconds)
    return n + 1


def crash_once(counter_path):
    n = _bump(counter_path)
    if n == 0:
        os._exit(3)
    return os.getpid()


def burn_cpu(n):
    total = 0
    for i in range(n):
        total += i * i
    return total


def allocate(mb):
    block = bytearray(mb * 1024 * 1024)
    return len(block)


def unpicklable_result():
    return lambda: None
